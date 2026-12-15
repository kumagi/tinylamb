/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/griffin_fuzzer.hpp"

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/platform/random.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "executor/detail/query_memory.hpp"
#include "expression/bytecode.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "query/sql_engine.hpp"
#include "type/column.hpp"
#include "type/row.hpp"

namespace tinylamb {
namespace {

constexpr const char* kTestHeader = "-- tinylamb-griffin-test v1";

// Built-in seed cases. The pool is static so a 32-bit seed fully determines
// an iteration: statement selection, shuffle order, and substitutions are all
// draws from one std::mt19937 stream.  Coverage budget: every iteration merges
// two cases, so the pool is organised as a feature matrix -- outer joins,
// set operations, windows, CTEs, subqueries (IN/EXISTS/scalar), grouping
// variants, and INT64/DOUBLE/string boundary literals -- each row exercising a
// different corner so merged sessions mix unrelated operators.
const std::vector<std::vector<std::string>>& SeedPool() {
  static const std::vector<std::vector<std::string>>* pool = new std::vector<
      std::vector<std::string>>{
      // Boundary literals: INT64 extremes, signed zeros, empty
      // string.
      {
          "CREATE TABLE edge (k INT64, d FLOAT64, s STRING);",
          "INSERT INTO edge VALUES (-9223372036854775808, 1.5, "
          "''), "
          "(9223372036854775807, -0.0, 'x'), (0, 3.25, 'a%b');",
          "SELECT k, d FROM edge ORDER BY k;",
          "SELECT k FROM edge WHERE k > 9223372036854775806;",
          "SELECT k FROM edge WHERE k < -9223372036854775807;",
          "SELECT MIN(k), MAX(k), COUNT(*) FROM edge;",
          "UPDATE edge SET k = 0 WHERE s = '';",
          "SELECT k FROM edge;",
      },
      // Outer joins with NULL keys on both sides.
      {
          "CREATE TABLE l (lk INT64, lv STRING);",
          "INSERT INTO l VALUES (1, 'a'), (2, NULL), (NULL, "
          "'c'), "
          "(2, 'd');",
          "CREATE TABLE r (rk INT64, rv INT64);",
          "INSERT INTO r VALUES (2, 20), (2, 21), (NULL, 0), "
          "(3, "
          "30);",
          "SELECT l.lk, r.rv FROM l LEFT JOIN r ON l.lk = r.rk "
          "ORDER BY "
          "l.lk;",
          "SELECT l.lk, r.rv FROM l RIGHT JOIN r ON l.lk = "
          "r.rk "
          "ORDER BY "
          "r.rv;",
          "SELECT l.lk, r.rv FROM l FULL JOIN r ON l.lk = "
          "r.rk;",
          "SELECT COUNT(*) FROM l LEFT JOIN r ON l.lk = r.rk "
          "WHERE "
          "r.rv "
          "IS NULL;",
          "SELECT COALESCE(l.lv, '?') v, r.rv FROM l LEFT JOIN "
          "r "
          "ON "
          "l.lk = r.rk;",
      },
      // Set operations.
      {
          "CREATE TABLE s1 (x INT64);",
          "INSERT INTO s1 VALUES (1), (2), (2), (NULL);",
          "CREATE TABLE s2 (x INT64);",
          "INSERT INTO s2 VALUES (2), (3), (NULL);",
          "SELECT x FROM s1 UNION ALL SELECT x FROM s2 ORDER "
          "BY x;",
          "SELECT x FROM s1 UNION SELECT x FROM s2;",
          "SELECT x FROM s1 INTERSECT ALL SELECT x FROM s2;",
          "SELECT x FROM s1 EXCEPT ALL SELECT x FROM s2;",
      },
      // Window functions.
      {
          "CREATE TABLE w (g INT64, v INT64, t STRING);",
          "INSERT INTO w VALUES (1, 10, 'a'), (1, NULL, 'b'), "
          "(2, "
          "30, 'a'), "
          "(2, 30, 'c'), (NULL, 5, NULL);",
          "SELECT g, v, ROW_NUMBER() OVER (ORDER BY v) rn FROM "
          "w;",
          "SELECT g, v, RANK() OVER (PARTITION BY g ORDER BY "
          "v) rk "
          "FROM w;",
          "SELECT g, SUM(v) OVER (PARTITION BY g) FROM w;",
          "SELECT g, COUNT(*) OVER () c FROM w ORDER BY c;",
          "SELECT g, v, DENSE_RANK() OVER (ORDER BY v DESC) "
          "dr FROM w;",
          "SELECT g, v, PERCENT_RANK() OVER (ORDER BY v) pr, "
          "CUME_DIST() OVER (ORDER BY v) cd FROM w;",
          "SELECT g, v, NTILE(3) OVER (PARTITION BY g ORDER "
          "BY v) nt FROM w;",
          "SELECT v, LAG(v, 1, -1) OVER (ORDER BY g, v) p, "
          "LEAD(v) OVER (ORDER BY g, v) n FROM w;",
          "SELECT g, v, FIRST_VALUE(v) OVER (PARTITION BY g "
          "ORDER BY v) fv, LAST_VALUE(v) OVER (PARTITION BY g "
          "ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND "
          "UNBOUNDED FOLLOWING) lv FROM w;",
          "SELECT v, SUM(v) OVER (ORDER BY v ROWS BETWEEN 1 "
          "PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) "
          "win FROM w;",
          "SELECT v, COUNT(*) OVER (ORDER BY v RANGE BETWEEN "
          "5 PRECEDING AND CURRENT ROW) rg FROM w;",
          "SELECT v, COUNT(*) OVER (ORDER BY v GROUPS BETWEEN "
          "1 PRECEDING AND 1 FOLLOWING) gp FROM w;",
          "SELECT v, COUNT(*) OVER (PARTITION BY g ORDER BY v "
          "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW "
          "EXCLUDE TIES) et FROM w;",
          "SELECT g, ARRAY_AGG(v) OVER (PARTITION "
          "BY g) aa, STRING_AGG(t, ',') OVER (ORDER BY g) sa "
          "FROM w;",
          "SELECT g, COUNT(DISTINCT v) OVER (PARTITION BY g) "
          "dv, COUNTIF(v > 10) OVER (PARTITION BY g) cf FROM "
          "w;",
          "SELECT g, v FROM w ORDER BY g LIMIT 2 WITH TIES;",
          "CREATE INDEX w_g ON w(g);",
          "SELECT g, COUNT(DISTINCT v) cd FROM w GROUP BY g;",
          "SELECT g, ROW_NUMBER() OVER (PARTITION BY g ORDER "
          "BY v) FROM w;",
      },
      // CTE + correlated and uncorrelated subqueries.
      {
          "CREATE TABLE c (id INT64, grp INT64, val INT64);",
          "INSERT INTO c VALUES (1, 1, 10), (2, 1, NULL), (3, "
          "2, "
          "30), "
          "(4, NULL, 5);",
          "WITH big AS (SELECT grp, SUM(val) sv FROM c GROUP "
          "BY "
          "grp) "
          "SELECT c.id FROM c JOIN big ON c.grp = big.grp "
          "WHERE "
          "big.sv > "
          "20;",
          "SELECT id FROM c WHERE grp IN (SELECT grp FROM c "
          "WHERE "
          "val > "
          "20);",
          "SELECT id FROM c WHERE EXISTS (SELECT 1 FROM c d "
          "WHERE "
          "d.grp = "
          "c.grp AND d.val > c.val);",
          "SELECT id, (SELECT MAX(val) FROM c d WHERE d.grp = "
          "c.grp) mx "
          "FROM c ORDER BY id;",
          "SELECT COUNT(*) FROM c WHERE val > (SELECT AVG(val) "
          "FROM c);",
          "SELECT id FROM c WHERE val > ANY (SELECT val FROM "
          "c) ORDER BY id;",
          "SELECT id FROM c WHERE NOT (id < ALL (SELECT id "
          "FROM c WHERE grp IS NOT NULL)) ORDER BY id;",
          "SELECT id FROM c UNION SELECT 7 ORDER BY id;",
          "SELECT grp, COUNT(*) FROM c GROUP BY grp UNION "
          "DISTINCT SELECT NULL, 0 ORDER BY grp;",
      },
      // GROUPING SETS / inline-WHERE filtered / DISTINCT aggregates.
      {
          "CREATE TABLE gs (region STRING, product STRING, qty "
          "INT64);",
          "INSERT INTO gs VALUES ('e','p1',3), "
          "('w','p2',NULL), "
          "('e','p2',"
          "7), ('e','p1',-2);",
          "SELECT region, SUM(qty) FROM gs GROUP BY region;",
          "SELECT region, COUNT(DISTINCT product) FROM gs "
          "GROUP BY "
          "region;",
          "SELECT SUM(qty WHERE qty > 0) FROM gs;",
          "SELECT region, SUM(qty WHERE qty > 0) FROM gs GROUP "
          "BY region;",
          "SELECT region, product, SUM(qty) FROM gs GROUP BY "
          "GROUPING "
          "SETS ((region), (region, product));",
      },
      // CASE / COALESCE / NULLIF / boolean 3VL stress.
      {
          "CREATE TABLE cs (i INT64, s STRING);",
          "INSERT INTO cs VALUES (1, 'x'), (NULL, 'y'), (-2, "
          "NULL), (0, "
          "'');",
          "SELECT i, CASE WHEN i > 0 THEN 'pos' WHEN i < 0 "
          "THEN "
          "'neg' "
          "WHEN i IS NULL THEN 'null' ELSE 'zero' END c FROM "
          "cs;",
          "SELECT COALESCE(s, 'dflt'), NULLIF(i, 0) FROM cs;",
          "SELECT i FROM cs WHERE (i > 0) OR (s IS NULL);",
          "SELECT i FROM cs WHERE NOT (i > 0 AND s IS NOT "
          "NULL);",
          "SELECT i IS NULL IS NULL nn FROM cs;",
      },
      // LIKE / BETWEEN / IN-lists with NULLs.
      {
          "CREATE TABLE pat (id INT64, txt STRING);",
          "INSERT INTO pat VALUES (1, 'abc'), (2, 'a%c'), (3, "
          "'_x'), "
          "(4, ''), (NULL, NULL), (6, 'ABC');",
          "SELECT id FROM pat WHERE txt LIKE 'a%';",
          "SELECT id FROM pat WHERE txt LIKE '%c';",
          "SELECT id FROM pat WHERE txt LIKE '_x';",
          "SELECT id FROM pat WHERE id BETWEEN 2 AND 4;",
          "SELECT id FROM pat WHERE id IN (1, NULL, 6);",
          "SELECT id FROM pat WHERE id NOT IN (1, 2);",
      },
      // UPDATE/DELETE with expressions and subquery predicates.
      {
          "CREATE TABLE dm (id INT64, v INT64, tag STRING);",
          "INSERT INTO dm VALUES (1, 100, 'a'), (2, -5, 'b'), "
          "(3, "
          "NULL, "
          "'a'), (4, 7, NULL);",
          "UPDATE dm SET v = v * 2 WHERE tag = 'a';",
          "UPDATE dm SET v = NULL WHERE v < 0;",
          "DELETE FROM dm WHERE id IN (SELECT id FROM dm WHERE "
          "v "
          "IS NULL);",
          "SELECT COUNT(*), MIN(v), MAX(v) FROM dm;",
          "UPDATE dm SET tag = 'z' WHERE v > (SELECT MIN(v) "
          "FROM "
          "dm);",
          "SELECT id, tag FROM dm ORDER BY id;",
      },
      // Self-join / CROSS JOIN with duplicate and NULL keys.
      {
          "CREATE TABLE tree (id INT64, parent INT64, w "
          "DOUBLE);",
          "INSERT INTO tree VALUES (1, NULL, 1.0), (2, 1, "
          "2.5), "
          "(3, 1, "
          "2.5), (4, 2, NULL), (5, 5, 0.0);",
          "SELECT c.id, p.id FROM tree c JOIN tree p ON "
          "c.parent = "
          "p.id "
          "ORDER BY c.id;",
          "SELECT a.id, b.id FROM tree a CROSS JOIN tree b "
          "WHERE "
          "a.id = "
          "b.id;",
          "SELECT t.id FROM tree t LEFT JOIN tree k ON "
          "t.parent = "
          "k.id "
          "WHERE k.id IS NULL;",
          "SELECT parent, COUNT(*) FROM tree GROUP BY parent "
          "HAVING "
          "COUNT(*) > 1;",
      },
      {
          "CREATE TABLE t1 (a INT64, b STRING, c DOUBLE);",
          "INSERT INTO t1 (a, b, c) VALUES (1, 'x', 1.5), (2, "
          "'y', "
          "NULL), "
          "(NULL, 'z', 3.25);",
          "SELECT a * 3 + 1 FROM t1 WHERE a > 0;",
          "SELECT b, COUNT(*) FROM t1 GROUP BY b;",
          "SELECT t1.a, t2.d FROM t1 JOIN t2 ON t1.a = t2.d "
          "ORDER "
          "BY "
          "t1.a;",
      },
      {
          "CREATE TABLE t2 (d INT64, e STRING);",
          "INSERT INTO t2 VALUES (1, 'p'), (2, NULL), (3, "
          "'q');",
          "SELECT d, e FROM t2 WHERE d >= 2 OR e IS NULL;",
          "SELECT SUM(d) FROM t2;",
          "SELECT d * -1 AS neg FROM t2;",
      },
      {
          "CREATE TABLE items (id INT64, price DOUBLE, name "
          "STRING);",
          "INSERT INTO items VALUES (1, 10.0, 'aa'), (2, 20.5, "
          "'bb'), "
          "(3, NULL, 'cc'), (4, -5.0, NULL);",
          "SELECT name, price * 2 AS double_price FROM items "
          "WHERE "
          "price "
          "< 100.0 ORDER BY price DESC;",
          "UPDATE items SET price = price + 1 WHERE id = 1;",
          "SELECT COUNT(*), MIN(price), MAX(price) FROM items;",
          "DELETE FROM items WHERE id = 3;",
          "SELECT id FROM items;",
      },
      {
          "CREATE TABLE emp (id INT64, mgr INT64, sal INT64);",
          "INSERT INTO emp VALUES (1, NULL, 100), (2, 1, 50), "
          "(3, "
          "1, 70), "
          "(4, 2, NULL);",
          "SELECT e.id FROM emp e JOIN emp m ON e.mgr = m.id "
          "WHERE "
          "m.sal "
          "> 60;",
          "SELECT mgr, SUM(sal) FROM emp GROUP BY mgr HAVING "
          "SUM(sal) > "
          "0;",
          "SELECT id, sal + 1000 * 2 FROM emp WHERE sal IS NOT "
          "NULL;",
      },
      {
          "CREATE TABLE t_bit (id INT64, val INT64, mask INT64);",
          "INSERT INTO t_bit VALUES (1, 5, 1), (2, -3, 2), (3, 0, 7), (4, "
          "NULL, 1), (5, 12, NULL);",
          "SELECT id, ~val, val & mask, val | mask, val ^ mask FROM t_bit;",
          "SELECT id, val << 1, val >> 1 FROM t_bit WHERE val > 0;",
          "SELECT id FROM t_bit WHERE (~val) < 0;",
          "SELECT id FROM t_bit WHERE (val & 1) = 1;",
      },
      {
          "CREATE TABLE t_str (id INT64, s STRING, prefix STRING);",
          "INSERT INTO t_str VALUES (1, 'hello', 'he'), (2, 'WORLD', 'WO'), "
          "(3, '  test  ', ' te'), (4, NULL, 'x'), (5, 'foo', NULL);",
          "SELECT id, UPPER(s), LOWER(s), LENGTH(s), TRIM(s) FROM t_str;",
          "SELECT id, SUBSTR(s, 1, 3) FROM t_str WHERE LENGTH(s) > 3;",
          "SELECT id, COALESCE(s, 'default') FROM t_str WHERE s IS NOT "
          "NULL;",
          "SELECT id, NULLIF(s, 'hello') FROM t_str;",
          "SELECT id, CASE WHEN s = 'hello' THEN 1 ELSE 0 END AS flag FROM "
          "t_str;",
      },
      {
          "CREATE TABLE t_math (x INT64, y DOUBLE);",
          "INSERT INTO t_math VALUES (1, 2.5), (2, -3.7), (3, 0.0), (4, "
          "NULL), (5, 10.2);",
          "SELECT x, ABS(x), SIGN(x), y, ROUND(y), CEIL(y), FLOOR(y) FROM "
          "t_math;",
          "SELECT x, IFNULL(x, 0) FROM t_math WHERE ABS(x) > 1;",
          "SELECT x, GREATEST(x, 2), LEAST(x, 2) FROM t_math;",
      },
      // Guarded division: a rejecting conjunct must suppress sibling
      // errors regardless of canonicalized order.
      {
          "CREATE TABLE dg (u INT64, a INT64, b INT64);",
          "INSERT INTO dg VALUES (0, 0, 5), (1, 2, -3), (2, "
          "NULL, 0), (3, 1, NULL);",
          "SELECT u FROM dg WHERE a <> 0 AND b / a > -10 ORDER "
          "BY u;",
          "SELECT u FROM dg WHERE b / a > -10 AND a <> 0 ORDER "
          "BY u;",
          "SELECT COUNT(*) FROM dg WHERE a <> 0 AND b / a > "
          "-10;",
          "SELECT u FROM dg WHERE a > 0 OR b / a < -10 ORDER "
          "BY u;",
      },
      // Grouped outer joins and TopN through a join.
      {
          "CREATE TABLE gj (x INT64, y INT64);",
          "INSERT INTO gj VALUES (1, 10), (2, NULL), (NULL, 5);",
          "CREATE TABLE gk (x INT64, z INT64);",
          "INSERT INTO gk VALUES (1, 100), (3, 300), (NULL, "
          "9);",
          "SELECT gj.x, gk.z FROM gj LEFT JOIN gk ON gj.x = "
          "gk.x GROUP BY gj.x, gk.z;",
          "SELECT gj.x, COUNT(gk.z) FROM gj LEFT JOIN gk ON "
          "gj.x = gk.x GROUP BY gj.x ORDER BY gj.x;",
          "SELECT gj.x, gk.z FROM gj JOIN gk ON gj.x = gk.x "
          "ORDER BY gj.x, gk.z LIMIT 2;",
          "SELECT gj.x FROM gj FULL JOIN gk ON gj.x = gk.x "
          "WHERE gk.z IS NULL;",
          "CREATE INDEX gj_x ON gj(x);",
          "SELECT gj.x, gk.z FROM gj LEFT JOIN gk ON gj.x = "
          "gk.x ORDER BY gj.x;",
      },
      // LATERAL and correlated subqueries.
      {
          "CREATE TABLE la (x INT64, y INT64);",
          "INSERT INTO la VALUES (1, 10), (2, NULL), (3, -4);",
          "SELECT la.x, s.v FROM la CROSS JOIN LATERAL (SELECT "
          "la.y + 1 AS v) s;",
          "SELECT la.x, s.v FROM la LEFT JOIN LATERAL (SELECT "
          "la.y * 2 AS v) s ON TRUE;",
          "SELECT x FROM la WHERE EXISTS (SELECT 1 FROM la o "
          "WHERE o.y = la.x);",
          "SELECT x FROM la WHERE x IN (SELECT y FROM la "
          "WHERE y IS NOT NULL);",
          "SELECT x FROM la WHERE x NOT IN (SELECT y FROM la);",
      },
      // Multi-site CTE with pushed filters and a recursive CTE.
      {
          "CREATE TABLE rc (id INT64, grp INT64, val INT64);",
          "INSERT INTO rc VALUES (1, 1, 10), (2, 1, NULL), (3, "
          "2, 30), (4, NULL, 5);",
          "WITH f AS (SELECT id, grp FROM rc WHERE val > 1 OR "
          "val IS NULL) SELECT COUNT(*) FROM f;",
          "WITH f AS (SELECT grp, SUM(val) sv FROM rc GROUP BY "
          "grp) SELECT f1.sv FROM f f1 JOIN f f2 ON f1.grp = "
          "f2.grp WHERE f1.sv IS NOT NULL;",
          "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT "
          "n + 1 FROM r WHERE n < 8) SELECT SUM(n), MAX(n) "
          "FROM r;",
      },
      // Set operations carrying NULLs through joins.
      {
          "CREATE TABLE sa (v INT64);",
          "INSERT INTO sa VALUES (1), (NULL), (3);",
          "CREATE TABLE sb (v INT64);",
          "INSERT INTO sb VALUES (NULL), (3), (4);",
          "SELECT v FROM sa UNION SELECT v FROM sb ORDER BY "
          "v;",
          "SELECT v FROM sa INTERSECT SELECT v FROM sb;",
          "SELECT v FROM sa EXCEPT SELECT v FROM sb;",
          "SELECT sa.v, sb.v FROM sa FULL JOIN sb ON sa.v = "
          "sb.v;",
          "SELECT v FROM (SELECT v FROM sa UNION ALL SELECT v "
          "FROM sb) u WHERE v IS NOT NULL;",
      },
      // DISTINCT ON / WITH TIES / FETCH boundary shapes.
      {
          "CREATE TABLE dt (g INT64, v INT64);",
          "INSERT INTO dt VALUES (1, 5), (1, 5), (2, NULL), "
          "(2, 7), (NULL, 1);",
          "SELECT DISTINCT ON (g) g, v FROM dt ORDER BY g, v;",
          "SELECT g, v FROM dt ORDER BY v LIMIT 2 WITH TIES;",
          "SELECT g, v FROM dt ORDER BY g OFFSET 1 FETCH NEXT "
          "2 ROWS WITH TIES;",
      },
      // BIT_/LOGICAL_/STRING_AGG/ARRAY_AGG/VAR/STDDEV family.
      {
          "CREATE TABLE ag (g INT64, v INT64, s STRING, b "
          "BOOL);",
          "INSERT INTO ag VALUES (1, 6, 'x', TRUE), (1, 3, "
          "'y', FALSE), (2, NULL, 'z', NULL), (2, 5, NULL, "
          "TRUE);",
          "SELECT g, BIT_AND(v), BIT_OR(v), BIT_XOR(v) FROM "
          "ag GROUP BY g;",
          "SELECT g, LOGICAL_AND(b), LOGICAL_OR(b) FROM ag "
          "GROUP BY g;",
          "SELECT g, STRING_AGG(s, ','), ARRAY_AGG(v ORDER "
          "BY v) FROM ag GROUP BY g;",
          "SELECT g, VAR_POP(v), VAR_SAMP(v), STDDEV_POP(v), "
          "STDDEV_SAMP(v) FROM ag GROUP BY g;",
          "SELECT g, COUNT(DISTINCT s), SUM(v WHERE v > 0) "
          "FROM ag GROUP BY g;",
      },
      // Indexed column probed by IN-lists holding NULL and
      // cross-type constants (Bug 50/51 regression shape).
      {
          "CREATE TABLE ix (u INT64, v INT64, s STRING);",
          "INSERT INTO ix VALUES (0, 10, 'a'), (2, 20, 'b'), "
          "(NULL, 30, 'c');",
          "CREATE INDEX ix_u ON ix(u);",
          "CREATE INDEX ix_v ON ix(v);",
          "SELECT u FROM ix WHERE u IN (0, 2, NULL) ORDER BY "
          "u;",
          "SELECT u FROM ix WHERE u IN (0, 2.0) ORDER BY u;",
          "SELECT u FROM ix WHERE u = 2.0;",
          "SELECT u FROM ix WHERE u < 2.5 AND u > 0.5 ORDER "
          "BY u;",
          "UPDATE ix SET v = v + 1 WHERE u IN (0, 2, NULL);",
          "SELECT u, v FROM ix ORDER BY u;",
      },
      // Aggregate HAVING MIN/MAX modifiers (Bug 64 surface): gating to the
      // row of the group holding the condition extremum.
      {
          "CREATE TABLE am (g INT64, k INT64, v INT64, s STRING);",
          "INSERT INTO am VALUES (1, 1, 10, 'a'), (1, 2, 30, "
          "'c'), (2, 1, 5, 'x'), (2, 3, NULL, 'y'), (NULL, 4, "
          "7, 'z');",
          "SELECT g, SUM(v HAVING MIN k) FROM am GROUP BY g "
          "ORDER BY g;",
          "SELECT g, ANY_VALUE(s HAVING MAX k) FROM am "
          "GROUP BY g ORDER BY g;",
          "SELECT g, MIN(v HAVING MAX v), MAX(v HAVING MIN "
          "v) FROM am GROUP BY g ORDER BY g;",
          "SELECT SUM(v HAVING MIN k WHERE v > 0) FROM am;",
          "SELECT g, STRING_AGG(s, ',' HAVING MIN k ORDER "
          "BY k) FROM am GROUP BY g ORDER BY g;",
          "SELECT g, ARRAY_AGG(v ORDER BY k LIMIT 2) FROM "
          "am GROUP BY g ORDER BY g;",
      },
      // USING-clause joins: merged key coalesces and dedups.
      {
          "CREATE TABLE ua (k INT64, av INT64);",
          "CREATE TABLE ub (k INT64, bv STRING);",
          "INSERT INTO ua VALUES (1, 10), (2, 20), (NULL, "
          "30);",
          "INSERT INTO ub VALUES (1, 'p'), (3, 'q'), (NULL, "
          "'r');",
          "SELECT k, av, bv FROM ua JOIN ub USING (k) ORDER "
          "BY k;",
          "SELECT k, av, bv FROM ua LEFT JOIN ub USING (k) "
          "ORDER BY k;",
          "SELECT k, av, bv FROM ua FULL JOIN ub USING (k) "
          "ORDER BY k;",
          "SELECT ua.k, ub.k FROM ua FULL JOIN ub USING (k) "
          "ORDER BY ua.k;",
      },
      // GROUPING SETS / ROLLUP / CUBE with GROUPING() marks.
      {
          "CREATE TABLE rs (r STRING, c STRING, n INT64);",
          "INSERT INTO rs VALUES ('x', 'p', 1), ('x', 'q', "
          "2), ('y', NULL, 3), (NULL, 'p', 4);",
          "SELECT r, c, SUM(n) FROM rs GROUP BY GROUPING "
          "SETS ((r), (r, c), ()) ORDER BY r, c;",
          "SELECT r, c, SUM(n) FROM rs GROUP BY ROLLUP (r, "
          "c) ORDER BY r, c;",
          "SELECT r, GROUPING(r), GROUPING(c), COUNT(*) "
          "FROM rs GROUP BY CUBE (r, c) ORDER BY r;",
      },
      // Higher-order lambdas and UNNEST over array columns.
      {
          "CREATE TABLE la (id INT64, arr ARRAY<INT64>);",
          "INSERT INTO la VALUES (1, [3, 1, 2]), (2, []), "
          "(3, NULL), (4, [NULL, 7]);",
          "SELECT id, ARRAY_TRANSFORM(arr, x -> x * 2) FROM "
          "la ORDER BY id;",
          "SELECT id, ARRAY_FILTER(arr, x -> x > 1) FROM la "
          "ORDER BY id;",
          "SELECT id, e FROM la, UNNEST(la.arr) e ORDER BY "
          "id, e;",
          "SELECT id FROM la WHERE arr IS NULL ORDER BY id;",
          "SELECT LEAST([5, 1], [2, 9]), GREATEST([0], "
          "[NULL]);",
      },
  };
  return *pool;
}

bool IsSelect(const std::string& sql) {
  // WITH-based CTE queries and parenthesized set operations are SELECTs too;
  // a leading-"SELECT" literal test silently skipped every such seed.
  return sql.starts_with("SELECT") || sql.starts_with("WITH") ||
         sql.starts_with("(");
}

bool IsDdl(const std::string& sql) {
  return sql.starts_with("CREATE") || sql.starts_with("DROP");
}

// ---------------------------------------------------------------------------
// Metadata snapshot: the Griffin metadata graph's nodes, harvested from the
// live catalog instead of information_schema queries.
// ---------------------------------------------------------------------------

struct ColumnMeta {
  std::string table;
  std::string name;
  ValueType type;
};

struct MetadataSnapshot {
  std::vector<std::string> tables;
  std::vector<ColumnMeta> columns;

  [[nodiscard]] std::vector<const ColumnMeta*> ColumnsOfType(
      ValueType type, std::mt19937& rng, bool same_table,
      const std::string& table) const {
    std::vector<const ColumnMeta*> matches;
    for (const ColumnMeta& col : columns) {
      if (col.type != type) {
        continue;
      }
      if (same_table && col.table != table) {
        continue;
      }
      matches.push_back(&col);
    }
    if (matches.empty() && same_table) {
      return ColumnsOfType(type, rng, false, table);
    }
    return matches;
  }
};

MetadataSnapshot SnapshotMetadata(Database& db, TransactionContext& ctx) {
  MetadataSnapshot snapshot;
  for (const std::string& table : db.ListTables(ctx)) {
    snapshot.tables.push_back(table);
    auto maybe_table = ctx.GetTable(table);
    if (!maybe_table.HasValue()) {
      continue;
    }
    const Schema& schema = maybe_table.Value()->GetSchema();
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const Column& col = schema.GetColumn(i);
      snapshot.columns.push_back(
          ColumnMeta{.table = table,
                     .name = std::string(col.Name().name),
                     .type = col.Type()});
    }
  }
  return snapshot;
}

// ---------------------------------------------------------------------------
// Metadata-guided substitution (Griffin's Algorithm 2, simplified). Tokenizes
// the statement skipping string literals, and swaps known identifiers for
// catalog entries of the same kind: table -> table, column -> same-typed
// column. Type and containment are the predicates Griffin uses to keep
// mutations semantically plausible.
// ---------------------------------------------------------------------------

bool IsIdentStart(char c) {
  return (std::isalpha(static_cast<unsigned char>(c)) != 0) || c == '_';
}

bool IsIdentChar(char c) {
  return (std::isalnum(static_cast<unsigned char>(c)) != 0) || c == '_';
}

std::string SubstituteIdentifiers(const std::string& sql,
                                  const MetadataSnapshot& meta,
                                  std::mt19937& rng) {
  if (meta.tables.empty()) {
    return sql;
  }
  std::string out;
  out.reserve(sql.size() + 16);
  // Decide once per distinct identifier. Flipping an independent coin on each
  // occurrence can keep the FROM alias while rewriting only the ON-clause
  // reference, producing invalid SQL and false oracle MISMATCHes.
  std::unordered_map<std::string, std::string> substitution_cache;
  size_t i = 0;
  while (i < sql.size()) {
    const char c = sql[i];
    if (c == '\'') {  // string literal: copy verbatim
      out.push_back(c);
      ++i;
      while (i < sql.size()) {
        const char literal_char = sql[i];
        out.push_back(literal_char);
        ++i;
        if (literal_char == '\\' && i < sql.size()) {
          out.push_back(sql[i++]);
          continue;
        }
        if (literal_char == '\'') {
          if (i < sql.size() && sql[i] == '\'') {
            out.push_back(sql[i++]);
            continue;
          }
          break;
        }
      }
      continue;
    }
    if (IsIdentStart(c)) {
      size_t end = i + 1;
      while (end < sql.size() && IsIdentChar(sql[end])) {
        ++end;
      }
      const std::string token = sql.substr(i, end - i);
      if (auto cached = substitution_cache.find(token);
          cached != substitution_cache.end()) {
        out += cached->second;
        i = end;
        continue;
      }
      const size_t out_before = out.size();
      bool substituted = false;
      for (const std::string& table : meta.tables) {
        if (token == table && !meta.tables.empty()) {
          if (platform::UniformInt<size_t>(rng, 0, 2) == 0) {
            out += meta.tables[platform::UniformInt<size_t>(
                rng, 0, meta.tables.size() - 1)];
            substituted = true;
          }
          break;
        }
      }
      if (!substituted) {
        for (const ColumnMeta& col : meta.columns) {
          if (token != col.name) {
            continue;
          }
          if (platform::UniformInt<size_t>(rng, 0, 2) != 0) {
            break;
          }
          const bool same_table = platform::UniformInt<int>(rng, 0, 1) == 0;
          const std::vector<const ColumnMeta*> candidates =
              meta.ColumnsOfType(col.type, rng, same_table, col.table);
          if (!candidates.empty()) {
            out += candidates[platform::UniformInt<size_t>(
                                  rng, 0, candidates.size() - 1)]
                       ->name;
            substituted = true;
          }
          break;
        }
      }
      if (!substituted) {
        out += token;
      }
      substitution_cache.emplace(token, out.substr(out_before));
      i = end;
      continue;
    }
    out.push_back(c);
    ++i;
  }
  return out;
}

// ---------------------------------------------------------------------------
// Engine helpers (same conventions as sql_oracle_fuzzer.cpp).
// ---------------------------------------------------------------------------

struct RunOutcome {
  bool ran = false;    // the engine executed the statement at all
  bool threw = false;  // an exception escaped during execution/drain
  std::string error;
  std::vector<std::string> rows;  // sorted serialization of the result
};

RunOutcome RunStatement(Database& db, TransactionContext& ctx,
                        const std::string& sql, bool force_relational = false,
                        bool force_cascades_grouped = false) {
  RunOutcome outcome;
  SqlEngine engine(db);
  engine.SetForceRelationalFallback(force_relational);
  engine.SetForceCascadesGroupedRoute(force_cascades_grouped);
  StatusOr<QueryResult> result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    return outcome;  // rejected: skip, not a finding
  }
  try {
    // Serialize each row as it is drained instead of first materializing a
    // second std::vector<Row> and copying it into strings afterwards.
    std::vector<std::string> rows;
    Row row;
    while (result.Value().Next(&row)) {
      rows.push_back(row.ToString());
    }
    if (result.Value().GetStatus() != Status::kSuccess) {
      return outcome;  // rejected during execution
    }
    outcome.rows = std::move(rows);
    std::sort(outcome.rows.begin(), outcome.rows.end());
    outcome.ran = true;
  } catch (const std::exception& error) {
    // "column/table X not found"-class messages are the engine's ordinary
    // rejection mechanism on some paths (cf. executor_test expectations), so
    // they count as rejections, not findings.  The transitional EXC-SHIM
    // boundary still re-raises data-
    // dependent runtime errors (SUM/+ overflow, struct-field access on a
    // non-struct) as C++ exceptions; those carry the same messages the
    // StatusOr channel would report, so they too are rejections.  Anything
    // else escaping is oracle (1) material.
    const std::string what = error.what();
    for (const std::string_view known :
         {"not found", "no such", "ambiguous column", "numeric value",
          "overflow", "cannot access field", "cannot be compared",
          "Different type", "type mismatch", "Unknown type",
          "requires an integer", "requires a number"}) {
      if (what.find(known) != std::string::npos) {
        return outcome;  // rejected
      }
    }
    outcome.ran = true;
    outcome.threw = true;
    outcome.error = what;
  } catch (...) {
    outcome.ran = true;
    outcome.threw = true;
    outcome.error = "unknown exception";
  }
  return outcome;
}

// Switch for oracle (2). Returns the previous state so nested callers
// (replay inside fuzz try) restore correctly. Uses the thread-safe in-process
// override instead of setenv/unsetenv: the latter races the getenv in morsel
// workers that call BytecodeEnabled() while a parallel SELECT is running.
bool SetBytecodeDisabled(bool disabled) {
  const bool was = !BytecodeEnabled();
  SetBytecodeDisabledForProcess(disabled);
  return was;
}

struct ScopedBytecodeDisabled {
  explicit ScopedBytecodeDisabled(bool disabled) {
    previous_ = SetBytecodeDisabled(disabled);
  }
  ~ScopedBytecodeDisabled() { SetBytecodeDisabled(previous_); }
  ScopedBytecodeDisabled(const ScopedBytecodeDisabled&) = delete;
  ScopedBytecodeDisabled& operator=(const ScopedBytecodeDisabled&) = delete;
  ScopedBytecodeDisabled(ScopedBytecodeDisabled&&) = delete;
  ScopedBytecodeDisabled& operator=(ScopedBytecodeDisabled&&) = delete;

 private:
  bool previous_;
};

struct ScopedQueryMemory {
  explicit ScopedQueryMemory(uint64_t budget_bytes)
      : previous_limit_(QueryMemoryBudget::Global().Limit()) {
    QueryMemoryBudget::Global().ResetForTest(budget_bytes);
  }
  ~ScopedQueryMemory() {
    QueryMemoryBudget::Global().ResetForTest(previous_limit_);
  }
  ScopedQueryMemory(const ScopedQueryMemory&) = delete;
  ScopedQueryMemory& operator=(const ScopedQueryMemory&) = delete;
  ScopedQueryMemory(ScopedQueryMemory&&) = delete;
  ScopedQueryMemory& operator=(ScopedQueryMemory&&) = delete;
  size_t previous_limit_{0};
};

bool IsPlanOrderIndependentSelect(std::string_view sql) {
  std::string upper;
  upper.reserve(sql.size());
  for (const unsigned char ch : sql) {
    upper.push_back(static_cast<char>(std::toupper(ch)));
  }
  constexpr std::array<std::string_view, 9> tokens = {
      "LIMIT",     "OFFSET",    "FETCH",       "OVER", "STRING_AGG",
      "ARRAY_AGG", "ANY_VALUE", "TABLESAMPLE", "RAND"};
  return std::ranges::all_of(tokens, [&upper](std::string_view token) {
    return upper.find(token) == std::string::npos;
  });
}

// Oracle (2): re-runs `sql` with bytecode disabled and compares the AST-path
// result against `first`, produced on the bytecode/JIT fast path. Also checks
// relational fallback, Cascades grouped route, and 512B disk-spill budget.
// Returns "" on agreement, otherwise a diagnostic naming the diverging path.
std::string CheckEvaluationPaths(Database& db, TransactionContext& ctx,
                                 const std::string& sql,
                                 const RunOutcome& first) {
  const bool order_indep = IsPlanOrderIndependentSelect(sql);
  {
    ScopedBytecodeDisabled guard(true);
    // Make the AST differential self-checking: if the disable hook ever
    // becomes inert, the second arm would just re-run the bytecode path and
    // every "clean" comparison would be vacuous. Fail loudly instead.
    if (BytecodeEnabled()) {
      return "[GRIFFIN-BYTECODE-DISABLE-NOOP] " + sql +
             "\n  TINYLAMB_DISABLE_BYTECODE did not reach the engine; the AST "
             "differential is vacuous\n";
    }
    const RunOutcome again = RunStatement(db, ctx, sql);
    if (again.threw) {
      return "[GRIFFIN-THROW-AST] " + sql + "\n  what: " + again.error + "\n" +
             "  bytecode path: " + std::to_string(first.rows.size()) +
             " rows\n";
    }
    if (again.ran != first.ran) {
      return "[GRIFFIN-PATH MISMATCH] " + sql +
             "\n  bytecode ran=" + (first.ran ? "true" : "false") +
             " ast ran=" + (again.ran ? "true" : "false") + "\n";
    }
    if (order_indep && again.ran && again.rows != first.rows) {
      std::string report = "[GRIFFIN-RESULT MISMATCH] " + sql + "\n";
      for (const std::string& row : first.rows) {
        report += "  bytecode| " + row + "\n";
      }
      for (const std::string& row : again.rows) {
        report += "  ast     | " + row + "\n";
      }
      return report;
    }
  }

  // Check external disk spill (512B budget) on all SELECTs for crash/throw
  // safety, and for exact multiset agreement when order-independent.
  {
    ScopedQueryMemory low_mem(512);
    const RunOutcome spill = RunStatement(db, ctx, sql);
    if (spill.threw) {
      return "[GRIFFIN-THROW-SPILL] " + sql + "\n  what: " + spill.error + "\n";
    }
    // A variant that silently refuses to run (prepare/stream rejected, no
    // throw) is just as much a divergence as wrong rows — the AST arm above
    // already proves ran-equality is part of the contract.
    if (order_indep && spill.ran != first.ran) {
      return "[GRIFFIN-SPILL-PATH MISMATCH] " + sql +
             "\n  default ran=" + (first.ran ? "true" : "false") +
             " spill ran=" + (spill.ran ? "true" : "false") + "\n";
    }
    if (order_indep && spill.ran && spill.rows != first.rows) {
      std::string report = "[GRIFFIN-SPILL MISMATCH] " + sql + "\n";
      for (const std::string& row : first.rows) {
        report += "  default| " + row + "\n";
      }
      for (const std::string& row : spill.rows) {
        report += "  spill  | " + row + "\n";
      }
      return report;
    }
  }

  if (order_indep) {
    const RunOutcome rel =
        RunStatement(db, ctx, sql, /*force_relational=*/true);
    if (rel.threw) {
      return "[GRIFFIN-THROW-RELATIONAL] " + sql + "\n  what: " + rel.error +
             "\n";
    }
    if (rel.ran != first.ran) {
      return "[GRIFFIN-RELATIONAL-PATH MISMATCH] " + sql +
             "\n  default ran=" + (first.ran ? "true" : "false") +
             " relational ran=" + (rel.ran ? "true" : "false") + "\n";
    }
    if (rel.ran && rel.rows != first.rows) {
      std::string report = "[GRIFFIN-RELATIONAL MISMATCH] " + sql + "\n";
      for (const std::string& row : first.rows) {
        report += "  default   | " + row + "\n";
      }
      for (const std::string& row : rel.rows) {
        report += "  relational| " + row + "\n";
      }
      return report;
    }

    const RunOutcome cas =
        RunStatement(db, ctx, sql, /*force_relational=*/false,
                     /*force_cascades_grouped=*/true);
    if (cas.threw) {
      return "[GRIFFIN-THROW-CASCADES] " + sql + "\n  what: " + cas.error +
             "\n";
    }
    if (cas.ran != first.ran) {
      return "[GRIFFIN-CASCADES-PATH MISMATCH] " + sql +
             "\n  default ran=" + (first.ran ? "true" : "false") +
             " cascades ran=" + (cas.ran ? "true" : "false") + "\n";
    }
    if (cas.ran && cas.rows != first.rows) {
      std::string report = "[GRIFFIN-CASCADES MISMATCH] " + sql + "\n";
      for (const std::string& row : first.rows) {
        report += "  default | " + row + "\n";
      }
      for (const std::string& row : cas.rows) {
        report += "  cascades| " + row + "\n";
      }
      return report;
    }
  }
  return "";
}

// Session driver shared by iteration and replay: executes the statements in
// order under oracle (1), and every accepted SELECT immediately under
// oracle (2), so both evaluations observe identical database state. When
// `mutate` is set it rewrites each non-DDL statement before execution
// (metadata-guided substitution during iteration; identity for replay).
std::string RunSession(
    Database& db, TransactionContext& ctx,
    const std::vector<std::string>& statements, GriffinTrace* t,
    const std::function<std::string(const std::string&)>& mutate) {
  for (const std::string& original : statements) {
    const std::string sql =
        (mutate != nullptr && !IsDdl(original)) ? mutate(original) : original;
    t->statements.push_back(sql);
    // Record the cut position at every step. The final value is the session
    // length at failure (or the full shuffled session on a clean run) and is
    // serialized so replay can detect a trimmed trace.
    t->executed_count = t->statements.size();
    // Use the SQL frontend for index DDL. Shuffled sessions can legitimately
    // reference a table before creating it or issue the same DDL twice.
    const RunOutcome first = RunStatement(db, ctx, sql);
    if (first.threw) {
      // Oracle (1): an escaped exception is a crash-adjacent finding; under
      // ASAN/-UNDEBUG builds genuine memory/assert bugs abort before this.
      t->failure = "exception escaped execution";
      return "[GRIFFIN-THROW] " + sql + "\n  what: " + first.error + "\n";
    }
    if (IsSelect(sql) && first.ran) {
      t->ran_select = true;
      const std::string mismatch = CheckEvaluationPaths(db, ctx, sql, first);
      if (!mismatch.empty()) {
        t->failure = "evaluation-path mismatch";
        return mismatch;
      }
    }
  }
  return "";
}

const std::vector<std::vector<std::string>>& ExtendedSeedPool() {
  static const auto* pool = new std::vector<std::vector<std::string>>{
      // ARRAY<INT64> table + GROUP BY + UNNEST
      {
          "CREATE TABLE gf_arr (id INT64, grp INT64, tags ARRAY<INT64>, label "
          "STRING);",
          "INSERT INTO gf_arr VALUES (1, 10, [1, 2, 3], 'a'), (2, 10, [], "
          "'b'), (3, 20, NULL, 'a'), (4, 20, [4, 5], NULL);",
          "SELECT grp, COUNT(*), MIN(id), MAX(id), SUM(id) FROM gf_arr GROUP "
          "BY grp;",
          "SELECT label, COUNT(*), SUM(id) FROM gf_arr GROUP BY label;",
          "SELECT a.id, u FROM gf_arr a, UNNEST(a.tags) AS u WHERE a.grp >= "
          "10;",
      },
      // USING lstable PAX columnar store + ANALYZE + CUBE + filtered agg
      {
          "CREATE TABLE gf_lst (u INT64, a INT64, b FLOAT64, s STRING) USING "
          "lstable;",
          "INSERT INTO gf_lst VALUES (1, 10, 1.5, 'x'), (2, 10, -0.5, 'yy'), "
          "(3, 20, NULL, 'x'), (4, NULL, 3.25, NULL), (5, 20, 2.0, 'yy');",
          "ANALYZE gf_lst;",
          "SELECT a, s, COUNT(*), COUNT(s), SUM(a), SUM(b), MIN(s), MAX(s) "
          "FROM gf_lst GROUP BY CUBE(a, s);",
          "SELECT a, COUNT(*) FILTER (WHERE s = 'x') AS cx, SUM(a) FILTER "
          "(WHERE b > 0) AS sb FROM gf_lst GROUP BY a HAVING COUNT(*) FILTER "
          "(WHERE s = 'x') >= 0;",
      },
      // DATE + STRUCT + TO_JSON_STRING + STRPOS + SELECT AS STRUCT s.*
      {
          "CREATE TABLE gf_json (id INT64, dt DATE, name STRING, v INT64);",
          "INSERT INTO gf_json VALUES (1, DATE '2024-01-15', 'alpha-1', 10), "
          "(2, DATE '2024-06-30', 'beta-2-x', -5), (3, NULL, NULL, 0);",
          "SELECT id, TO_JSON_STRING(STRUCT(id AS k, dt AS d, name AS n, v AS "
          "val)) AS j FROM gf_json;",
          "SELECT id, DATE_DIFF(DATE_ADD(dt, INTERVAL v DAY), dt, DAY) AS dd, "
          "STRPOS(COALESCE(name, ''), '-') AS sp, "
          "EXTRACT(MONTH FROM DATE '10000-03-15') AS m5, "
          "JSON_EXTRACT('[10,20,30]', '$[4294967297]') AS j_oob FROM gf_json;",
          "SELECT AS STRUCT s.* FROM gf_json s;",
      },
      // Nested WITH CTEs + LATERAL + IS NOT DISTINCT FROM outer join
      {
          "CREATE TABLE gf_p (pk INT64, pv INT64, ps STRING);",
          "INSERT INTO gf_p VALUES (1, 100, 'x'), (2, NULL, 'y'), (NULL, 50, "
          "'x'), (3, 200, NULL);",
          "WITH c1 AS (SELECT pk, pv, ps FROM gf_p WHERE pv IS NOT NULL OR pk "
          "IS NULL), c2 AS (SELECT pk, pv FROM c1 WHERE pk IS NOT NULL) SELECT "
          "c1.pk, c2.pv, c1.ps FROM c1 LEFT JOIN c2 ON c1.pk IS NOT DISTINCT "
          "FROM c2.pk;",
          "SELECT p.pk, lat.cnt, lat.sm FROM gf_p p, LATERAL (SELECT COUNT(*) "
          "AS cnt, SUM(q.pv) AS sm FROM gf_p q WHERE q.ps IS NOT DISTINCT FROM "
          "p.ps) lat;",
      },
      // Fused grouped-join + HAVING over MIN/MAX/SUM/COUNT + MERGE INTO
      {
          "CREATE TABLE gf_fact (u INT64, k INT64, a INT64);",
          "CREATE TABLE gf_dim (k INT64, tag STRING);",
          "INSERT INTO gf_fact VALUES (1, 1, 10), (2, 1, -5), (3, 2, 20), (4, "
          "NULL, 7), (5, 2, -1);",
          "INSERT INTO gf_dim VALUES (1, 'x'), (2, 'yy'), (3, 'z');",
          "SELECT d.tag, COUNT(*), MIN(f.a), MAX(f.u), SUM(f.a) FROM gf_fact f "
          "JOIN gf_dim d ON f.k = d.k GROUP BY d.tag HAVING MIN(f.a) >= -10 OR "
          "MAX(f.u) >= 1;",
          "SELECT f.k, COUNT(*), COUNT(f.u), COUNT(d.tag), SUM(f.a) AS "
          "uint64_val FROM gf_fact f LEFT JOIN gf_dim d ON f.k = d.k GROUP BY "
          "f.k;",
          "MERGE INTO gf_dim t USING gf_fact s ON t.k = s.u WHEN MATCHED AND "
          "s.a > 0 THEN UPDATE SET tag = 'upd' WHEN NOT MATCHED THEN INSERT "
          "(k, tag) VALUES (s.u + 10, 'new');",
          "SELECT k, tag FROM gf_dim;",
      },
      // Multi-window RANGE/GROUPS + EXCLUDE + named WINDOW + QUALIFY + 3-way
      // set ops
      {
          "CREATE TABLE gf_win (u INT64, grp STRING, a INT64, b INT64);",
          "INSERT INTO gf_win VALUES (1, 'x', 1, 10), (2, 'x', 1, 20), (3, "
          "'x', 2, 30), (4, 'y', NULL, 40), (5, NULL, 2, -5);",
          "SELECT u, grp, a, SUM(b) OVER (PARTITION BY grp ORDER BY a RANGE "
          "BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) AS rs, "
          "COUNT(grp) OVER (PARTITION BY grp ORDER BY a GROUPS BETWEEN 1 "
          "PRECEDING AND 1 FOLLOWING EXCLUDE GROUP) AS gc, DENSE_RANK() OVER "
          "(PARTITION BY grp ORDER BY a NULLS FIRST) AS dr FROM gf_win QUALIFY "
          "dr <= 2;",
          "SELECT (SELECT 1) AS c1, u, grp, a, SUM(b) OVER (w ORDER BY u ROWS "
          "BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_b, COUNT(*) "
          "OVER w AS p_cnt FROM gf_win WINDOW w AS (PARTITION BY grp);",
          "(SELECT a, b FROM gf_win WHERE b > 0 EXCEPT ALL SELECT a, b FROM "
          "gf_win WHERE grp = 'y') UNION ALL (SELECT a, b FROM gf_win "
          "INTERSECT ALL SELECT a, b FROM gf_win WHERE a IS NOT NULL);",
      },
  };
  return *pool;
}

}  // namespace

std::string RunGriffinIteration(std::mt19937& rng, bool verbose,
                                GriffinTrace* trace, bool* skipped_out) {
  if (skipped_out != nullptr) {
    *skipped_out = false;
  }
  GriffinTrace local;
  GriffinTrace& t = (trace != nullptr) ? *trace : local;

  // 1. Reshuffle: merge two random seed cases and shuffle their statements.
  const auto& pool = SeedPool();
  std::vector<std::string> statements;
  for (size_t side = 0; side < 2; ++side) {
    const std::vector<std::string>& src =
        pool[platform::UniformInt<size_t>(rng, 0, pool.size() - 1)];
    statements.insert(statements.end(), src.begin(), src.end());
  }
  platform::Shuffle(statements.begin(), statements.end(), rng);

  ScopedDb db_holder("griffin_fuzz");
  if (db_holder.get() == nullptr) {
    if (skipped_out != nullptr) {
      *skipped_out = true;
    }
    return "";  // resource pressure: iteration skipped
  }
  Database& db = *db_holder;
  TransactionContext ctx = db.BeginContext();

  // 2. Metadata-guided substitution: the snapshot refreshes per statement, so
  // substitutions target the tables that exist at that point in the session.
  const auto substitute = [&db, &ctx,
                           &rng](const std::string& sql) -> std::string {
    const MetadataSnapshot meta = SnapshotMetadata(db, ctx);
    return SubstituteIdentifiers(sql, meta, rng);
  };
  std::string report = RunSession(db, ctx, statements, &t, substitute);
  if (report.empty()) {
    const auto& ext_pool = ExtendedSeedPool();
    const std::vector<std::string>& ext_case =
        ext_pool[platform::UniformInt<size_t>(rng, 0, ext_pool.size() - 1)];
    report = RunSession(db, ctx, ext_case, &t, nullptr);
  }
  db.DeleteAll();

  if (verbose && report.empty()) {
    std::cerr << "[griffin_fuzz][ok] " << t.statements.size()
              << " statements checked\n";
  }
  return report;
}

std::string ReplayGriffinTrace(const GriffinTrace& trace, bool verbose,
                               bool* skipped_out) {
  if (skipped_out != nullptr) {
    *skipped_out = false;
  }
  // Generated seeds duplicate the 32-bit RNG seed in both halves; a trace
  // whose upper half was edited must not pass the tamper check by replaying
  // only the lower half.
  if ((trace.seed >> 32) != (trace.seed & 0xffffffffULL)) {
    if (skipped_out != nullptr) {
      *skipped_out = true;
    }
    return "tampered trace: seed halves disagree";
  }
  // Regenerate from the seed: the built-in pool makes the iteration fully
  // deterministic, so a tampered statement list must not match the seed.
  const auto seed32 = static_cast<uint32_t>(trace.seed);
  GriffinTrace regenerated;
  std::mt19937 rng(seed32);
  bool regen_skipped = false;
  RunGriffinIteration(rng, false, &regenerated, &regen_skipped);
  if (regen_skipped) {
    if (skipped_out != nullptr) {
      *skipped_out = true;
      return "";
    }
    return "griffin replay skipped: failed to open database during "
           "regeneration";
  }
  // A live failure truncates the recorded session at the diverging
  // statement; once the bug is fixed regeneration runs the full shuffled
  // session, so the recorded statements only need to match the regenerated
  // prefix.  A mismatch still means the file does not belong to the seed.
  if (regenerated.statements.size() < trace.statements.size() ||
      !std::equal(trace.statements.begin(), trace.statements.end(),
                  regenerated.statements.begin())) {
    return "tampered trace: statements do not match seed " +
           std::to_string(trace.seed);
  }
  // The prefix check above alone accepts a file whose trailing statements
  // were trimmed: a shorter prefix still matches the seed, yet the recorded
  // failure may no longer be reached. The cut position recorded at capture
  // time pins the exact length, so reject any mismatch here. At capture time
  // RunSession records executed_count at the failing (last) statement, so a
  // clean file has both counts equal; trimming trailing `-- stmt:` lines while
  // leaving this field untouched is exactly what this gate detects.
  if (trace.executed_count != 0 &&
      trace.executed_count != trace.statements.size()) {
    return "tampered trace: statement count does not match recorded cut";
  }

  // Re-run the recorded session verbatim (identity mutation) and report
  // whether the failure still reproduces. "" means fixed or flaky-clean.
  ScopedDb db_holder("griffin_replay");
  if (db_holder.get() == nullptr) {
    if (skipped_out != nullptr) {
      *skipped_out = true;
      return "";  // resource pressure: replay skipped, not a mismatch
    }
    return "griffin replay skipped: failed to open database";
  }
  Database& db = *db_holder;
  TransactionContext ctx = db.BeginContext();
  GriffinTrace fresh;
  fresh.seed = trace.seed;
  std::string report = RunSession(db, ctx, trace.statements, &fresh, nullptr);
  db.DeleteAll();
  if (trace.ran_select && !fresh.ran_select) {
    // The recorded regression ran a SELECT; this replay did not (missing
    // parser binary, resource pressure, unexpected statement shape). An
    // empty report here would mistake "SELECT stopped running" for a fixed
    // bug, so fail the replay instead (mirrors expr_oracle's engine_ran).
    return "SELECT did not run on replay (recorded ran_select=true)" +
           (report.empty() ? "" : "\n" + report);
  }
  if (verbose && report.empty()) {
    std::cerr << "[griffin_fuzz][replay-clean] seed=" << trace.seed << "\n";
  }
  return report;
}

std::string SerializeGriffinTest(const GriffinTrace& trace) {
  std::string out = std::string(kTestHeader) + "\n";
  out += "-- seed: " + std::to_string(trace.seed) + "\n";
  for (const std::string& sql : trace.statements) {
    out += "-- stmt: " + sql + "\n";
  }
  out += std::string("-- ran_select: ") +
         (trace.ran_select ? "true" : "false") + "\n";
  if (trace.executed_count != 0) {
    out += "-- executed_count: " + std::to_string(trace.executed_count) + "\n";
  }
  if (!trace.failure.empty()) {
    out += "-- failure: " + trace.failure + "\n";
  }
  return out;
}

bool ParseGriffinTest(std::string_view text, GriffinTrace* trace) {
  *trace = GriffinTrace{};
  bool saw_header = false;
  size_t pos = 0;
  while (pos <= text.size()) {
    const size_t eol = text.find('\n', pos);
    std::string line(text.substr(pos, eol == std::string_view::npos
                                          ? std::string_view::npos
                                          : eol - pos));
    pos = (eol == std::string_view::npos) ? text.size() + 1 : eol + 1;
    if (!line.empty() && line.back() == '\r') {
      line.pop_back();
    }
    if (line.empty()) {
      continue;
    }
    if (line.starts_with("-- tinylamb-griffin-test")) {
      saw_header = true;
      continue;
    }
    auto consume = [&](const std::string& tag, std::string* value) {
      if (!line.starts_with(tag)) {
        return false;
      }
      *value = line.substr(tag.size());
      return true;
    };
    std::string value;
    if (consume("-- seed: ", &value)) {
      try {
        size_t used = 0;
        trace->seed = std::stoull(value, &used);
        if (used != value.size()) {
          return false;
        }
      } catch (const std::exception&) {
        return false;
      }
    } else if (consume("-- stmt: ", &value)) {
      trace->statements.push_back(value);
    } else if (consume("-- ran_select: ", &value)) {
      if (value != "true" && value != "false") {
        return false;
      }
      trace->ran_select = (value == "true");
    } else if (consume("-- executed_count: ", &value)) {
      try {
        size_t used = 0;
        const auto n = std::stoull(value, &used);
        if (used != value.size() || !std::in_range<size_t>(n)) {
          return false;
        }
        trace->executed_count = static_cast<size_t>(n);
      } catch (const std::exception&) {
        return false;
      }
    } else if (consume("-- failure: ", &value)) {
      trace->failure = value;
    } else {
      return false;  // unknown line: refuse a half-understood file
    }
  }
  return saw_header && !trace->statements.empty();
}

void GriffinFuzzTry(const uint8_t* data, size_t size, bool verbose) {
  uint64_t seed = 0x9e3779b97f4a7c15ULL;
  for (size_t i = 0; i < size; ++i) {
    seed = (seed * 257) + data[i] + 1;
  }
  const auto seed32 = static_cast<uint32_t>(seed ^ (seed >> 32));
  GriffinTrace trace;
  trace.seed = (static_cast<uint64_t>(seed32) << 32) | seed32;
  std::mt19937 run_rng(seed32);
  std::string report = RunGriffinIteration(run_rng, verbose, &trace);
  if (report.empty()) {
    return;
  }

  // Prove the emitted file reproduces before saving it.
  const std::string text = SerializeGriffinTest(trace);
  GriffinTrace parsed;
  std::string verify;
  if (!ParseGriffinTest(text, &parsed)) {
    verify = "internal error: serialized test does not parse";
  } else if (!(parsed == trace)) {
    verify = "internal error: serialized test does not round-trip";
  } else {
    bool replay_skipped = false;
    const std::string replay_report =
        ReplayGriffinTrace(parsed, false, &replay_skipped);
    if (!replay_skipped && replay_report.empty()) {
      verify = MakeFlakyVerify(
          "internal error: serialized test replay holds (flaky mismatch)");
    }
  }

  const std::string path =
      "griffin_fuzz-repro-" + std::to_string(trace.seed) + ".test";
  EmitFuzzFinding("griffin_fuzz", trace.seed, path, text, report, verify);
}

}  // namespace tinylamb
