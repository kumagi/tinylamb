/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "benchmark/tpch_queries.hpp"
#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/executor_base.hpp"
#include "query/sql_engine.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

// Drains a prepared executor so a subsequent Dump() reports runtime stats
// (Dump itself never executes; see RelationalExecutor::Dump).
std::vector<Row> DrainForStats(const Executor& executor) {
  std::vector<Row> drained;
  Row row;
  while (executor->Next(&row, nullptr)) {
    drained.push_back(std::move(row));
    row = Row();
  }
  return drained;
}

constexpr std::array<std::string_view, 22> kTpchQueries = {
    R"sql(SELECT l_returnflag, l_linestatus, sum(l_quantity) AS sum_qty,
      sum(l_extendedprice) AS sum_base_price,
      sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
      sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
      avg(l_quantity) AS avg_qty, avg(l_extendedprice) AS avg_price,
      avg(l_discount) AS avg_disc, COUNT(*) AS count_order
      FROM lineitem
      WHERE l_shipdate <= date_sub(date '1998-12-01', INTERVAL 90 day)
      GROUP BY l_returnflag, l_linestatus
      ORDER BY l_returnflag, l_linestatus;)sql",
    R"sql(SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address,
      s_phone, s_comment
      FROM part, supplier, partsupp, nation, region
      WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey
      AND p_size = 19 AND p_type LIKE '%COPPER'
      AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
      AND r_name = 'MIDDLE EAST' AND ps_supplycost =
        (SELECT min(ps_supplycost) FROM partsupp, supplier, nation, region
         WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey
         AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
         AND r_name = 'MIDDLE EAST')
      ORDER BY s_acctbal DESC, n_name, s_name, p_partkey LIMIT 100;)sql",
    R"sql(SELECT l_orderkey,
      sum(l_extendedprice * (1 - l_discount)) AS revenue,
      o_orderdate, o_shippriority FROM customer, orders, lineitem
      WHERE c_mktsegment = 'FURNITURE' AND c_custkey = o_custkey
      AND l_orderkey = o_orderkey AND o_orderdate < date '1995-03-29'
      AND l_shipdate > date '1995-03-29'
      GROUP BY l_orderkey, o_orderdate, o_shippriority
      ORDER BY revenue DESC, o_orderdate LIMIT 10;)sql",
    R"sql(SELECT o_orderpriority, COUNT(*) AS order_count FROM orders
      WHERE o_orderdate >= date '1997-06-01'
      AND o_orderdate < date_add(date '1997-06-01', INTERVAL 3 month)
      AND EXISTS(SELECT * FROM lineitem WHERE l_orderkey = o_orderkey
                 AND l_commitdate < l_receiptdate)
      GROUP BY o_orderpriority ORDER BY o_orderpriority;)sql",
    R"sql(SELECT n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue
      FROM customer, orders, lineitem, supplier, nation, region
      WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
      AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey
      AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
      AND r_name = 'AFRICA' AND o_orderdate >= date '1994-01-01'
      AND o_orderdate < date_add(date '1994-01-01', INTERVAL 1 year)
      GROUP BY n_name ORDER BY revenue DESC;)sql",
    R"sql(SELECT sum(l_extendedprice * l_discount) AS revenue FROM lineitem
      WHERE l_shipdate >= date '1994-01-01'
      AND l_shipdate < date_add(date '1994-01-01', INTERVAL 1 year)
      AND l_discount BETWEEN 0.08 - 0.01 AND 0.08 + 0.01
      AND l_quantity < 25;)sql",
    R"sql(SELECT supp_nation, cust_nation, l_year, sum(volume) AS revenue
      FROM (SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation,
                   EXTRACT(year FROM l_shipdate) AS l_year,
                   l_extendedprice * (1 - l_discount) AS volume
            FROM supplier, lineitem, orders, customer, nation n1, nation n2
            WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey
            AND c_custkey = o_custkey AND s_nationkey = n1.n_nationkey
            AND c_nationkey = n2.n_nationkey
            AND ((n1.n_name = 'SAUDI ARABIA' AND n2.n_name = 'UNITED KINGDOM')
              OR (n1.n_name = 'UNITED KINGDOM' AND n2.n_name = 'SAUDI ARABIA'))
            AND l_shipdate BETWEEN date '1995-01-01' AND date '1996-12-31') shipping
      GROUP BY supp_nation, cust_nation, l_year
      ORDER BY supp_nation, cust_nation, l_year;)sql",
    R"sql(SELECT o_year,
      sum(CASE WHEN nation = 'PERU' THEN volume ELSE 0 END) / sum(volume)
        AS mkt_share
      FROM (SELECT EXTRACT(year FROM o_orderdate) AS o_year,
                   l_extendedprice * (1 - l_discount) AS volume,
                   n2.n_name AS nation
            FROM part, supplier, lineitem, orders, customer, nation n1,
                 nation n2, region
            WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey
            AND l_orderkey = o_orderkey AND o_custkey = c_custkey
            AND c_nationkey = n1.n_nationkey
            AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA'
            AND s_nationkey = n2.n_nationkey
            AND o_orderdate BETWEEN date '1993-01-01' AND date '1997-12-31'
            AND p_type = 'STANDARD POLISHED TIN') all_nations
      GROUP BY o_year ORDER BY o_year;)sql",
    R"sql(SELECT nation, o_year, sum(amount) AS sum_profit
      FROM (SELECT n_name AS nation, EXTRACT(year FROM o_orderdate) AS o_year,
                   l_extendedprice * (1 - l_discount)
                     - ps_supplycost * l_quantity AS amount
            FROM part, supplier, lineitem, partsupp, orders, nation
            WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey
            AND ps_partkey = l_partkey AND p_partkey = l_partkey
            AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey
            AND p_name LIKE '%tomato%') profit
      GROUP BY nation, o_year ORDER BY nation, o_year DESC;)sql",
    R"sql(SELECT c_custkey, c_name,
      sum(l_extendedprice * (1 - l_discount)) AS revenue,
      c_acctbal, n_name, c_address, c_phone, c_comment
      FROM customer, orders, lineitem, nation
      WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
      AND o_orderdate >= date '1994-02-01'
      AND o_orderdate < date_add(date '1994-02-01', INTERVAL 3 month)
      AND l_returnflag = 'R' AND c_nationkey = n_nationkey
      GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address,
               c_comment ORDER BY revenue DESC LIMIT 20;)sql",
    R"sql(SELECT ps_partkey, sum(ps_supplycost * ps_availqty) AS value
      FROM partsupp, supplier, nation
      WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey
      AND n_name = 'PERU' GROUP BY ps_partkey
      HAVING sum(ps_supplycost * ps_availqty) >
        (SELECT sum(ps_supplycost * ps_availqty) * 0.0001000000
         FROM partsupp, supplier, nation
         WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey
         AND n_name = 'PERU') ORDER BY value DESC;)sql",
    R"sql(SELECT l_shipmode,
      sum(CASE WHEN o_orderpriority = '1-URGENT'
                OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END)
        AS high_line_count,
      sum(CASE WHEN o_orderpriority <> '1-URGENT'
                AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END)
        AS low_line_count
      FROM orders, lineitem WHERE o_orderkey = l_orderkey
      AND l_shipmode IN ('MAIL', 'AIR') AND l_commitdate < l_receiptdate
      AND l_shipdate < l_commitdate AND l_receiptdate >= date '1997-01-01'
      AND l_receiptdate < date_add(date '1997-01-01', INTERVAL 1 year)
      GROUP BY l_shipmode ORDER BY l_shipmode;)sql",
    R"sql(SELECT c_count, COUNT(*) AS custdist
      FROM (SELECT c_custkey, COUNT(o_orderkey) c_count FROM customer
            LEFT OUTER JOIN orders ON c_custkey = o_custkey
              AND o_comment NOT LIKE '%unusual%packages%'
            GROUP BY c_custkey) c_orders
      GROUP BY c_count ORDER BY custdist DESC, c_count DESC;)sql",
    R"sql(SELECT 100.00 *
      sum(CASE WHEN p_type LIKE 'PROMO%'
               THEN l_extendedprice * (1 - l_discount) ELSE 0 END)
      / sum(l_extendedprice * (1 - l_discount)) AS promo_revenue
      FROM lineitem, part WHERE l_partkey = p_partkey
      AND l_shipdate >= date '1994-03-01'
      AND l_shipdate < date_add(date '1994-03-01', INTERVAL 1 month);)sql",
    R"sql(WITH revenue AS
      (SELECT l_suppkey AS supplier_no,
              sum(l_extendedprice * (1 - l_discount)) AS total_revenue
       FROM lineitem WHERE l_shipdate >= date '1997-05-01'
       AND l_shipdate < date_add(date '1997-05-01', INTERVAL 3 month)
       GROUP BY l_suppkey)
      SELECT s_suppkey, s_name, s_address, s_phone, total_revenue
      FROM supplier, revenue WHERE s_suppkey = supplier_no
      AND total_revenue = (SELECT max(total_revenue) FROM revenue)
      ORDER BY s_suppkey;)sql",
    R"sql(SELECT p_brand, p_type, p_size,
      COUNT(DISTINCT ps_suppkey) AS supplier_cnt FROM partsupp, part
      WHERE p_partkey = ps_partkey AND p_brand <> 'Brand#13'
      AND p_type NOT LIKE 'LARGE BURNISHED%'
      AND p_size IN (39, 47, 37, 5, 20, 11, 25, 27)
      AND ps_suppkey NOT IN
        (SELECT s_suppkey FROM supplier
         WHERE s_comment LIKE '%Customer%Complaints%')
      GROUP BY p_brand, p_type, p_size
      ORDER BY supplier_cnt DESC, p_brand, p_type, p_size;)sql",
    R"sql(SELECT sum(l_extendedprice) / 7.0 AS avg_yearly
      FROM lineitem, part WHERE p_partkey = l_partkey
      AND p_brand = 'Brand#33' AND p_container = 'LG DRUM'
      AND l_quantity <
        (SELECT 0.2 * avg(l_quantity) FROM lineitem
         WHERE l_partkey = p_partkey);)sql",
    R"sql(SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice,
      sum(l_quantity) FROM customer, orders, lineitem
      WHERE o_orderkey IN
        (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey
         HAVING sum(l_quantity) > 300)
      AND c_custkey = o_custkey
      AND o_orderkey = l_orderkey
      GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
      ORDER BY o_totalprice DESC, o_orderdate LIMIT 100;)sql",
    R"sql(SELECT sum(l_extendedprice * (1 - l_discount)) AS revenue
      FROM lineitem, part WHERE p_partkey = l_partkey AND
      ((p_partkey = l_partkey AND p_brand = 'Brand#53'
        AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
        AND l_quantity >= 5 AND l_quantity <= 5 + 10
        AND p_size BETWEEN 1 AND 5 AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct = 'DELIVER IN PERSON')
       OR (p_partkey = l_partkey AND p_brand = 'Brand#41'
        AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
        AND l_quantity >= 15 AND l_quantity <= 15 + 10
        AND p_size BETWEEN 1 AND 10 AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct = 'DELIVER IN PERSON')
       OR (p_partkey = l_partkey AND p_brand = 'Brand#21'
        AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
        AND l_quantity >= 29 AND l_quantity <= 29 + 10
        AND p_size BETWEEN 1 AND 15 AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct = 'DELIVER IN PERSON'));)sql",
    R"sql(SELECT s_name, s_address FROM supplier, nation
      WHERE s_suppkey IN
        (SELECT ps_suppkey FROM partsupp,
           (SELECT p_partkey FROM part WHERE p_name LIKE 'tan%') selected_parts
         WHERE ps_partkey = p_partkey AND ps_availqty >
           (SELECT 0.5 * sum(l_quantity) FROM lineitem
            WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey
            AND l_shipdate >= date '1996-01-01'
            AND l_shipdate < date_add(date '1996-01-01', INTERVAL 1 year)))
      AND s_nationkey = n_nationkey AND n_name = 'PERU' ORDER BY s_name;)sql",
    R"sql(SELECT s_name, COUNT(*) AS numwait
      FROM supplier, lineitem l1, orders, nation,
           (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey
            HAVING COUNT(DISTINCT l_suppkey) > 1) multi,
           (SELECT l_orderkey FROM lineitem
            WHERE l_receiptdate > l_commitdate GROUP BY l_orderkey
            HAVING COUNT(DISTINCT l_suppkey) = 1) only_late
      WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey
      AND l1.l_orderkey = multi.l_orderkey
      AND l1.l_orderkey = only_late.l_orderkey
      AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate
      AND s_nationkey = n_nationkey AND n_name = 'PERU'
      GROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 100;)sql",
    R"sql(SELECT cntrycode, COUNT(*) AS numcust, sum(c_acctbal) AS totacctbal
      FROM (SELECT substr(c_phone, 1, 2) AS cntrycode, c_acctbal
            FROM customer WHERE substr(c_phone, 1, 2)
              IN ('13', '31', '23', '29', '30', '18', '17')
            AND c_acctbal >
              (SELECT avg(c_acctbal) FROM customer WHERE c_acctbal > 0.00
               AND substr(c_phone, 1, 2)
                 IN ('13', '31', '23', '29', '30', '18', '17'))
            AND NOT EXISTS (SELECT * FROM orders WHERE o_custkey = c_custkey)) custsale
      GROUP BY cntrycode ORDER BY cntrycode;)sql"};

static_assert(kTpchQueries == kTpchBenchmarkQueries,
              "benchmark and unit-test TPC-H queries must stay identical");

class SqlEngineTpchTest : public ::testing::Test {
 protected:
  void SetUp() override {
    path_ = "sql_engine_tpch_test-" + RandomString();
    database_ = Database::Create(path_).MoveValue();
  }
  void TearDown() override { database_->DeleteAll(); }

  static std::vector<Row> Run(Database& database, TransactionContext& context,
                              std::string_view sql) {
    SqlEngine engine(database);
    StatusOr<Executor> prepared = engine.Prepare(context, sql);
    EXPECT_EQ(prepared.GetStatus(), Status::kSuccess) << sql << "\n"
                                                      << engine.LastError();
    if (!prepared.HasValue()) {
      return {};
    }
    std::vector<Row> rows;
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      rows.push_back(row);
    }
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess) << sql;
    return rows;
  }

  static void CreateSchema(Database& database, TransactionContext& context) {
    Run(database, context,
        "CREATE TABLE region (r_regionkey INT64, r_name STRING, "
        "r_comment STRING);");
    Run(database, context,
        "CREATE TABLE nation (n_nationkey INT64, n_name STRING, "
        "n_regionkey INT64, n_comment STRING);");
    Run(database, context,
        "CREATE TABLE supplier (s_suppkey INT64, s_name STRING, "
        "s_address STRING, s_nationkey INT64, s_phone STRING, "
        "s_acctbal NUMERIC, s_comment STRING);");
    Run(database, context,
        "CREATE TABLE part (p_partkey INT64, p_name STRING, "
        "p_mfgr STRING, p_brand STRING, p_type STRING, p_size INT64, "
        "p_container STRING, p_retailprice NUMERIC, p_comment STRING);");
    Run(database, context,
        "CREATE TABLE partsupp (ps_partkey INT64, ps_suppkey INT64, "
        "ps_availqty INT64, ps_supplycost NUMERIC, ps_comment STRING);");
    Run(database, context,
        "CREATE TABLE customer (c_custkey INT64, c_name STRING, "
        "c_address STRING, c_nationkey INT64, c_phone STRING, "
        "c_acctbal NUMERIC, c_mktsegment STRING, c_comment STRING);");
    Run(database, context,
        "CREATE TABLE orders (o_orderkey INT64, o_custkey INT64, "
        "o_orderstatus STRING, o_totalprice NUMERIC, "
        "o_orderdate DATE, o_orderpriority STRING, o_clerk STRING, "
        "o_shippriority INT64, o_comment STRING);");
    Run(database, context,
        "CREATE TABLE lineitem (l_orderkey INT64, l_partkey INT64, "
        "l_suppkey INT64, l_linenumber INT64, l_quantity NUMERIC, "
        "l_extendedprice NUMERIC, l_discount NUMERIC, l_tax NUMERIC, "
        "l_returnflag STRING, l_linestatus STRING, l_shipdate DATE, "
        "l_commitdate DATE, l_receiptdate DATE, l_shipinstruct STRING, "
        "l_shipmode STRING, l_comment STRING);");
  }

  static void Seed(Database& database, TransactionContext& context) {
    Run(database, context,
        "INSERT INTO region VALUES (1,'AMERICA',''), (2,'AFRICA',''), "
        "(3,'MIDDLE EAST','');");
    Run(database, context,
        "INSERT INTO nation VALUES (1,'PERU',1,''), "
        "(2,'SAUDI ARABIA',3,''), (3,'UNITED KINGDOM',3,'');");
    Run(database, context,
        "INSERT INTO supplier VALUES "
        "(1,'Supplier#1','Address 1',1,'10-111',100.0,'ok'), "
        "(2,'Supplier#2','Address 2',2,'19-222',200.0,'ok');");
    Run(database, context,
        "INSERT INTO part VALUES "
        "(1,'tan tomato part','MFGR','Brand#33',"
        "'STANDARD POLISHED TIN',19,'LG DRUM',10.0,''), "
        "(2,'promo part','MFGR','Brand#53','PROMO COPPER',5,"
        "'SM BOX',20.0,'');");
    Run(database, context,
        "INSERT INTO partsupp VALUES "
        "(1,1,500,2.0,''), (2,2,300,3.0,'');");
    Run(database, context,
        "INSERT INTO customer VALUES "
        "(1,'Customer#1','C Address',1,'10-123456',100.0,"
        "'FURNITURE',''), (2,'Customer#2','C Address',3,"
        "'19-123456',50.0,'BUILDING','');");
    Run(database, context,
        "INSERT INTO orders VALUES "
        "(1,1,'F',1000.0,'1994-02-15','1-URGENT','Clerk',0,'normal'), "
        "(2,2,'F',500.0,'1997-06-15','2-HIGH','Clerk',0,'normal');");
    Run(database, context,
        "INSERT INTO lineitem VALUES "
        "(1,1,1,1,10.0,100.0,0.08,0.02,'R','O','1994-03-15',"
        "'1994-03-20','1994-03-25','DELIVER IN PERSON','AIR',''), "
        "(2,2,2,1,20.0,200.0,0.05,0.01,'N','F','1997-06-20',"
        "'1997-06-21','1997-06-22','DELIVER IN PERSON','MAIL','');");
    Run(database, context, "ANALYZE;");
  }

  std::string path_;
  std::unique_ptr<Database> database_;
};

TEST_F(SqlEngineTpchTest, ExecutesAllTwentyTwoQueries) {
  TransactionContext context = database_->BeginContext();
  CreateSchema(*database_, context);
  Seed(*database_, context);
  constexpr std::array<size_t, 22> kExpectedRowCounts = {
      2, 0, 0, 1, 0, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0, 1, 0, 0, 0};
  for (size_t i = 0; i < kTpchQueries.size(); ++i) {
    SCOPED_TRACE("TPC-H Q" + std::to_string(i + 1));
    std::vector<Row> rows = Run(*database_, context, kTpchQueries[i]);
    EXPECT_EQ(rows.size(), kExpectedRowCounts[i]);
    if (i == 5) {
      ASSERT_EQ(rows.size(), 1);
      const double actual = rows[0][0].IsNumeric()
                                ? rows[0][0].AsNumeric().ToDouble()
                                : rows[0][0].value.double_value;
      EXPECT_NEAR(actual, 8.0, 1e-9);
    }
  }
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest, Q6KeepsDoubleQuantityWithIntegerBoundInParallelScan) {
  {
    TransactionContext context = database_->BeginContext();
    Run(*database_, context,
        "CREATE TABLE lineitem (l_orderkey INT64, l_partkey INT64, "
        "l_suppkey INT64, l_linenumber INT64, l_quantity FLOAT64, "
        "l_extendedprice FLOAT64, l_discount FLOAT64, l_tax FLOAT64, "
        "l_returnflag STRING, l_linestatus STRING, l_shipdate DATE, "
        "l_commitdate DATE, l_receiptdate DATE, l_shipinstruct STRING, "
        "l_shipmode STRING, l_comment STRING)");
    Run(*database_, context,
        "INSERT INTO lineitem VALUES "
        "(1,1,1,1,10.0,100.0,0.08,0.02,'R','O',DATE '1994-03-15',"
        "DATE '1994-03-20',DATE '1994-03-25',"
        "'DELIVER IN PERSON','AIR','')");
    // ANALYZE enables the parallel scan above 8192 rows. Half the appended
    // rows pass Q6 and half fail its integer-literal quantity bound, even
    // though the stored quantity is DOUBLE. A raw integer peek over its
    // IEEE payload rejects every matching positive quantity.
    constexpr size_t kRows = 8192;
    constexpr size_t kBatchRows = 256;
    for (size_t begin = 0; begin < kRows; begin += kBatchRows) {
      std::string sql = "INSERT INTO lineitem VALUES ";
      sql.reserve(kBatchRows);
      for (size_t i = begin; i < begin + kBatchRows; ++i) {
        if (i != begin) {
          sql += ',';
        }
        sql += "(3,1,1,1,";
        sql += i % 2 == 0 ? "10.0" : "30.0";
        sql +=
            ",100.0,0.08,0.02,'R','O',DATE '1994-03-15',"
            "DATE '1994-03-20',DATE '1994-03-25',"
            "'DELIVER IN PERSON','AIR','')";
      }
      Run(*database_, context, sql);
    }
    Run(*database_, context, "ANALYZE");
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  // Exercise first execution and the SQL plan/template cache in independent
  // read-only transactions, matching the public server's SELECT path.
  // The cross-engine runner folds the literal date_add to the same DATE;
  // keeping a function call here would select the relational fallback and
  // miss the Cascades scan-peek regression.
  constexpr std::string_view kQuery =
      "SELECT SUM(l_extendedprice * l_discount) AS revenue FROM lineitem "
      "WHERE l_shipdate >= DATE '1994-01-01' "
      "AND l_shipdate < DATE '1995-01-01' "
      "AND l_discount BETWEEN 0.08 - 0.01 AND 0.08 + 0.01 "
      "AND l_quantity < 25";
  for (size_t iteration = 0; iteration < 3; ++iteration) {
    SCOPED_TRACE(iteration);
    TransactionContext context = database_->BeginReadOnlyContext();
    SqlEngine engine(*database_);
    engine.SetCapturePipelineExplain(true);
    auto result = engine.Execute(context, kQuery);
    ASSERT_TRUE(result.HasValue()) << engine.LastError();
    std::vector<Row> rows = result.Value().Collect();
    ASSERT_EQ(rows.size(), 1);
    EXPECT_EQ(rows[0][0], Value(32776.0));
    std::ostringstream plan;
    result.Value().Dump(plan);
    EXPECT_NE(plan.str().find("ParallelScan"), std::string::npos) << plan.str();
    EXPECT_EQ(context.PreCommit(), Status::kSuccess);
  }
}

TEST_F(SqlEngineTpchTest, ExplainReturnsPlanAndAnalyzeReturnsRuntimeProfile) {
  TransactionContext context = database_->BeginContext();
  CreateSchema(*database_, context);
  Seed(*database_, context);

  auto collect_plan = [&](std::string_view prefix) {
    SqlEngine engine(*database_);
    engine.SetForceRelationalFallback(true);
    StatusOr<Executor> prepared = engine.Prepare(
        context, std::string(prefix) + std::string(kTpchQueries[0]));
    EXPECT_TRUE(prepared.HasValue()) << engine.LastError();
    EXPECT_EQ(engine.ResultColumnNames(),
              std::vector<std::string>({"QUERY PLAN"}));
    std::string plan;
    if (!prepared.HasValue()) {
      return plan;
    }
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      if (!plan.empty()) {
        plan += '\n';
      }
      plan += std::string(row[0].value.varchar_value);
    }
    return plan;
  };

  const std::string plan = collect_plan("EXPLAIN ");
  EXPECT_NE(plan.find("StreamAggregate"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Relational Physical Plan"), std::string::npos) << plan;
  EXPECT_NE(plan.find("rows~"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("rows~unknown"), std::string::npos) << plan;
  EXPECT_NE(plan.find("Planning Time:"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("Execution Time:"), std::string::npos) << plan;

  const std::string analyzed = collect_plan("EXPLAIN ANALYZE ");
  EXPECT_NE(analyzed.find("hash_joins="), std::string::npos) << analyzed;
  EXPECT_NE(analyzed.find("hybrid_hash_joins="), std::string::npos) << analyzed;
  EXPECT_NE(analyzed.find("in_memory_hash_joins="), std::string::npos)
      << analyzed;
  EXPECT_NE(analyzed.find("Actual Joins:"), std::string::npos) << analyzed;
  EXPECT_NE(analyzed.find("Actual Rows: 2"), std::string::npos) << analyzed;
  EXPECT_NE(analyzed.find("Execution Time:"), std::string::npos) << analyzed;
  EXPECT_NE(analyzed.find("scan_ms="), std::string::npos) << analyzed;
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest, FusesAllAggregatesIntoOnePassPerInputRow) {
  TransactionContext context = database_->BeginContext();
  Run(*database_, context, "CREATE TABLE metrics (g STRING, v NUMERIC);");
  Run(*database_, context,
      "INSERT INTO metrics VALUES ('A',1.0),('A',2.0),('A',2.0),"
      "('A',NULL),('B',NULL);");

  SqlEngine engine(*database_);
  engine.SetForceRelationalFallback(true);
  engine.SetCapturePipelineExplain(true);
  StatusOr<Executor> prepared = engine.Prepare(
      context,
      "SELECT g, COUNT(*) AS row_count, COUNT(v) AS value_count, SUM(v) AS "
      "total, "
      "AVG(v) AS mean, MIN(v) AS smallest, MAX(v) AS largest, "
      "COUNT(DISTINCT v) AS unique_values FROM metrics GROUP BY g "
      "HAVING COUNT(*) >= 1 ORDER BY g;");
  ASSERT_TRUE(prepared.HasValue()) << engine.LastError();
  std::ostringstream profile;

  Row row;
  ASSERT_TRUE(prepared.Value()->Next(&row, nullptr));
  ASSERT_EQ(row.values_.size(), 8);
  const auto as_double = [](const Value& v) {
    return v.IsNumeric() ? v.AsNumeric().ToDouble() : v.value.double_value;
  };
  EXPECT_EQ(row[0], Value("A"));
  EXPECT_EQ(row[1], Value(4));
  EXPECT_EQ(row[2], Value(3));
  EXPECT_NEAR(as_double(row[3]), 5.0, 1e-9);
  EXPECT_NEAR(as_double(row[4]), 5.0 / 3.0, 1e-9);
  EXPECT_NEAR(as_double(row[5]), 1.0, 1e-9);
  EXPECT_NEAR(as_double(row[6]), 2.0, 1e-9);
  EXPECT_EQ(row[7], Value(2));
  ASSERT_TRUE(prepared.Value()->Next(&row, nullptr));
  EXPECT_EQ(row[0], Value("B"));
  EXPECT_EQ(row[1], Value(1));
  EXPECT_EQ(row[2], Value(0));
  EXPECT_TRUE(row[3].IsNull());
  EXPECT_TRUE(row[4].IsNull());
  EXPECT_TRUE(row[5].IsNull());
  EXPECT_TRUE(row[6].IsNull());
  EXPECT_EQ(row[7], Value(0));
  EXPECT_FALSE(prepared.Value()->Next(&row, nullptr));

  // Stats are only populated after execution (Dump does not execute).
  prepared.Value()->Dump(profile, 0);
  EXPECT_NE(profile.str().find("aggregate_input_rows=5"), std::string::npos)
      << profile.str();
  EXPECT_NE(profile.str().find("aggregate_groups=2"), std::string::npos)
      << profile.str();

  Run(*database_, context, "CREATE TABLE empty_metrics (v NUMERIC);");
  std::vector<Row> empty =
      Run(*database_, context,
          "SELECT COUNT(*), SUM(v), AVG(v), MIN(v), MAX(v) "
          "FROM empty_metrics;");
  ASSERT_EQ(empty.size(), 1);
  EXPECT_EQ(empty[0][0], Value(0));
  for (size_t i = 1; i < empty[0].values_.size(); ++i) {
    EXPECT_TRUE(empty[0][i].IsNull());
  }
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest, PrunesScanColumnsAndFiltersBeforeMaterialization) {
  TransactionContext context = database_->BeginContext();
  Run(*database_, context,
      "CREATE TABLE wide (a INT64, b INT64, c STRING, d NUMERIC);");
  Run(*database_, context,
      "INSERT INTO wide VALUES (1,10,'x',1.0),(2,20,'y',2.0),"
      "(3,30,'z',3.0),(4,40,'w',4.0);");

  SqlEngine engine(*database_);
  engine.SetForceRelationalFallback(true);
  engine.SetCapturePipelineExplain(true);
  StatusOr<Executor> prepared = engine.Prepare(
      context,
      "SELECT SUM(a) AS total FROM wide WHERE b >= 20 AND b < 40 "
      "HAVING SUM(a) > 0;");
  ASSERT_TRUE(prepared.HasValue()) << engine.LastError();
  std::ostringstream profile;
  Row result;
  ASSERT_TRUE(prepared.Value()->Next(&result, nullptr));
  EXPECT_EQ(result[0], Value(5));
  prepared.Value()->Dump(profile, 0);
  // The b-range predicates also become integer peeks, so the scan skips the
  // two non-matching rows outright instead of visiting all four.
  EXPECT_NE(profile.str().find("scan_rows=2"), std::string::npos)
      << profile.str();
  EXPECT_NE(profile.str().find("scan_output_rows=2"), std::string::npos)
      << profile.str();
  EXPECT_NE(profile.str().find("scan_values_decoded=4"), std::string::npos)
      << profile.str();
  EXPECT_NE(profile.str().find("scan_values_available=8"), std::string::npos)
      << profile.str();
  EXPECT_NE(profile.str().find("aggregate_input_rows=2"), std::string::npos)
      << profile.str();

  StatusOr<Executor> count = engine.Prepare(
      context, "SELECT COUNT(*) FROM wide HAVING COUNT(*) >= 0;");
  ASSERT_TRUE(count.HasValue()) << engine.LastError();
  std::ostringstream count_profile;
  ASSERT_TRUE(count.Value()->Next(&result, nullptr));
  EXPECT_EQ(result[0], Value(4));
  count.Value()->Dump(count_profile, 0);
  EXPECT_NE(count_profile.str().find("scan_values_decoded=0"),
            std::string::npos)
      << count_profile.str();
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest, UsesHashJoinsWithoutMaterializingCartesianProducts) {
  TransactionContext context = database_->BeginContext();
  CreateSchema(*database_, context);

  std::ostringstream customers;
  std::ostringstream orders;
  std::ostringstream lineitems;
  customers << "INSERT INTO customer VALUES ";
  orders << "INSERT INTO orders VALUES ";
  lineitems << "INSERT INTO lineitem VALUES ";
  constexpr size_t kRows = 256;
  for (size_t i = 1; i <= kRows; ++i) {
    if (i != 1) {
      customers << ",";
      orders << ",";
      lineitems << ",";
    }
    customers << "(" << i
              << ",'Customer','Address',1,'10-000',1.0,'BUILDING','')";
    orders << "(" << i << "," << i
           << ",'O',10.0,'1995-01-01','1-URGENT','Clerk',0,'')";
    lineitems << "(" << i << ",1,1,1,1.0,10.0,0.0,0.0,'N','O',"
              << "'1995-01-02','1995-01-03','1995-01-04',"
              << "'DELIVER IN PERSON','AIR','')";
  }
  customers << ";";
  orders << ";";
  lineitems << ";";
  Run(*database_, context, customers.str());
  Run(*database_, context, orders.str());
  Run(*database_, context, lineitems.str());

  struct ScopedGroupedRoute {
    ScopedGroupedRoute() {
      const char* prev = ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
      if (prev != nullptr) {
        saved_ = prev;
      }
      ::tinylamb::platform::SetEnv("TINYLAMB_GROUPED_ROUTE", "relational", 1);
    }
    ScopedGroupedRoute(const ScopedGroupedRoute&) = delete;
    ScopedGroupedRoute& operator=(const ScopedGroupedRoute&) = delete;
    ScopedGroupedRoute(ScopedGroupedRoute&&) = delete;
    ScopedGroupedRoute& operator=(ScopedGroupedRoute&&) = delete;
    ~ScopedGroupedRoute() {
      if (saved_.has_value()) {
        ::tinylamb::platform::SetEnv("TINYLAMB_GROUPED_ROUTE", saved_->c_str(),
                                     1);
      } else {
        ::tinylamb::platform::UnsetEnv("TINYLAMB_GROUPED_ROUTE");
      }
    }
    std::optional<std::string> saved_;
  } grouped_route_guard;

  SqlEngine engine(*database_);
  engine.SetCapturePipelineExplain(true);
  StatusOr<Executor> prepared = engine.Prepare(
      context,
      "SELECT COUNT(*) AS matched FROM customer, orders, lineitem "
      "WHERE c_custkey = o_custkey AND o_orderkey = l_orderkey "
      "AND l_shipdate >= date '1995-01-01';");
  ASSERT_TRUE(prepared.HasValue()) << engine.LastError();
  std::ostringstream plan;

  Row result;
  ASSERT_TRUE(prepared.Value()->Next(&result, nullptr));
  ASSERT_EQ(result.values_.size(), 1);
  EXPECT_EQ(result[0], Value(static_cast<int64_t>(kRows)));
  EXPECT_FALSE(prepared.Value()->Next(&result, nullptr));

  // Stats are only populated after execution (Dump does not execute).
  prepared.Value()->Dump(plan, 0);
  // Unsound FK-free inner-join elimination is retired (RW-02), so both
  // customer x orders and orders x lineitem execute via hash joins (no nested
  // loops or cartesian materialization).
  EXPECT_NE(plan.str().find("hash_joins=2"), std::string::npos) << plan.str();
  EXPECT_NE(plan.str().find("nested_loop_joins=0"), std::string::npos)
      << plan.str();
  EXPECT_NE(plan.str().find("join_comparisons=512"), std::string::npos)
      << plan.str();

  StatusOr<Executor> correlated = engine.Prepare(
      context,
      "SELECT o_orderpriority, COUNT(*) AS order_count FROM orders "
      "WHERE EXISTS (SELECT * FROM lineitem "
      "WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate) "
      "GROUP BY o_orderpriority;");
  ASSERT_TRUE(correlated.HasValue()) << engine.LastError();
  std::ostringstream correlated_plan;
  const auto correlated_rows = DrainForStats(correlated.Value());
  correlated.Value()->Dump(correlated_plan, 0);
  EXPECT_NE(correlated_plan.str().find("correlated_index_builds=1"),
            std::string::npos)
      << correlated_plan.str();
  EXPECT_NE(correlated_plan.str().find("correlated_index_probes=256"),
            std::string::npos)
      << correlated_plan.str();
  ASSERT_GE(correlated_rows.size(), 1U);
  EXPECT_EQ(correlated_rows[0][1], Value(static_cast<int64_t>(kRows)));
  StatusOr<Executor> uncorrelated =
      engine.Prepare(context,
                     "SELECT COUNT(*) FROM orders WHERE o_orderkey IN "
                     "(SELECT l_orderkey FROM lineitem GROUP BY l_orderkey "
                     "HAVING sum(l_quantity) > 0);");
  ASSERT_TRUE(uncorrelated.HasValue()) << engine.LastError();
  std::ostringstream uncorrelated_plan;
  const auto uncorrelated_rows = DrainForStats(uncorrelated.Value());
  uncorrelated.Value()->Dump(uncorrelated_plan, 0);
  // The uncorrelated-IN pushdown pre-warms the cache during predicate
  // analysis, so all 256 per-row evaluations are served from it.
  EXPECT_NE(uncorrelated_plan.str().find("uncorrelated_cache_hits=256"),
            std::string::npos)
      << uncorrelated_plan.str();
  EXPECT_NE(uncorrelated_plan.str().find("uncorrelated_hash_builds=1"),
            std::string::npos)
      << uncorrelated_plan.str();
  EXPECT_NE(uncorrelated_plan.str().find("uncorrelated_hash_probes=256"),
            std::string::npos)
      << uncorrelated_plan.str();
  ASSERT_GE(uncorrelated_rows.size(), 1U);
  EXPECT_EQ(uncorrelated_rows[0][0], Value(static_cast<int64_t>(kRows)));

  StatusOr<Executor> reused_base =
      engine.Prepare(context,
                     "SELECT COUNT(*) FROM lineitem WHERE l_orderkey IN "
                     "(SELECT l_orderkey FROM lineitem GROUP BY l_orderkey "
                     "HAVING SUM(l_quantity) > 0);");
  ASSERT_TRUE(reused_base.HasValue()) << engine.LastError();
  std::ostringstream reused_base_plan;
  // The cache hit must still deliver every row: a typed-fill cache publishes
  // an arena WITHOUT Rows, and a consumer that fails to box them reads a
  // silently empty relation (the SF=1 Q18/Q21 zero-row regression).
  const auto reused_base_rows = DrainForStats(reused_base.Value());
  ASSERT_EQ(reused_base_rows.size(), 1U);
  EXPECT_EQ(reused_base_rows[0][0], Value(static_cast<int64_t>(kRows)));
  reused_base.Value()->Dump(reused_base_plan, 0);
  EXPECT_NE(reused_base_plan.str().find("base_scan_cache_hits=1"),
            std::string::npos)
      << reused_base_plan.str();

  StatusOr<Executor> left_join =
      engine.Prepare(context,
                     "SELECT COUNT(*) FROM customer LEFT JOIN orders "
                     "ON c_custkey = o_custkey;");
  ASSERT_TRUE(left_join.HasValue()) << engine.LastError();
  std::ostringstream left_join_plan;
  const auto left_rows = DrainForStats(left_join.Value());
  ASSERT_EQ(left_rows.size(), 1U);
  EXPECT_EQ(left_rows[0][0], Value(static_cast<int64_t>(kRows)));
  left_join.Value()->Dump(left_join_plan, 0);
  // o_custkey is not a declared unique key, so after retiring columnar_join's
  // runtime-uniqueness shortcut the LEFT JOIN runs via an in-memory hash join
  // with zero nested loops.
  EXPECT_NE(left_join_plan.str().find("in_memory_hash_joins=1"),
            std::string::npos)
      << left_join_plan.str();
  EXPECT_NE(left_join_plan.str().find("nested_loop_joins=0"), std::string::npos)
      << left_join_plan.str();
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest, TpchQ8Q9HeuristicPlanGolden) {
  TransactionContext context = database_->BeginContext();
  CreateSchema(*database_, context);
  Seed(*database_, context);

  auto explain_plan = [&](std::string_view prefix,
                          std::string_view sql) -> std::string {
    SqlEngine engine(*database_);
    StatusOr<Executor> prepared =
        engine.Prepare(context, std::string(prefix) + std::string(sql));
    EXPECT_TRUE(prepared.HasValue()) << engine.LastError();
    std::string plan;
    if (!prepared.HasValue()) {
      return plan;
    }
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      if (!plan.empty()) {
        plan += '\n';
      }
      plan += std::string(row[0].value.varchar_value);
    }
    return plan;
  };

  auto count_occurrences = [](std::string_view text,
                              std::string_view pattern) -> size_t {
    if (pattern.empty()) {
      return 0;
    }
    size_t count = 0;
    size_t pos = 0;
    while ((pos = text.find(pattern, pos)) != std::string::npos) {
      ++count;
      pos += pattern.size();
    }
    return count;
  };

  // 1. TPC-H Q8: 8 relations join order golden verification.
  // Relations: part, supplier, lineitem, orders, customer, nation n1, nation
  // n2, region.
  constexpr std::string_view kQ8InnerSql =
      "SELECT EXTRACT(year FROM o_orderdate) AS o_year, "
      "l_extendedprice * (1 - l_discount) AS volume, "
      "n2.n_name AS nation "
      "FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, "
      "region "
      "WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey "
      "AND l_orderkey = o_orderkey AND o_custkey = c_custkey "
      "AND c_nationkey = n1.n_nationkey "
      "AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA' "
      "AND s_nationkey = n2.n_nationkey "
      "AND o_orderdate BETWEEN date '1993-01-01' AND date '1997-12-31' "
      "AND p_type = 'STANDARD POLISHED TIN';";

  const std::string q8_plan = explain_plan("EXPLAIN ", kTpchQueries[7]);
  EXPECT_NE(q8_plan.find("GroupedPipeline (OOC)"), std::string::npos)
      << q8_plan;
  EXPECT_NE(q8_plan.find("GroupAgg Aggregate strategy=hash"), std::string::npos)
      << q8_plan;

  const std::string q8_inner_plan = explain_plan("EXPLAIN ", kQ8InnerSql);
  // All 8 relation scans present on the canonical Cascades/OOC path.
  EXPECT_NE(q8_inner_plan.find("FullScan: part"), std::string::npos)
      << q8_inner_plan;
  EXPECT_NE(q8_inner_plan.find("FullScan: lineitem"), std::string::npos)
      << q8_inner_plan;
  EXPECT_NE(q8_inner_plan.find("FullScan: orders"), std::string::npos)
      << q8_inner_plan;
  EXPECT_NE(q8_inner_plan.find("FullScan: customer"), std::string::npos)
      << q8_inner_plan;
  EXPECT_NE(q8_inner_plan.find("FullScan: supplier"), std::string::npos)
      << q8_inner_plan;
  EXPECT_NE(q8_inner_plan.find("Rename: nation AS n2"), std::string::npos)
      << q8_inner_plan;
  EXPECT_NE(q8_inner_plan.find("Rename: nation AS n1"), std::string::npos)
      << q8_inner_plan;
  EXPECT_NE(q8_inner_plan.find("FullScan: region"), std::string::npos)
      << q8_inner_plan;
  // 8 relations -> exactly 7 PartitionedHashJoins.
  EXPECT_EQ(count_occurrences(q8_inner_plan, "PartitionedHashJoin"), 7U);

  // 2. TPC-H Q9: 6 relations join order golden verification.
  // Relations: part, supplier, lineitem, partsupp, orders, nation.
  constexpr std::string_view kQ9InnerSql =
      "SELECT n_name AS nation, EXTRACT(year FROM o_orderdate) AS o_year, "
      "l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS "
      "amount "
      "FROM part, supplier, lineitem, partsupp, orders, nation "
      "WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey "
      "AND ps_partkey = l_partkey AND p_partkey = l_partkey "
      "AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey "
      "AND p_name LIKE '%tomato%';";

  const std::string q9_plan = explain_plan("EXPLAIN ", kTpchQueries[8]);
  EXPECT_NE(q9_plan.find("GroupedPipeline (OOC)"), std::string::npos)
      << q9_plan;
  EXPECT_NE(q9_plan.find("GroupAgg Aggregate strategy=hash"), std::string::npos)
      << q9_plan;

  const std::string q9_inner_plan = explain_plan("EXPLAIN ", kQ9InnerSql);
  // All 6 relation scans present on the canonical Cascades/OOC path.
  EXPECT_NE(q9_inner_plan.find("FullScan: part"), std::string::npos)
      << q9_inner_plan;
  EXPECT_NE(q9_inner_plan.find("FullScan: lineitem"), std::string::npos)
      << q9_inner_plan;
  EXPECT_NE(q9_inner_plan.find("FullScan: orders"), std::string::npos)
      << q9_inner_plan;
  EXPECT_NE(q9_inner_plan.find("FullScan: partsupp"), std::string::npos)
      << q9_inner_plan;
  EXPECT_NE(q9_inner_plan.find("FullScan: supplier"), std::string::npos)
      << q9_inner_plan;
  EXPECT_NE(q9_inner_plan.find("FullScan: nation"), std::string::npos)
      << q9_inner_plan;
  // 6 relations -> exactly 5 PartitionedHashJoins.
  EXPECT_EQ(count_occurrences(q9_inner_plan, "PartitionedHashJoin"), 5U);
  // Composite join key on partsupp (ps_suppkey and ps_partkey).
  EXPECT_NE(q9_inner_plan.find("PartitionedHashJoin keys=2"),
            std::string::npos);

  // 3. EXPLAIN ANALYZE runtime profiling golden verification.
  const std::string q8_analyzed =
      explain_plan("EXPLAIN ANALYZE ", kTpchQueries[7]);
  EXPECT_NE(q8_analyzed.find("Actual Rows: 1"), std::string::npos)
      << q8_analyzed;
  EXPECT_NE(q8_analyzed.find("Buffer Pool:"), std::string::npos) << q8_analyzed;

  const std::string q9_analyzed =
      explain_plan("EXPLAIN ANALYZE ", kTpchQueries[8]);
  EXPECT_NE(q9_analyzed.find("Actual Rows: 1"), std::string::npos)
      << q9_analyzed;
  EXPECT_NE(q9_analyzed.find("Buffer Pool:"), std::string::npos) << q9_analyzed;

  // 4. Execution output correctness verification.
  const auto as_double = [](const Value& v) {
    return v.IsNumeric() ? v.AsNumeric().ToDouble() : v.value.double_value;
  };
  std::vector<Row> q8_rows = Run(*database_, context, kTpchQueries[7]);
  ASSERT_EQ(q8_rows.size(), 1U);
  EXPECT_EQ(q8_rows[0][0], Value(1994));
  EXPECT_NEAR(as_double(q8_rows[0][1]), 1.0, 1e-6);

  std::vector<Row> q9_rows = Run(*database_, context, kTpchQueries[8]);
  ASSERT_EQ(q9_rows.size(), 1U);
  EXPECT_EQ(q9_rows[0][0], Value("PERU"));
  EXPECT_EQ(q9_rows[0][1], Value(1994));
  EXPECT_NEAR(as_double(q9_rows[0][2]), 72.0, 1e-6);

  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

// The SF=1 Q18/Q21 shapes regressed to silently-empty results once (0 rows
// against data whose true answer is 100 rows); the tiny-fixture
// ExecutesAllTwentyTwoQueries pins cannot see it because quantities and the
// waiting-supplier shape never fire at that scale. These tests exercise the
// same shapes -- aggregate HAVING under IN, EXISTS + NOT EXISTS over a shared
// lineitem self-join, grouped TopN finish -- at a scale where the correct
// answers are non-empty and hand-computed, with ANALYZE'd statistics.
TEST_F(SqlEngineTpchTest, Q18LargeVolumeCustomerShapeKeepsQualifyingRows) {
  TransactionContext context = database_->BeginContext();
  Run(*database_, context, "CREATE TABLE qc (c_custkey INT64, c_name STRING);");
  Run(*database_, context,
      "CREATE TABLE qo (o_orderkey INT64, o_custkey INT64, o_orderdate DATE,"
      " o_totalprice DOUBLE);");
  Run(*database_, context,
      "CREATE TABLE ql (l_orderkey INT64, l_quantity DOUBLE);");
  Run(*database_, context, "INSERT INTO qc VALUES (1,'A'), (2,'B'), (3,'C');");
  Run(*database_, context,
      "INSERT INTO qo VALUES (100,1,'2026-01-01',10.0),"
      " (200,2,'2026-01-02',20.0), (300,3,'2026-01-03',30.0);");
  Run(*database_, context,
      "INSERT INTO ql VALUES (100,10), (100,5), (200,60), (200,60),"
      " (200,60), (300,1);");
  Run(*database_, context, "ANALYZE;");
  // Only order 200 aggregates past the threshold (180 > 15); orders 100
  // (15, not >) and 300 (1) must stay out, and order 100's split rows must
  // aggregate per order, not per row.
  std::vector<Row> rows =
      Run(*database_, context,
          "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice,"
          " sum(l_quantity) FROM qc, qo, ql"
          " WHERE c_custkey = o_custkey AND o_orderkey IN"
          " (SELECT l_orderkey FROM ql GROUP BY l_orderkey"
          "  HAVING sum(l_quantity) > 15)"
          " AND o_orderkey = l_orderkey"
          " GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice"
          " ORDER BY o_totalprice DESC LIMIT 10;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value("B"));
  EXPECT_EQ(rows[0][1], Value(static_cast<int64_t>(2)));
  EXPECT_EQ(rows[0][2], Value(static_cast<int64_t>(200)));
  EXPECT_NEAR(rows[0][5].value.double_value, 180.0, 1e-9);
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest, Q21WaitingSupplierShapeCountsOnlyTrueWaiters) {
  TransactionContext context = database_->BeginContext();
  Run(*database_, context,
      "CREATE TABLE ws (s_suppkey INT64, s_name STRING, s_nationkey INT64);");
  Run(*database_, context,
      "CREATE TABLE wn (n_nationkey INT64, n_name STRING);");
  Run(*database_, context,
      "CREATE TABLE wo (o_orderkey INT64, o_orderstatus STRING);");
  Run(*database_, context,
      "CREATE TABLE wl (l_orderkey INT64, l_suppkey INT64,"
      " l_commitdate DATE, l_receiptdate DATE);");
  Run(*database_, context,
      "INSERT INTO ws VALUES (1,'Supplier#1',1), (2,'Supplier#2',1);");
  Run(*database_, context, "INSERT INTO wn VALUES (1,'PERU');");
  Run(*database_, context, "INSERT INTO wo VALUES (100,'F'), (200,'F');");
  // Order 100: supplier 1's line is delayed (receipt > commit) and supplier
  // 2's line is on time (receipt == commit) -- supplier 1 waits. Order 200:
  // both lines are delayed -- no one waits (the NOT EXISTS arm fails).
  Run(*database_, context,
      "INSERT INTO wl VALUES (100,1,'2026-01-01','2026-01-10'),"
      " (100,2,'2026-01-01','2026-01-01'),"
      " (200,2,'2026-01-01','2026-01-10'),"
      " (200,1,'2026-01-01','2026-01-11');");
  Run(*database_, context, "ANALYZE;");
  std::vector<Row> rows =
      Run(*database_, context,
          "SELECT s_name, count(*) AS numwait FROM ws, wl l1, wo, wn"
          " WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey"
          " AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate"
          " AND EXISTS (SELECT * FROM wl l2 WHERE l2.l_orderkey = l1.l_orderkey"
          "  AND l2.l_suppkey <> l1.l_suppkey)"
          " AND NOT EXISTS (SELECT * FROM wl l3"
          "  WHERE l3.l_orderkey = l1.l_orderkey"
          "  AND l3.l_suppkey <> l1.l_suppkey"
          "  AND l3.l_receiptdate > l3.l_commitdate)"
          " AND s_nationkey = n_nationkey AND n_name = 'PERU'"
          " GROUP BY s_name ORDER BY numwait DESC, s_name;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value("Supplier#1"));
  EXPECT_EQ(rows[0][1], Value(static_cast<int64_t>(1)));
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest,
       Q5LocalSupplierVolumeChainedAbsorptionKeepsQualifyingRows) {
  {
    TransactionContext context = database_->BeginContext();
    CreateSchema(*database_, context);
    Run(*database_, context,
        "INSERT INTO region VALUES (1,'AFRICA',''), (2,'AMERICA','');");
    Run(*database_, context,
        "INSERT INTO nation VALUES (1,'MOROCCO',1,''), "
        "(2,'ETHIOPIA',1,''), (3,'PERU',2,'');");
    Run(*database_, context,
        "INSERT INTO supplier VALUES "
        "(1,'Supplier#1','Addr',1,'10-111',100.0,'ok'), "
        "(2,'Supplier#2','Addr',2,'10-222',100.0,'ok'), "
        "(3,'Supplier#3','Addr',3,'10-333',100.0,'ok');");
    Run(*database_, context,
        "INSERT INTO customer VALUES "
        "(1,'Customer#1','Addr',1,'10-111',100.0,'FURNITURE',''), "
        "(2,'Customer#2','Addr',2,'10-222',100.0,'BUILDING',''), "
        "(3,'Customer#3','Addr',3,'10-333',100.0,'BUILDING','');");
    Run(*database_, context,
        "INSERT INTO orders VALUES "
        "(1,1,'F',1000.0,DATE '1994-06-01','1-URGENT','Clerk',0,''), "
        "(2,2,'F',1000.0,DATE '1994-06-02','1-URGENT','Clerk',0,''), "
        "(3,3,'F',1000.0,DATE '1994-06-03','1-URGENT','Clerk',0,''), "
        "(4,1,'F',1000.0,DATE '1995-06-01','1-URGENT','Clerk',0,'');");
    auto lineitem = database_->GetTable(context, "lineitem");
    ASSERT_TRUE(lineitem.HasValue());
    // Populate 50,000 rows so lineitem crosses the deferred_probe_rel
    // threshold (50,000 rows) while orders/supplier/customer/nation/region
    // form chained 2-column PK absorptions.
    Row match_morocco({Value(1), Value(1), Value(1), Value(1), Value(10.0),
                       Value(100.0), Value(0.10), Value(0.02), Value("N"),
                       Value("O"), Value::Date("1994-06-05"),
                       Value::Date("1994-06-10"), Value::Date("1994-06-15"),
                       Value("NONE"), Value("AIR"), Value("")});
    Row match_ethiopia({Value(2), Value(1), Value(2), Value(1), Value(10.0),
                        Value(50.0), Value(0.0), Value(0.02), Value("N"),
                        Value("O"), Value::Date("1994-06-05"),
                        Value::Date("1994-06-10"), Value::Date("1994-06-15"),
                        Value("NONE"), Value("AIR"), Value("")});
    Row non_matching_order(
        {Value(4), Value(1), Value(1), Value(1), Value(10.0), Value(100.0),
         Value(0.0), Value(0.02), Value("N"), Value("O"),
         Value::Date("1994-06-05"), Value::Date("1994-06-10"),
         Value::Date("1994-06-15"), Value("NONE"), Value("AIR"), Value("")});
    ASSERT_TRUE(
        lineitem.Value().Insert(context.txn_, match_morocco).HasValue());
    ASSERT_TRUE(
        lineitem.Value().Insert(context.txn_, match_ethiopia).HasValue());
    for (size_t i = 0; i < 50000; ++i) {
      ASSERT_TRUE(
          lineitem.Value().Insert(context.txn_, non_matching_order).HasValue());
    }
    Run(*database_, context, "ANALYZE;");
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  TransactionContext ro_ctx = database_->BeginReadOnlyContext();
  std::vector<Row> rows = Run(*database_, ro_ctx, kTpchQueries[4]);
  const auto as_double = [](const Value& v) {
    return v.IsNumeric() ? v.AsNumeric().ToDouble() : v.value.double_value;
  };
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value("MOROCCO"));
  EXPECT_NEAR(as_double(rows[0][1]), 90.0, 1e-6);
  EXPECT_EQ(rows[1][0], Value("ETHIOPIA"));
  EXPECT_NEAR(as_double(rows[1][1]), 50.0, 1e-6);
  EXPECT_EQ(ro_ctx.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest,
       CreateTableSupportsLSTableStorageEngineAndColumnarScans) {
  TransactionContext context = database_->BeginContext();
  Run(*database_, context,
      "CREATE TABLE t_opt (id INT64, flag STRING, price DOUBLE, d DATE) "
      "OPTIONS (engine = 'lstable');");
  Run(*database_, context,
      "CREATE TABLE t_using (id INT64, name STRING) USING lstable;");
  Run(*database_, context,
      "CREATE TABLE t_eq (id INT64, name STRING) ENGINE = lstable;");
  Run(*database_, context,
      "CREATE TABLE t_with (id INT64, name STRING) WITH (engine = 'lstable');");

  for (std::string_view name : {"t_opt", "t_using", "t_eq", "t_with"}) {
    auto tbl = database_->GetTable(context, name);
    ASSERT_TRUE(tbl.HasValue());
  }
  {
    SqlEngine engine(*database_);
    auto bad_heap = engine.Execute(context,
                                   "CREATE TABLE t_heap (id INT64, name "
                                   "STRING) OPTIONS (engine = 'heap');");
    EXPECT_FALSE(bad_heap.HasValue());
  }

  Run(*database_, context,
      "INSERT INTO t_opt VALUES "
      "(1, 'A', 10.5, DATE '1995-01-01'), "
      "(2, 'N', 20.0, DATE '1996-06-15'), "
      "(3, 'A', 30.5, DATE '1997-12-31'), "
      "(4, NULL, NULL, DATE '1998-03-01');");
  Run(*database_, context, "ANALYZE;");
  {
    auto tbl = database_->GetTable(context, "t_opt");
    ASSERT_TRUE(tbl.HasValue());
    auto store = tbl.Value().GetLSTableStore();
    ASSERT_NE(store, nullptr);
    EXPECT_EQ(store->total_rows, 4U);
  }

  std::vector<Row> rows =
      Run(*database_, context,
          "SELECT flag, COUNT(*), SUM(price * (1 - 0.1)) "
          "FROM t_opt WHERE d >= DATE '1995-01-01' AND flag IS NOT NULL "
          "GROUP BY flag ORDER BY flag;");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value("A"));
  EXPECT_EQ(rows[0][1], Value(static_cast<int64_t>(2)));
  EXPECT_NEAR(rows[0][2].value.double_value, 36.9, 1e-9);
  EXPECT_EQ(rows[1][0], Value("N"));
  EXPECT_EQ(rows[1][1], Value(static_cast<int64_t>(1)));
  EXPECT_NEAR(rows[1][2].value.double_value, 18.0, 1e-9);
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest, Q22NotExistsIgnoresNullOrderCustkey) {
  TransactionContext context = database_->BeginContext();
  CreateSchema(*database_, context);
  Run(*database_, context,
      "INSERT INTO customer VALUES "
      "(1,'Customer#1','Addr',1,'13-111',100.0,'BUILDING',''), "
      "(2,'Customer#2','Addr',1,'31-222',50.0,'BUILDING','');");
  Run(*database_, context,
      "INSERT INTO orders VALUES "
      "(1,2,'F',100.0,DATE '1995-01-01','1-URGENT','Clerk',0,''), "
      "(2,NULL,'F',100.0,DATE '1995-01-01','1-URGENT','Clerk',0,'');");
  Run(*database_, context, "ANALYZE;");

  std::vector<Row> rows = Run(*database_, context, kTpchQueries[21]);

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value("13"));
  EXPECT_EQ(rows[0][1], Value(static_cast<int64_t>(1)));
  const double total_acctbal = rows[0][2].IsNumeric()
                                   ? rows[0][2].AsNumeric().ToDouble()
                                   : rows[0][2].value.double_value;
  EXPECT_NEAR(total_acctbal, 100.0, 1e-6);
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

std::string RowsToExplainText(const std::vector<Row>& rows,
                              bool strip_timing = false) {
  std::ostringstream oss;
  for (const Row& row : rows) {
    if (row.Count() > 0 && row[0].type == ValueType::kVarChar) {
      const std::string_view line = row[0].value.varchar_value;
      if (strip_timing && line.starts_with("Planning Time:")) {
        continue;
      }
      oss << line << '\n';
    }
  }
  return oss.str();
}

TEST_F(SqlEngineTpchTest,
       WideTableFullScanNarrowsProjectionAndPushesWorkerFilterByDefault) {
  const ScopedEnvVar default_on("TINYLAMB_SCAN_PROJECTION", nullptr);
  TransactionContext context = database_->BeginContext();
  Run(*database_, context,
      "CREATE TABLE wide_scan_t ("
      "c0 INT64, c1 DOUBLE, c2 INT64, c3 STRING, c4 STRING, "
      "c5 INT64, c6 INT64, c7 STRING, c8 INT64, c9 INT64);");
  {
    auto tbl_or = context.GetTable("wide_scan_t");
    ASSERT_TRUE(tbl_or.HasValue());
    Table& tbl = *tbl_or.Value();
    constexpr int64_t kRows = 8500;
    for (int64_t i = 0; i < kRows; ++i) {
      const auto c1 = static_cast<double>(i % 100);
      Row row({Value(i), Value(c1), Value(i * 2), Value("pad_a"),
               Value("pad_b"), Value(i + 1), Value(i + 2), Value("pad_c"),
               Value(i + 3), Value(i + 4)});
      ASSERT_TRUE(tbl.Insert(context.txn_, row).HasValue());
    }
  }
  Run(*database_, context, "ANALYZE;");

  const std::string sql = "SELECT c0, c2 FROM wide_scan_t WHERE c1 < 5.0;";
  const std::string default_plan =
      RowsToExplainText(Run(*database_, context, "EXPLAIN " + sql));
  const std::vector<Row> default_rows = Run(*database_, context, sql);
  const std::vector<Row> guarded_div_rows =
      Run(*database_, context,
          "SELECT c0, c2 FROM wide_scan_t WHERE c1 > 0.0 AND 100.0 / c1 >= "
          "25.0;");

  EXPECT_NE(default_plan.find("columns=3/10"), std::string::npos)
      << default_plan;
  EXPECT_NE(default_plan.find("worker-filter"), std::string::npos)
      << default_plan;
  EXPECT_EQ(default_plan.find("Selection:"), std::string::npos) << default_plan;
  EXPECT_EQ(default_rows.size(), 425U);
  EXPECT_EQ(guarded_div_rows.size(), 340U);

  std::string disabled_plan;
  std::vector<Row> disabled_rows;
  {
    const ScopedEnvVar disable("TINYLAMB_SCAN_PROJECTION", "0");
    disabled_plan =
        RowsToExplainText(Run(*database_, context, "EXPLAIN " + sql));
    disabled_rows = Run(*database_, context, sql);
  }

  EXPECT_EQ(disabled_plan.find("columns="), std::string::npos) << disabled_plan;
  EXPECT_EQ(disabled_rows.size(), default_rows.size());
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest,
       Q19PlanStaysFastAndStableAcrossRepeatedRunsWithScanProjection) {
  const ScopedEnvVar default_on("TINYLAMB_SCAN_PROJECTION", nullptr);
  TransactionContext context = database_->BeginContext();
  CreateSchema(*database_, context);
  {
    auto part_or = context.GetTable("part");
    auto lineitem_or = context.GetTable("lineitem");
    ASSERT_TRUE(part_or.HasValue());
    ASSERT_TRUE(lineitem_or.HasValue());
    Table& part = *part_or.Value();
    Table& lineitem = *lineitem_or.Value();
    for (int64_t p = 1; p <= 200; ++p) {
      const char* brand = (p == 1) ? "Brand#53" : "Brand#99";
      const char* container = (p == 1) ? "SM CASE" : "WRAP BOX";
      const int64_t psize = (p == 1) ? 3 : 40;
      Row row({Value(p), Value("Part"), Value("M"), Value(brand),
               Value("STANDARD"), Value(psize), Value(container), Value(10.0),
               Value("")});
      ASSERT_TRUE(part.Insert(context.txn_, row).HasValue());
    }
    constexpr int64_t kLineitemRows = 8500;
    for (int64_t i = 1; i <= kLineitemRows; ++i) {
      const bool match = (i <= 4);
      const int64_t partkey = match ? 1 : (2 + (i % 199));
      const double qty = match ? 10.0 : 50.0;
      const double price = match ? 100.0 : 200.0;
      const double discount = match ? 0.1 : 0.05;
      const char* shipmode = match ? "AIR" : "TRUCK";
      const char* instruct = match ? "DELIVER IN PERSON" : "NONE";
      Row row({Value(i), Value(partkey), Value(static_cast<int64_t>(1)),
               Value(static_cast<int64_t>(1)), Value(qty), Value(price),
               Value(discount), Value(0.02), Value("R"), Value("O"),
               Value::Date("1995-03-15"), Value::Date("1995-03-20"),
               Value::Date("1995-03-25"), Value(instruct), Value(shipmode),
               Value("")});
      ASSERT_TRUE(lineitem.Insert(context.txn_, row).HasValue());
    }
  }
  Run(*database_, context, "ANALYZE;");

  std::string first_plan;
  for (int run = 0; run < 5; ++run) {
    const std::string plan = RowsToExplainText(
        Run(*database_, context, "EXPLAIN " + std::string(kTpchQueries[18])),
        /*strip_timing=*/true);
    const std::vector<Row> rows = Run(*database_, context, kTpchQueries[18]);
    ASSERT_EQ(rows.size(), 1U);
    const double revenue = rows[0][0].IsNumeric()
                               ? rows[0][0].AsNumeric().ToDouble()
                               : rows[0][0].value.double_value;
    EXPECT_NEAR(revenue, 360.0, 1e-6);
    if (run == 0) {
      first_plan = plan;
      EXPECT_NE(plan.find("HashJoin"), std::string::npos) << plan;
      EXPECT_EQ(plan.find("NestedLoopJoin"), std::string::npos) << plan;
    } else {
      EXPECT_EQ(plan, first_plan);
    }
  }
  EXPECT_EQ(context.PreCommit(), Status::kSuccess);
}

TEST_F(SqlEngineTpchTest, TopNDefersOnlyProvenUniqueUnsortedTlcsKeys) {
  {
    auto ctx = database_->BeginContext();
    Run(*database_, ctx,
        "CREATE TABLE dim (id INT64, dup INT64, label STRING)");
    Run(*database_, ctx, "CREATE TABLE fact (k INT64, amount INT64)");
    auto dim = ctx.GetTable("dim").MoveValue();
    for (int64_t i = 128; i >= 1; --i) {
      ASSERT_TRUE(
          dim->Insert(ctx.txn_, Row({Value(i), Value(i == 2 ? 3 : i),
                                     Value("name" + std::to_string(i))}))
              .HasValue());
    }
    Run(*database_, ctx,
        "INSERT INTO fact VALUES (3, 7), (3, 11), (2, 14), (1, 5)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    auto ctx = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(ctx, "dim"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  auto ctx = database_->BeginContext();
  const auto file = ctx.GetTable("dim").MoveValue()->GetBackingTlcsStore();
  ASSERT_NE(file, nullptr);
  ASSERT_FALSE(file->ColumnSynopses()[0].is_unique_nonnull);
  auto sql = [](const std::string& key) {
    return "SELECT " + key +
           ", label, SUM(amount) AS revenue FROM dim, fact "
           "WHERE " +
           key + " = k GROUP BY " + key + ", label ORDER BY revenue DESC, " +
           key + " ASC LIMIT 2";
  };

  const auto good_plan =
      RowsToExplainText(Run(*database_, ctx, "EXPLAIN " + sql("id")));
  const auto bad_plan =
      RowsToExplainText(Run(*database_, ctx, "EXPLAIN " + sql("dup")));
  const auto rows = Run(*database_, ctx, sql("id"));
  const auto duplicates = Run(*database_, ctx, sql("dup"));

  EXPECT_NE(good_plan.find("TopN (limit=2, offset=0)"), std::string::npos)
      << good_plan;
  EXPECT_NE(good_plan.find("HashJoin"), std::string::npos) << good_plan;
  EXPECT_NE(bad_plan.find("TopN (limit=2, offset=0)"), std::string::npos)
      << bad_plan;
  EXPECT_NE(bad_plan.find("HashJoin"), std::string::npos) << bad_plan;
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0],
            Row({Value(int64_t{3}), Value("name3"), Value(int64_t{18})}));
  EXPECT_EQ(rows[1],
            Row({Value(int64_t{2}), Value("name2"), Value(int64_t{14})}));
  ASSERT_EQ(duplicates.size(), 2U);
  EXPECT_EQ(duplicates[0][2], Value(int64_t{18}));
  EXPECT_EQ(duplicates[1][2], Value(int64_t{18}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(SqlEngineTpchTest,
       Q10LateMaterializationLazyTlcsStaysBoundedUnderTightColumnarCache) {
  {
    TransactionContext ctx = database_->BeginContext();
    Run(*database_, ctx,
        "CREATE TABLE nation (n_nationkey INT64, n_name STRING, "
        "n_regionkey INT64, n_comment STRING);");
    Run(*database_, ctx,
        "CREATE TABLE customer (c_custkey INT64, c_name STRING, "
        "c_address STRING, c_nationkey INT64, c_phone STRING, "
        "c_acctbal DOUBLE, c_mktsegment STRING, c_comment STRING);");
    Run(*database_, ctx,
        "CREATE TABLE orders (o_orderkey INT64, o_custkey INT64, "
        "o_orderstatus STRING, o_totalprice DOUBLE, o_orderdate DATE, "
        "o_orderpriority STRING, o_clerk STRING, o_shippriority INT64, "
        "o_comment STRING);");
    Run(*database_, ctx,
        "CREATE TABLE lineitem (l_orderkey INT64, l_partkey INT64, "
        "l_suppkey INT64, l_linenumber INT64, l_quantity DOUBLE, "
        "l_extendedprice DOUBLE, l_discount DOUBLE, l_tax DOUBLE, "
        "l_returnflag STRING, l_linestatus STRING, l_shipdate DATE, "
        "l_commitdate DATE, l_receiptdate DATE, l_shipinstruct STRING, "
        "l_shipmode STRING, l_comment STRING);");
    auto nation = ctx.GetTable("nation").MoveValue();
    auto customer = ctx.GetTable("customer").MoveValue();
    auto orders = ctx.GetTable("orders").MoveValue();
    auto lineitem = ctx.GetTable("lineitem").MoveValue();
    for (int64_t n = 0; n < 25; ++n) {
      ASSERT_TRUE(
          nation
              ->Insert(ctx.txn_,
                       Row({Value(n), Value("NATION_" + std::to_string(n)),
                            Value(n % 5), Value("comment")}))
              .HasValue());
    }
    const std::string addr_pad(40, 'A');
    const std::string comment_pad(100, 'C');
    constexpr int64_t kCustomers = 40000;
    for (int64_t c = 1; c <= kCustomers; ++c) {
      ASSERT_TRUE(
          customer
              ->Insert(
                  ctx.txn_,
                  Row({Value(c), Value("Customer#" + std::to_string(c)),
                       Value(addr_pad + "_" + std::to_string(c)), Value(c % 25),
                       Value("10-123-" + std::to_string(c % 10000)),
                       Value(static_cast<double>(c % 1000)), Value("BUILDING"),
                       Value(comment_pad + "_" + std::to_string(c))}))
              .HasValue());
    }
    constexpr int64_t kOrders = 40000;
    const Value match_date = Value::Date("1994-03-15");
    const Value other_date = Value::Date("1995-01-01");
    for (int64_t o = 1; o <= kOrders; ++o) {
      ASSERT_TRUE(
          orders
              ->Insert(ctx.txn_, Row({Value(o), Value((o % kCustomers) + 1),
                                      Value("F"), Value(100.0),
                                      (o % 20 == 0) ? match_date : other_date,
                                      Value("1-URGENT"), Value("Clerk#1"),
                                      Value(int64_t{0}), Value("ok")}))
              .HasValue());
    }
    constexpr int64_t kLineitems = 80000;
    const Value ship_date = Value::Date("1994-04-01");
    for (int64_t l = 1; l <= kLineitems; ++l) {
      const int64_t okey = (l % kOrders) + 1;
      ASSERT_TRUE(
          lineitem
              ->Insert(
                  ctx.txn_,
                  Row({Value(okey), Value(int64_t{1}), Value(int64_t{1}),
                       Value(int64_t{1}), Value(10.0),
                       Value(static_cast<double>((l % 500) + 100)), Value(0.05),
                       Value(0.02), Value((l % 3 == 0) ? "R" : "A"), Value("F"),
                       ship_date, ship_date, ship_date, Value("NONE"),
                       Value("AIR"), Value("ok")}))
              .HasValue());
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  for (const char* tbl : {"nation", "customer", "orders", "lineitem"}) {
    TransactionContext ctx = database_->BeginContext();
    ASSERT_EQ(database_->CompactTableToTlcs(ctx, tbl), Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = database_->BeginContext();
    Run(*database_, ctx, "ANALYZE;");
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  const std::string q10_sql =
      "SELECT c_custkey, c_name, "
      "       sum(l_extendedprice * (1 - l_discount)) AS revenue, "
      "       c_acctbal, n_name, c_address, c_phone, c_comment "
      "FROM customer, orders, lineitem, nation "
      "WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey "
      "  AND o_orderdate >= DATE '1994-02-01' "
      "  AND o_orderdate < DATE '1994-05-01' "
      "  AND l_returnflag = 'R' AND c_nationkey = n_nationkey "
      "GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, "
      "         c_address, c_comment "
      "ORDER BY revenue DESC, c_custkey ASC LIMIT 20";

  std::string plan;
  std::vector<Row> lazy_rows;
  size_t query_used_after_lazy = 0;
  {
    auto& budget = ProcessMemoryBudget::Global();
    const size_t previous = budget.ColumnarPoolLimit();
    const ScopeExit restore(
        [&] { budget.SetColumnarPoolLimitForTest(previous); });
    budget.SetColumnarPoolLimitForTest(size_t{4} << 20);
    TransactionContext ro = database_->BeginReadOnlyContext();
    plan = RowsToExplainText(Run(*database_, ro, "EXPLAIN " + q10_sql));
    lazy_rows = Run(*database_, ro, q10_sql);
    query_used_after_lazy = ProcessMemoryBudget::Global().QueryUsed();
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  std::vector<Row> baseline_rows;
  {
    TransactionContext ro = database_->BeginReadOnlyContext();
    baseline_rows = Run(*database_, ro, q10_sql);
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }

  EXPECT_NE(plan.find("TopN (limit=20, offset=0)"), std::string::npos) << plan;
  EXPECT_NE(plan.find("GroupAgg"), std::string::npos) << plan;
  EXPECT_EQ(lazy_rows.size(), 20U);
  EXPECT_EQ(lazy_rows, baseline_rows);
  EXPECT_LT(query_used_after_lazy, size_t{4} << 20);
}

}  // namespace
}  // namespace tinylamb
