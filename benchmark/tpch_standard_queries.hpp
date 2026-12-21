/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_BENCHMARK_TPCH_STANDARD_QUERIES_HPP
#define TINYLAMB_BENCHMARK_TPCH_STANDARD_QUERIES_HPP

#include <array>
#include <cstddef>
#include <string>
#include <string_view>

#include "benchmark/tpch_queries.hpp"

namespace tinylamb {

// Opt-in standard TPC-H DDL (GoogleSQL types, matching the 8-table topological
// parent-before-child order of Tables() in benchmark/tpch_benchmark.cpp).
//
// Compared with the default unconstrained DDL in tpch_benchmark.cpp (kept
// unchanged for historical comparability), this variant declares:
//   - NOT NULL on all 61 columns (TPC-H data contains no NULLs; note legacy
//     dbgen dss.ddl omits NOT NULL on r_comment and n_comment).
//   - PRIMARY KEY on all 8 tables (single-column on 6, composite on partsupp
//     and lineitem).
//   - All 7 single-column FOREIGN KEY constraints from TPC-H clause 1.4.2.5.
//
// Known engine gap (NOT silently weakened with NOT ENFORCED or non-spec
// single-column FKs): TPC-H clause 1.4.2.5 also specifies the composite FK
//   FOREIGN KEY (l_partkey, l_suppkey)
//     REFERENCES partsupp(ps_partkey, ps_suppkey)
// on lineitem. tinylamb currently rejects multi-column FOREIGN KEY constraints
// in query/googlesql_ast_visitor_dml.cpp ("multi-column FOREIGN KEY is not
// supported"), so that single constraint is omitted here and tracked by
// benchmark/tpch_standard_test.cpp.
//
// Note: tinylamb_tpch_benchmark's bulk loader calls Table::Insert directly,
// which enforces NOT NULL and PRIMARY KEY unique indexes; FOREIGN KEY
// referential checks live in executor/foreign_key.* (SQL DML).
inline constexpr std::array<std::string_view, 8> kTpchStandardDdl = {
    R"sql(CREATE TABLE region (
      r_regionkey INT64 NOT NULL PRIMARY KEY,
      r_name STRING NOT NULL,
      r_comment STRING NOT NULL);)sql",
    R"sql(CREATE TABLE nation (
      n_nationkey INT64 NOT NULL PRIMARY KEY,
      n_name STRING NOT NULL,
      n_regionkey INT64 NOT NULL,
      n_comment STRING NOT NULL,
      FOREIGN KEY (n_regionkey) REFERENCES region(r_regionkey));)sql",
    R"sql(CREATE TABLE supplier (
      s_suppkey INT64 NOT NULL PRIMARY KEY,
      s_name STRING NOT NULL,
      s_address STRING NOT NULL,
      s_nationkey INT64 NOT NULL,
      s_phone STRING NOT NULL,
      s_acctbal NUMERIC NOT NULL,
      s_comment STRING NOT NULL,
      FOREIGN KEY (s_nationkey) REFERENCES nation(n_nationkey));)sql",
    R"sql(CREATE TABLE customer (
      c_custkey INT64 NOT NULL PRIMARY KEY,
      c_name STRING NOT NULL,
      c_address STRING NOT NULL,
      c_nationkey INT64 NOT NULL,
      c_phone STRING NOT NULL,
      c_acctbal NUMERIC NOT NULL,
      c_mktsegment STRING NOT NULL,
      c_comment STRING NOT NULL,
      FOREIGN KEY (c_nationkey) REFERENCES nation(n_nationkey));)sql",
    R"sql(CREATE TABLE part (
      p_partkey INT64 NOT NULL PRIMARY KEY,
      p_name STRING NOT NULL,
      p_mfgr STRING NOT NULL,
      p_brand STRING NOT NULL,
      p_type STRING NOT NULL,
      p_size INT64 NOT NULL,
      p_container STRING NOT NULL,
      p_retailprice NUMERIC NOT NULL,
      p_comment STRING NOT NULL);)sql",
    R"sql(CREATE TABLE partsupp (
      ps_partkey INT64 NOT NULL,
      ps_suppkey INT64 NOT NULL,
      ps_availqty INT64 NOT NULL,
      ps_supplycost NUMERIC NOT NULL,
      ps_comment STRING NOT NULL,
      PRIMARY KEY (ps_partkey, ps_suppkey),
      FOREIGN KEY (ps_partkey) REFERENCES part(p_partkey),
      FOREIGN KEY (ps_suppkey) REFERENCES supplier(s_suppkey));)sql",
    R"sql(CREATE TABLE orders (
      o_orderkey INT64 NOT NULL PRIMARY KEY,
      o_custkey INT64 NOT NULL,
      o_orderstatus STRING NOT NULL,
      o_totalprice NUMERIC NOT NULL,
      o_orderdate DATE NOT NULL,
      o_orderpriority STRING NOT NULL,
      o_clerk STRING NOT NULL,
      o_shippriority INT64 NOT NULL,
      o_comment STRING NOT NULL,
      FOREIGN KEY (o_custkey) REFERENCES customer(c_custkey));)sql",
    R"sql(CREATE TABLE lineitem (
      l_orderkey INT64 NOT NULL,
      l_partkey INT64 NOT NULL,
      l_suppkey INT64 NOT NULL,
      l_linenumber INT64 NOT NULL,
      l_quantity NUMERIC NOT NULL,
      l_extendedprice NUMERIC NOT NULL,
      l_discount NUMERIC NOT NULL,
      l_tax NUMERIC NOT NULL,
      l_returnflag STRING NOT NULL,
      l_linestatus STRING NOT NULL,
      l_shipdate DATE NOT NULL,
      l_commitdate DATE NOT NULL,
      l_receiptdate DATE NOT NULL,
      l_shipinstruct STRING NOT NULL,
      l_shipmode STRING NOT NULL,
      l_comment STRING NOT NULL,
      PRIMARY KEY (l_orderkey, l_linenumber),
      FOREIGN KEY (l_orderkey) REFERENCES orders(o_orderkey));)sql",
};

// Opt-in standard TPC-H query set (GoogleSQL dialect).
//
// Reuses kTpchBenchmarkQueries verbatim for Q1-Q18 and Q22 (preserving the
// exact same substitution parameters for apples-to-apples comparison; Q15 keeps
// the single-statement WITH revenue CTE form), and restores the unmodified
// TPC-H SQL shapes for the three queries hand-rewritten in tpch_queries.hpp:
//   - Q19: removes the duplicated outer `p_partkey = l_partkey AND (...)`.
//   - Q20: restores `ps_partkey IN (SELECT p_partkey FROM part ...)` instead of
//          the `selected_parts` derived-table join.
//   - Q21: restores correlated `EXISTS` / `NOT EXISTS` over lineitem instead of
//          the `multi` / `only_late` COUNT(DISTINCT l_suppkey) derived tables.
inline constexpr std::array<std::string_view, 22> kTpchStandardQueries = {
    kTpchBenchmarkQueries[0],
    kTpchBenchmarkQueries[1],
    kTpchBenchmarkQueries[2],
    kTpchBenchmarkQueries[3],
    kTpchBenchmarkQueries[4],
    kTpchBenchmarkQueries[5],
    kTpchBenchmarkQueries[6],
    kTpchBenchmarkQueries[7],
    kTpchBenchmarkQueries[8],
    kTpchBenchmarkQueries[9],
    kTpchBenchmarkQueries[10],
    kTpchBenchmarkQueries[11],
    kTpchBenchmarkQueries[12],
    kTpchBenchmarkQueries[13],
    kTpchBenchmarkQueries[14],
    kTpchBenchmarkQueries[15],
    kTpchBenchmarkQueries[16],
    kTpchBenchmarkQueries[17],
    R"sql(SELECT sum(l_extendedprice * (1 - l_discount)) AS revenue
      FROM lineitem, part WHERE
      (p_partkey = l_partkey AND p_brand = 'Brand#53'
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
        AND l_shipinstruct = 'DELIVER IN PERSON');)sql",
    R"sql(SELECT s_name, s_address FROM supplier, nation
      WHERE s_suppkey IN
        (SELECT ps_suppkey FROM partsupp
         WHERE ps_partkey IN
           (SELECT p_partkey FROM part WHERE p_name LIKE 'tan%')
         AND ps_availqty >
           (SELECT 0.5 * sum(l_quantity) FROM lineitem
            WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey
            AND l_shipdate >= date '1996-01-01'
            AND l_shipdate < date_add(date '1996-01-01', INTERVAL 1 year)))
      AND s_nationkey = n_nationkey AND n_name = 'PERU' ORDER BY s_name;)sql",
    R"sql(SELECT s_name, COUNT(*) AS numwait
      FROM supplier, lineitem l1, orders, nation
      WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey
      AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate
      AND EXISTS
        (SELECT * FROM lineitem l2
         WHERE l2.l_orderkey = l1.l_orderkey
         AND l2.l_suppkey <> l1.l_suppkey)
      AND NOT EXISTS
        (SELECT * FROM lineitem l3
         WHERE l3.l_orderkey = l1.l_orderkey
         AND l3.l_suppkey <> l1.l_suppkey
         AND l3.l_receiptdate > l3.l_commitdate)
      AND s_nationkey = n_nationkey AND n_name = 'PERU'
      GROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 100;)sql",
    kTpchBenchmarkQueries[21],
};

// TPC-H clause 2.4.11.3: FRACTION = 0.0001 / scale_factor (delegates Q11).
inline std::string TpchStandardQueryText(size_t query_index,
                                         double scale_factor) {
  if (query_index == 10) {
    return TpchBenchmarkQueryText(query_index, scale_factor);
  }
  return std::string(kTpchStandardQueries.at(query_index));
}

}  // namespace tinylamb

#endif  // TINYLAMB_BENCHMARK_TPCH_STANDARD_QUERIES_HPP
