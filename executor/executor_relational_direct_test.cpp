/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/aggregation.hpp"
#include "executor/batch_nested_loop_join.hpp"
#include "executor/columnar_tlcs_scan_executor.hpp"
#include "executor/constant_executor.hpp"
#include "executor/cross_join.hpp"
#include "executor/data_chunk.hpp"
#include "executor/delete.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/executor_base.hpp"
#include "executor/foreign_key.hpp"
#include "executor/full_scan.hpp"
#include "executor/hash_join.hpp"
#include "executor/hash_join_mode.hpp"
#include "executor/insert.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/multi_index_covering_scan.hpp"
#include "executor/parallel_aggregation.hpp"
#include "executor/parallel_index_scan.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/query_memory.hpp"
#include "executor/recursive_cte.hpp"
#include "executor/relational.hpp"
#include "executor/selection.hpp"
#include "executor/selection_vector.hpp"
#include "executor/simd_comparison.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/sort.hpp"
#include "executor/spill_file.hpp"
#include "executor/table_sample.hpp"
#include "executor/topn.hpp"
#include "executor/update.hpp"
#include "executor/window.hpp"
#include "executor/zigzag_join.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/table_sample_spec.hpp"
#include "expression/window_function_expression.hpp"
#include "index/index.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/index_skip_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/minmax_index_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "plan/zigzag_join_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/statement.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

std::vector<Row> DrainExecutor(ExecutorBase* exec) {
  std::vector<Row> out;
  DataChunk chunk;
  while (exec->NextBatch(&chunk, kDefaultVectorSize) != 0) {
    for (size_t i = 0; i < chunk.Size(); ++i) {
      out.push_back(chunk.RowAt(i));
    }
  }
  return out;
}

void ExecSql(SqlEngine& engine, TransactionContext& ctx, std::string_view sql) {
  auto res = engine.Execute(ctx, std::string(sql));
  ASSERT_TRUE(res.HasValue());
  (void)res.Value().Collect();
}

std::shared_ptr<SelectStatement> ParseSelectStmt(std::string_view sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  EXPECT_TRUE(parsed.ok) << parsed.error;
  if (!parsed.ok) {
    return nullptr;
  }
  auto ast_or = GoogleSqlAstParser::Parse(parsed.ast);
  EXPECT_EQ(ast_or.GetStatus(), Status::kSuccess);
  if (!ast_or.HasValue()) {
    return nullptr;
  }
  auto stmt_or = GoogleSqlAstVisitor::Visit(*ast_or.Value(), sql);
  EXPECT_EQ(stmt_or.GetStatus(), Status::kSuccess);
  if (!stmt_or.HasValue()) {
    return nullptr;
  }
  auto stmt = stmt_or.MoveValue();
  auto sel = std::dynamic_pointer_cast<SelectStatement>(
      std::shared_ptr(std::move(stmt)));
  EXPECT_NE(sel, nullptr);
  return sel;
}

TEST(ExecutorRelationalDirectTest,
     OrderedFetchMarketShareQ72AndGroupedCteScalarCoverage) {
  const std::string db_name = "reldir_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  // Setup Q72, Q08 (market share), ordered_fetch, and grouped CTE tables.
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);

    // Ordered fetch + grouped CTE tables.
    ExecSql(engine, ctx,
            "CREATE TABLE of_cust (c_sk INT64 PRIMARY KEY, c_name STRING, "
            "c_tag STRING, c_amt DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE of_fact (f_csk INT64, f_val INT64, f_amt DOUBLE) "
            "USING LSTABLE");
    {
      std::string csql = "INSERT INTO of_cust VALUES ";
      std::string fsql = "INSERT INTO of_fact VALUES ";
      for (int i = 1; i <= 40; ++i) {
        if (i > 1) {
          csql += ",";
          fsql += ",";
        }
        csql += "(" + std::to_string(i) + ", 'name_" + std::to_string(i % 10) +
                "', 'tag_" + std::to_string(i % 5) + "', " +
                std::to_string(i * 2.5) + ")";
        fsql += "(" + std::to_string(i) + ", " + std::to_string(i * 10) + ", " +
                std::to_string(i * 1.5) + ")";
      }
      ExecSql(engine, ctx, csql);
      ExecSql(engine, ctx, fsql);
    }

    // TPC-H Q08 market share schema.
    ExecSql(
        engine, ctx,
        "CREATE TABLE region (r_regionkey INT64 PRIMARY KEY, r_name STRING) "
        "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE nation (n_nationkey INT64 PRIMARY KEY, "
            "n_name STRING, n_regionkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE customer (c_custkey INT64 PRIMARY KEY, "
            "c_nationkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE supplier (s_suppkey INT64 PRIMARY KEY, "
            "s_nationkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE part (p_partkey INT64 PRIMARY KEY, p_type STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE orders (o_orderkey INT64 PRIMARY KEY, "
            "o_custkey INT64, o_orderdate DATE) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE lineitem (l_orderkey INT64, l_partkey INT64, "
            "l_suppkey INT64, l_extendedprice DOUBLE, l_discount DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO region VALUES (1, 'AMERICA'), (2, 'ASIA')");
    ExecSql(engine, ctx,
            "INSERT INTO nation VALUES (10, 'BRAZIL', 1), (11, 'CANADA', 1), "
            "(20, 'JAPAN', 2)");
    ExecSql(engine, ctx, "INSERT INTO customer VALUES (100, 10), (101, 11)");
    ExecSql(engine, ctx,
            "INSERT INTO supplier VALUES (200, 10), (201, 11), (202, 20)");
    ExecSql(engine, ctx,
            "INSERT INTO part VALUES (300, 'ECONOMY ANODIZED STEEL'), "
            "(301, 'STANDARD BRASS')");
    ExecSql(engine, ctx,
            "INSERT INTO orders VALUES (400, 100, DATE '1995-06-01'), "
            "(401, 101, DATE '1996-03-15')");
    ExecSql(engine, ctx,
            "INSERT INTO lineitem VALUES "
            "(400, 300, 200, 1000.0, 0.10), "
            "(401, 300, 201, 2000.0, 0.05), "
            "(400, 300, 202, 500.0, 0.00)");

    // TPC-DS Q72 schema.
    ExecSql(
        engine, ctx,
        "CREATE TABLE item (i_item_sk INT64 PRIMARY KEY, i_item_desc STRING) "
        "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE warehouse (w_warehouse_sk INT64 PRIMARY KEY, "
            "w_warehouse_name STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE date_dim (d_date_sk INT64 PRIMARY KEY, d_date DATE, "
            "d_week_seq INT64, d_year INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE customer_demographics (cd_demo_sk INT64 PRIMARY KEY, "
            "cd_marital_status STRING) USING LSTABLE");
    ExecSql(
        engine, ctx,
        "CREATE TABLE household_demographics (hd_demo_sk INT64 PRIMARY KEY, "
        "hd_buy_potential STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE promotion (p_promo_sk INT64 PRIMARY KEY) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE inventory (inv_date_sk INT64, inv_item_sk INT64, "
            "inv_warehouse_sk INT64, inv_quantity_on_hand INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE catalog_sales (cs_sold_date_sk INT64, "
            "cs_ship_date_sk INT64, cs_bill_cdemo_sk INT64, "
            "cs_bill_hdemo_sk INT64, cs_item_sk INT64, cs_promo_sk INT64, "
            "cs_order_number INT64, cs_quantity INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE catalog_returns (cr_item_sk INT64, "
            "cr_order_number INT64) USING LSTABLE");

    ExecSql(engine, ctx, "INSERT INTO item VALUES (1, 'ItemA'), (2, 'ItemB')");
    ExecSql(engine, ctx, "INSERT INTO warehouse VALUES (1, 'Wh1'), (2, 'Wh2')");
    ExecSql(engine, ctx,
            "INSERT INTO date_dim VALUES "
            "(1, DATE '2000-01-01', 100, 2000), "
            "(2, DATE '2000-01-02', 100, 2000), "
            "(10, DATE '2000-01-15', 102, 2000)");
    ExecSql(engine, ctx,
            "INSERT INTO customer_demographics VALUES (1, 'M'), (2, 'S')");
    ExecSql(engine, ctx,
            "INSERT INTO household_demographics VALUES (1, '>10000'), "
            "(2, '501-1000')");
    ExecSql(engine, ctx, "INSERT INTO promotion VALUES (1), (2)");
    ExecSql(engine, ctx,
            "INSERT INTO inventory VALUES (2, 1, 1, 5), (2, 2, 2, 100)");
    ExecSql(engine, ctx,
            "INSERT INTO catalog_sales VALUES "
            "(1, 10, 1, 1, 1, 1, 500, 10), "
            "(1, 10, 1, 1, 2, NULL, 501, 20)");
    ExecSql(engine, ctx, "INSERT INTO catalog_returns VALUES (1, 500)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    for (std::string_view tbl :
         {"of_cust", "of_fact", "region", "nation", "customer", "supplier",
          "part", "orders", "lineitem", "item", "warehouse", "date_dim",
          "customer_demographics", "household_demographics", "promotion",
          "inventory", "catalog_sales", "catalog_returns"}) {
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, tbl));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             // 1. ordered_fetch single-table LIKE + reverse int cmp + ORDER
             // BY LIMIT.
             "SELECT c_sk, c_name, c_tag FROM of_cust "
             "WHERE c_name LIKE '%me_1%' AND 5 < c_sk AND c_tag != 'tag_0' "
             "ORDER BY c_sk LIMIT 5",
             "SELECT c_sk, c_name FROM of_cust "
             "WHERE c_tag = 'tag_2' AND c_sk <= 30 ORDER BY c_sk DESC LIMIT 3",
             // 2. grouped CTE joins scalar agg fast path (893-963).
             "WITH cte AS (SELECT f.f_csk AS did, SUM(f.f_val) AS s, "
             "             SUM(f.f_amt) AS ds FROM of_fact f GROUP BY f.f_csk) "
             "SELECT COUNT(*), SUM(cte.s + 1), SUM(cte.ds) "
             "FROM cte JOIN of_cust c ON cte.did = c.c_sk",
             // 3. Flat TPC-H Q08 national market share (matched by
             // relational_market_share.cpp).
             "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, "
             "       SUM(CASE WHEN n2.n_name = 'BRAZIL' "
             "                THEN l_extendedprice * (1 - l_discount) "
             "                ELSE 0 END) / "
             "       SUM(l_extendedprice * (1 - l_discount)) AS mkt_share "
             "FROM part, supplier, lineitem, orders, customer, "
             "     nation n1, nation n2, region "
             "WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey "
             "  AND l_orderkey = o_orderkey AND o_custkey = c_custkey "
             "  AND c_nationkey = n1.n_nationkey "
             "  AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA' "
             "  AND s_nationkey = n2.n_nationkey "
             "  AND o_orderdate >= DATE '1995-01-01' "
             "  AND o_orderdate <= DATE '1996-12-31' "
             "  AND p_type = 'ECONOMY ANODIZED STEEL' "
             "GROUP BY EXTRACT(YEAR FROM o_orderdate) ORDER BY o_year",
             // 3b. TPC-DS Q09 scalar bucket preaggregation
             // (relational_preaggregation.cpp:1540-1718).
             "SELECT CASE WHEN (SELECT COUNT(*) FROM of_fact "
             "                  WHERE f_csk >= 1 AND f_csk <= 15) > 0 "
             "            THEN (SELECT AVG(f_amt) FROM of_fact "
             "                  WHERE 1 <= f_csk AND f_csk <= 15) "
             "            ELSE (SELECT SUM(f_amt) FROM of_fact "
             "                  WHERE f_csk >= 16 AND f_csk <= 40) END",
             // 4. TPC-DS Q72 promo return counts.
             "SELECT i_item_desc, w_warehouse_name, d1.d_week_seq, "
             "       SUM(CASE WHEN p_promo_sk IS NULL THEN 1 ELSE 0 END) "
             "           AS no_promo, "
             "       SUM(CASE WHEN p_promo_sk IS NOT NULL THEN 1 ELSE 0 END) "
             "           AS promo, "
             "       COUNT(*) AS total_cnt "
             "FROM catalog_sales "
             "JOIN inventory ON (cs_item_sk = inv_item_sk) "
             "JOIN warehouse ON (w_warehouse_sk = inv_warehouse_sk) "
             "JOIN item ON (i_item_sk = cs_item_sk) "
             "JOIN customer_demographics ON (cs_bill_cdemo_sk = cd_demo_sk) "
             "JOIN household_demographics ON (cs_bill_hdemo_sk = hd_demo_sk) "
             "JOIN date_dim d1 ON (cs_sold_date_sk = d1.d_date_sk) "
             "JOIN date_dim d2 ON (inv_date_sk = d2.d_date_sk) "
             "JOIN date_dim d3 ON (cs_ship_date_sk = d3.d_date_sk) "
             "LEFT OUTER JOIN promotion ON (cs_promo_sk = p_promo_sk) "
             "LEFT OUTER JOIN catalog_returns ON "
             "  (cr_item_sk = cs_item_sk AND cr_order_number = "
             "cs_order_number) "
             "WHERE d1.d_week_seq = d2.d_week_seq "
             "  AND inv_quantity_on_hand < cs_quantity * 2 "
             "  AND d3.d_date > d1.d_date + 5 "
             "  AND hd_buy_potential = '>10000' "
             "  AND d1.d_year = 2000 "
             "  AND cd_marital_status = 'M' "
             "GROUP BY i_item_desc, w_warehouse_name, d1.d_week_seq "
             "ORDER BY total_cnt DESC, i_item_desc, w_warehouse_name, "
             "         d1.d_week_seq LIMIT 10",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      (void)DrainExecutor(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    // Dirty-table Q08 fallback (!part_fast / !cust_fast / row paths in
    // relational_market_share.cpp).
    {
      TransactionContext wctx = db->BeginContext();
      SqlEngine engine(*db);
      ExecSql(engine, wctx,
              "INSERT INTO part VALUES (302, 'ECONOMY ANODIZED STEEL')");
      ExecSql(engine, wctx, "INSERT INTO customer VALUES (102, 10)");
      ExecSql(engine, wctx, "INSERT INTO supplier VALUES (203, 10)");
      auto stmt = ParseSelectStmt(
          "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, "
          "       SUM(CASE WHEN n2.n_name = 'BRAZIL' "
          "                THEN l_extendedprice * (1 - l_discount) "
          "                ELSE 0 END) / "
          "       SUM(l_extendedprice * (1 - l_discount)) AS mkt_share "
          "FROM part, supplier, lineitem, orders, customer, "
          "     nation n1, nation n2, region "
          "WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey "
          "  AND l_orderkey = o_orderkey AND o_custkey = c_custkey "
          "  AND c_nationkey = n1.n_nationkey "
          "  AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA' "
          "  AND s_nationkey = n2.n_nationkey "
          "  AND o_orderdate >= DATE '1995-01-01' "
          "  AND o_orderdate <= DATE '1996-12-31' "
          "  AND p_type = 'ECONOMY ANODIZED STEEL' "
          "GROUP BY EXTRACT(YEAR FROM o_orderdate) ORDER BY o_year");
      ASSERT_NE(stmt, nullptr);
      RelationalExecutor rel(wctx, stmt);
      EXPECT_FALSE(DrainExecutor(&rel).empty());
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorRelationalDirectTest, UpdateEdgeCasesAndBnljOomCoverage) {
  const std::string db_name = "upd_bnlj_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE u_pk (id INT64 PRIMARY KEY, val STRING)");
    ExecSql(engine, ctx,
            "INSERT INTO u_pk VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 1. Update invalid RowPosition from ConstantExecutor + duplicate PK failure
  // + clean PK swap.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, upk, db->GetTable(ctx, "u_pk"));

    // ConstantExecutor emits invalid RowPosition -> Update rejects cleanly.
    Update bad_pos(ctx.txn_, &upk,
                   std::make_shared<ConstantExecutor>(
                       std::vector<Row>{Row({Value(10), Value("x")})}),
                   -1, true);
    (void)DrainExecutor(&bad_pos);
    EXPECT_NE(bad_pos.GetStatus(), Status::kSuccess);

    // Duplicate PK attempt: change id=1 -> id=2 while id=2 stays.
    std::vector<NamedExpression> dup_proj = {
        NamedExpression("id", ConstantValueExp(Value(int64_t{2}))),
        NamedExpression("val", ColumnValueExp(ColumnName("val"))),
    };
    Update dup_upd(
        ctx.txn_, &upk,
        std::make_shared<Projection>(dup_proj, upk.GetSchema(),
                                     std::make_shared<FullScan>(ctx.txn_, upk)),
        -1, true);
    (void)DrainExecutor(&dup_upd);
    EXPECT_NE(dup_upd.GetStatus(), Status::kSuccess);

    // Statement-end PK update: shift ids by +100 so in-place unique index
    // updates do not collide mid-scan.
    std::vector<NamedExpression> swap_proj = {
        NamedExpression(
            "id", BinaryExpressionExp(ColumnValueExp(ColumnName("id")),
                                      BinaryOperation::kAdd,
                                      ConstantValueExp(Value(int64_t{100})))),
        NamedExpression("val", ColumnValueExp(ColumnName("val"))),
    };
    Update swap_upd(
        ctx.txn_, &upk,
        std::make_shared<Projection>(swap_proj, upk.GetSchema(),
                                     std::make_shared<FullScan>(ctx.txn_, upk)),
        -1, true);
    (void)DrainExecutor(&swap_upd);
    EXPECT_EQ(swap_upd.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 2. BatchNestedLoopJoin left-outer + disjunctive residual + tiny memory
  // budget OOM.
  {
    const Schema ls(
        "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    const Schema rs(
        "r", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
    const Schema comb = ls + rs;
    std::vector<Row> lrows = {
        Row({Value(1), Value(10)}),
        Row({Value(2), Value(20)}),
        Row({Value(99), Value(99)}),
    };
    std::vector<Row> rrows;
    rrows.reserve(30);
    for (int i = 0; i < 30; ++i) {
      rrows.push_back(Row({Value(i % 5), Value(i * 10)}));
    }
    Expression disj = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "a")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("r", "x"))),
        BinaryOperation::kOr,
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "b")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("r", "y"))));
    BatchNestedLoopJoin bnlj(std::make_shared<ConstantExecutor>(lrows), ls,
                             std::make_shared<ConstantExecutor>(rrows), rs,
                             disj, JoinKind::kLeftOuter, 2);
    std::ostringstream oss;
    bnlj.Dump(oss, 0);
    bnlj.Explain(oss, 0);
    EXPECT_FALSE(DrainExecutor(&bnlj).empty());

    struct BudgetGuard {
      size_t prev{QueryMemoryBudget::Global().Limit()};
      BudgetGuard() = default;
      BudgetGuard(const BudgetGuard&) = delete;
      BudgetGuard& operator=(const BudgetGuard&) = delete;
      BudgetGuard(BudgetGuard&&) = delete;
      BudgetGuard& operator=(BudgetGuard&&) = delete;
      ~BudgetGuard() { QueryMemoryBudget::Global().ResetForTest(prev); }
    } guard;
    QueryMemoryBudget::Global().ResetForTest(64);
    BatchNestedLoopJoin bnlj_oom(std::make_shared<ConstantExecutor>(lrows), ls,
                                 std::make_shared<ConstantExecutor>(rrows), rs,
                                 disj, JoinKind::kInner, 2);
    (void)DrainExecutor(&bnlj_oom);
    EXPECT_NE(bnlj_oom.GetStatus(), Status::kSuccess);
  }

  // 3. WindowExecutor partitioned spill (DrainIntoSpills window.cpp:199-310)
  // and SkipScanDistinct with residual filter & unbounded composite keys.
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx, "CREATE TABLE sk_tbl (a INT64, b INT64, c STRING)");
    ExecSql(engine, ctx, "CREATE INDEX idx_ab ON sk_tbl (a, b)");
    ExecSql(engine, ctx,
            "INSERT INTO sk_tbl VALUES (NULL, 1, 'n'), (1, 10, 'x'), "
            "(1, 20, 'y'), (2, 10, 'x'), (2, 30, 'z')");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, sk, db->GetTable(ro, "sk_tbl"));
    Expression res_pred = BinaryExpressionExp(ColumnValueExp(ColumnName("c")),
                                              BinaryOperation::kNotEquals,
                                              ConstantValueExp(Value("y")));
    for (bool asc : {true, false}) {
      SkipScanDistinct skip(ro.txn_, sk, sk.GetIndex(0), Value(), Value(), asc,
                            res_pred, sk.GetSchema());
      auto out = DrainExecutor(&skip);
      EXPECT_FALSE(out.empty());
    }

    // WindowExecutor partitioned spill under 64B memory budget.
    const Schema ws(
        "w", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
    std::vector<Row> wrows;
    wrows.reserve(60);
    for (int i = 0; i < 60; ++i) {
      wrows.push_back(Row({Value(int64_t{i % 6}), Value(int64_t{i})}));
    }
    auto wcall = std::make_shared<WindowFunctionCallExpression>();
    wcall->function = "SUM";
    wcall->args = {ColumnValueExp(ColumnName("v"))};
    wcall->partition_by = {ColumnValueExp(ColumnName("p"))};
    WindowOrderTerm wt;
    wt.expression = ColumnValueExp(ColumnName("v"));
    wt.ascending = true;
    wcall->order_by = {wt};
    WindowExecutor win_spill(
        ro, std::make_shared<ConstantExecutor>(wrows),
        ws + Schema("", {Column("$win0", ValueType::kInt64)}),
        {NamedExpression("$win0", Expression(wcall))},
        WindowExecutor::Options{.memory_budget_bytes = 64,
                                .spill_partition_count = 4});
    std::ostringstream woss;
    win_spill.Explain(woss, 0);
    win_spill.Dump(woss, 0);
    auto wout = DrainExecutor(&win_spill);
    EXPECT_EQ(win_spill.GetStatus(), Status::kSuccess);
    EXPECT_EQ(wout.size(), 60U);
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorRelationalDirectTest,
     ParallelIndexSpillUpdateInsertDeleteAndScalarBucketCoverage) {
  const std::string db_name = "pidx_spill_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE pidx_t (k INT64 PRIMARY KEY, pad STRING)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, pt, db->GetTable(ctx, "pidx_t"));
      const std::string pstr(200, 'k');
      for (int i = 0; i < 400; ++i) {
        ASSERT_SUCCESS(pt.Insert(ctx.txn_, Row({Value(int64_t{i}),
                                                Value(std::string(pstr))}))
                           .GetStatus());
      }
    }

    ExecSql(engine, ctx,
            "CREATE TABLE sp_par (pk INT64 PRIMARY KEY, fk INT64, pad STRING)");
    ExecSql(engine, ctx, "CREATE TABLE sp_ch (cid INT64 PRIMARY KEY, p INT64)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, par, db->GetTable(ctx, "sp_par"));
      ASSIGN_OR_ASSERT_FAIL(Table, ch, db->GetTable(ctx, "sp_ch"));
      const std::string pstr(120, 'u');
      for (int i = 0; i < 320; ++i) {
        ASSERT_SUCCESS(
            par.Insert(ctx.txn_, Row({Value(int64_t{i}), Value(int64_t{i}),
                                      Value(std::string(pstr))}))
                .GetStatus());
        ASSERT_SUCCESS(ch.Insert(ctx.txn_, Row({Value(int64_t{i}),
                                                Value(int64_t{319 - i})}))
                           .GetStatus());
      }
    }

    ExecSql(engine, ctx, "CREATE TABLE q9_reason (r_sk INT64 PRIMARY KEY)");
    ExecSql(engine, ctx, "INSERT INTO q9_reason VALUES (1)");
    ExecSql(engine, ctx,
            "CREATE TABLE ss_bkt (ss_qty INT64, ss_amt DOUBLE, ss_net DOUBLE) "
            "USING LSTABLE");
    {
      std::string sql = "INSERT INTO ss_bkt VALUES ";
      for (int i = 1; i <= 40; ++i) {
        if (i > 1) {
          sql += ",";
        }
        sql += "(" + std::to_string(i) + ", " + std::to_string(i * 1.5) + ", " +
               std::to_string(i * 2.5) + ")";
      }
      ExecSql(engine, ctx, sql);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ss_bkt"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 1. Multi-morsel ParallelIndexScan (asc/desc + small batch + early cancel).
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, pt, db->GetTable(ro, "pidx_t"));
    const Index& idx = pt.GetIndex(0);
    for (bool asc : {true, false}) {
      ParallelIndexScan pis(ro.txn_, pt, idx, {}, {}, asc, 3, 1);
      std::ostringstream oss;
      pis.Dump(oss, 0);
      size_t count = 0;
      DataChunk chunk;
      while (pis.NextBatch(&chunk, 7) != 0) {
        count += chunk.Size();
      }
      EXPECT_EQ(pis.GetStatus(), Status::kSuccess);
      EXPECT_EQ(count, 400U);
    }
    {
      ParallelIndexScan pis_cancel(ro.txn_, pt, idx, {}, {}, true, 3, 1);
      DataChunk one;
      (void)pis_cancel.NextBatch(&one, 3);
    }

    // 2. TPC-DS Q09 scalar buckets (relational_preaggregation.cpp:1280-1718).
    auto q9 = ParseSelectStmt(
        "SELECT "
        "  CASE WHEN (SELECT COUNT(*) FROM ss_bkt "
        "             WHERE ss_qty >= 1 AND ss_qty <= 20) > 10 "
        "       THEN (SELECT AVG(ss_amt) FROM ss_bkt "
        "             WHERE 1.0 + 0.0 <= ss_qty AND ss_qty <= 10.0 * 2.0) "
        "       ELSE (SELECT AVG(ss_net) FROM ss_bkt "
        "             WHERE ss_qty >= 1 AND ss_qty <= 20) END AS b1 "
        "FROM q9_reason WHERE r_sk = 1");
    ASSERT_NE(q9, nullptr);
    RelationalExecutor rel(ro, q9);
    auto q9_rows = DrainExecutor(&rel);
    EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
    EXPECT_EQ(q9_rows.size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 3. Spilled SpillablePendingUpdateList + FindReferencedParentKey + Insert
  // kUpsert with upsert_offsets & error.
  {
    ForeignKeyCounts::SetBudgetBytesForTest(2048);
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, par, db->GetTable(ctx, "sp_par"));
      ASSIGN_OR_ASSERT_FAIL(Table, ch, db->GetTable(ctx, "sp_ch"));

      // Update fk column across 320 rows keeping same fk set (identity
      // rewrite), triggering SpillablePendingUpdateList spill AND
      // FindReferencedParentKey!
      std::vector<NamedExpression> id_proj = {
          NamedExpression("pk", ColumnValueExp(ColumnName("pk"))),
          NamedExpression("fk", ColumnValueExp(ColumnName("fk"))),
          NamedExpression("pad", ConstantValueExp(Value("updated_pad_string"))),
      };
      Update upd_spill(
          ctx.txn_, &par,
          std::make_shared<Projection>(
              id_proj, par.GetSchema(),
              std::make_shared<FullScan>(ctx.txn_, par)),
          -1, true, {},
          {ReferencedByCheck{
              .child = &ch, .child_offset = 1, .parent_offset = 1}});
      (void)DrainExecutor(&upd_spill);
      EXPECT_EQ(upd_spill.GetStatus(), Status::kSuccess);

      // Direct Insert kUpsert with upsert_offsets={1} and bad offset {99}.
      std::vector<Row> ups = {
          Row({Value(int64_t{5}), Value(int64_t{5}), Value("x")})};
      Insert ins_ups(
          ctx.txn_, &par, std::make_shared<ConstantExecutor>(ups),
          InsertExecutionMode::kUpsert, true, {1}, -1,
          {ForeignKeyCheck{
              .child_offset = 1, .parent = &par, .parent_offset = 0}},
          {});
      (void)DrainExecutor(&ins_ups);
      EXPECT_EQ(ins_ups.GetStatus(), Status::kSuccess);

      Insert ins_bad_off(ctx.txn_, &par,
                         std::make_shared<ConstantExecutor>(ups),
                         InsertExecutionMode::kUpsert, true, {99}, -1);
      (void)DrainExecutor(&ins_bad_off);
      EXPECT_NE(ins_bad_off.GetStatus(), Status::kSuccess);

      // Spilled Delete with ReferencedByCheck violating sp_ch.
      DeleteExecutor del_spill(
          ctx.txn_, par, std::make_shared<FullScan>(ctx.txn_, par), -1,
          {ReferencedByCheck{
              .child = &ch, .child_offset = 1, .parent_offset = 1}});
      (void)DrainExecutor(&del_spill);
      EXPECT_NE(del_spill.GetStatus(), Status::kSuccess);
    }
    ForeignKeyCounts::SetBudgetBytesForTest(0);
  }
}

TEST(ExecutorRelationalDirectTest,
     HashJoinPipelinePlansAggJitAndFkSpillCoverage) {
  // 1. AggregationExecutor JIT unchecked sum (no nulls), masked sum (nulls),
  // checked sum + overflow, and Double/VarChar ParallelAggregationExecutor.
  {
    const Schema s("a", {Column("x", ValueType::kInt64)});
    std::vector<Row> clean_rows;
    std::vector<Row> null_rows;
    for (int i = 1; i <= 40; ++i) {
      clean_rows.push_back(Row({Value(int64_t{i})}));
      null_rows.push_back(i % 5 == 0 ? Row({Value()})
                                     : Row({Value(int64_t{i})}));
    }
    NamedExpression sum_x(
        "s", AggregateExpressionExp(AggregationType::kSum,
                                    ColumnValueExp(ColumnName("x")), false));
    AggregationExecutor agg_clean(
        std::make_shared<ConstantExecutor>(clean_rows), s, {sum_x}, 0);
    auto rc = DrainExecutor(&agg_clean);
    ASSERT_EQ(rc.size(), 1U);
    EXPECT_EQ(rc[0][0].value.int_value, 820);

    AggregationExecutor agg_mask(std::make_shared<ConstantExecutor>(null_rows),
                                 s, {sum_x}, 0);
    auto rm = DrainExecutor(&agg_mask);
    ASSERT_EQ(rm.size(), 1U);

    // Multi-batch checked SUM overflow (MAX then +5).
    std::vector<Row> ov1 = {Row({Value(std::numeric_limits<int64_t>::max())})};
    std::vector<Row> ov2 = {Row({Value(int64_t{5})})};
    std::vector<Row> ov_all = {ov1[0], ov2[0]};
    AggregationExecutor agg_ov(std::make_shared<ConstantExecutor>(ov_all), s,
                               {sum_x}, 0);
    (void)DrainExecutor(&agg_ov);
    EXPECT_NE(agg_ov.GetStatus(), Status::kSuccess);

    // Non-TLCS ParallelAggregationExecutor worker=3 across
    // Int64/Double/VarChar.
    const Schema ms(
        "m", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
              Column("v", ValueType::kVarChar)});
    std::vector<Row> mrows;
    for (int i = 0; i < 80; ++i) {
      if (i % 10 == 0) {
        mrows.push_back(Row({Value(), Value(), Value()}));
      } else {
        mrows.push_back(Row({Value(int64_t{i}), Value(i * 0.5),
                             Value("v_" + std::to_string(i % 11))}));
      }
    }
    mrows.push_back(
        Row({Value(1), Value(std::numeric_limits<double>::quiet_NaN()),
             Value("nan")}));
    std::vector<NamedExpression> maggs = {
        NamedExpression("mn_i", AggregateExpressionExp(
                                    AggregationType::kMin,
                                    ColumnValueExp(ColumnName("i")), false)),
        NamedExpression("mx_d", AggregateExpressionExp(
                                    AggregationType::kMax,
                                    ColumnValueExp(ColumnName("d")), false)),
        NamedExpression("sm_d", AggregateExpressionExp(
                                    AggregationType::kSum,
                                    ColumnValueExp(ColumnName("d")), false)),
        NamedExpression("av_i", AggregateExpressionExp(
                                    AggregationType::kAvg,
                                    ColumnValueExp(ColumnName("i")), false)),
        NamedExpression("cn_v", AggregateExpressionExp(
                                    AggregationType::kCount,
                                    ColumnValueExp(ColumnName("v")), false)),
    };
    ParallelAggregationExecutor pagg(std::make_shared<ConstantExecutor>(mrows),
                                     ms, std::move(maggs), 3);
    EXPECT_EQ(DrainExecutor(&pagg).size(), 1U);
  }

  // 2. HashJoin kHybrid reactive spill + multi-key + all JoinKinds + residual
  // error.
  {
    struct BudgetGuard {
      size_t prev{QueryMemoryBudget::Global().Limit()};
      BudgetGuard() = default;
      BudgetGuard(const BudgetGuard&) = delete;
      BudgetGuard& operator=(const BudgetGuard&) = delete;
      BudgetGuard(BudgetGuard&&) = delete;
      BudgetGuard& operator=(BudgetGuard&&) = delete;
      ~BudgetGuard() { QueryMemoryBudget::Global().ResetForTest(prev); }
    } guard;
    QueryMemoryBudget::Global().ResetForTest(2048);

    const Schema ls(
        "l", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kDouble),
              Column("p", ValueType::kVarChar)});
    const Schema rs(
        "r", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
              Column("p", ValueType::kVarChar)});
    const std::string pad(128, 'h');
    std::vector<Row> lrows;
    std::vector<Row> rrows;
    lrows.push_back(Row({Value(), Value(1.0), Value(std::string(pad))}));
    rrows.push_back(Row({Value(), Value(1), Value(std::string(pad))}));
    for (int i = 0; i < 45; ++i) {
      lrows.push_back(
          Row({Value(int64_t{i % 20}), Value(static_cast<double>(i % 5)),
               Value(pad + std::to_string(i))}));
      rrows.push_back(Row({Value(int64_t{i % 15}), Value(int64_t{i % 5}),
                           Value(pad + std::to_string(i))}));
    }
    for (JoinKind jk :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
          JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti,
          JoinKind::kSingle, JoinKind::kMark, JoinKind::kNullAwareAnti}) {
      HashJoin hj(
          std::make_shared<ConstantExecutor>(lrows), std::vector<slot_t>{0, 1},
          std::make_shared<ConstantExecutor>(rrows), std::vector<slot_t>{0, 1},
          HashJoinMode::kHybrid, jk, 2, 3, 3, 4);
      std::ostringstream hoss;
      hj.Dump(hoss, 0);
      hj.Explain(hoss, 0);
      (void)DrainExecutor(&hj);
    }
    // Residual divide-by-zero error wrapped over HashJoin.
    Expression bad_res = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k1")),
                            BinaryOperation::kDivide,
                            ConstantValueExp(Value(int64_t{0}))),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    auto hj_inner = std::make_shared<HashJoin>(
        std::make_shared<ConstantExecutor>(lrows), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(rrows), std::vector<slot_t>{0},
        HashJoinMode::kInMemory, JoinKind::kInner, 2, 3, 3, 4);
    Selection hj_err(bad_res, ls + rs, hj_inner);
    (void)DrainExecutor(&hj_err);
    EXPECT_NE(hj_err.GetStatus(), Status::kSuccess);
  }

  // 3. DB tests: self-ref FK spilled FindReferencedParentKey (both candidate &
  // ignore sorters), two-level ForeignKeyCounts string keys, Insert duplicate-
  // in-batch kUpsert vacating key, and PipelineLowering over all remaining
  // Plan nodes.
  const std::string db_name = "pipe_fk2_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE self_fk (pk INT64 PRIMARY KEY, fk INT64, "
            "pad STRING)");
    ExecSql(engine, ctx,
            "CREATE TABLE fk_str (k INT64 PRIMARY KEY, sk STRING)");
    ExecSql(engine, ctx, "CREATE INDEX idx_sk ON fk_str (sk)");
    ExecSql(engine, ctx,
            "CREATE TABLE up_par (pk INT64 PRIMARY KEY, tag INT64)");
    ExecSql(engine, ctx, "CREATE TABLE up_ch (cid INT64 PRIMARY KEY, t INT64)");
    ExecSql(engine, ctx, "INSERT INTO up_par VALUES (1, 10), (2, 10), (3, 20)");
    ExecSql(engine, ctx, "INSERT INTO up_ch VALUES (100, 10), (101, 20)");

    {
      ASSIGN_OR_ASSERT_FAIL(Table, sf, db->GetTable(ctx, "self_fk"));
      ASSIGN_OR_ASSERT_FAIL(Table, fks, db->GetTable(ctx, "fk_str"));
      const std::string p80(80, 's');
      for (int i = 0; i < 250; ++i) {
        ASSERT_SUCCESS(
            sf.Insert(ctx.txn_, Row({Value(int64_t{i}), Value(int64_t{i}),
                                     Value(std::string(p80))}))
                .GetStatus());
      }
      for (int i = 0; i < 600; ++i) {
        ASSERT_SUCCESS(
            fks.Insert(ctx.txn_,
                       Row({Value(int64_t{i}), Value(p80 + std::to_string(i))}))
                .GetStatus());
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Self-ref FK Update + two-level string ForeignKeyCounts + duplicate-in-batch
  // Insert kUpsert.
  {
    ForeignKeyCounts::SetBudgetBytesForTest(1024);
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, sf, db->GetTable(ctx, "self_fk"));
      ASSIGN_OR_ASSERT_FAIL(Table, fks, db->GetTable(ctx, "fk_str"));
      ASSIGN_OR_ASSERT_FAIL(Table, up_par, db->GetTable(ctx, "up_par"));
      ASSIGN_OR_ASSERT_FAIL(Table, up_ch, db->GetTable(ctx, "up_ch"));

      auto cnt_or = BuildForeignKeyCounts(fks, ctx.txn_, 1);
      ASSERT_SUCCESS(cnt_or.GetStatus());
      auto cnt = cnt_or.MoveValue();
      const std::string p80(80, 's');
      for (int i = 0; i < 120; ++i) {
        EXPECT_EQ(cnt.DecrementKey(Value(p80 + std::to_string(i))),
                  Status::kSuccess);
      }
      EXPECT_TRUE(cnt.Contains(Value(p80 + "200")).Value());

      // Self-ref Update changes fk on 250 rows -> both candidate_sorter and
      // ignore_sorter spill cleanly inside FindReferencedParentKey!
      std::vector<NamedExpression> sf_proj = {
          NamedExpression("pk", ColumnValueExp(ColumnName("pk"))),
          NamedExpression(
              "fk", BinaryExpressionExp(
                        ColumnValueExp(ColumnName("fk")), BinaryOperation::kAdd,
                        ConstantValueExp(Value(int64_t{1000})))),
          NamedExpression("pad", ColumnValueExp(ColumnName("pad"))),
      };
      Update sf_upd(ctx.txn_, &sf,
                    std::make_shared<Projection>(
                        sf_proj, sf.GetSchema(),
                        std::make_shared<FullScan>(ctx.txn_, sf)),
                    -1, true, {},
                    {ReferencedByCheck{
                        .child = &sf, .child_offset = 1, .parent_offset = 0}});
      (void)DrainExecutor(&sf_upd);

      // Duplicate PK in same Insert kUpsert batch vacating referenced tag=20.
      std::vector<Row> dup_ups = {Row({Value(3), Value(98)}),
                                  Row({Value(3), Value(99)})};
      Insert ins_dup_ups(
          ctx.txn_, &up_par, std::make_shared<ConstantExecutor>(dup_ups),
          InsertExecutionMode::kUpsert, true, {1}, -1, {},
          {ReferencedByCheck{
              .child = &up_ch, .child_offset = 1, .parent_offset = 1}});
      (void)DrainExecutor(&ins_dup_ups);
      EXPECT_NE(ins_dup_ups.GetStatus(), Status::kSuccess);
    }
    ForeignKeyCounts::SetBudgetBytesForTest(0);
  }

  // PipelineLowering::LowerToExecutor over remaining Plan node types.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, fks, db->GetTable(ro, "fk_str"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, fstats,
                          db->GetStatistics(ro, "fk_str"));
    const Schema vs(
        "v", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    Plan val = std::make_shared<ValuesPlan>(
        vs,
        std::vector<Row>{Row({Value(1), Value(10)}), Row({Value(1), Value(20)}),
                         Row({Value(2), Value(30)})});
    auto empty_p = std::make_shared<EmptyPlan>(val);
    auto lim_p = std::make_shared<LimitPlan>(val, 2, 0);
    auto sel_p = std::make_shared<SelectionPlan>(
        val,
        BinaryExpressionExp(ColumnValueExp(ColumnName("v", "a")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        val->GetStats());
    auto proj_p = std::make_shared<ProjectionPlan>(
        sel_p, std::vector<NamedExpression>{
                   NamedExpression("a", ColumnValueExp(ColumnName("v", "a"))),
                   NamedExpression("b", ColumnValueExp(ColumnName("v", "b"))),
               });
    auto ren_p = std::make_shared<RelationRenamePlan>(proj_p, "r", "v");
    auto sdist_p = std::make_shared<SortDistinctPlan>(ren_p);
    auto fs_p = std::make_shared<FullScanPlan>(fks, fstats);
    auto idx_scan_p = std::make_shared<IndexScanPlan>(
        fks, fks.GetIndex(0), fstats, std::vector<Value>{Value(int64_t{0})},
        std::vector<Value>{Value(int64_t{50})}, true, Expression{});
    auto idx_only_p = std::make_shared<IndexOnlyScanPlan>(
        fks, fks.GetIndex(1), fstats, std::vector<Value>{Value("s")},
        std::vector<Value>{}, true, Expression{});
    auto idx_skip_p = std::make_shared<IndexSkipScanPlan>(idx_scan_p);
    BitmapIndexRange bm_rng;
    bm_rng.index = &fks.GetIndex(0);
    bm_rng.begin_key = {Value(int64_t{0})};
    bm_rng.end_key = {Value(int64_t{10})};
    auto bm_p = std::make_shared<BitmapScanPlan>(
        fks, fstats, std::vector<BitmapIndexRange>{bm_rng}, BitmapCombine::kAnd,
        Expression{}, 1, 1);
    auto lm_join_p = std::make_shared<LateMaterializationJoinPlan>(
        val, std::vector<ColumnName>{ColumnName("v", "a")}, fks,
        fks.GetIndex(0), std::vector<ColumnName>{ColumnName("fk_str", "k")},
        fstats, Expression{}, vs + fks.GetSchema(), std::vector<slot_t>{0, 1},
        true);

    AggregatePayload ap;
    ap.group_keys = {
        NamedExpression("a", ColumnValueExp(ColumnName("v", "a")))};
    ap.aggregates = {NamedExpression(
        "s",
        AggregateExpressionExp(AggregationType::kSum,
                               ColumnValueExp(ColumnName("v", "b")), false))};
    auto agg_hash =
        std::make_shared<AggregationPlan>(val, ap, AggregationStrategy::kHash);
    auto agg_sort =
        std::make_shared<AggregationPlan>(val, ap, AggregationStrategy::kSort);
    auto stmt_gb = ParseSelectStmt("SELECT COUNT(*) FROM up_par GROUP BY tag");
    auto gb_plan = std::make_shared<GroupByPlan>(
        std::make_shared<FullScanPlan>(*ro.GetTable("up_par").Value(),
                                       db->GetStatistics(ro, "up_par").Value()),
        stmt_gb, Schema("", {Column("cnt", ValueType::kInt64)}), true);

    TableSampleSpec res_spec;
    res_spec.method = TableSampleMethod::kReservoir;
    res_spec.unit = TableSampleUnit::kRows;
    res_spec.size = ConstantValueExp(Value(int64_t{2}));
    auto samp_res = std::make_shared<SamplePlan>(val, res_spec);

    for (const Plan& p :
         std::vector<Plan>{empty_p, lim_p, sel_p, proj_p, ren_p, sdist_p, fs_p,
                           idx_scan_p, idx_only_p, idx_skip_p, bm_p, lm_join_p,
                           agg_hash, agg_sort, gb_plan, samp_res}) {
      auto ex_or = PipelineLowering::LowerToExecutor(p, ro);
      if (ex_or.HasValue()) {
        std::ostringstream eoss;
        ex_or.Value()->Explain(eoss, 0);
        ex_or.Value()->Dump(eoss, 0);
        (void)DrainExecutor(ex_or.Value().get());
      }
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorRelationalDirectTest,
     PostingJoinsMarketShareBucketsAndSetOpsCoverage) {
  const std::string db_name = "reldir2_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  // Uncompacted tables for Q08 market share (hits scan_dim fallback branches),
  // posting band/bucket joins, Q09 buckets, set ops, and VarChar CTE pushdown.
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE region (r_regionkey INT64 PRIMARY KEY, "
            "r_name STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE nation (n_nationkey INT64 PRIMARY KEY, "
            "n_name STRING, n_regionkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE customer (c_custkey INT64 PRIMARY KEY, "
            "c_nationkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE supplier (s_suppkey INT64 PRIMARY KEY, "
            "s_nationkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE part (p_partkey INT64 PRIMARY KEY, p_type STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE orders (o_orderkey INT64 PRIMARY KEY, "
            "o_custkey INT64, o_orderdate DATE) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE lineitem (l_orderkey INT64, l_partkey INT64, "
            "l_suppkey INT64, l_extendedprice DOUBLE, l_discount DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO region VALUES (1, 'AMERICA'), (2, 'ASIA')");
    ExecSql(engine, ctx,
            "INSERT INTO nation VALUES (10, 'BRAZIL', 1), (11, 'CANADA', 1), "
            "(20, 'JAPAN', 2)");
    ExecSql(engine, ctx, "INSERT INTO customer VALUES (100, 10), (101, 11)");
    ExecSql(engine, ctx,
            "INSERT INTO supplier VALUES (200, 10), (201, 11), (202, 20)");
    ExecSql(engine, ctx,
            "INSERT INTO part VALUES (300, 'ECONOMY ANODIZED STEEL'), "
            "(301, 'STANDARD BRASS')");
    ExecSql(engine, ctx,
            "INSERT INTO orders VALUES (400, 100, DATE '1995-06-01'), "
            "(401, 101, DATE '1996-03-15')");
    ExecSql(engine, ctx,
            "INSERT INTO lineitem VALUES "
            "(400, 300, 200, 1000.0, 0.10), "
            "(401, 300, 201, 2000.0, 0.05), "
            "(400, 300, 202, 500.0, 0.00)");

    ExecSql(engine, ctx, "CREATE TABLE bl (k INT64, v DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx, "CREATE TABLE br (k INT64, v DOUBLE) USING LSTABLE");
    {
      std::string ins_l = "INSERT INTO bl VALUES ";
      std::string ins_r = "INSERT INTO br VALUES ";
      for (int64_t i = 0; i < 20; ++i) {
        if (i > 0) {
          ins_l += ", ";
          ins_r += ", ";
        }
        ins_l += "(" + std::to_string(i) + ", " +
                 (i % 5 == 0 ? "NULL"
                             : std::to_string(static_cast<double>(i) * 1.5)) +
                 ")";
        ins_r += "(" + std::to_string(i - 1) + ", " +
                 (i % 4 == 0 ? "NULL"
                             : std::to_string(static_cast<double>(i) * 2.5)) +
                 ")";
      }
      ExecSql(engine, ctx, ins_l);
      ExecSql(engine, ctx, ins_r);
    }

    ExecSql(engine, ctx,
            "CREATE TABLE bkt (k1 INT64, k2 INT64, flag INT64, dbl DOUBLE) "
            "USING LSTABLE");
    {
      std::string ins_bkt = "INSERT INTO bkt VALUES ";
      for (int64_t i = 0; i < 24; ++i) {
        if (i > 0) {
          ins_bkt += ", ";
        }
        ins_bkt += "(" + std::to_string(i % 10) + ", " +
                   std::to_string((i + 2) % 9) + ", " + std::to_string(i % 6) +
                   ", " + std::to_string(static_cast<double>(i) * 0.5) + ")";
      }
      ExecSql(engine, ctx, ins_bkt);
    }

    ExecSql(engine, ctx,
            "CREATE TABLE set_a (id INT64, d DOUBLE, tag STRING, dt DATE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE set_b (id INT64, d DOUBLE, tag STRING, dt DATE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO set_a VALUES "
            "(1, 1.5, 'alpha', DATE '2025-01-01'), "
            "(2, NULL, 'beta', DATE '2025-01-02'), "
            "(3, 3.5, NULL, NULL), "
            "(4, 4.5, 'gamma', DATE '2025-01-04')");
    ExecSql(engine, ctx,
            "INSERT INTO set_b VALUES "
            "(2, NULL, 'beta', DATE '2025-01-02'), "
            "(4, 4.5, 'gamma', DATE '2025-01-04'), "
            "(5, 5.5, 'delta', DATE '2025-01-05'), "
            "(6, 6.5, 'epsilon', DATE '2025-01-06')");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // First run uncompacted so Q08 hits scan_dim fallback + lineitem uncompacted,
  // and also run in a dirty write txn so LSTableStore returns nullptr for dims.
  {
    TransactionContext wctx = db->BeginContext();
    SqlEngine weng(*db);
    ExecSql(weng, wctx, "INSERT INTO supplier VALUES (209, 10)");
    ExecSql(weng, wctx,
            "INSERT INTO orders VALUES (409, 100, DATE '1995-08-01')");
    ExecSql(weng, wctx,
            "INSERT INTO part VALUES (309, 'ECONOMY ANODIZED STEEL')");
    auto q08 = ParseSelectStmt(
        "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, "
        "       SUM(CASE WHEN n2.n_name = 'BRAZIL' "
        "                THEN l_extendedprice * (1 - l_discount) "
        "                ELSE 0 END) / "
        "       SUM(l_extendedprice * (1 - l_discount)) AS mkt_share "
        "FROM part, supplier, lineitem, orders, customer, "
        "     nation n1, nation n2, region "
        "WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey "
        "  AND l_orderkey = o_orderkey AND o_custkey = c_custkey "
        "  AND c_nationkey = n1.n_nationkey "
        "  AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA' "
        "  AND s_nationkey = n2.n_nationkey "
        "  AND s_suppkey >= 100 AND c_custkey >= 100 AND p_partkey >= 100 "
        "  AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31' "
        "  AND p_type != 'ZZZZ' "
        "GROUP BY o_year ORDER BY o_year");
    ASSERT_NE(q08, nullptr);
    RelationalExecutor exec(wctx, q08);
    (void)DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(wctx.PreCommit());
  }

  // Compact posting, bucket, and set tables to LSTableStore/TLCS.
  {
    TransactionContext ctx = db->BeginContext();
    for (std::string_view tbl : {"bl", "br", "bkt", "set_a", "set_b"}) {
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, tbl));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view sql : {
             // Posting band & bucket scalar agg paths:
             "SELECT COUNT(*), COUNT(r.v), SUM(l.v), SUM(r.v) "
             "FROM bl l JOIN br r ON r.k >= l.k - 2 AND r.k <= l.k + 2",
             "SELECT COUNT(*), COUNT(r.v), SUM(r.v) "
             "FROM bl l LEFT JOIN br r ON r.k > l.k - 2 AND r.k < l.k + 2",
             "SELECT COUNT(*) FROM bl l JOIN br r "
             "ON ABS(l.k - r.k) <= 3 AND ABS(l.k - r.k) >= 1",
             "SELECT COUNT(*) FROM bl l JOIN br r "
             "ON DIV(r.k, 4) = DIV(l.k, 4)",
             "SELECT COUNT(*) FROM bl l JOIN br r ON DIV(r.k, 4) = l.k",
             "SELECT COUNT(*) FROM bl l LEFT JOIN br r "
             "ON r.k >= l.k + 5 AND r.k <= l.k + 1",
             // Q09 bucket agg with use_dispatch = true + kOr + flipped const
             // (inline subqueries in FROM, required by
             // TryExecuteBucketAggregate):
             "SELECT * "
             "FROM (SELECT COUNT(k1) c1, SUM(k1) s1, AVG(k1) a1, "
             "             COUNT(DISTINCT k1) d1 "
             "      FROM bkt WHERE k1 >= 1 AND 5 >= k1 AND "
             "           (flag > 0 OR dbl < 9.5)) b1, "
             "     (SELECT COUNT(k1) c2 FROM bkt "
             "      WHERE k1 >= 3 AND k1 <= 8 AND flag < 5.5) b2",
             // Q09 bucket agg with use_dispatch = false (different dispatch
             // cols + non-int OR residual so int_bounds.size() == 1 stays
             // true):
             "SELECT * "
             "FROM (SELECT COUNT(k1) c1, SUM(k1) s1 FROM bkt "
             "      WHERE k1 >= 1 AND k1 <= 5 AND (flag > 0 OR dbl < 9.5)) b1, "
             "     (SELECT COUNT(k2) c2, AVG(k2) a2 FROM bkt "
             "      WHERE k2 >= 1 AND k2 <= 5 AND (flag > 0 OR dbl < 9.5)) b2",
             // VarChar shared grouped CTE predicate & join domain pushdown:
             "WITH g AS (SELECT tag, COUNT(*) AS cnt FROM set_a GROUP BY tag), "
             "     a AS (SELECT tag, cnt FROM g WHERE cnt > 0), "
             "     b AS (SELECT tag, cnt FROM g WHERE cnt > 0) "
             "SELECT a.tag, a.cnt FROM a JOIN b ON a.tag = b.tag",
             // Gathered/columnar multi-branch set operations (with duplicates
             // & NULLs so hash-equal RowsEqual exercises all column types):
             "(SELECT id, d, tag, dt FROM set_a WHERE id IS NULL OR id >= 1) "
             "UNION DISTINCT "
             "(SELECT id, d, tag, dt FROM set_b WHERE id <= 6) "
             "UNION ALL "
             "(SELECT id, d, tag, dt FROM set_a WHERE id = 1)",
             "(SELECT id, d, tag, dt FROM set_a WHERE id IS NULL OR id >= 1) "
             "INTERSECT DISTINCT "
             "(SELECT id, d, tag, dt FROM set_b WHERE id IS NULL OR id <= 6)",
             "(SELECT id, d, tag, dt FROM set_a WHERE id IS NULL OR id >= 1) "
             "EXCEPT DISTINCT "
             "(SELECT id, d, tag, dt FROM set_b WHERE id <= 6)",
         }) {
      auto stmt = ParseSelectStmt(sql);
      ASSERT_NE(stmt, nullptr) << sql;
      RelationalExecutor exec(ro, stmt);
      (void)DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess) << sql;
    }

    // Exercise SetOperation materialized non-columnar paths too.
    auto s1 = ParseSelectStmt(
        "SELECT id, d, tag, dt FROM set_a UNION ALL "
        "SELECT id, d, tag, dt FROM set_b");
    auto s2 = ParseSelectStmt(
        "SELECT id, d, tag, dt FROM set_a UNION DISTINCT "
        "SELECT id, d, tag, dt FROM set_b");
    ASSERT_NE(s1, nullptr);
    ASSERT_NE(s2, nullptr);
    for (const auto& stmt : {s1, s2}) {
      RelationalExecutor exec(ro, stmt);
      auto rows = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      EXPECT_FALSE(rows.empty());
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorRelationalDirectTest,
     TlcsStreamingWitnessFallbackPlansAndNonRelationalCoverage) {
  const std::string db_name = "reldir_tlcs_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE wnation (n_nationkey INT64 PRIMARY KEY, "
            "n_name STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE wsupplier (s_suppkey INT64 PRIMARY KEY, "
            "s_name STRING, s_nationkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE worders (o_orderkey INT64 PRIMARY KEY, "
            "o_orderstatus STRING) USING LSTABLE");
    ExecSql(
        engine, ctx,
        "CREATE TABLE wlineitem (l_orderkey INT64, l_suppkey INT64, "
        "l_receiptdate DATE, l_commitdate DATE, l_val INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO wnation VALUES (1, 'SAUDI ARABIA'), (2, 'PERU')");
    ExecSql(engine, ctx,
            "INSERT INTO wsupplier VALUES "
            "(10, 'Sup_Saudi', 1), (11, 'Sup_Peru', 2)");
    {
      std::string ins_o = "INSERT INTO worders VALUES ";
      std::string ins_w = "INSERT INTO wlineitem VALUES ";
      bool first_o = true;
      bool first_w = true;
      for (int64_t ok = 2; ok <= 80; ok += 2) {
        if (!first_o) {
          ins_o += ", ";
        }
        first_o = false;
        ins_o += "(" + std::to_string(ok) + ", " +
                 (ok % 8 == 0 ? "'O'" : "'F'") + ")";
        for (int k = 0; k < 2; ++k) {
          if (!first_w) {
            ins_w += ", ";
          }
          first_w = false;
          const bool late = (k == 0);
          ins_w += "(" + std::to_string(ok) + ", " +
                   std::to_string(k == 0 ? 10 : 11) +
                   (late ? ", DATE '1995-02-01'" : ", DATE '1994-12-01'") +
                   ", DATE '1995-01-01', " + std::to_string(ok) + ")";
        }
      }
      ExecSql(engine, ctx, ins_o);
      ExecSql(engine, ctx, ins_w);
    }

    ExecSql(engine, ctx,
            "CREATE TABLE tl_big (k INT64, v DOUBLE, s STRING) USING LSTABLE");
    {
      std::string ins_tl = "INSERT INTO tl_big VALUES ";
      for (int64_t i = 0; i < 80; ++i) {
        if (i > 0) {
          ins_tl += ", ";
        }
        ins_tl += "(" + std::to_string(100 + (i % 17)) + ", " +
                  std::to_string(static_cast<double>(i) * 0.25) + ", 's" +
                  std::to_string(i % 5) + "')";
      }
      ExecSql(engine, ctx, ins_tl);
    }

    ExecSql(engine, ctx,
            "CREATE TABLE sk_t (a INT64, b STRING, c DOUBLE) USING LSTABLE");
    {
      std::string ins_sk = "INSERT INTO sk_t VALUES ";
      for (int i = 0; i < 6; ++i) {
        if (i > 0) {
          ins_sk += ", ";
        }
        ins_sk += "(" + std::to_string(i / 2) + ", 'k" + std::to_string(i % 3) +
                  "', " + std::to_string(i * 1.1) + ")";
      }
      ExecSql(engine, ctx, ins_sk);
    }
    ExecSql(engine, ctx, "CREATE INDEX idx_sk ON sk_t (a, b)");

    ExecSql(engine, ctx,
            "CREATE TABLE mic_t (k1 INT64, k2 INT64, v INT64) USING LSTABLE");
    {
      std::string ins_mic = "INSERT INTO mic_t VALUES ";
      for (int i = 0; i < 6; ++i) {
        if (i > 0) {
          ins_mic += ", ";
        }
        ins_mic += "(" + std::to_string(i) + ", " + std::to_string(i * 2) +
                   ", " + std::to_string(i + 10) + ")";
      }
      ExecSql(engine, ctx, ins_mic);
    }
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "mic_t",
        IndexSchema("idx_mic1", {0}, {2}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "mic_t",
        IndexSchema("idx_mic2", {1}, {2}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());

    {
      TransactionContext cctx = db->BeginContext();
      for (std::string_view t :
           {"wnation", "wsupplier", "worders", "wlineitem", "tl_big"}) {
        ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, t));
      }
      ASSERT_SUCCESS(cctx.PreCommit());
    }
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  }

  // Reopen cleanly so tables hold backing TlcsFile without resident
  // LSTableStore.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      // Witness counts streaming over TlcsFile + pow2 stride (o_stride == 2):
      auto q_w = ParseSelectStmt(
          "SELECT s_name, COUNT(*) AS numwait "
          "FROM wsupplier, wlineitem l1, worders, wnation "
          "WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey "
          "  AND o_orderstatus = 'F' "
          "  AND l1.l_receiptdate > l1.l_commitdate "
          "  AND EXISTS (SELECT * FROM wlineitem l2 "
          "              WHERE l2.l_orderkey = l1.l_orderkey "
          "                AND l2.l_suppkey <> l1.l_suppkey) "
          "  AND NOT EXISTS (SELECT * FROM wlineitem l3 "
          "                  WHERE l3.l_orderkey = l1.l_orderkey "
          "                    AND l3.l_suppkey <> l1.l_suppkey "
          "                    AND l3.l_receiptdate > l3.l_commitdate) "
          "  AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA' "
          "GROUP BY s_name ORDER BY numwait DESC, s_name");
      ASSERT_NE(q_w, nullptr);
      RelationalExecutor exec(ro, q_w);
      (void)DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);

      // Run SqlEngine over reopened TlcsFile table to exercise TlcsFile scan,
      // ParallelScan TryFoldLSTableBlocks FOR comparisons, and topn.
      SqlEngine ro_eng(*db);
      for (std::string_view sql : {
               "SELECT k, v FROM tl_big WHERE k = 105",
               "SELECT k, v FROM tl_big WHERE k != 105",
               "SELECT k, v FROM tl_big WHERE k < 108",
               "SELECT k, v FROM tl_big WHERE k <= 108",
               "SELECT k, v FROM tl_big WHERE k > 108",
               "SELECT k, v FROM tl_big WHERE k >= 108",
               "SELECT COUNT(*), SUM(v) FROM tl_big WHERE k = 105",
               "SELECT COUNT(*), SUM(v) FROM tl_big WHERE k != 105",
               "SELECT COUNT(*), SUM(v) FROM tl_big WHERE k < 108",
               "SELECT COUNT(*), SUM(v) FROM tl_big WHERE k <= 108",
               "SELECT COUNT(*), SUM(v) FROM tl_big WHERE k > 108",
               "SELECT COUNT(*), SUM(v) FROM tl_big WHERE k >= 108",
               "SELECT k, s FROM tl_big WHERE k >= 102 ORDER BY k LIMIT 5",
           }) {
        ExecSql(ro_eng, ro, sql);
      }

      // ParallelScan directly over reopened TlcsFile + morsel walk.
      const Table& tl = *ro.GetTable("tl_big").Value();
      ParallelScan ps(ro.txn_, tl, 2, 1);
      EXPECT_GE(ps.MorselCount(), 1U);
      (void)DrainExecutor(&ps);

      // SkipScanDistinct: ascending + descending + partial prefix on composite
      // idx.
      const Table& sk_t = *ro.GetTable("sk_t").Value();
      const Index& idx_sk = sk_t.GetIndex(0);
      SkipScanDistinct ssd_full(ro.txn_, sk_t, idx_sk, std::vector<Value>{},
                                std::vector<Value>{}, true, Expression{},
                                sk_t.GetSchema(), 0,
                                ro.txn_.AcquireIndexReadGuard(idx_sk.Root()));
      std::ostringstream oss;
      ssd_full.Dump(oss, 0);
      ssd_full.Explain(oss, 0);
      (void)DrainExecutor(&ssd_full);

      SkipScanDistinct ssd_pref(ro.txn_, sk_t, idx_sk, std::vector<Value>{},
                                std::vector<Value>{}, false, Expression{},
                                sk_t.GetSchema(), 1,
                                ro.txn_.AcquireIndexReadGuard(idx_sk.Root()));
      (void)DrainExecutor(&ssd_pref);

      // Direct CrossJoin (empty + multi-chunk) and RecursiveCteExecutor.
      auto cj_empty_l = std::make_shared<ConstantExecutor>(std::vector<Row>{});
      auto cj_r = std::make_shared<ConstantExecutor>(
          std::vector<Row>{{Value(int64_t{1})}, {Value(int64_t{2})}});
      CrossJoin cj1(cj_empty_l, cj_r);
      cj1.Dump(oss, 0);
      EXPECT_TRUE(DrainExecutor(&cj1).empty());

      auto cj_l = std::make_shared<ConstantExecutor>(
          std::vector<Row>{{Value(int64_t{10})}, {Value(int64_t{20})}});
      auto cj_r2 = std::make_shared<ConstantExecutor>(
          std::vector<Row>{{Value(int64_t{1})}, {Value(int64_t{2})}});
      CrossJoin cj2(cj_l, cj_r2);
      EXPECT_EQ(DrainExecutor(&cj2).size(), 4U);

      auto rec_stmt = ParseSelectStmt(
          "WITH RECURSIVE r AS ("
          "  SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 4"
          ") SELECT n FROM r");
      ASSERT_NE(rec_stmt, nullptr);
      ASSERT_TRUE(rec_stmt->WithQueries().contains("r"));
      const RecursiveDepthSpec* depth_ptr = rec_stmt->RecursiveDepthOf("r");
      std::optional<RecursiveDepthSpec> depth_opt =
          depth_ptr != nullptr ? std::optional<RecursiveDepthSpec>(*depth_ptr)
                               : std::nullopt;
      RecursiveCteExecutor rec_exec(
          ro, "r", rec_stmt->WithQueries().at("r"), depth_opt,
          Schema("", {Column("n", ValueType::kInt64)}));
      rec_exec.Dump(oss, 0);
      EXPECT_EQ(DrainExecutor(&rec_exec).size(), 4U);

      // MultiIndexCoveringScan fallback path & Product/LM stale-index fallback.
      const Table& mic_t = *ro.GetTable("mic_t").Value();
      const TableStatistics mic_stats = db->GetStatistics(ro, "mic_t").Value();
      BitmapIndexRange r1{.index = &mic_t.GetIndex(0),
                          .begin_key = {Value(int64_t{0})},
                          .end_key = {Value(int64_t{10})}};
      BitmapIndexRange r2{.index = &mic_t.GetIndex(1),
                          .begin_key = {Value(int64_t{0})},
                          .end_key = {Value(int64_t{20})}};
      auto mic_plan = std::make_shared<MultiIndexCoveringScanPlan>(
          mic_t, mic_stats, std::vector<BitmapIndexRange>{r1, r2},
          BinaryExpressionExp(ColumnValueExp(ColumnName("mic_t", "k1")),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{1}))),
          3, 6);
      auto mic_exec = PipelineLowering::LowerToExecutor(mic_plan, ro);
      if (mic_exec.HasValue()) {
        (void)DrainExecutor(mic_exec.Value().get());
      }

      // ColumnarTlcsScan with unnamed schema qualified columns (1494-1537).
      const auto tl_stats = db->GetStatistics(ro, "tl_big").Value();
      auto qfs = std::make_shared<FullScanPlan>(tl, tl_stats);
      auto qsel = std::make_shared<SelectionPlan>(
          qfs,
          BinaryExpressionExp(ColumnValueExp(ColumnName("tl_big", "k")),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{102}))),
          tl_stats);
      std::vector<NamedExpression> qproj_cols{
          NamedExpression("k", ColumnValueExp(ColumnName("tl_big", "k"))),
          NamedExpression("v", ColumnValueExp(ColumnName("tl_big", "v")))};
      auto qproj =
          std::make_shared<ProjectionPlan>(qsel, std::move(qproj_cols));
      auto qtopn = std::make_shared<TopNPlan>(
          qproj,
          std::vector<TopNKey>{
              {ColumnValueExp(ColumnName("tl_big", "k")), true, std::nullopt}},
          5, 0);
      auto qtopn_exec = PipelineLowering::LowerToExecutor(qtopn, ro);
      if (qtopn_exec.HasValue()) {
        (void)DrainExecutor(qtopn_exec.Value().get());
      }
      ASSERT_SUCCESS(ro.PreCommit());
    }

    // Dirty mic_t inside a write txn to trigger stale-index fallbacks in
    // PipelineLowering (LookupJoin & LateMaterializationJoin -> HashJoin/BNLJ).
    {
      TransactionContext wctx = db->BeginContext();
      SqlEngine weng(*db);
      ExecSql(weng, wctx, "INSERT INTO mic_t VALUES (99, 198, 999)");

      const Table& mic_t = *wctx.GetTable("mic_t").Value();
      const TableStatistics mic_stats =
          db->GetStatistics(wctx, "mic_t").Value();
      auto val = std::make_shared<ValuesPlan>(
          Schema("v", {Column("a", ValueType::kInt64)}),
          std::vector<Row>{Row({Value(int64_t{1})}),
                           Row({Value(int64_t{99})})});
      auto prod = std::make_shared<ProductPlan>(
          val, std::vector<ColumnName>{ColumnName("v", "a")}, mic_t,
          mic_t.GetIndex(0), std::vector<ColumnName>{ColumnName("mic_t", "k1")},
          mic_stats);
      auto prod_exec = PipelineLowering::LowerToExecutor(prod, wctx);
      if (prod_exec.HasValue()) {
        (void)DrainExecutor(prod_exec.Value().get());
      }
      auto lm = std::make_shared<LateMaterializationJoinPlan>(
          val, std::vector<ColumnName>{ColumnName("v", "a")}, mic_t,
          mic_t.GetIndex(0), std::vector<ColumnName>{ColumnName("mic_t", "k1")},
          mic_stats, Expression{}, val->GetSchema() + mic_t.GetSchema(),
          std::vector<slot_t>{0, 1, 2}, true);
      auto lm_exec = PipelineLowering::LowerToExecutor(lm, wctx);
      if (lm_exec.HasValue()) {
        (void)DrainExecutor(lm_exec.Value().get());
      }
      ASSERT_SUCCESS(wctx.PreCommit());
    }
  }

  // SimdComparisonKernel aligned + unaligned tail coverage across all ops.
  std::vector<int64_t> i_lhs(67);
  std::vector<int64_t> i_rhs(67);
  std::vector<double> d_lhs(67);
  std::vector<double> d_rhs(67);
  std::vector<std::string> s_backing;
  std::vector<std::string_view> s_lhs;
  for (size_t i = 0; i < 67; ++i) {
    i_lhs[i] = static_cast<int64_t>(i) - 30;
    i_rhs[i] = static_cast<int64_t>((i * 3) % 67) - 30;
    d_lhs[i] = (static_cast<double>(i) * 0.5) - 10.0;
    d_rhs[i] = (static_cast<double>((i * 5) % 67) * 0.5) - 10.0;
    s_backing.push_back("str_" + std::to_string(i % 11));
  }
  d_lhs[5] = std::numeric_limits<double>::quiet_NaN();
  s_lhs.reserve(s_backing.size());
  for (const auto& str : s_backing) {
    s_lhs.emplace_back(str);
  }
  ValidityBitmap bm;
  for (BinaryOperation op :
       {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
        BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
        BinaryOperation::kAdd}) {
    for (size_t sz : {size_t{3}, size_t{67}}) {
      SimdComparisonKernel::CompareInt64(i_lhs.data(), sz, op, int64_t{0}, &bm);
      SimdComparisonKernel::CompareDouble(d_lhs.data(), sz, op, 0.0, &bm);
      SimdComparisonKernel::CompareString(s_lhs.data(), sz, op, "str_3", &bm);
      SimdComparisonKernel::CompareInt64Vectors(i_lhs.data(), i_rhs.data(), sz,
                                                op, &bm);
      SimdComparisonKernel::CompareDoubleVectors(d_lhs.data(), d_rhs.data(), sz,
                                                 op, &bm);
    }
  }
  EXPECT_EQ(bm.Size(), 67U);
}

TEST(ExecutorRelationalDirectTest,
     MarketSharePreaggReturnCountsWitnessAndHashJoinCoverage) {
  const std::string db_name = "reldir_hi_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);

    // 1. Multi-block Q21 + Q72 + Q38 + HAVING scalar-subquery tables.
    ExecSql(engine, ctx,
            "CREATE TABLE wnation (n_nationkey INT64 PRIMARY KEY, "
            "n_name STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE wsupplier (s_suppkey INT64 PRIMARY KEY, "
            "s_name STRING, s_nationkey INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE worders (o_orderkey INT64 PRIMARY KEY, "
            "o_orderstatus STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE wlineitem (l_orderkey INT64, l_suppkey INT64, "
            "l_receiptdate DATE, l_commitdate DATE, pad STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO wnation VALUES (1, 'SAUDI ARABIA'), (2, 'PERU')");
    ExecSql(engine, ctx,
            "INSERT INTO wsupplier VALUES (10, 'SupA', 1), (11, 'SupB', 2)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, wo, db->GetTable(ctx, "worders"));
      ASSIGN_OR_ASSERT_FAIL(Table, wl, db->GetTable(ctx, "wlineitem"));
      const std::string pad(128, 'w');
      for (int64_t ok = 3; ok <= 4800; ok += 3) {
        ASSERT_SUCCESS(
            wo.Insert(
                  ctx.txn_,
                  Row({Value(ok), Value(std::string(ok % 9 == 0 ? "O" : "F"))}))
                .GetStatus());
        ASSERT_SUCCESS(wl.Insert(ctx.txn_, Row({Value(ok), Value(int64_t{10}),
                                                Value::DateFromDays(10000),
                                                Value::DateFromDays(9990),
                                                Value(std::string(pad))}))
                           .GetStatus());
        ASSERT_SUCCESS(wl.Insert(ctx.txn_, Row({Value(ok), Value(int64_t{11}),
                                                Value::DateFromDays(9980),
                                                Value::DateFromDays(9990),
                                                Value(std::string(pad))}))
                           .GetStatus());
      }
      // Large gap key triggers o_map fallback when span > 1024000000.
      ASSERT_SUCCESS(wo.Insert(ctx.txn_, Row({Value(int64_t{4000000000LL}),
                                              Value(std::string("F"))}))
                         .GetStatus());
    }

    // Q72 tables compacted & reopened so cs_use_tlcs = true.
    ExecSql(
        engine, ctx,
        "CREATE TABLE item (i_item_sk INT64 PRIMARY KEY, i_item_desc STRING) "
        "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE warehouse (w_warehouse_sk INT64 PRIMARY KEY, "
            "w_warehouse_name STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE date_dim (d_date_sk INT64 PRIMARY KEY, d_date DATE, "
            "d_week_seq INT64, d_year INT64, d_month_seq INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE customer_demographics (cd_demo_sk INT64 PRIMARY KEY, "
            "cd_marital_status STRING) USING LSTABLE");
    ExecSql(
        engine, ctx,
        "CREATE TABLE household_demographics (hd_demo_sk INT64 PRIMARY KEY, "
        "hd_buy_potential STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE promotion (p_promo_sk INT64 PRIMARY KEY) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE inventory (inv_date_sk INT64, inv_item_sk INT64, "
            "inv_warehouse_sk INT64, inv_quantity_on_hand INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE catalog_sales (cs_sold_date_sk INT64, "
            "cs_ship_date_sk INT64, cs_bill_cdemo_sk INT64, "
            "cs_bill_hdemo_sk INT64, cs_item_sk INT64, cs_promo_sk INT64, "
            "cs_order_number INT64, cs_quantity INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE catalog_returns (cr_item_sk INT64, "
            "cr_order_number INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE hv_t (grp INT64, v DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx, "INSERT INTO item VALUES (1, 'ItemA'), (2, 'ItemB')");
    ExecSql(engine, ctx, "INSERT INTO warehouse VALUES (1, 'Wh1'), (2, 'Wh2')");
    ExecSql(engine, ctx,
            "INSERT INTO date_dim VALUES "
            "(1, DATE '2000-01-01', 100, 2000, 1200), "
            "(2, DATE '2000-01-02', 100, 2000, 1200), "
            "(10, DATE '2000-01-15', 102, 2000, 1200)");
    ExecSql(engine, ctx,
            "INSERT INTO customer_demographics VALUES (1, 'M'), (2, 'S')");
    ExecSql(engine, ctx,
            "INSERT INTO household_demographics VALUES (1, '>10000'), "
            "(2, '501-1000')");
    ExecSql(engine, ctx, "INSERT INTO promotion VALUES (1), (2)");
    ExecSql(engine, ctx,
            "INSERT INTO inventory VALUES (2, 1, 1, 5), (2, 2, 2, 100)");
    ExecSql(engine, ctx,
            "INSERT INTO catalog_sales VALUES "
            "(1, 10, 1, 1, 1, 1, 500, 10), (1, 10, 1, 1, 2, NULL, 501, 20)");
    ExecSql(engine, ctx, "INSERT INTO catalog_returns VALUES (1, 500)");
    ExecSql(engine, ctx,
            "INSERT INTO hv_t VALUES (1, 10.0), (1, 20.0), (2, 5.0), (3, 1.0)");

    // Update & Delete timeout check + FK out-of-bounds + positioned SpillFile.
    ExecSql(
        engine, ctx,
        "CREATE TABLE upd_to (id INT64 PRIMARY KEY, v INT64) USING LSTABLE");
    ExecSql(engine, ctx, "CREATE TABLE upd_ch (k INT64) USING LSTABLE");
    ExecSql(engine, ctx, "INSERT INTO upd_ch VALUES (1000)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, ut, db->GetTable(ctx, "upd_to"));
      ASSIGN_OR_ASSERT_FAIL(Table, uc, db->GetTable(ctx, "upd_ch"));
      for (int64_t i = 0; i < 280; ++i) {
        ASSERT_SUCCESS(
            ut.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
      }
      ctx.txn_.SetStatementTimeout(std::chrono::seconds(60));
      auto fs_ut = std::make_shared<FullScan>(ctx.txn_, ut);
      std::vector<NamedExpression> uproj{
          NamedExpression("id", BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("upd_to", "id")),
                                    BinaryOperation::kAdd,
                                    ConstantValueExp(Value(int64_t{1000})))),
          NamedExpression("v", ColumnValueExp(ColumnName("upd_to", "v")))};
      auto up_exec = std::make_shared<Projection>(
          std::move(uproj), ut.GetSchema(), std::move(fs_ut));
      Update upd(ctx.txn_, &ut, up_exec, -1, true);
      (void)DrainExecutor(&upd);
      EXPECT_EQ(upd.GetStatus(), Status::kSuccess);

      DeleteExecutor del_bad(
          ctx.txn_, ut, std::make_shared<FullScan>(ctx.txn_, ut), -1,
          {ReferencedByCheck{
              .child = &uc, .child_offset = 0, .parent_offset = 0}});
      (void)DrainExecutor(&del_bad);
      EXPECT_NE(del_bad.GetStatus(), Status::kSuccess);

      DeleteExecutor del_ok(ctx.txn_, ut,
                            std::make_shared<FullScan>(ctx.txn_, ut), -1, {});
      (void)DrainExecutor(&del_ok);
      EXPECT_EQ(del_ok.GetStatus(), Status::kSuccess);
    }

    // SpillFile positioned reader error & unclosed OpenRowReader.
    {
      SpillFile sp;
      ASSERT_SUCCESS(sp.Append(Row({Value(int64_t{1})}), RowPosition(1, 0)));
      auto rr_pos = sp.OpenRowReader();
      EXPECT_NE(rr_pos.GetStatus(), Status::kSuccess);
      SpillFile sp2;
      ASSERT_SUCCESS(sp2.Append(Row({Value(int64_t{7})})));
      ASSIGN_OR_ASSERT_FAIL(SpillFile::RowReader, r2, sp2.OpenRowReader());
      EXPECT_TRUE(r2.IsOpen());
      Row out_sp;
      bool has_sp = false;
      EXPECT_EQ(r2.Next(&out_sp, &has_sp), Status::kSuccess);
      EXPECT_TRUE(has_sp);
    }

    // HashJoin parallel sharded build (>= 4096 rows, workers = 4).
    {
      std::vector<Row> b_rows;
      std::vector<Row> p_rows;
      b_rows.reserve(4100);
      for (int64_t i = 0; i < 4100; ++i) {
        b_rows.emplace_back(std::vector<Value>{Value(i), Value(i * 2)});
      }
      p_rows.reserve(32);
      for (int64_t i = 0; i < 32; ++i) {
        p_rows.emplace_back(std::vector<Value>{Value(i * 100), Value(i)});
      }
      HashJoin hj(std::make_shared<ConstantExecutor>(std::move(p_rows)), {0},
                  std::make_shared<ConstantExecutor>(std::move(b_rows)), {0},
                  HashJoinMode::kInMemory, JoinKind::kInner, 4, 2, 2);
      EXPECT_EQ(DrainExecutor(&hj).size(), 32U);
      EXPECT_EQ(hj.GetStatus(), Status::kSuccess);
    }

    ASSERT_SUCCESS(ctx.PreCommit());

    // Run Q72 before compaction so non-TLCS fast_loaded=false & d2/d3 heap
    // fallback paths in TryExecuteReturnCounts execute.
    {
      TransactionContext ro_pre = db->BeginReadOnlyContext();
      auto stmt_pre = ParseSelectStmt(
          "SELECT i_item_desc, w_warehouse_name, d1.d_week_seq, "
          "       SUM(CASE WHEN p_promo_sk IS NULL THEN 1 ELSE 0 END) "
          "           AS no_promo, "
          "       SUM(CASE WHEN p_promo_sk IS NOT NULL THEN 1 ELSE 0 END) "
          "           AS promo, "
          "       COUNT(*) AS total_cnt "
          "FROM catalog_sales "
          "JOIN inventory ON (cs_item_sk = inv_item_sk) "
          "JOIN warehouse ON (w_warehouse_sk = inv_warehouse_sk) "
          "JOIN item ON (i_item_sk = cs_item_sk) "
          "JOIN customer_demographics ON (cs_bill_cdemo_sk = cd_demo_sk) "
          "JOIN household_demographics ON (cs_bill_hdemo_sk = hd_demo_sk) "
          "JOIN date_dim d1 ON (cs_sold_date_sk = d1.d_date_sk) "
          "JOIN date_dim d2 ON (inv_date_sk = d2.d_date_sk) "
          "JOIN date_dim d3 ON (cs_ship_date_sk = d3.d_date_sk) "
          "LEFT OUTER JOIN promotion ON (cs_promo_sk = p_promo_sk) "
          "LEFT OUTER JOIN catalog_returns ON "
          "  (cr_item_sk = cs_item_sk AND cr_order_number = cs_order_number) "
          "WHERE d1.d_week_seq = d2.d_week_seq "
          "  AND inv_quantity_on_hand < cs_quantity * 2 "
          "  AND d3.d_date > d1.d_date + 5 "
          "  AND hd_buy_potential = '>10000' "
          "  AND d1.d_year = 2000 "
          "  AND cd_marital_status = 'M' "
          "GROUP BY i_item_desc, w_warehouse_name, d1.d_week_seq "
          "ORDER BY total_cnt DESC, i_item_desc, w_warehouse_name, "
          "         d1.d_week_seq LIMIT 10");
      ASSERT_NE(stmt_pre, nullptr);
      RelationalExecutor ex_pre(ro_pre, stmt_pre);
      (void)DrainExecutor(&ex_pre);
      EXPECT_EQ(ex_pre.GetStatus(), Status::kSuccess);
      ASSERT_SUCCESS(ro_pre.PreCommit());
    }

    {
      TransactionContext cctx = db->BeginContext();
      for (std::string_view t :
           {"wnation", "wsupplier", "worders", "wlineitem", "item", "warehouse",
            "date_dim", "customer_demographics", "household_demographics",
            "promotion", "inventory", "catalog_sales", "catalog_returns"}) {
        ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, t));
      }
      ASSERT_SUCCESS(cctx.PreCommit());
    }
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  }

  // Reopen cleanly with TlcsFile backing & multi-block wlineitem + Q72 +
  // HAVING.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view sql : {
             "SELECT s_name, COUNT(*) AS numwait "
             "FROM wsupplier, wlineitem l1, worders, wnation "
             "WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey "
             "  AND o_orderstatus = 'F' "
             "  AND l1.l_receiptdate > l1.l_commitdate "
             "  AND EXISTS (SELECT * FROM wlineitem l2 "
             "              WHERE l2.l_orderkey = l1.l_orderkey "
             "                AND l2.l_suppkey <> l1.l_suppkey) "
             "  AND NOT EXISTS (SELECT * FROM wlineitem l3 "
             "                  WHERE l3.l_orderkey = l1.l_orderkey "
             "                    AND l3.l_suppkey <> l1.l_suppkey "
             "                    AND l3.l_receiptdate > l3.l_commitdate) "
             "  AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA' "
             "GROUP BY s_name ORDER BY numwait DESC, s_name",
             "SELECT i_item_desc, w_warehouse_name, d1.d_week_seq, "
             "       SUM(CASE WHEN p_promo_sk IS NULL THEN 1 ELSE 0 END) "
             "           AS no_promo, "
             "       SUM(CASE WHEN p_promo_sk IS NOT NULL THEN 1 ELSE 0 END) "
             "           AS promo, "
             "       COUNT(*) AS total_cnt "
             "FROM catalog_sales "
             "JOIN inventory ON (cs_item_sk = inv_item_sk) "
             "JOIN warehouse ON (w_warehouse_sk = inv_warehouse_sk) "
             "JOIN item ON (i_item_sk = cs_item_sk) "
             "JOIN customer_demographics ON (cs_bill_cdemo_sk = cd_demo_sk) "
             "JOIN household_demographics ON (cs_bill_hdemo_sk = hd_demo_sk) "
             "JOIN date_dim d1 ON (cs_sold_date_sk = d1.d_date_sk) "
             "JOIN date_dim d2 ON (inv_date_sk = d2.d_date_sk) "
             "JOIN date_dim d3 ON (cs_ship_date_sk = d3.d_date_sk) "
             "LEFT OUTER JOIN promotion ON (cs_promo_sk = p_promo_sk) "
             "LEFT OUTER JOIN catalog_returns ON "
             "  (cr_item_sk = cs_item_sk AND cr_order_number = "
             "cs_order_number) "
             "WHERE d1.d_week_seq = d2.d_week_seq "
             "  AND inv_quantity_on_hand < cs_quantity * 2 "
             "  AND d3.d_date > d1.d_date + 5 "
             "  AND hd_buy_potential = '>10000' "
             "  AND d1.d_year = 2000 "
             "  AND cd_marital_status = 'M' "
             "GROUP BY i_item_desc, w_warehouse_name, d1.d_week_seq "
             "ORDER BY total_cnt DESC, i_item_desc, w_warehouse_name, "
             "         d1.d_week_seq LIMIT 10",
             "SELECT grp, SUM(v) AS sv FROM hv_t GROUP BY grp "
             "HAVING SUM(v) = (SELECT SUM(v) * 0.1 FROM hv_t)",
             "SELECT grp, SUM(v) AS sv FROM hv_t GROUP BY grp "
             "HAVING SUM(v) != (SELECT SUM(v) * 0.1 FROM hv_t)",
             "SELECT grp, SUM(v) AS sv FROM hv_t GROUP BY grp "
             "HAVING SUM(v) < (SELECT SUM(v) * 0.5 FROM hv_t)",
             "SELECT grp, SUM(v) AS sv FROM hv_t GROUP BY grp "
             "HAVING SUM(v) <= (SELECT SUM(v) * 0.5 FROM hv_t)",
             "SELECT grp, SUM(v) AS sv FROM hv_t GROUP BY grp "
             "HAVING SUM(v) > (SELECT SUM(v) * 0.2 FROM hv_t)",
             "SELECT grp, SUM(v) AS sv FROM hv_t GROUP BY grp "
             "HAVING SUM(v) >= (SELECT SUM(v) * 0.2 FROM hv_t)",
         }) {
      auto stmt = ParseSelectStmt(sql);
      ASSERT_NE(stmt, nullptr) << sql;
      RelationalExecutor exec(ro, stmt);
      (void)DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess) << sql;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorRelationalDirectTest,
     SurrogatePivotQ04TopNFoldParallelHashJoinAndMicFallbackCoverage) {
  const std::string db_name = "reldir_hi2_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  // 1. Setup numeric-only multi-page table (TopNExecutor TryFoldTypedMorsels),
  // surrogate-channel pivot (Q04/Q11), Q38/intersect dirty dim, ParallelAgg
  // MIN/MAX double arithmetic, and version-chained MultiIndexCoveringScan.
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);

    ExecSql(engine, ctx,
            "CREATE TABLE num_morsel ("
            "c0 INT64, c1 DOUBLE, c2 INT64, c3 INT64, c4 INT64, c5 INT64, "
            "c6 INT64, c7 INT64, c8 INT64, c9 INT64, c10 INT64, c11 INT64, "
            "c12 INT64, c13 INT64, c14 INT64, c15 INT64)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, nm, db->GetTable(ctx, "num_morsel"));
      for (int64_t i = 0; i < 1600; ++i) {
        std::vector<Value> vals;
        vals.reserve(16);
        vals.emplace_back(i);
        vals.emplace_back(i % 7 == 0 ? Value()
                                     : Value(static_cast<double>(i) * 0.5));
        for (int c = 2; c < 16; ++c) {
          vals.emplace_back(i * c);
        }
        ASSERT_SUCCESS(nm.Insert(ctx.txn_, Row(std::move(vals))).GetStatus());
      }
      auto ps_num = std::make_shared<ParallelScan>(ctx.txn_, nm, 2, 1);
      TopNExecutor topn(ps_num, nm.GetSchema(),
                        {TopNExecutor::Key{.expression = ColumnValueExp(
                                               ColumnName("num_morsel", "c1")),
                                           .ascending = true,
                                           .nulls_first = std::nullopt,
                                           .collation = Collation::kNone}},
                        10, 0);
      EXPECT_EQ(DrainExecutor(&topn).size(), 10U);
      EXPECT_EQ(topn.GetStatus(), Status::kSuccess);
    }

    // Double NaN + NULLs in ParallelAggregation MIN/MAX arithmetic.
    ExecSql(engine, ctx,
            "CREATE TABLE dbl_agg (a DOUBLE, b DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO dbl_agg VALUES "
            "(1.0, 2.0), (NULL, 3.0), (4.0, NULL), (-2.0, 5.0)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, da, db->GetTable(ctx, "dbl_agg"));
      ASSERT_SUCCESS(
          da.Insert(ctx.txn_,
                    Row({Value(std::numeric_limits<double>::quiet_NaN()),
                         Value(1.0)}))
              .GetStatus());
    }

    // Surrogate-channel 2-channel pivot (Q04/Q11 shape).
    ExecSql(engine, ctx,
            "CREATE TABLE q4_cust (c_customer_sk INT64 PRIMARY KEY, "
            "c_customer_id STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE q4_date (d_date_sk INT64 PRIMARY KEY, "
            "d_year INT64, d_date DATE, d_month_seq INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE q4_s (fk_cust INT64, fk_date INT64, amt DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE q4_w (fk_cust INT64, fk_date INT64, amt DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE q4_c (fk_cust INT64, fk_date INT64, amt DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx, "INSERT INTO q4_cust VALUES (1, 'C1'), (2, 'C2')");
    ExecSql(engine, ctx,
            "INSERT INTO q4_date VALUES "
            "(1, 2000, DATE '2000-01-01', 1200), "
            "(2, 2001, DATE '2001-01-01', 1212)");
    ExecSql(engine, ctx,
            "INSERT INTO q4_s VALUES (1, 1, 10.0), (1, 2, 30.0), (2, 1, 5.0)");
    ExecSql(engine, ctx,
            "INSERT INTO q4_w VALUES (1, 1, 10.0), (1, 2, 40.0), (2, 1, 5.0)");
    ExecSql(engine, ctx, "INSERT INTO q4_c VALUES (1, 1, 10.0), (1, 2, 25.0)");

    // MultiIndexCoveringScan heap fallback (version-chained page).
    ExecSql(engine, ctx,
            "CREATE TABLE mic2 (k1 INT64, k2 INT64, v INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO mic2 VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)");
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "mic2", IndexSchema("m2_i1", {0}, {2}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "mic2", IndexSchema("m2_i2", {1}, {2}, IndexMode::kNonUnique)));

    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Update mic2 inside a write txn to attach version chains on its RowPage,
  // commit, then run MultiIndexCoveringScan so candidate.heap_needed = true.
  {
    TransactionContext wctx = db->BeginContext();
    SqlEngine weng(*db);
    ExecSql(weng, wctx, "UPDATE mic2 SET v = v + 1 WHERE k1 >= 1");
    ASSERT_SUCCESS(db->CompactTableToTlcs(wctx, "dbl_agg"));
    ASSERT_SUCCESS(wctx.PreCommit());
  }

  {
    TransactionContext wctx = db->BeginContext();
    SqlEngine weng(*db);
    ExecSql(
        weng, wctx,
        "SELECT MIN(a * b), MAX(a * b), AVG(a * b), SUM(a * b) FROM dbl_agg");
    // Dirty q4_date + q4_cust inside wctx so quotient_set / intersect_counts
    // hit non-columnar fallback branches (691-726, 847-920).
    ExecSql(weng, wctx,
            "INSERT INTO q4_date VALUES (3, 2002, DATE '2002-01-01', 1200)");
    ExecSql(weng, wctx, "INSERT INTO q4_cust VALUES (3, 'C3')");

    for (std::string_view sql : {
             "WITH year_total AS ("
             "  SELECT c_customer_id customer_id, d_year dyear, "
             "         SUM(amt) year_total, 's' sale_type "
             "  FROM q4_cust, q4_s, q4_date "
             "  WHERE c_customer_sk = fk_cust AND fk_date = d_date_sk "
             "  GROUP BY c_customer_id, d_year "
             "  UNION ALL "
             "  SELECT c_customer_id customer_id, d_year dyear, "
             "         SUM(amt) year_total, 'w' sale_type "
             "  FROM q4_cust, q4_w, q4_date "
             "  WHERE c_customer_sk = fk_cust AND fk_date = d_date_sk "
             "  GROUP BY c_customer_id, d_year) "
             "SELECT t_s_secyear.customer_id "
             "FROM year_total t_s_firstyear, year_total t_s_secyear, "
             "     year_total t_w_firstyear, year_total t_w_secyear "
             "WHERE t_s_secyear.customer_id = t_s_firstyear.customer_id "
             "  AND t_s_firstyear.customer_id = t_w_firstyear.customer_id "
             "  AND t_s_firstyear.customer_id = t_w_secyear.customer_id "
             "  AND t_s_firstyear.sale_type = 's' "
             "  AND t_w_firstyear.sale_type = 'w' "
             "  AND t_s_secyear.sale_type = 's' "
             "  AND t_w_secyear.sale_type = 'w' "
             "  AND t_s_firstyear.dyear = 2000 "
             "  AND t_s_secyear.dyear = 2000 + 1 "
             "  AND t_w_firstyear.dyear = 2000 "
             "  AND t_w_secyear.dyear = 2000 + 2 - 1 "
             "  AND t_s_firstyear.year_total > 0 "
             "  AND t_w_firstyear.year_total > 0 "
             "ORDER BY t_s_secyear.customer_id LIMIT 10",
             "SELECT COUNT(*) FROM ("
             "  (SELECT DISTINCT c_customer_id, d_date "
             "   FROM q4_s, q4_date, q4_cust "
             "   WHERE fk_date = d_date_sk AND fk_cust = c_customer_sk "
             "     AND d_month_seq BETWEEN 1200 AND 1220) "
             "  INTERSECT DISTINCT "
             "  (SELECT DISTINCT c_customer_id, d_date "
             "   FROM q4_c, q4_date, q4_cust "
             "   WHERE fk_date = d_date_sk AND fk_cust = c_customer_sk "
             "     AND d_month_seq BETWEEN 1200 AND 1220) "
             "  INTERSECT DISTINCT "
             "  (SELECT DISTINCT c_customer_id, d_date "
             "   FROM q4_w, q4_date, q4_cust "
             "   WHERE fk_date = d_date_sk AND fk_cust = c_customer_sk "
             "     AND d_month_seq BETWEEN 1200 AND 1220)) hot_cust "
             "LIMIT 10",
             "SELECT SUM(v) FROM ("
             "  SELECT k1 AS x, v FROM mic2 WHERE k1 >= 1"
             ") sub",
             "SELECT ARRAY_AGG(v ORDER BY x LIMIT 2), ANY_VALUE(v HAVING MAX "
             "x) "
             "FROM (SELECT k1 AS x, v FROM mic2) sub",
         }) {
      auto stmt = ParseSelectStmt(sql);
      ASSERT_NE(stmt, nullptr) << sql;
      RelationalExecutor exec(wctx, stmt);
      (void)DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess) << sql;
    }

    {
      const Table& m2 = *wctx.GetTable("mic2").Value();
      std::vector<BitmapIndexRange> m2_rngs{
          {&m2.GetIndex(0), {Value(int64_t{0})}, {Value(int64_t{10})}},
          {&m2.GetIndex(1), {Value(int64_t{0})}, {Value(int64_t{50})}},
      };
      std::vector<TransactionManager::IndexReadGuard> m2_guards;
      m2_guards.push_back(
          wctx.txn_.AcquireIndexReadGuard(m2.GetIndex(0).Root()));
      m2_guards.push_back(
          wctx.txn_.AcquireIndexReadGuard(m2.GetIndex(1).Root()));
      MultiIndexCoveringScan mcs(
          wctx.txn_, m2, std::move(m2_rngs), std::move(m2_guards),
          BinaryExpressionExp(ColumnValueExp(ColumnName("mic2", "v")),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{0}))),
          std::vector<slot_t>{0, 1, 2}, m2.GetSchema());
      (void)DrainExecutor(&mcs);
    }
    ASSERT_SUCCESS(wctx.PreCommit());
  }

  // HashJoin parallel sharded build (>= 16384 rows, workers = 4).
  {
    std::vector<Row> b_rows;
    std::vector<Row> p_rows;
    b_rows.reserve(16500);
    for (int64_t i = 0; i < 16500; ++i) {
      b_rows.emplace_back(std::vector<Value>{Value(i), Value(i)});
    }
    p_rows.reserve(64);
    for (int64_t i = 0; i < 64; ++i) {
      p_rows.emplace_back(std::vector<Value>{Value(i * 100), Value(i)});
    }
    HashJoin hj(std::make_shared<ConstantExecutor>(std::move(p_rows)), {0},
                std::make_shared<ConstantExecutor>(std::move(b_rows)), {0},
                HashJoinMode::kInMemory, JoinKind::kInner, 4, 2, 2);
    EXPECT_EQ(DrainExecutor(&hj).size(), 64U);
    EXPECT_EQ(hj.GetStatus(), Status::kSuccess);
  }

  // ValidityBitmap & SelectionVector full method coverage.
  {
    ValidityBitmap vb1(70, false);
    vb1.SetBit(1);
    vb1.SetBit(2);
    vb1.SetBit(65);
    ValidityBitmap vb2(70, false);
    vb2.SetBit(2);
    vb2.SetBit(3);
    vb2.SetBit(65);
    ValidityBitmap vb_and = vb1.BitwiseAnd(vb2);
    ValidityBitmap vb_or = vb1.BitwiseOr(vb2);
    ValidityBitmap vb_not = ~vb1;
    vb_and &= vb1;
    vb_or |= vb2;
    EXPECT_TRUE(vb_not.Get(0));
    std::vector<ValidityBitmap::RowRange> ranges;
    vb_or.ToContiguousRanges(&ranges, 10);
    EXPECT_FALSE(ranges.empty());
    std::vector<uint32_t> src(70);
    std::vector<uint32_t> dst(70);
    for (uint32_t i = 0; i < 70; ++i) {
      src[i] = i + 100;
    }
    EXPECT_EQ(vb_or.RankScatter(src.data(), dst.data()), vb_or.CountValid());
    SelectionVector sv;
    vb_or.ToSelectionVector(&sv);
    SelectionVector out_sv;
    sv.Filter(vb_and, &out_sv);
    SelectionVector pred_sv;
    sv.Filter([](uint32_t idx) { return (idx % 2) == 0; }, &pred_sv);
    EXPECT_FALSE(out_sv.Empty());
    EXPECT_FALSE(pred_sv.Empty());
  }
}

TEST(ExecutorRelationalDirectTest, FinalExecutorCoverageBoost) {
  const std::string db_name = "reldir_fin_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);

    // 1. Reopened multi-block TLCS tables for FOR (width 1, 2, 4) + int_cells
    // + VarChar cutoff TopN (columnar_tlcs_scan_executor.cpp:714-755).
    ExecSql(engine, ctx,
            "CREATE TABLE tl_w (k1 INT64, k2 INT64, k4 INT64, ic INT64, "
            "d DOUBLE, s STRING, pad STRING) USING LSTABLE");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, tw, db->GetTable(ctx, "tl_w"));
      const std::string pad(256, 'p');
      for (int64_t i = 0; i < 1200; ++i) {
        const Value sv = (i < 400 || i % 11 == 0)
                             ? Value()
                             : Value((i >= 400 && i < 600 && i % 7 == 0)
                                         ? std::string("")
                                         : "s_" + std::to_string(i % 41));
        const int64_t ic_val =
            (i % 2 == 0) ? (i == 100 ? 100 : i) : -i * 10000000000LL;
        const double dv =
            (i % 13 == 0)
                ? std::numeric_limits<double>::quiet_NaN()
                : (i % 5 == 0 ? 0.0 : static_cast<double>(i % 29) * 0.5);
        ASSERT_SUCCESS(
            tw.Insert(ctx.txn_,
                      Row({Value(10 + (i % 50)), Value(100 + (i % 900)),
                           Value(100000 + ((i % 600) * 1000)), Value(ic_val),
                           Value(dv), sv, Value(std::string(pad))}))
                .GetStatus());
      }
    }

    // 2. Posting CTE tables + joined HAVING scalar factor + VarChar shared
    // CTE + 3-table surrogate pre-agg tables (>= 2048 dim rows).
    ExecSql(engine, ctx, "CREATE TABLE pb_l (k INT64, v DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx, "CREATE TABLE pb_r (k INT64, v DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE hv_i (grp INT64, v INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE hv_null (grp INT64, v INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE hv_d (id INT64, label STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE cte_s (tag STRING, v INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE p_dim_lo (d_pk INT64, d_cat STRING, d_sub STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE p_dim_hi (d_pk INT64, d_cat STRING, d_sub STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE p_extra (e_pk INT64, e_flag INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE p_fact (f_dpk INT64, f_epk INT64, f_val INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE u_tab (pk INT64, uv INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE fk_p (pk INT64 PRIMARY KEY) USING LSTABLE");
    ExecSql(engine, ctx, "CREATE TABLE fk_c (k INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO pb_l VALUES (1, 10.0), (5, 20.0), (10, NULL)");
    ExecSql(engine, ctx,
            "INSERT INTO pb_r VALUES (2, 1.5), (6, 2.5), (12, 3.5)");
    ExecSql(engine, ctx,
            "INSERT INTO hv_i VALUES (1, 10), (1, 20), (2, 5), (3, NULL)");
    ExecSql(engine, ctx, "INSERT INTO hv_null VALUES (1, NULL), (2, NULL)");
    ExecSql(engine, ctx,
            "INSERT INTO hv_d VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    ExecSql(engine, ctx,
            "INSERT INTO cte_s VALUES "
            "('alpha', 1), ('beta', 2), (NULL, 3), ('alpha', 4)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, td_lo, db->GetTable(ctx, "p_dim_lo"));
      ASSIGN_OR_ASSERT_FAIL(Table, td_hi, db->GetTable(ctx, "p_dim_hi"));
      ASSIGN_OR_ASSERT_FAIL(Table, t_ext, db->GetTable(ctx, "p_extra"));
      ASSIGN_OR_ASSERT_FAIL(Table, t_fac, db->GetTable(ctx, "p_fact"));
      for (int64_t i = 0; i < 2100; ++i) {
        ASSERT_SUCCESS(
            td_lo
                .Insert(ctx.txn_,
                        Row({Value(i), Value("c_" + std::to_string(i % 4)),
                             Value("s_" + std::to_string(i % 5))}))
                .GetStatus());
        ASSERT_SUCCESS(
            td_hi
                .Insert(ctx.txn_,
                        Row({Value(i), Value("u_" + std::to_string(i)),
                             Value("v_" + std::to_string(i % 700))}))
                .GetStatus());
      }
      for (int64_t i = 0; i < 20; ++i) {
        ASSERT_SUCCESS(
            t_ext.Insert(ctx.txn_, Row({Value(i), Value(int64_t{1})}))
                .GetStatus());
        for (int64_t j = 0; j < 20; ++j) {
          ASSERT_SUCCESS(
              t_fac
                  .Insert(ctx.txn_, Row({Value((i * 20 + j) % 2100), Value(i),
                                         Value(i + j + 1)}))
                  .GetStatus());
        }
      }
      ASSIGN_OR_ASSERT_FAIL(Table, tu, db->GetTable(ctx, "u_tab"));
      for (int64_t i = 0; i < 16; ++i) {
        ASSERT_SUCCESS(
            tu.Insert(
                  ctx.txn_,
                  Row({Value(i), Value(int64_t{(i * 10) + 1}).WithUnsigned()}))
                .GetStatus());
      }
      ASSIGN_OR_ASSERT_FAIL(Table, fp, db->GetTable(ctx, "fk_p"));
      ASSIGN_OR_ASSERT_FAIL(Table, fc, db->GetTable(ctx, "fk_c"));
      for (int64_t i = 0; i < 40; ++i) {
        ASSERT_SUCCESS(fp.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
        ASSERT_SUCCESS(fc.Insert(ctx.txn_, Row({Value(i % 20)})).GetStatus());
      }
    }

    // 3. MultiIndexCoveringScan page-version-chain fallback verification via
    // SQL.
    // 4. SortExecutor ARRAY<INT64> with NULLs + negative DOUBLE + 2 workers.
    {
      Schema as_s("", {Column("arr", ValueType::kArray),
                       Column("d", ValueType::kDouble)});
      std::vector<Row> sort_rows;
      sort_rows.reserve(600);
      for (int64_t i = 0; i < 600; ++i) {
        sort_rows.emplace_back(std::vector<Value>{
            Value::Array({Value(600 - i), i % 3 == 0 ? Value() : Value(i % 17)},
                         "INT64"),
            Value(i % 2 == 0 ? -static_cast<double>(i) * 0.5
                             : static_cast<double>(i) * 0.25)});
      }
      SortExecutor::Options opts;
      opts.spill_mode = SortExecutor::SpillMode::kBuffered;
      SortExecutor se(
          std::make_shared<ConstantExecutor>(std::move(sort_rows)), as_s,
          {SortExecutor::Key{
               .expression = ColumnValueExp(ColumnName("", "arr")),
               .ascending = true,
               .nulls_first = std::nullopt,
               .collation = Collation::kNone},
           SortExecutor::Key{.expression = ColumnValueExp(ColumnName("", "d")),
                             .ascending = true,
                             .nulls_first = std::nullopt,
                             .collation = Collation::kNone}},
          2, opts);
      std::ostringstream soss;
      se.Dump(soss, 0);
      EXPECT_EQ(DrainExecutor(&se).size(), 600U);
      EXPECT_EQ(se.GetStatus(), Status::kSuccess);
    }

    // 5. AggregationExecutor expression+DISTINCT & error paths.
    {
      Schema ag_s(
          "", {Column("v", ValueType::kInt64), Column("d", ValueType::kDouble),
               Column("s", ValueType::kVarChar)});
      auto mk_rows = []() {
        return std::make_shared<ConstantExecutor>(std::vector<Row>{
            Row({Value(int64_t{10}), Value(1.5), Value("a")}),
            Row({Value(int64_t{10}), Value(1.5), Value("b")}),
            Row({Value(), Value(), Value()}),
            Row({Value(int64_t{20}), Value(2.5), Value("c")})});
      };
      AggregationExecutor agg_ok(
          mk_rows(), ag_s,
          {NamedExpression("sd", AggregateExpressionExp(
                                     AggregationType::kSum,
                                     BinaryExpressionExp(
                                         ColumnValueExp(ColumnName("", "v")),
                                         BinaryOperation::kAdd,
                                         ConstantValueExp(Value(int64_t{1}))),
                                     true)),
           NamedExpression("ad", AggregateExpressionExp(
                                     AggregationType::kAvg,
                                     BinaryExpressionExp(
                                         ColumnValueExp(ColumnName("", "d")),
                                         BinaryOperation::kAdd,
                                         ConstantValueExp(Value(0.5))),
                                     true))});
      EXPECT_EQ(DrainExecutor(&agg_ok).size(), 1U);
      EXPECT_EQ(agg_ok.GetStatus(), Status::kSuccess);

      AggregationExecutor agg_bad_str(
          mk_rows(), ag_s,
          {NamedExpression(
              "ss", AggregateExpressionExp(AggregationType::kSum,
                                           ColumnValueExp(ColumnName("", "s")),
                                           false))});
      (void)DrainExecutor(&agg_bad_str);
      EXPECT_NE(agg_bad_str.GetStatus(), Status::kSuccess);

      auto ov_rows = std::make_shared<ConstantExecutor>(
          std::vector<Row>{Row({Value(std::numeric_limits<int64_t>::max()),
                                Value(1.0), Value("x")}),
                           Row({Value(int64_t{5}), Value(1.0), Value("y")})});
      AggregationExecutor agg_ov(
          ov_rows, ag_s,
          {NamedExpression(
              "so", AggregateExpressionExp(AggregationType::kSum,
                                           ColumnValueExp(ColumnName("", "v")),
                                           false))});
      (void)DrainExecutor(&agg_ov);
      EXPECT_NE(agg_ov.GetStatus(), Status::kSuccess);
    }

    // 6. TableSampleExecutor (SEED + heap RowPosition + kReservoir) &
    // ZigZagJoin (vector-slot ctor + NULL skip + empty residual_schema).
    {
      TableSampleSpec spec;
      spec.method = TableSampleMethod::kReservoir;
      spec.unit = TableSampleUnit::kRows;
      spec.size = ConstantValueExp(Value(int64_t{3}));
      spec.repeatable_seed = ConstantValueExp(Value(int64_t{42}));
      spec.partition_by = {ColumnValueExp(ColumnName("pb_l", "k"))};
      const Table& pb = *ctx.GetTable("pb_l").Value();
      TableSampleExecutor samp(ctx, std::make_shared<FullScan>(ctx.txn_, pb),
                               pb.GetSchema(), spec);
      EXPECT_FALSE(DrainExecutor(&samp).empty());

      Schema zout("", {Column("kl", ValueType::kInt64),
                       Column("kr", ValueType::kInt64)});
      auto zl = std::make_shared<ConstantExecutor>(std::vector<Row>{
          Row({Value()}), Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
      auto zr = std::make_shared<ConstantExecutor>(
          std::vector<Row>{Row({Value()}), Row({Value(int64_t{2})})});
      auto zpred = BinaryExpressionExp(ColumnValueExp(ColumnName("", "kl")),
                                       BinaryOperation::kEquals,
                                       ColumnValueExp(ColumnName("", "kr")));
      ZigZagJoin zz(zl, std::vector<slot_t>{0}, zr, std::vector<slot_t>{0},
                    BinaryOperation::kEquals, zpred, Schema{}, zout);
      EXPECT_EQ(DrainExecutor(&zz).size(), 1U);

      // Invalid key column triggers 95-99 error boundary.
      auto zl_bad = std::make_shared<ConstantExecutor>(
          std::vector<Row>{Row({Value(int64_t{1})})});
      auto zr_ok = std::make_shared<ConstantExecutor>(
          std::vector<Row>{Row({Value(int64_t{1})})});
      ZigZagJoin zz_bad(zl_bad, 5, zr_ok, 0, BinaryOperation::kEquals, zpred,
                        Schema{}, zout);
      (void)DrainExecutor(&zz_bad);
      EXPECT_NE(zz_bad.GetStatus(), Status::kSuccess);
    }

    ASSERT_SUCCESS(ctx.PreCommit());
    {
      TransactionContext cctx = db->BeginContext();
      for (std::string_view t : {"tl_w", "p_dim_lo", "p_dim_hi", "p_extra"}) {
        ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, t));
      }
      ASSERT_SUCCESS(cctx.PreCommit());
    }
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  }

  // ParallelAggregationExecutor UINT64 unsigned sum + overflow + NaN-after-val.
  {
    Schema u_schema("", {Column("u", ValueType::kInt64)});
    auto mk_uint = [](uint64_t v) {
      return Value(static_cast<int64_t>(v)).WithUnsigned();
    };
    auto u_rows = std::make_shared<ConstantExecutor>(std::vector<Row>{
        Row({Value()}), Row({mk_uint(100ULL)}), Row({mk_uint(250ULL)})});
    ParallelAggregationExecutor pa_u(
        u_rows, u_schema,
        {NamedExpression(
            "su", AggregateExpressionExp(AggregationType::kSum,
                                         ColumnValueExp(ColumnName("", "u")),
                                         false))},
        2);
    auto u_out = DrainExecutor(&pa_u);
    EXPECT_EQ(pa_u.GetStatus(), Status::kSuccess);
    ASSERT_EQ(u_out.size(), 1U);
    EXPECT_TRUE(u_out[0][0].IsUnsigned());

    auto u_ov_rows = std::make_shared<ConstantExecutor>(
        std::vector<Row>{Row({mk_uint(std::numeric_limits<uint64_t>::max())}),
                         Row({mk_uint(1ULL)})});
    ParallelAggregationExecutor pa_ov(
        u_ov_rows, u_schema,
        {NamedExpression(
            "so", AggregateExpressionExp(AggregationType::kSum,
                                         ColumnValueExp(ColumnName("", "u")),
                                         false))},
        2);
    (void)DrainExecutor(&pa_ov);
    EXPECT_NE(pa_ov.GetStatus(), Status::kSuccess);

    Schema d_schema("", {Column("d", ValueType::kDouble)});
    const double qnan = std::numeric_limits<double>::quiet_NaN();
    auto d_rows = std::make_shared<ConstantExecutor>(
        std::vector<Row>{Row({Value(1.5)}), Row({Value(qnan)}), Row({Value()}),
                         Row({Value(3.5)})});
    ParallelAggregationExecutor pa_d(
        d_rows, d_schema,
        {NamedExpression("mn", AggregateExpressionExp(
                                   AggregationType::kMin,
                                   ColumnValueExp(ColumnName("", "d")), false)),
         NamedExpression("mx", AggregateExpressionExp(
                                   AggregationType::kMax,
                                   ColumnValueExp(ColumnName("", "d")), false)),
         NamedExpression("sm", AggregateExpressionExp(
                                   AggregationType::kSum,
                                   ColumnValueExp(ColumnName("", "d")), false)),
         NamedExpression(
             "av", AggregateExpressionExp(AggregationType::kAvg,
                                          ColumnValueExp(ColumnName("", "d")),
                                          false))},
        2);
    EXPECT_EQ(DrainExecutor(&pa_d).size(), 1U);
    EXPECT_EQ(pa_d.GetStatus(), Status::kSuccess);
  }

  // Reopen so tl_w has clean TlcsFile for VarChar cutoff + ParallelScan
  // FOR(1/2/4) & int_cells TryFoldLSTableBlocks + Posting CTEs + joined HAVING.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ro = db->BeginReadOnlyContext();

    for (std::string_view sql : {
             "SELECT s, k1 FROM tl_w ORDER BY s NULLS FIRST LIMIT 5",
             "SELECT s, k1 FROM tl_w ORDER BY s NULLS LAST LIMIT 5",
             "SELECT s, k1 FROM tl_w WHERE s IS NOT NULL ORDER BY s DESC LIMIT "
             "5",
             "SELECT s, k1 FROM tl_w WHERE s IS NOT NULL AND s <> '' "
             "ORDER BY s ASC LIMIT 5",
             "SELECT s, k1 FROM tl_w WHERE s = 's_5' ORDER BY k1 ASC LIMIT 5",
             "SELECT s, k1 FROM tl_w WHERE s <> 's_5' "
             "ORDER BY k1 DESC NULLS LAST LIMIT 5",
             "SELECT s, k1 FROM tl_w WHERE s LIKE '%s_1%' "
             "ORDER BY s NULLS LAST LIMIT 5",
             "SELECT k1, k2, k4, ic, s FROM tl_w "
             "WHERE k1 >= 15 AND k2 < 500 AND k4 <= 400000 AND ic != 100 "
             "ORDER BY s, k1, k2 LIMIT 5",
             "(SELECT k1, d, s, DATE '2025-01-01' AS dt FROM tl_w "
             " WHERE k1 >= 15) "
             "INTERSECT DISTINCT "
             "(SELECT k1, d, s, DATE '2025-01-01' AS dt FROM tl_w "
             " WHERE k1 <= 45)",
             "(SELECT k1, d, s, DATE '2025-01-01' AS dt FROM tl_w "
             " WHERE k1 >= 15) "
             "EXCEPT DISTINCT "
             "(SELECT k1, d, s, DATE '2025-01-01' AS dt FROM tl_w "
             " WHERE k1 >= 40)",
             "(SELECT k1, d, s, DATE '2025-01-01' AS dt FROM tl_w "
             " WHERE k1 >= 40) "
             "UNION DISTINCT "
             "(SELECT k1, d, s, DATE '2025-01-01' AS dt FROM tl_w "
             " WHERE k1 <= 20)",
             "SELECT COUNT(*), COUNT(r.v), SUM(l.v), SUM(r.v) "
             "FROM (SELECT k, v FROM pb_l) l "
             "JOIN (SELECT k, v FROM pb_r) r "
             "ON r.k >= l.k - 2 AND r.k <= l.k + 2",
             "WITH cl AS (SELECT k, v FROM pb_l), cr AS (SELECT k, v FROM "
             "pb_r) "
             "SELECT COUNT(*), COUNT(cr.v) "
             "FROM cl JOIN cr ON cr.k >= cl.k - 2 AND cr.k <= cl.k + 2",
             "SELECT d.id, SUM(h.v) AS sv FROM hv_i h JOIN hv_d d "
             "ON h.grp = d.id GROUP BY d.id "
             "HAVING SUM(h.v) > (SELECT SUM(h2.v) * 0.2 FROM hv_i h2 JOIN "
             "hv_d d2 ON h2.grp = d2.id)",
             "SELECT d.id, SUM(h.v) AS sv FROM hv_i h JOIN hv_d d "
             "ON h.grp = d.id GROUP BY d.id "
             "HAVING SUM(h.v) >= (SELECT SUM(h2.v) * 0.2 FROM hv_i h2 JOIN "
             "hv_d d2 ON h2.grp = d2.id)",
             "SELECT d.id, SUM(h.v) AS sv FROM hv_i h JOIN hv_d d "
             "ON h.grp = d.id GROUP BY d.id "
             "HAVING SUM(h.v) < (SELECT SUM(h2.v) * 0.5 FROM hv_i h2 JOIN "
             "hv_d d2 ON h2.grp = d2.id)",
             "SELECT d.id, SUM(h.v) AS sv FROM hv_i h JOIN hv_d d "
             "ON h.grp = d.id GROUP BY d.id "
             "HAVING SUM(h.v) <= (SELECT SUM(h2.v) * 0.5 FROM hv_i h2 JOIN "
             "hv_d d2 ON h2.grp = d2.id)",
             "SELECT d.id, SUM(h.v) AS sv FROM hv_i h JOIN hv_d d "
             "ON h.grp = d.id GROUP BY d.id "
             "HAVING SUM(h.v) = (SELECT SUM(h2.v) * 0.1 FROM hv_i h2 JOIN "
             "hv_d d2 ON h2.grp = d2.id)",
             "SELECT d.id, SUM(h.v) AS sv FROM hv_i h JOIN hv_d d "
             "ON h.grp = d.id GROUP BY d.id "
             "HAVING SUM(h.v) != (SELECT SUM(h2.v) * 0.1 FROM hv_i h2 JOIN "
             "hv_d d2 ON h2.grp = d2.id)",
             "SELECT d.id, SUM(h.v) AS sv FROM hv_null h JOIN hv_d d "
             "ON h.grp = d.id GROUP BY d.id "
             "HAVING SUM(h.v) > (SELECT SUM(h2.v) * 0.2 FROM hv_null h2 "
             "JOIN hv_d d2 ON h2.grp = d2.id)",
             "SELECT p_dim_lo.d_cat, p_dim_lo.d_sub, SUM(p_fact.f_val) AS s "
             "FROM p_fact JOIN p_dim_lo ON p_fact.f_dpk = p_dim_lo.d_pk "
             "JOIN p_extra ON p_fact.f_epk = p_extra.e_pk "
             "GROUP BY p_dim_lo.d_cat, p_dim_lo.d_sub",
             "SELECT p_dim_hi.d_cat, p_dim_hi.d_sub, SUM(p_fact.f_val) AS s "
             "FROM p_fact JOIN p_dim_hi ON p_fact.f_dpk = p_dim_hi.d_pk "
             "JOIN p_extra ON p_fact.f_epk = p_extra.e_pk "
             "GROUP BY p_dim_hi.d_cat, p_dim_hi.d_sub",
             "SELECT p_dim_lo.d_cat, p_dim_lo.d_sub, SUM(p_fact.f_val) AS s "
             "FROM p_fact JOIN p_dim_lo ON p_fact.f_dpk = p_dim_lo.d_pk "
             "JOIN p_extra ON p_fact.f_epk = p_extra.e_pk "
             "WHERE p_fact.f_epk >= -1 + (2 * 1) - 1 "
             "  AND p_fact.f_val > -1.5 + (2.0 * 1.5) - 0.5 "
             "GROUP BY ROLLUP(p_dim_lo.d_cat, p_dim_lo.d_sub)",
             "SELECT p_dim_hi.d_cat, p_dim_hi.d_sub, SUM(p_fact.f_val) AS s "
             "FROM p_fact JOIN p_dim_hi ON p_fact.f_dpk = p_dim_hi.d_pk "
             "JOIN p_extra ON p_fact.f_epk = p_extra.e_pk "
             "GROUP BY ROLLUP(p_dim_hi.d_cat, p_dim_hi.d_sub)",
             // TryRollupPrefixLimit via GROUP BY ROLLUP across 2-hop, 1-hop,
             // INT64 key, and filter-without-LIMIT variants.
             "SELECT d_cat, d_sub, sm, rk FROM ("
             "  SELECT d_cat, d_sub, sm, "
             "         RANK() OVER (PARTITION BY d_cat ORDER BY sm DESC) AS rk "
             "  FROM ("
             "    SELECT d.d_cat AS d_cat, d.d_sub AS d_sub, "
             "           SUM(f.f_val) AS sm "
             "    FROM p_fact f JOIN p_dim_lo d ON f.f_dpk = d.d_pk "
             "    GROUP BY ROLLUP(d.d_cat, d.d_sub)"
             "  ) dw1"
             ") dw2 ORDER BY d_cat ASC NULLS LAST, sm DESC LIMIT 3",
             "SELECT d_cat, d_sub, sm, "
             "       RANK() OVER (PARTITION BY d_cat ORDER BY sm DESC) AS rk "
             "FROM ("
             "  SELECT d.d_cat AS d_cat, d.d_sub AS d_sub, "
             "         SUM(f.f_val) AS sm "
             "  FROM p_fact f JOIN p_dim_lo d ON f.f_dpk = d.d_pk "
             "  GROUP BY ROLLUP(d.d_cat, d.d_sub)"
             ") dw1 ORDER BY d_cat ASC NULLS FIRST, sm DESC LIMIT 3",
             "SELECT d_cat, d_sub, sm, rk FROM ("
             "  SELECT d_cat, d_sub, sm, "
             "         RANK() OVER (PARTITION BY d_cat ORDER BY sm DESC) AS rk "
             "  FROM ("
             "    SELECT d.d_cat AS d_cat, d.d_sub AS d_sub, "
             "           SUM(f.f_val) AS sm "
             "    FROM p_fact f JOIN p_dim_lo d ON f.f_dpk = d.d_pk "
             "    GROUP BY ROLLUP(d.d_cat, d.d_sub)"
             "  ) dw1"
             ") dw2 WHERE rk <= 2",
             "SELECT e_pk, d_pk, sm, rk FROM ("
             "  SELECT e_pk, d_pk, sm, "
             "         RANK() OVER (PARTITION BY e_pk ORDER BY sm DESC) AS rk "
             "  FROM ("
             "    SELECT e.e_pk AS e_pk, f.f_dpk AS d_pk, "
             "           SUM(f.f_val) AS sm "
             "    FROM p_fact f JOIN p_extra e ON f.f_epk = e.e_pk "
             "    GROUP BY ROLLUP(e.e_pk, f.f_dpk)"
             "  ) dw1"
             ") dw2 ORDER BY e_pk ASC, sm DESC LIMIT 4",
             // Joined grouped-scalar UINT64 DirectScalarSlot.
             "SELECT SUM(u_tab.uv) FROM u_tab JOIN p_extra "
             "ON u_tab.pk = p_extra.e_pk",
             "WITH g AS (SELECT tag, COUNT(*) AS cnt FROM cte_s GROUP BY tag) "
             "SELECT g1.tag FROM g g1 JOIN g g2 ON g1.tag = g2.tag",
         }) {
      auto stmt = ParseSelectStmt(sql);
      ASSERT_NE(stmt, nullptr) << sql;
      RelationalExecutor exec(ro, stmt);
      (void)DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess) << sql;
    }

    // ForeignKeyString on INTERVAL/VarChar/Int/Double + spilled
    // ForeignKeyCounts
    // + ForeignKeyRowBuffer + FindReferencedParentKey under tiny budget.
    {
      SqlEngine ro_eng(*db);
      auto iv_res =
          ro_eng.Execute(ro, "SELECT INTERVAL 1 DAY, INTERVAL 2 MONTH");
      ASSERT_TRUE(iv_res.HasValue());
      auto iv_rows = iv_res.Value().Collect();
      ASSERT_EQ(iv_rows.size(), 1U);
      EXPECT_FALSE(ForeignKeyString(iv_rows[0][0]).empty());
      EXPECT_FALSE(ForeignKeyString(iv_rows[0][1]).empty());
      EXPECT_FALSE(ForeignKeyString(Value("\x01raw_text")).empty());

      struct BudgetReset {
        BudgetReset() = default;
        BudgetReset(const BudgetReset&) = delete;
        BudgetReset& operator=(const BudgetReset&) = delete;
        BudgetReset(BudgetReset&&) = delete;
        BudgetReset& operator=(BudgetReset&&) = delete;
        ~BudgetReset() { ForeignKeyCounts::SetBudgetBytesForTest(0); }
      } reset_budget;
      ForeignKeyCounts::SetBudgetBytesForTest(64);

      Table fp = *ro.GetTable("fk_p").Value();
      Table fc = *ro.GetTable("fk_c").Value();
      ASSIGN_OR_ASSERT_FAIL(ForeignKeyCounts, fkc,
                            BuildForeignKeyCounts(fp, ro.txn_, 0));
      auto c1 = fkc.Contains(Value(int64_t{5}));
      ASSERT_SUCCESS(c1.GetStatus());
      EXPECT_TRUE(c1.Value());
      auto c2 = fkc.Contains(Value(int64_t{999}));
      ASSERT_SUCCESS(c2.GetStatus());
      EXPECT_FALSE(c2.Value());

      SpillablePendingUpdateList fbuf;
      const std::string big_pad(512, 'k');
      for (int64_t i = 0; i < 24; ++i) {
        ASSERT_SUCCESS(fbuf.PushBack(Row({Value(big_pad + std::to_string(i))}),
                                     RowPosition(1, static_cast<slot_t>(i))));
      }
      EXPECT_TRUE(fbuf.Spilled());
      size_t seen_rows = 0;
      ASSERT_SUCCESS(fbuf.ForEach([&](const Row&, const RowPosition&) {
        ++seen_rows;
        return Status(Status::kSuccess);
      }));
      EXPECT_EQ(seen_rows, 24U);

      auto ref = FindReferencedParentKey(
          fc, ro.txn_, 0,
          [&](const std::function<Status(const Value&)>& emit) -> Status {
            for (int64_t k = 0; k < 25; ++k) {
              RETURN_IF_FAIL(emit(Value(k)));
            }
            return Status::kSuccess;
          },
          [&](const std::function<Status(const RowPosition&)>& emit) -> Status {
            return emit(RowPosition(999999, 0));
          });
      ASSERT_SUCCESS(ref.GetStatus());
      EXPECT_TRUE(ref.Value().has_value());
    }

    // ParallelScan::TryFoldLSTableBlocks directly with PrepareLSTableColumns
    // and SimpleComparePredicate across FOR widths 1, 2, 4, and int_cells.
    const Table& tw = *ro.GetTable("tl_w").Value();
    for (const auto& [slot, op, target] :
         std::vector<std::tuple<slot_t, BinaryOperation, int64_t>>{
             {0, BinaryOperation::kEquals, 25},
             {1, BinaryOperation::kEquals, 250},
             {2, BinaryOperation::kEquals, 120000},
             {3, BinaryOperation::kEquals, 100},
             {3, BinaryOperation::kNotEquals, 100},
             {3, BinaryOperation::kLessThan, 200},
             {3, BinaryOperation::kLessThanEquals, 200},
             {3, BinaryOperation::kGreaterThan, 100},
             {3, BinaryOperation::kGreaterThanEquals, 100},
         }) {
      ParallelScan ps(ro.txn_, tw, 2, 1);
      ASSERT_SUCCESS(ps.PrepareLSTableColumns({0, 1, 2, 3}).GetStatus());
      relational_detail::CompiledScanFilter flt;
      relational_detail::SimpleComparePredicate sp;
      sp.column = slot;
      sp.op = op;
      sp.constant = Value(target);
      sp.int_payload = true;
      sp.int_constant = target;
      flt.simple.push_back(sp);
      relational_detail::WorkerScanFilterPrograms progs =
          relational_detail::CompileWorkerFilter(flt, tw.GetSchema());
      ps.SetRowFilter({}, std::move(flt), std::move(progs));
      size_t hits = 0;
      auto folded = ps.TryFoldLSTableBlocks(
          2, [&](size_t, const LSTablePageBlock&, const uint32_t*, size_t n) {
            hits += n;
            return Status::kSuccess;
          });
      EXPECT_SUCCESS(folded.GetStatus());
      EXPECT_GT(hits, 0U);
    }

    // CrossJoin empty right + max_rows==0 + Dump + timeout.
    {
      auto l_in = std::make_shared<ConstantExecutor>(
          std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
      auto r_empty = std::make_shared<ConstantExecutor>(std::vector<Row>{});
      CrossJoin cj_empty(l_in, r_empty);
      std::ostringstream coss;
      cj_empty.Dump(coss, 0);
      DataChunk chunk;
      EXPECT_EQ(cj_empty.NextBatch(&chunk, 0), 0U);
      EXPECT_EQ(cj_empty.NextBatch(&chunk, 10), 0U);
      EXPECT_EQ(cj_empty.GetStatus(), Status::kSuccess);
    }

    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Insert KeyString branches + CrossJoin statement timeout +
  // MultiIndexCoveringScan heap fallback (uncovered column + version chain).
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext wctx = db->BeginContext();
    SqlEngine eng(*db);
    ExecSql(eng, wctx,
            "CREATE TABLE ins_s (k STRING PRIMARY KEY, v INT64) USING LSTABLE");
    ExecSql(eng, wctx,
            "INSERT INTO ins_s VALUES ('\\x01NULL', 1), ('normal', 2)");
    {
      auto res = eng.Execute(wctx,
                             "INSERT OR IGNORE INTO ins_s VALUES "
                             "('\\x01NULL', 3), ('ok', 4)");
      ASSERT_TRUE(res.HasValue());
      (void)res.Value().Collect();
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess);
    }
    ExecSql(eng, wctx,
            "CREATE TABLE mic_t (a INT64, b INT64, c STRING) USING LSTABLE");
    ExecSql(eng, wctx, "CREATE INDEX mic_idx_a ON mic_t(a)");
    ExecSql(eng, wctx, "CREATE INDEX mic_idx_b ON mic_t(b)");
    for (int64_t i = 0; i < 12; ++i) {
      ExecSql(eng, wctx,
              "INSERT INTO mic_t VALUES (" + std::to_string(i) + ", " +
                  std::to_string(i) + ", 'c_" + std::to_string(i) + "')");
    }
    ASSERT_SUCCESS(wctx.PreCommit());

    // Version chain + uncovered output slot on MultiIndexCoveringScan.
    TransactionContext cctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, mt, db->GetTable(cctx, "mic_t"));
    EXPECT_EQ(mt.IndexCount(), 2U);
    // Insert one more uncommitted row to dirty the page (IndexKeysMayBeStale).
    ASSERT_SUCCESS(
        mt.Insert(cctx.txn_,
                  Row({Value(int64_t{3}), Value(int64_t{3}), Value("dirty")}))
            .GetStatus());
    std::vector<BitmapIndexRange> ranges{
        BitmapIndexRange{.index = &mt.GetIndex(0),
                         .begin_key = {Value(int64_t{0})},
                         .end_key = {Value(int64_t{10})}},
        BitmapIndexRange{.index = &mt.GetIndex(1),
                         .begin_key = {Value(int64_t{2})},
                         .end_key = {Value(int64_t{8})}},
    };
    std::vector<TransactionManager::IndexReadGuard> guards(2);
    Schema mic_out(
        "", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
             Column("c", ValueType::kVarChar)});
    auto pred = BinaryExpressionExp(ColumnValueExp(ColumnName("", "a")),
                                    BinaryOperation::kGreaterThanEquals,
                                    ConstantValueExp(Value(int64_t{3})));
    MultiIndexCoveringScan mic(cctx.txn_, mt, std::move(ranges),
                               std::move(guards), pred, {0, 1, 2}, mic_out);
    std::ostringstream moss;
    mic.Dump(moss, 0);
    EXPECT_GE(DrainExecutor(&mic).size(), 5U);
    EXPECT_EQ(mic.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(cctx.PreCommit());
  }
}

TEST(ExecutorRelationalDirectTest,
     PipelineLoweringInsertAndHeapReturnCountsCoverage) {
  const std::string db_name = "reldir_pl_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext ctx = db->BeginContext();
  SqlEngine eng(*db);

  ExecSql(eng, ctx, "CREATE TABLE pl_t (a INT64 PRIMARY KEY, b INT64)");
  ExecSql(eng, ctx, "CREATE INDEX pl_idx ON pl_t(a)");
  ExecSql(eng, ctx,
          "INSERT INTO pl_t VALUES (1, 10), (2, 20), (3, 30), (4, 40)");
  ExecSql(eng, ctx,
          "CREATE TABLE fk_emp (id INT64 PRIMARY KEY, "
          "mgr INT64 REFERENCES fk_emp(id)) USING LSTABLE");
  ExecSql(eng, ctx, "INSERT INTO fk_emp VALUES (1, 1), (2, 1)");
  ExecSql(eng, ctx,
          "CREATE TABLE fk_par (id INT64 PRIMARY KEY, v INT64) USING LSTABLE");
  ExecSql(eng, ctx,
          "CREATE TABLE fk_chd (id INT64 PRIMARY KEY, "
          "pid INT64 REFERENCES fk_par(id)) USING LSTABLE");
  ExecSql(eng, ctx, "INSERT INTO fk_par VALUES (1, 10), (2, 20)");
  ExecSql(eng, ctx, "INSERT INTO fk_chd VALUES (10, 1)");

  {
    auto bad_fk = eng.Execute(ctx, "INSERT INTO fk_emp VALUES (3, 999)");
    if (bad_fk.HasValue()) {
      (void)bad_fk.Value().Collect();
      EXPECT_NE(bad_fk.Value().GetStatus(), Status::kSuccess);
    } else {
      EXPECT_NE(bad_fk.GetStatus(), Status::kSuccess);
    }

    auto rep_ok =
        eng.Execute(ctx, "INSERT OR REPLACE INTO fk_par VALUES (1, 11)");
    ASSERT_TRUE(rep_ok.HasValue());
    (void)rep_ok.Value().Collect();
    EXPECT_EQ(rep_ok.Value().GetStatus(), Status::kSuccess);

    auto rep_bad =
        eng.Execute(ctx, "INSERT OR REPLACE INTO fk_par VALUES (2, 22)");
    ASSERT_TRUE(rep_bad.HasValue());
    (void)rep_bad.Value().Collect();
    EXPECT_EQ(rep_bad.Value().GetStatus(), Status::kSuccess);
  }

  // Non-TLCS row-heap Q72 with inequality filters on cd & hd so d2_loaded,
  // d3_loaded, and fast_loaded are false in relational_return_counts.cpp.
  ExecSql(eng, ctx,
          "CREATE TABLE item (i_item_sk INT64 PRIMARY KEY, "
          "i_item_desc STRING)");
  ExecSql(eng, ctx,
          "CREATE TABLE warehouse (w_warehouse_sk INT64 PRIMARY KEY, "
          "w_warehouse_name STRING)");
  ExecSql(eng, ctx,
          "CREATE TABLE date_dim (d_date_sk INT64 PRIMARY KEY, d_date DATE, "
          "d_week_seq INT64, d_year INT64)");
  ExecSql(eng, ctx,
          "CREATE TABLE customer_demographics (cd_demo_sk INT64 PRIMARY KEY, "
          "cd_marital_status STRING)");
  ExecSql(eng, ctx,
          "CREATE TABLE household_demographics (hd_demo_sk INT64 PRIMARY KEY, "
          "hd_buy_potential STRING)");
  ExecSql(eng, ctx, "CREATE TABLE promotion (p_promo_sk INT64 PRIMARY KEY)");
  ExecSql(eng, ctx,
          "CREATE TABLE inventory (inv_date_sk INT64, inv_item_sk INT64, "
          "inv_warehouse_sk INT64, inv_quantity_on_hand INT64)");
  ExecSql(eng, ctx,
          "CREATE TABLE catalog_sales (cs_sold_date_sk INT64, "
          "cs_ship_date_sk INT64, cs_bill_cdemo_sk INT64, "
          "cs_bill_hdemo_sk INT64, cs_item_sk INT64, cs_promo_sk INT64, "
          "cs_order_number INT64, cs_quantity INT64)");
  ExecSql(eng, ctx,
          "CREATE TABLE catalog_returns (cr_item_sk INT64, "
          "cr_order_number INT64)");
  ExecSql(eng, ctx, "INSERT INTO item VALUES (1, 'A')");
  ExecSql(eng, ctx, "INSERT INTO warehouse VALUES (1, 'W')");
  ExecSql(eng, ctx,
          "INSERT INTO date_dim VALUES "
          "(1, DATE '2000-01-01', 100, 2000), "
          "(2, DATE '2000-01-02', 100, 2000), "
          "(10, DATE '2000-01-15', 102, 2000)");
  ExecSql(eng, ctx,
          "INSERT INTO customer_demographics VALUES (1, 'M'), (2, 'S')");
  ExecSql(eng, ctx,
          "INSERT INTO household_demographics VALUES (1, '>10000'), "
          "(2, '501-1000')");
  ExecSql(eng, ctx, "INSERT INTO promotion VALUES (1), (2)");
  ExecSql(eng, ctx, "INSERT INTO inventory VALUES (2, 1, 1, 5)");
  ExecSql(eng, ctx,
          "INSERT INTO catalog_sales VALUES (1, 10, 1, 1, 1, 1, 500, 10)");
  ExecSql(eng, ctx, "INSERT INTO catalog_returns VALUES (1, 500)");

  auto q72_stmt = ParseSelectStmt(
      "SELECT i_item_desc, w_warehouse_name, d1.d_week_seq, "
      "       SUM(CASE WHEN p_promo_sk IS NULL THEN 1 ELSE 0 END) AS no_promo, "
      "       SUM(CASE WHEN p_promo_sk IS NOT NULL THEN 1 ELSE 0 END) "
      "           AS promo, "
      "       COUNT(*) AS total_cnt "
      "FROM catalog_sales "
      "JOIN inventory ON (cs_item_sk = inv_item_sk) "
      "JOIN warehouse ON (w_warehouse_sk = inv_warehouse_sk) "
      "JOIN item ON (i_item_sk = cs_item_sk) "
      "JOIN customer_demographics ON (cs_bill_cdemo_sk = cd_demo_sk) "
      "JOIN household_demographics ON (cs_bill_hdemo_sk = hd_demo_sk) "
      "JOIN date_dim d1 ON (cs_sold_date_sk = d1.d_date_sk) "
      "JOIN date_dim d2 ON (inv_date_sk = d2.d_date_sk) "
      "JOIN date_dim d3 ON (cs_ship_date_sk = d3.d_date_sk) "
      "LEFT OUTER JOIN promotion ON (cs_promo_sk = p_promo_sk) "
      "LEFT OUTER JOIN catalog_returns ON "
      "  (cr_item_sk = cs_item_sk AND cr_order_number = cs_order_number) "
      "WHERE d1.d_week_seq = d2.d_week_seq "
      "  AND inv_quantity_on_hand < cs_quantity * 2 "
      "  AND d3.d_date > d1.d_date + 5 "
      "  AND hd_buy_potential <> '501-1000' "
      "  AND d1.d_year = 2000 "
      "  AND cd_marital_status <> 'S' "
      "GROUP BY i_item_desc, w_warehouse_name, d1.d_week_seq "
      "ORDER BY total_cnt DESC, i_item_desc, w_warehouse_name, d1.d_week_seq "
      "LIMIT 10");
  ASSERT_NE(q72_stmt, nullptr);
  RelationalExecutor q72_exec(ctx, q72_stmt);
  (void)DrainExecutor(&q72_exec);
  EXPECT_EQ(q72_exec.GetStatus(), Status::kSuccess);

  ASSIGN_OR_ASSERT_FAIL(Table, plt, db->GetTable(ctx, "pl_t"));
  auto fs =
      std::make_shared<FullScanPlan>(plt, TableStatistics(plt.GetSchema()));
  auto iscan = std::make_shared<IndexScanPlan>(
      plt, plt.GetIndex(0), TableStatistics(plt.GetSchema()),
      std::vector<Value>{Value(int64_t{1})},
      std::vector<Value>{Value(int64_t{4})}, true, Expression{});
  auto skip_plan = std::make_shared<IndexSkipScanPlan>(iscan);
  auto inc_plan = std::make_shared<IncrementalSortPlan>(
      fs,
      std::vector<SortKey>{
          SortKey{.expression = ColumnValueExp(ColumnName("pl_t", "a")),
                  .ascending = true,
                  .nulls_first = std::nullopt,
                  .collation = Collation::kNone}},
      std::vector<SortKey>{
          SortKey{.expression = ColumnValueExp(ColumnName("pl_t", "b")),
                  .ascending = true,
                  .nulls_first = std::nullopt,
                  .collation = Collation::kNone}});
  auto mm_plan = std::make_shared<MinMaxIndexPlan>(
      fs,
      NamedExpression(
          "mn", AggregateExpressionExp(AggregationType::kMin,
                                       ColumnValueExp(ColumnName("pl_t", "a")),
                                       false)),
      0, false);
  auto set_empty = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{}, SetOperationKind::kUnionAll);
  auto set_merge = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{fs, fs}, SetOperationKind::kUnionAll,
      std::vector<SortKey>{
          SortKey{.expression = ColumnValueExp(ColumnName("pl_t", "a")),
                  .ascending = true,
                  .nulls_first = std::nullopt,
                  .collation = Collation::kNone}});
  auto set_inter = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{fs, fs}, SetOperationKind::kIntersect);
  auto wcall = std::make_shared<WindowFunctionCallExpression>();
  wcall->function = "ROW_NUMBER";
  wcall->partition_by = {ColumnValueExp(ColumnName("pl_t", "a"))};
  wcall->order_by = {
      WindowOrderTerm{.expression = ColumnValueExp(ColumnName("pl_t", "b")),
                      .ascending = true,
                      .nulls_first = std::nullopt}};
  auto win_plan = std::make_shared<WindowPlan>(
      fs, std::vector<NamedExpression>{NamedExpression("rn", wcall)},
      WindowMemoryPolicy{.memory_budget_bytes = 64,
                         .spill_partition_count = 2});

  auto fs_r = std::make_shared<RelationRenamePlan>(fs, "r", "pl_t");
  auto prod_cross = std::make_shared<ProductPlan>(fs, fs_r);
  auto prod_semi = std::make_shared<ProductPlan>(
      fs, std::vector<ColumnName>{ColumnName("pl_t", "a")}, fs_r,
      std::vector<ColumnName>{ColumnName("r", "a")}, HashJoinMode::kInMemory,
      JoinKind::kSemi);
  prod_semi->PreferSemiReduction();
  auto prod_df = std::make_shared<ProductPlan>(
      fs, std::vector<ColumnName>{ColumnName("pl_t", "a")}, fs_r,
      std::vector<ColumnName>{ColumnName("r", "a")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  prod_df->PreferDynamicFilter(false);
  auto prod_tbl = std::make_shared<ProductPlan>(
      fs, std::vector<ColumnName>{ColumnName("pl_t", "a")}, plt,
      plt.GetIndex(0), std::vector<ColumnName>{ColumnName("pl_t", "a")},
      TableStatistics(plt.GetSchema()));
  auto mj_plan = std::make_shared<MergeJoinPlan>(
      fs, std::vector<ColumnName>{ColumnName("pl_t", "a")}, fs_r,
      std::vector<ColumnName>{ColumnName("r", "a")}, JoinKind::kInner,
      BinaryExpressionExp(ColumnValueExp(ColumnName("pl_t", "b")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("r", "b"))));
  auto bj_pred = BinaryExpressionExp(ColumnValueExp(ColumnName("pl_t", "a")),
                                     BinaryOperation::kLessThanEquals,
                                     ColumnValueExp(ColumnName("r", "a")));
  auto bj_plan = std::make_shared<BandJoinPlan>(
      fs, std::vector<ColumnName>{ColumnName("pl_t", "a")}, fs_r,
      std::vector<ColumnName>{ColumnName("r", "a")}, JoinKind::kInner,
      BinaryOperation::kLessThanEquals, bj_pred);
  auto inner_stmt = ParseSelectStmt("SELECT 1 AS k");
  ASSERT_NE(inner_stmt, nullptr);
  Schema ap_in_s("ap", {Column("k", ValueType::kInt64)});
  auto app_child =
      std::make_shared<ApplyPlan>(fs, inner_stmt, "ap", Expression{},
                                  JoinKind::kInner, fs->GetSchema() + ap_in_s);
  auto app_null = std::make_shared<ApplyPlan>(
      Plan{}, inner_stmt, "ap", Expression{}, JoinKind::kInner, ap_in_s);

  for (const Plan& p :
       std::vector<Plan>{skip_plan, inc_plan, mm_plan, set_empty, set_merge,
                         set_inter, win_plan, prod_cross, prod_semi, prod_df,
                         prod_tbl, mj_plan, bj_plan, app_child, app_null}) {
    auto lowered = PipelineLowering::LowerToExecutor(p, ctx);
    ASSERT_TRUE(lowered.HasValue());
    (void)DrainExecutor(lowered.Value().get());
    EXPECT_EQ(lowered.Value()->GetStatus(), Status::kSuccess);
  }

  // CrossJoin timeout path during TableConstruct.
  {
    Transaction::ScopedThreadStatementDeadline deadline_guard(1);
    std::vector<Row> many_rows;
    many_rows.reserve(600);
    for (int64_t i = 0; i < 600; ++i) {
      many_rows.emplace_back(std::vector<Value>{Value(i)});
    }
    CrossJoin cj_to(std::make_shared<ConstantExecutor>(
                        std::vector<Row>{Row({Value(int64_t{1})})}),
                    std::make_shared<ConstantExecutor>(std::move(many_rows)));
    (void)DrainExecutor(&cj_to);
    EXPECT_NE(cj_to.GetStatus(), Status::kSuccess);
  }

  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorRelationalDirectTest, SimdFkTwoLevelSkipScanSpillAndQ03Coverage) {
  // SimdComparisonKernel all ops & null masks.
  {
    constexpr size_t kN = 135;
    std::vector<int64_t> i1(kN);
    std::vector<int64_t> i2(kN);
    std::vector<double> d1(kN);
    std::vector<double> d2(kN);
    std::vector<std::string> sbuf(kN);
    std::vector<std::string_view> sv(kN);
    for (size_t i = 0; i < kN; ++i) {
      i1[i] = static_cast<int64_t>(i) - 20;
      i2[i] = static_cast<int64_t>((i * 3) % 50) - 25;
      d1[i] = (static_cast<double>(i) * 0.5) - 10.0;
      d2[i] = (static_cast<double>((i * 5) % 40) * 0.5) - 5.0;
      sbuf[i] = "s_" + std::to_string(i % 19);
      sv[i] = sbuf[i];
    }
    ValidityBitmap mask(kN, false);
    for (BinaryOperation op :
         {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
          BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
          BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
          BinaryOperation::kAdd}) {
      SimdComparisonKernel::CompareInt64(i1.data(), kN, op, int64_t{10}, &mask);
      SimdComparisonKernel::CompareDouble(d1.data(), kN, op, 5.0, &mask);
      SimdComparisonKernel::CompareString(sv.data(), kN, op, "s_7", &mask);
      SimdComparisonKernel::CompareInt64Vectors(i1.data(), i2.data(), kN, op,
                                                &mask);
      SimdComparisonKernel::CompareDoubleVectors(d1.data(), d2.data(), kN, op,
                                                 &mask);
    }
    SimdComparisonKernel::CompareString(sv.data(), kN, BinaryOperation::kEquals,
                                        "s_7", nullptr);
    SimdComparisonKernel::CompareInt64Vectors(
        i1.data(), i2.data(), kN, BinaryOperation::kEquals, nullptr);
    SimdComparisonKernel::CompareDoubleVectors(
        d1.data(), d2.data(), kN, BinaryOperation::kEquals, nullptr);
    EXPECT_EQ(mask.Size(), kN);
  }

  // SpillFile error & mismatch branches.
  {
    SpillFile sp;
    ASSERT_SUCCESS(sp.Append(Row({Value(int64_t{1})})));
    EXPECT_NE(sp.Append(Row({Value(int64_t{2})}), RowPosition(1, 0)),
              Status::kSuccess);
    ASSERT_SUCCESS(sp.FinishWriting());
    EXPECT_NE(sp.Append(Row({Value(int64_t{3})})), Status::kSuccess);

    SpillFile sp_pos;
    ASSERT_SUCCESS(sp_pos.Append(Row({Value(int64_t{1})}), RowPosition(1, 0)));
    EXPECT_NE(sp_pos.Append(Row({Value(int64_t{2})})), Status::kSuccess);
    ASSERT_SUCCESS(sp_pos.FinishWriting());
    EXPECT_NE(sp_pos.Append(Row({Value(int64_t{3})}), RowPosition(1, 1)),
              Status::kSuccess);
    EXPECT_NE(sp_pos.OpenRowReader().GetStatus(), Status::kSuccess);
    std::vector<std::pair<Row, RowPosition>> pr;
    ASSERT_SUCCESS(
        sp_pos.ForEachPositioned([&](const Row& row, const RowPosition& pos) {
          pr.emplace_back(row, pos);
        }));
    EXPECT_EQ(pr.size(), 1U);
  }

  const std::string db_name = "reldir_q03_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);

    // Self-ref vacated_keys + reverse-FK conflict on Insert kReplace.
    ExecSql(eng, ctx,
            "CREATE TABLE emp2 (id INT64 PRIMARY KEY, code INT64, "
            "mgr INT64) USING LSTABLE");
    ExecSql(eng, ctx, "INSERT INTO emp2 VALUES (1, 100, 100), (2, 200, 100)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, e2, db->GetTable(ctx, "emp2"));
      auto rep_src = std::make_shared<ConstantExecutor>(std::vector<Row>{
          Row({Value(int64_t{1}), Value(int64_t{101}), Value(int64_t{101})}),
          Row({Value(int64_t{3}), Value(int64_t{300}), Value(int64_t{100})}),
      });
      Insert ins_rep(ctx.txn_, &e2, rep_src, InsertExecutionMode::kReplace,
                     true, {}, -1,
                     {ForeignKeyCheck{
                         .child_offset = 2, .parent = &e2, .parent_offset = 1}},
                     {ReferencedByCheck{
                         .child = &e2, .child_offset = 2, .parent_offset = 1}});
      (void)DrainExecutor(&ins_rep);
      EXPECT_NE(ins_rep.GetStatus(), Status::kSuccess);
    }

    // Two-level ForeignKeyCounts spill (>= 2500 x 128B keys under 64B).
    ExecSql(eng, ctx,
            "CREATE TABLE fk_big (k STRING PRIMARY KEY) USING LSTABLE");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, fb, db->GetTable(ctx, "fk_big"));
      const std::string kpad(115, 'k');
      for (int64_t i = 0; i < 2600; ++i) {
        ASSERT_SUCCESS(
            fb.Insert(ctx.txn_, Row({Value(kpad + std::to_string(i))}))
                .GetStatus());
      }
      struct BudgetReset {
        BudgetReset() = default;
        BudgetReset(const BudgetReset&) = delete;
        BudgetReset& operator=(const BudgetReset&) = delete;
        BudgetReset(BudgetReset&&) = delete;
        BudgetReset& operator=(BudgetReset&&) = delete;
        ~BudgetReset() { ForeignKeyCounts::SetBudgetBytesForTest(0); }
      } guard;
      ForeignKeyCounts::SetBudgetBytesForTest(64);
      ASSIGN_OR_ASSERT_FAIL(ForeignKeyCounts, fkc,
                            BuildForeignKeyCounts(fb, ctx.txn_, 0));
      EXPECT_TRUE(fkc.Contains(Value(kpad + "0")).Value());
      EXPECT_TRUE(fkc.Contains(Value(kpad + "1300")).Value());
      EXPECT_FALSE(fkc.Contains(Value(kpad + "missing")).Value());
      EXPECT_FALSE(fkc.Contains(Value("0_before_all")).Value());
      for (int64_t j = 0; j < 60; ++j) {
        ASSERT_SUCCESS(
            fkc.IncrementKey(Value(kpad + "extra_" + std::to_string(j))));
      }
      ASSERT_SUCCESS(fkc.DecrementKey(Value(kpad + "0")));
      for (int64_t j = 0; j < 40; ++j) {
        ASSERT_SUCCESS(
            fkc.DecrementKey(Value(kpad + "extra_" + std::to_string(j))));
      }
      EXPECT_TRUE(fkc.Contains(Value(kpad + "extra_55")).Value());
      EXPECT_FALSE(fkc.Contains(Value(kpad + "0")).Value());
    }

    // SkipScanDistinct with empty/invisible leading prefix (both ASC & DESC).
    ExecSql(eng, ctx,
            "CREATE TABLE ssd_t (a INT64, b INT64, v INT64) USING LSTABLE");
    ExecSql(eng, ctx, "CREATE INDEX ssd_ab ON ssd_t(a, b)");
    for (int64_t a = 1; a <= 4; ++a) {
      for (int64_t b = 1; b <= 3; ++b) {
        ExecSql(eng, ctx,
                "INSERT INTO ssd_t VALUES (" + std::to_string(a) + ", " +
                    std::to_string(b) + ", " + std::to_string((a * 10) + b) +
                    ")");
      }
    }
    ExecSql(eng, ctx, "DELETE FROM ssd_t WHERE a = 1 OR a = 3");
    ASSERT_SUCCESS(ctx.PreCommit());

    {
      TransactionContext sctx = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, st, db->GetTable(sctx, "ssd_t"));
      const Index& idx = st.GetIndex(0);
      for (bool asc : {true, false}) {
        SkipScanDistinct ssd(
            sctx.txn_, st, idx, std::vector<Value>{Value(int64_t{1})},
            std::vector<Value>{Value(int64_t{4})}, asc, Expression{},
            st.GetSchema(), 1, TransactionManager::IndexReadGuard{});
        std::ostringstream soss;
        ssd.Dump(soss, 0);
        DataChunk chunk;
        EXPECT_EQ(ssd.NextBatch(nullptr, 10), 0U);
        EXPECT_EQ(ssd.NextBatch(&chunk, 0), 0U);
        EXPECT_GE(DrainExecutor(&ssd).size(), 2U);
        EXPECT_EQ(ssd.GetStatus(), Status::kSuccess);
      }
      ASSERT_SUCCESS(sctx.PreCommit());
    }

    // Compacted + reopened TPC-H Q03 for TryGatherMmapFixedColumns.
    {
      TransactionContext qctx = db->BeginContext();
      SqlEngine qeng(*db);
      ExecSql(qeng, qctx,
              "CREATE TABLE customer (c_custkey INT64 PRIMARY KEY, "
              "c_mktsegment STRING) USING LSTABLE");
      ExecSql(qeng, qctx,
              "CREATE TABLE orders (o_orderkey INT64 PRIMARY KEY, "
              "o_custkey INT64, o_orderdate DATE, o_shippriority INT64) "
              "USING LSTABLE");
      ExecSql(qeng, qctx,
              "CREATE TABLE lineitem (l_orderkey INT64, l_shipdate DATE, "
              "l_extendedprice DOUBLE, l_discount DOUBLE, pad STRING) "
              "USING LSTABLE");
      ASSIGN_OR_ASSERT_FAIL(Table, tc, db->GetTable(qctx, "customer"));
      ASSIGN_OR_ASSERT_FAIL(Table, to, db->GetTable(qctx, "orders"));
      ASSIGN_OR_ASSERT_FAIL(Table, tl, db->GetTable(qctx, "lineitem"));
      for (int64_t c = 1; c <= 10; ++c) {
        ASSERT_SUCCESS(tc.Insert(qctx.txn_, Row({Value(c), Value("BUILDING")}))
                           .GetStatus());
      }
      const std::string lpad(128, 'q');
      for (int64_t ok = 1; ok <= 1500; ++ok) {
        ASSERT_SUCCESS(
            to.Insert(qctx.txn_,
                      Row({Value(ok), Value((ok % 10) + 1),
                           Value::DateFromDays(9150), Value(int64_t{0})}))
                .GetStatus());
        for (int64_t rep = 0; rep < 4; ++rep) {
          // Only 10% of rows have l_shipdate > 9205 so
          // TryGatherMmapFixedColumns and cross-worker same-orderkey run
          // boundaries execute.
          const int64_t sd = ((ok + rep) % 10 == 0) ? 9210 : 9180;
          ASSERT_SUCCESS(
              tl.Insert(qctx.txn_,
                        Row({Value(ok), Value::DateFromDays(sd), Value(100.0),
                             Value(0.05), Value(std::string(lpad))}))
                  .GetStatus());
        }
      }

      // Uncompacted >= 2048-row dims for relational_preaggregation.cpp:405-422
      // and 1081-1107.
      ExecSql(qeng, qctx,
              "CREATE TABLE pd_row_lo (d_pk INT64, d_cat STRING, "
              "d_sub STRING)");
      ExecSql(qeng, qctx,
              "CREATE TABLE pd_row_hi (d_pk INT64, d_cat STRING, "
              "d_sub STRING)");
      ExecSql(qeng, qctx, "CREATE TABLE pe_row (e_pk INT64, e_flag INT64)");
      ExecSql(qeng, qctx,
              "CREATE TABLE pf_row (f_dpk INT64, f_epk INT64, f_val INT64)");
      ASSIGN_OR_ASSERT_FAIL(Table, prl, db->GetTable(qctx, "pd_row_lo"));
      ASSIGN_OR_ASSERT_FAIL(Table, prh, db->GetTable(qctx, "pd_row_hi"));
      ASSIGN_OR_ASSERT_FAIL(Table, per, db->GetTable(qctx, "pe_row"));
      ASSIGN_OR_ASSERT_FAIL(Table, pfr, db->GetTable(qctx, "pf_row"));
      for (int64_t i = 0; i < 2100; ++i) {
        ASSERT_SUCCESS(
            prl.Insert(qctx.txn_,
                       Row({Value(i), Value("c_" + std::to_string(i % 4)),
                            Value("s_" + std::to_string(i % 5))}))
                .GetStatus());
        ASSERT_SUCCESS(
            prh.Insert(qctx.txn_,
                       Row({Value(i), Value("u_" + std::to_string(i)),
                            Value("v_" + std::to_string(i % 700))}))
                .GetStatus());
      }
      for (int64_t i = 0; i < 16; ++i) {
        ASSERT_SUCCESS(per.Insert(qctx.txn_, Row({Value(i), Value(int64_t{1})}))
                           .GetStatus());
        ASSERT_SUCCESS(
            pfr.Insert(qctx.txn_, Row({Value(i * 10), Value(i), Value(i + 1)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(qctx.PreCommit());
    }
    {
      TransactionContext cctx = db->BeginContext();
      for (std::string_view t : {"customer", "orders", "lineitem"}) {
        ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, t));
      }
      ASSERT_SUCCESS(cctx.PreCommit());
    }
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ro = db->BeginReadOnlyContext();
    auto q03 = ParseSelectStmt(
        "SELECT l_orderkey, "
        "       SUM(l_extendedprice * (1 - l_discount)) AS revenue, "
        "       o_orderdate, o_shippriority "
        "FROM customer, orders, lineitem "
        "WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey "
        "  AND l_orderkey = o_orderkey AND o_orderdate < DATE '1995-03-15' "
        "  AND l_shipdate > DATE '1995-03-15' "
        "GROUP BY l_orderkey, o_orderdate, o_shippriority "
        "ORDER BY revenue DESC, o_orderdate LIMIT 10");
    ASSERT_NE(q03, nullptr);
    RelationalExecutor ex03(ro, q03);
    EXPECT_FALSE(DrainExecutor(&ex03).empty());
    EXPECT_EQ(ex03.GetStatus(), Status::kSuccess);

    for (std::string_view rsql : {
             "SELECT pd_row_lo.d_cat, pd_row_lo.d_sub, SUM(pf_row.f_val) "
             "FROM pf_row JOIN pd_row_lo ON pf_row.f_dpk = pd_row_lo.d_pk "
             "JOIN pe_row ON pf_row.f_epk = pe_row.e_pk "
             "GROUP BY ROLLUP(pd_row_lo.d_cat, pd_row_lo.d_sub)",
             "SELECT pd_row_hi.d_cat, pd_row_hi.d_sub, SUM(pf_row.f_val) "
             "FROM pf_row JOIN pd_row_hi ON pf_row.f_dpk = pd_row_hi.d_pk "
             "JOIN pe_row ON pf_row.f_epk = pe_row.e_pk "
             "GROUP BY ROLLUP(pd_row_hi.d_cat, pd_row_hi.d_sub)",
             // >= 16384 combined rows in set ops -> parallel unsafe-cell check.
             "WITH big AS (SELECT p.d_pk AS x, 'v' AS s "
             "             FROM pd_row_lo p CROSS JOIN pe_row e WHERE e.e_pk < "
             "5) "
             "(SELECT x, s FROM big) UNION DISTINCT (SELECT x, s FROM big)",
         }) {
      auto rstmt = ParseSelectStmt(rsql);
      ASSERT_NE(rstmt, nullptr) << rsql;
      RelationalExecutor rex(ro, rstmt);
      (void)DrainExecutor(&rex);
      EXPECT_EQ(rex.GetStatus(), Status::kSuccess) << rsql;
    }

    // TableSampleExecutor error & unsigned branches.
    {
      Schema ts_s("", {Column("v", ValueType::kInt64)});
      for (const TableSampleSpec& bad_spec : std::vector<TableSampleSpec>{
               [] {
                 TableSampleSpec s;
                 s.size = ConstantValueExp(Value());
                 return s;
               }(),
               [] {
                 TableSampleSpec s;
                 s.size = ConstantValueExp(Value("bad"));
                 return s;
               }(),
               [] {
                 TableSampleSpec s;
                 s.size = ConstantValueExp(Value(int64_t{5}));
                 s.repeatable_seed = ConstantValueExp(Value(int64_t{-1}));
                 return s;
               }(),
               [] {
                 TableSampleSpec s;
                 s.size = ConstantValueExp(Value(int64_t{5}));
                 s.repeatable_seed = ConstantValueExp(Value("bad"));
                 return s;
               }(),
           }) {
        TableSampleExecutor tse(ro,
                                std::make_shared<ConstantExecutor>(
                                    std::vector<Row>{Row({Value(int64_t{1})})}),
                                ts_s, bad_spec);
        (void)DrainExecutor(&tse);
        EXPECT_NE(tse.GetStatus(), Status::kSuccess);
      }
    }

    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Sparse-key (>= 20M span) Q38 IntersectCounts + Q08 MarketShare +
  // uncompacted QuotientSetCounts fallbacks.
  {
    const std::string sp_db = "reldir_sp_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(sp_db));
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);

    ExecSql(eng, ctx,
            "CREATE TABLE q_d (d_date_sk INT64, d_date DATE, "
            "d_month_seq INT64) USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE q_c (c_customer_sk INT64, c_last_name STRING, "
            "c_first_name STRING) USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE q_ss (ss_sold_date_sk INT64, "
            "ss_customer_sk INT64) USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE q_cs (cs_sold_date_sk INT64, "
            "cs_bill_customer_sk INT64) USING LSTABLE");
    ExecSql(eng, ctx,
            "INSERT INTO q_d VALUES (1, DATE '2000-01-01', 1200), "
            "(2, DATE '2000-02-01', 1201)");
    ExecSql(eng, ctx,
            "INSERT INTO q_c VALUES (1, 'Smith', 'Alice'), "
            "(50000000, 'Doe', 'Bob')");
    ExecSql(eng, ctx, "INSERT INTO q_ss VALUES (1, 1), (2, 50000000)");
    ExecSql(eng, ctx, "INSERT INTO q_cs VALUES (1, 1), (2, 50000000)");

    ExecSql(eng, ctx,
            "CREATE TABLE sp_part (p_partkey INT64, p_type STRING) "
            "USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE sp_supp (s_suppkey INT64, s_nationkey INT64) "
            "USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE sp_cust (c_custkey INT64, c_nationkey INT64) "
            "USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE sp_ord (o_orderkey INT64, o_custkey INT64, "
            "o_orderdate DATE) USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE sp_li (l_orderkey INT64, l_partkey INT64, "
            "l_suppkey INT64, l_extendedprice DOUBLE, l_discount DOUBLE) "
            "USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE sp_nat (n_nationkey INT64, n_name STRING, "
            "n_regionkey INT64) USING LSTABLE");
    ExecSql(eng, ctx,
            "CREATE TABLE sp_reg (r_regionkey INT64, r_name STRING) "
            "USING LSTABLE");
    ExecSql(eng, ctx, "INSERT INTO sp_reg VALUES (1, 'AMERICA')");
    ExecSql(
        eng, ctx,
        "INSERT INTO sp_nat VALUES (1, 'BRAZIL', 1), (50000000, 'PERU', 1)");
    ExecSql(eng, ctx,
            "INSERT INTO sp_part VALUES "
            "(1, 'ECONOMY ANODIZED STEEL'), "
            "(50000000, 'ECONOMY ANODIZED STEEL')");
    ExecSql(eng, ctx,
            "INSERT INTO sp_supp VALUES (1, 1), (50000000, 50000000)");
    ExecSql(eng, ctx,
            "INSERT INTO sp_cust VALUES (1, 1), (50000000, 50000000)");
    ExecSql(eng, ctx,
            "INSERT INTO sp_ord VALUES (1, 1, DATE '1995-06-01'), "
            "(50000000, 50000000, DATE '1996-06-01')");
    ExecSql(eng, ctx,
            "INSERT INTO sp_li VALUES (1, 1, 1, 100.0, 0.1), "
            "(50000000, 50000000, 50000000, 200.0, 0.1)");

    for (std::string_view sql : {
             "SELECT COUNT(*) FROM ("
             "  (SELECT DISTINCT c_last_name, c_first_name, d_date "
             "   FROM q_ss, q_d, q_c "
             "   WHERE ss_sold_date_sk = d_date_sk AND ss_customer_sk = "
             "c_customer_sk "
             "     AND d_month_seq BETWEEN 1200 AND 1211) "
             "  INTERSECT DISTINCT "
             "  (SELECT DISTINCT c_last_name, c_first_name, d_date "
             "   FROM q_cs, q_d, q_c "
             "   WHERE cs_sold_date_sk = d_date_sk AND cs_bill_customer_sk = "
             "c_customer_sk "
             "     AND d_month_seq BETWEEN 1200 AND 1211)"
             ") hot_cust LIMIT 100",
             "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, "
             "       SUM(CASE WHEN n2.n_name = 'BRAZIL' "
             "                THEN l_extendedprice * (1 - l_discount) "
             "                ELSE 0 END) / "
             "       SUM(l_extendedprice * (1 - l_discount)) AS mkt_share "
             "FROM sp_part, sp_supp, sp_li, sp_ord, sp_cust, "
             "     sp_nat n1, sp_nat n2, sp_reg "
             "WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey "
             "  AND l_orderkey = o_orderkey AND o_custkey = c_custkey "
             "  AND c_nationkey = n1.n_nationkey "
             "  AND n1.n_regionkey = r_regionkey "
             "  AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey "
             "  AND o_orderdate >= DATE '1995-01-01' "
             "  AND o_orderdate <= DATE '1996-12-31' "
             "  AND p_type = 'ECONOMY ANODIZED STEEL' "
             "GROUP BY EXTRACT(YEAR FROM o_orderdate) ORDER BY o_year",
             "(SELECT ARRAY[x] AS a FROM (SELECT 1 AS x UNION ALL SELECT 2 AS "
             "x)) "
             "INTERSECT DISTINCT "
             "(SELECT ARRAY[x] AS a FROM (SELECT 2 AS x UNION ALL SELECT 3 AS "
             "x))",
             "(SELECT ARRAY[x] AS a FROM (SELECT 1 AS x UNION ALL SELECT 2 AS "
             "x)) "
             "EXCEPT DISTINCT "
             "(SELECT ARRAY[x] AS a FROM (SELECT 2 AS x UNION ALL SELECT 3 AS "
             "x))",
             "SELECT o_year, "
             "       SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / "
             "       SUM(volume) AS mkt_share "
             "FROM ("
             "  SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, "
             "         l_extendedprice * (1 - l_discount) AS volume, "
             "         n2.n_name AS nation "
             "  FROM sp_part, sp_supp, sp_li, sp_ord, sp_cust, "
             "       sp_nat n1, sp_nat n2, sp_reg "
             "  WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey "
             "    AND l_orderkey = o_orderkey AND o_custkey = c_custkey "
             "    AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = "
             "r_regionkey "
             "    AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey "
             "    AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE "
             "'1996-12-31' "
             "    AND p_type = 'ECONOMY ANODIZED STEEL'"
             ") all_nations GROUP BY o_year ORDER BY o_year",
         }) {
      auto stmt = ParseSelectStmt(sql);
      ASSERT_NE(stmt, nullptr) << sql;
      RelationalExecutor ex(ctx, stmt);
      (void)DrainExecutor(&ex);
      EXPECT_EQ(ex.GetStatus(), Status::kSuccess) << sql;
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST(ExecutorRelationalDirectTest,
     AggConstLateMatNonUniqueUpdateAndTlcsScanCoverage) {
  // 1. AggregationExecutor multi-batch constant BIT_AND/OR/XOR, LOGICAL_AND/OR,
  //    MIN/MAX (signed + unsigned), plus all-NULL column.
  {
    Schema agg_in(
        "", {Column("v", ValueType::kInt64), Column("n", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(1100);
    for (int64_t i = 0; i < 1100; ++i) {
      rows.emplace_back(std::vector<Value>{Value(i), Value()});
    }
    auto src = std::make_shared<ConstantExecutor>(std::move(rows));
    auto cu5 =
        std::make_shared<ConstantValue>(Value(int64_t{5}).WithUnsigned());
    auto cs3 = std::make_shared<ConstantValue>(Value(int64_t{3}));
    AggregationExecutor agg(
        src, agg_in,
        {NamedExpression(
             "mn", AggregateExpressionExp(AggregationType::kMin, cs3, false)),
         NamedExpression(
             "mx", AggregateExpressionExp(AggregationType::kMax, cs3, false)),
         NamedExpression("bas", AggregateExpressionExp(AggregationType::kBitAnd,
                                                       cs3, false)),
         NamedExpression("bau", AggregateExpressionExp(AggregationType::kBitAnd,
                                                       cu5, false)),
         NamedExpression("bos", AggregateExpressionExp(AggregationType::kBitOr,
                                                       cs3, false)),
         NamedExpression("bou", AggregateExpressionExp(AggregationType::kBitOr,
                                                       cu5, false)),
         NamedExpression("bxs", AggregateExpressionExp(AggregationType::kBitXor,
                                                       cs3, false)),
         NamedExpression("bxu", AggregateExpressionExp(AggregationType::kBitXor,
                                                       cu5, false)),
         NamedExpression("la", AggregateExpressionExp(
                                   AggregationType::kLogicalAnd, cs3, false)),
         NamedExpression("lo", AggregateExpressionExp(
                                   AggregationType::kLogicalOr, cs3, false)),
         NamedExpression(
             "sn", AggregateExpressionExp(AggregationType::kSum,
                                          ColumnValueExp(ColumnName("", "n")),
                                          false))});
    auto out = DrainExecutor(&agg);
    EXPECT_EQ(agg.GetStatus(), Status::kSuccess);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_TRUE(out[0][3].IsUnsigned());
    EXPECT_TRUE(out[0][10].IsNull());
  }

  // 2. LateMaterializationJoin invalid contracts + Update non-unique
  //    vacated_keys + no-LIMIT Q72 DESC NULLS LAST + TLCS chain scan.
  const std::string db_name = "reldir_alu_" + RandomString();
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);

    ExecSql(eng, ctx,
            "CREATE TABLE lm_arr (a INT64, arr ARRAY<INT64>) USING LSTABLE");
    ExecSql(eng, ctx, "CREATE TABLE lm_ok (id INT64 PRIMARY KEY, b INT64)");
    ExecSql(eng, ctx, "CREATE INDEX lm_idx ON lm_ok(id)");
    ExecSql(eng, ctx, "INSERT INTO lm_ok VALUES (1, 10), (2, 20)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(ctx, "lm_arr"));
      ASSIGN_OR_ASSERT_FAIL(Table, tk, db->GetTable(ctx, "lm_ok"));
      auto left_one = std::make_shared<ConstantExecutor>(
          std::vector<Row>{Row({Value(int64_t{1})})});
      Schema os("", {Column("x", ValueType::kInt64)});

      LateMaterializationJoin lm_null(ctx.txn_, nullptr, {0}, tk,
                                      tk.GetIndex(0), {0}, os);
      (void)DrainExecutor(&lm_null);
      EXPECT_NE(lm_null.GetStatus(), Status::kSuccess);

      LateMaterializationJoin lm_arr(ctx.txn_, left_one, {0}, ta,
                                     tk.GetIndex(0), {0}, os);
      (void)DrainExecutor(&lm_arr);
      EXPECT_NE(lm_arr.GetStatus(), Status::kSuccess);

      LateMaterializationJoin lm_oob(ctx.txn_, left_one, {0}, tk,
                                     tk.GetIndex(0), {0}, os, nullptr, false,
                                     {99});
      (void)DrainExecutor(&lm_oob);
      EXPECT_NE(lm_oob.GetStatus(), Status::kSuccess);

      LateMaterializationJoin lm_bad_rid(
          ctx.txn_, left_one, tk, os,
          LateMaterializationRowIdBinding{.page_column = 0, .slot_column = 0});
      (void)DrainExecutor(&lm_bad_rid);
      EXPECT_NE(lm_bad_rid.GetStatus(), Status::kSuccess);

      LateMaterializationJoin lm_bad_eq(ctx.txn_, left_one, {}, tk,
                                        tk.GetIndex(0), {0}, os);
      (void)DrainExecutor(&lm_bad_eq);
      EXPECT_NE(lm_bad_eq.GetStatus(), Status::kSuccess);
    }

    // Update non-unique referenced column (another row retains key = 10).
    ExecSql(eng, ctx,
            "CREATE TABLE upd_nu_p (id INT64 PRIMARY KEY, code INT64) "
            "USING LSTABLE");
    ExecSql(eng, ctx, "CREATE TABLE upd_nu_c (pid INT64) USING LSTABLE");
    ExecSql(eng, ctx, "INSERT INTO upd_nu_c VALUES (10)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, up, db->GetTable(ctx, "upd_nu_p"));
      ASSIGN_OR_ASSERT_FAIL(Table, uc, db->GetTable(ctx, "upd_nu_c"));
      ASSERT_SUCCESS(
          up.Insert(ctx.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
              .GetStatus());
      for (int64_t i = 2; i <= 270; ++i) {
        ASSERT_SUCCESS(up.Insert(ctx.txn_, Row({Value(i), Value(int64_t{10})}))
                           .GetStatus());
      }
      auto sel_one = std::make_shared<Selection>(
          BinaryExpressionExp(ColumnValueExp(ColumnName("upd_nu_p", "id")),
                              BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1}))),
          up.GetSchema(), std::make_shared<FullScan>(ctx.txn_, up));
      auto proj_one = std::make_shared<Projection>(
          std::vector<NamedExpression>{
              NamedExpression("id",
                              ColumnValueExp(ColumnName("upd_nu_p", "id"))),
              NamedExpression("code", ConstantValueExp(Value(int64_t{99})))},
          up.GetSchema(), sel_one);
      Update upd(ctx.txn_, &up, proj_one, -1, false, {},
                 {ReferencedByCheck{
                     .child = &uc, .child_offset = 0, .parent_offset = 1}});
      (void)DrainExecutor(&upd);
      EXPECT_EQ(upd.GetStatus(), Status::kSuccess);
    }

    // Q72 no-LIMIT + NULL i_item_desc & DESC NULLS LAST sort.
    ExecSql(eng, ctx,
            "CREATE TABLE item (i_item_sk INT64 PRIMARY KEY, "
            "i_item_desc STRING)");
    ExecSql(eng, ctx,
            "CREATE TABLE warehouse (w_warehouse_sk INT64 PRIMARY KEY, "
            "w_warehouse_name STRING)");
    ExecSql(eng, ctx,
            "CREATE TABLE date_dim (d_date_sk INT64 PRIMARY KEY, d_date DATE, "
            "d_week_seq INT64, d_year INT64)");
    ExecSql(eng, ctx,
            "CREATE TABLE customer_demographics (cd_demo_sk INT64 PRIMARY KEY, "
            "cd_marital_status STRING)");
    ExecSql(
        eng, ctx,
        "CREATE TABLE household_demographics (hd_demo_sk INT64 PRIMARY KEY, "
        "hd_buy_potential STRING)");
    ExecSql(eng, ctx, "CREATE TABLE promotion (p_promo_sk INT64 PRIMARY KEY)");
    ExecSql(eng, ctx,
            "CREATE TABLE inventory (inv_date_sk INT64, inv_item_sk INT64, "
            "inv_warehouse_sk INT64, inv_quantity_on_hand INT64)");
    ExecSql(eng, ctx,
            "CREATE TABLE catalog_sales (cs_sold_date_sk INT64, "
            "cs_ship_date_sk INT64, cs_bill_cdemo_sk INT64, "
            "cs_bill_hdemo_sk INT64, cs_item_sk INT64, cs_promo_sk INT64, "
            "cs_order_number INT64, cs_quantity INT64)");
    ExecSql(eng, ctx,
            "CREATE TABLE catalog_returns (cr_item_sk INT64, "
            "cr_order_number INT64)");
    ExecSql(eng, ctx,
            "INSERT INTO item VALUES (1, 'Alpha'), (2, NULL), (3, 'Beta')");
    ExecSql(eng, ctx, "INSERT INTO warehouse VALUES (1, 'Wh1'), (2, 'Wh2')");
    ExecSql(eng, ctx,
            "INSERT INTO date_dim VALUES "
            "(1, DATE '2000-01-01', 100, 2000), "
            "(2, DATE '2000-01-02', 100, 2000), "
            "(10, DATE '2000-01-15', 102, 2000)");
    ExecSql(eng, ctx, "INSERT INTO customer_demographics VALUES (1, 'M')");
    ExecSql(eng, ctx,
            "INSERT INTO household_demographics VALUES (1, '>10000')");
    ExecSql(eng, ctx, "INSERT INTO promotion VALUES (1)");
    ExecSql(eng, ctx,
            "INSERT INTO inventory VALUES (2, 1, 1, 5), (2, 2, 1, 5), "
            "(2, 3, 2, 5)");
    ExecSql(eng, ctx,
            "INSERT INTO catalog_sales VALUES "
            "(1, 10, 1, 1, 1, 1, 500, 10), (1, 10, 1, 1, 2, NULL, 501, 10), "
            "(1, 10, 1, 1, 3, NULL, 502, 10)");
    ExecSql(eng, ctx, "INSERT INTO catalog_returns VALUES (1, 500)");
    auto q72_nolim = ParseSelectStmt(
        "SELECT i_item_desc, w_warehouse_name, d1.d_week_seq, "
        "       SUM(CASE WHEN p_promo_sk IS NULL THEN 1 ELSE 0 END) AS np, "
        "       SUM(CASE WHEN p_promo_sk IS NOT NULL THEN 1 ELSE 0 END) AS pr, "
        "       COUNT(*) AS total_cnt "
        "FROM catalog_sales "
        "JOIN inventory ON (cs_item_sk = inv_item_sk) "
        "JOIN warehouse ON (w_warehouse_sk = inv_warehouse_sk) "
        "JOIN item ON (i_item_sk = cs_item_sk) "
        "JOIN customer_demographics ON (cs_bill_cdemo_sk = cd_demo_sk) "
        "JOIN household_demographics ON (cs_bill_hdemo_sk = hd_demo_sk) "
        "JOIN date_dim d1 ON (cs_sold_date_sk = d1.d_date_sk) "
        "JOIN date_dim d2 ON (inv_date_sk = d2.d_date_sk) "
        "JOIN date_dim d3 ON (cs_ship_date_sk = d3.d_date_sk) "
        "LEFT OUTER JOIN promotion ON (cs_promo_sk = p_promo_sk) "
        "LEFT OUTER JOIN catalog_returns ON "
        "  (cr_item_sk = cs_item_sk AND cr_order_number = cs_order_number) "
        "WHERE d1.d_week_seq = d2.d_week_seq "
        "  AND inv_quantity_on_hand < cs_quantity * 2 "
        "  AND d3.d_date > d1.d_date + 5 "
        "  AND hd_buy_potential = '>10000' "
        "  AND d1.d_year = 2000 AND cd_marital_status = 'M' "
        "GROUP BY i_item_desc, w_warehouse_name, d1.d_week_seq "
        "ORDER BY total_cnt DESC NULLS LAST, i_item_desc ASC NULLS LAST, "
        "         w_warehouse_name DESC NULLS FIRST, d1.d_week_seq DESC");
    ASSERT_NE(q72_nolim, nullptr);
    RelationalExecutor ex_nl(ctx, q72_nolim);
    EXPECT_EQ(DrainExecutor(&ex_nl).size(), 3U);
    EXPECT_EQ(ex_nl.GetStatus(), Status::kSuccess);

    // Compacted table for TryCreateDirectColumnarScanOrTopNExecutor chain.
    ExecSql(eng, ctx, "CREATE TABLE tscan (a INT64, b INT64) USING LSTABLE");
    ExecSql(eng, ctx, "INSERT INTO tscan VALUES (1, 10), (2, 20), (3, 30)");
    ASSERT_SUCCESS(ctx.PreCommit());
    {
      TransactionContext cctx = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "tscan"));
      ASSERT_SUCCESS(cctx.PreCommit());
    }
    ASSERT_SUCCESS(db->WriteCheckpoint().GetStatus());
  }

  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ts, db->GetTable(ro, "tscan"));
    auto fs =
        std::make_shared<FullScanPlan>(ts, TableStatistics(ts.GetSchema()));
    auto sel = std::make_shared<SelectionPlan>(
        fs,
        BinaryExpressionExp(ColumnValueExp(ColumnName("tscan", "a")),
                            BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        fs->GetStats());
    auto srt = std::make_shared<SortPlan>(
        sel, std::vector<SortKey>{
                 SortKey{.expression = ColumnValueExp(ColumnName("tscan", "b")),
                         .ascending = true,
                         .nulls_first = std::nullopt,
                         .collation = Collation::kNone}});
    auto dir_ex = TryCreateDirectColumnarScanOrTopNExecutor(
        srt, ro, false, {ColumnValueExp(ColumnName("tscan", "b"))}, {true},
        {std::nullopt},
        {OocSortSink::KeySpec{.expression = ColumnValueExp(ColumnName("", "b")),
                              .ascending = true,
                              .nulls_first = std::nullopt,
                              .collation = Collation::kNone,
                              .column_slot = 1}},
        true, 2, 0, false, 2, 2, false);
    ASSERT_TRUE(dir_ex.HasValue());
    if (dir_ex.Value() != nullptr) {
      EXPECT_EQ(DrainExecutor(dir_ex.Value().get()).size(), 2U);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

}  // namespace
}  // namespace tinylamb

#include "executor/values.hpp"
#include "expression/parameter_slot.hpp"

namespace tinylamb {
namespace {

TEST(ExecutorRelationalDirectTest,
     DeleteNonUniqueFkLmRowIdAndPipelineFallbacksCoverage) {
  const std::string db_name = "reldir_pipe_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE p_fk (id INT64 PRIMARY KEY, grp INT64, tag INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE c_fk (cid INT64 PRIMARY KEY, pgrp INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO p_fk VALUES (1, 10, 1), (2, 10, 2), (3, 20, 3)");
    ExecSql(engine, ctx, "INSERT INTO c_fk VALUES (100, 10)");

    ExecSql(engine, ctx,
            "CREATE TABLE r_lm (id INT64 PRIMARY KEY, v INT64, tag STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO r_lm VALUES (1, 100, 'keep'), (2, 200, 'drop'), "
            "(3, 300, 'gone')");

    ExecSql(engine, ctx,
            "CREATE TABLE ltbl (lk INT64 PRIMARY KEY, lval INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE rtbl (rk INT64 PRIMARY KEY, rval INT64, "
            "rextra INT64) USING LSTABLE");
    ExecSql(engine, ctx, "CREATE INDEX rtbl_val_idx ON rtbl(rval)");
    ExecSql(engine, ctx, "INSERT INTO ltbl VALUES (1, 10), (2, 20)");
    ExecSql(engine, ctx, "INSERT INTO rtbl VALUES (1, 100, 10), (2, 200, 20)");
    ExecSql(engine, ctx, "ANALYZE TABLE ltbl");
    ExecSql(engine, ctx, "ANALYZE TABLE rtbl");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  std::optional<Table> p_tbl;
  std::optional<Table> c_tbl;
  std::optional<Table> r_lm_tbl;
  std::optional<Table> ltbl;
  std::optional<Table> rtbl;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tmp_p, db->GetTable(ctx, "p_fk"));
    ASSIGN_OR_ASSERT_FAIL(Table, tmp_c, db->GetTable(ctx, "c_fk"));
    ASSIGN_OR_ASSERT_FAIL(Table, tmp_r_lm, db->GetTable(ctx, "r_lm"));
    ASSIGN_OR_ASSERT_FAIL(Table, tmp_l, db->GetTable(ctx, "ltbl"));
    ASSIGN_OR_ASSERT_FAIL(Table, tmp_r, db->GetTable(ctx, "rtbl"));
    p_tbl = std::move(tmp_p);
    c_tbl = std::move(tmp_c);
    r_lm_tbl = std::move(tmp_r_lm);
    ltbl = std::move(tmp_l);
    rtbl = std::move(tmp_r);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Non-unique parent FK DeleteExecutor: first delete leaves survivor (2,10,2),
  // second delete truly vacates key 10 while c_fk still references it.
  {
    TransactionContext ctx = db->BeginContext();
    auto pred1 = std::make_shared<BinaryExpression>(
        ColumnValueExp(ColumnName("p_fk", "tag")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    auto src1 = std::make_shared<Selection>(
        pred1, p_tbl->GetSchema(),
        std::make_shared<FullScan>(ctx.txn_, *p_tbl));
    std::vector<ReferencedByCheck> refs{ReferencedByCheck{
        .child = &*c_tbl, .child_offset = 1, .parent_offset = 1}};
    DeleteExecutor del1(ctx.txn_, *p_tbl, src1, -1, refs);
    std::ostringstream toss;
    del1.Dump(toss, 0);
    EXPECT_NE(toss.str().find("Delete: p_fk"), std::string::npos);

    DataChunk out1;
    EXPECT_EQ(del1.NextBatch(&out1, 1), 1U);
    EXPECT_EQ(del1.GetStatus(), Status::kSuccess);

    auto pred2 = std::make_shared<BinaryExpression>(
        ColumnValueExp(ColumnName("p_fk", "tag")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{2})));
    auto src2 = std::make_shared<Selection>(
        pred2, p_tbl->GetSchema(),
        std::make_shared<FullScan>(ctx.txn_, *p_tbl));
    DeleteExecutor del2(ctx.txn_, *p_tbl, src2, -1, refs);
    DataChunk out2;
    EXPECT_EQ(del2.NextBatch(&out2, 1), 0U);
    EXPECT_EQ(del2.GetStatus().GetCode(), StatusCode::kConflicts);
    ASSERT_SUCCESS(ctx.txn_.Abort());
  }

  // LateMaterializationJoin kRowId: match, residual filter, null slot, deleted
  // right row, and invalid rowid.
  std::vector<RowPosition> r_lm_positions;
  {
    TransactionContext ctx = db->BeginContext();
    for (auto it = r_lm_tbl->BeginFullScan(ctx.txn_); it.IsValid(); ++it) {
      r_lm_positions.push_back(it.Position());
    }
    ASSERT_EQ(r_lm_positions.size(), 3U);
    SqlEngine engine(*db);
    ExecSql(engine, ctx, "DELETE FROM r_lm WHERE id = 3");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    std::vector<Row> left_rows{
        Row({Value(int64_t{1}),
             Value(static_cast<int64_t>(r_lm_positions[0].page_id)),
             Value(static_cast<int64_t>(r_lm_positions[0].slot))}),
        Row({Value(int64_t{2}),
             Value(static_cast<int64_t>(r_lm_positions[1].page_id)),
             Value(static_cast<int64_t>(r_lm_positions[1].slot))}),
        Row({Value(int64_t{3}),
             Value(static_cast<int64_t>(r_lm_positions[2].page_id)),
             Value(static_cast<int64_t>(r_lm_positions[2].slot))}),
        Row({Value(int64_t{4}), Value(), Value()}),
    };
    const Schema out_schema(
        "lm_out",
        {Column("lk", ValueType::kInt64), Column("lpg", ValueType::kInt64),
         Column("lsl", ValueType::kInt64), Column("id", ValueType::kInt64),
         Column("v", ValueType::kInt64)});
    auto residual = std::make_shared<BinaryExpression>(
        ColumnValueExp(ColumnName("lm_out", "v")), BinaryOperation::kLessThan,
        ConstantValueExp(Value(int64_t{150})));
    LateMaterializationJoin lm(
        ctx.txn_, std::make_shared<ValuesExecutor>(std::move(left_rows)),
        *r_lm_tbl, out_schema,
        LateMaterializationRowIdBinding{.page_column = 1, .slot_column = 2},
        {0, 1}, residual);
    std::ostringstream toss;
    lm.Dump(toss, 0);
    EXPECT_NE(toss.str().find("LateMaterializationJoin"), std::string::npos);

    auto rows = DrainExecutor(&lm);
    EXPECT_EQ(lm.GetStatus(), Status::kSuccess);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][3].value.int_value, 1);

    std::vector<Row> bad_rows{
        Row({Value(int64_t{9}), Value(int64_t{-1}), Value(int64_t{0})})};
    LateMaterializationJoin bad_lm(
        ctx.txn_, std::make_shared<ValuesExecutor>(std::move(bad_rows)),
        *r_lm_tbl, out_schema,
        LateMaterializationRowIdBinding{.page_column = 1, .slot_column = 2},
        {0, 1}, nullptr);
    DrainExecutor(&bad_lm);
    EXPECT_EQ(bad_lm.GetStatus().GetCode(), StatusCode::kInvalidArgument);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // PipelineLowering fallbacks when index keys are stale before or after
  // lowering, ZigZagJoinPlan, and MultiIndexCoveringScanPlan fallback.
  {
    TransactionContext stale_ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, stale_ctx, "INSERT INTO rtbl VALUES (3, 300, 30)");

    TableStatistics lstats(ltbl->GetSchema());
    TableStatistics rstats(rtbl->GetSchema());
    auto lplan = std::make_shared<FullScanPlan>(*ltbl, lstats);
    Schema lm_schema = ltbl->GetSchema() + rtbl->GetSchema();
    auto lm_plan = std::make_shared<LateMaterializationJoinPlan>(
        lplan, std::vector<ColumnName>{ColumnName("ltbl", "lk")}, *rtbl,
        rtbl->GetIndex(0), std::vector<ColumnName>{ColumnName("rtbl", "rk")},
        rstats, nullptr, lm_schema, std::vector<slot_t>{0, 1, 2});
    ASSIGN_OR_ASSERT_FAIL(
        Executor, lm_stale_exec,
        PipelineLowering::LowerToExecutor(lm_plan, stale_ctx, {}));
    EXPECT_EQ(DrainExecutor(lm_stale_exec.get()).size(), 2U);

    auto l_idx_scan = std::make_shared<IndexScanPlan>(
        *ltbl, ltbl->GetIndex(0), lstats, std::vector<Value>{},
        std::vector<Value>{}, true, nullptr);
    auto r_idx_scan = std::make_shared<IndexScanPlan>(
        *rtbl, rtbl->GetIndex(0), rstats, std::vector<Value>{},
        std::vector<Value>{}, true, nullptr);
    auto zz_pred = std::make_shared<BinaryExpression>(
        ColumnValueExp(ColumnName("ltbl", "lk")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("rtbl", "rk")));
    auto zz_plan = std::make_shared<ZigZagJoinPlan>(
        l_idx_scan, ColumnName("ltbl", "lk"), r_idx_scan,
        ColumnName("rtbl", "rk"), BinaryOperation::kEquals, zz_pred);
    ASSIGN_OR_ASSERT_FAIL(
        Executor, zz_stale_exec,
        PipelineLowering::LowerToExecutor(zz_plan, stale_ctx, {}));
    EXPECT_EQ(DrainExecutor(zz_stale_exec.get()).size(), 2U);
    ASSERT_SUCCESS(stale_ctx.txn_.Abort());
  }

  {
    TransactionContext defer_ctx = db->BeginContext();
    TableStatistics lstats(ltbl->GetSchema());
    TableStatistics rstats(rtbl->GetSchema());
    auto lplan = std::make_shared<FullScanPlan>(*ltbl, lstats);
    Schema lm_schema = ltbl->GetSchema() + rtbl->GetSchema();

    auto lm_plan = std::make_shared<LateMaterializationJoinPlan>(
        lplan, std::vector<ColumnName>{ColumnName("ltbl", "lk")}, *rtbl,
        rtbl->GetIndex(0), std::vector<ColumnName>{ColumnName("rtbl", "rk")},
        rstats, nullptr, lm_schema, std::vector<slot_t>{0, 1, 2});
    ASSIGN_OR_ASSERT_FAIL(
        Executor, lm_defer_exec,
        PipelineLowering::LowerToExecutor(lm_plan, defer_ctx, {}));

    auto prod_plan = std::make_shared<ProductPlan>(
        lplan, std::vector<ColumnName>{ColumnName("ltbl", "lk")}, *rtbl,
        rtbl->GetIndex(0), std::vector<ColumnName>{ColumnName("rtbl", "rk")},
        rstats);
    ASSIGN_OR_ASSERT_FAIL(
        Executor, prod_defer_exec,
        PipelineLowering::LowerToExecutor(prod_plan, defer_ctx, {}));

    auto l_idx_scan = std::make_shared<IndexScanPlan>(
        *ltbl, ltbl->GetIndex(0), lstats, std::vector<Value>{},
        std::vector<Value>{}, true, nullptr);
    auto r_idx_scan = std::make_shared<IndexScanPlan>(
        *rtbl, rtbl->GetIndex(0), rstats, std::vector<Value>{},
        std::vector<Value>{}, true, nullptr);
    auto zz_pred = std::make_shared<BinaryExpression>(
        ColumnValueExp(ColumnName("ltbl", "lk")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("rtbl", "rk")));
    auto zz_plan = std::make_shared<ZigZagJoinPlan>(
        l_idx_scan, ColumnName("ltbl", "lk"), r_idx_scan,
        ColumnName("rtbl", "rk"), BinaryOperation::kEquals, zz_pred);
    ASSIGN_OR_ASSERT_FAIL(
        Executor, zz_clean_exec,
        PipelineLowering::LowerToExecutor(zz_plan, defer_ctx, {}));
    EXPECT_EQ(DrainExecutor(zz_clean_exec.get()).size(), 2U);

    auto pslot = std::make_shared<ParameterSlot>(0, Value(int64_t{999}));
    auto mic_where = std::make_shared<BinaryExpression>(
        ColumnValueExp(ColumnName("rtbl", "rval")), BinaryOperation::kNotEquals,
        pslot);
    std::vector<BitmapIndexRange> mic_ranges{
        BitmapIndexRange{
            .index = &rtbl->GetIndex(0), .begin_key = {}, .end_key = {}},
        BitmapIndexRange{
            .index = &rtbl->GetIndex(1), .begin_key = {}, .end_key = {}},
    };
    auto mic_plan = std::make_shared<MultiIndexCoveringScanPlan>(
        *rtbl, rstats, std::move(mic_ranges), mic_where, 2, 2);
    ASSIGN_OR_ASSERT_FAIL(
        Executor, mic_exec,
        PipelineLowering::LowerToExecutor(mic_plan, defer_ctx, {}));
    EXPECT_EQ(DrainExecutor(mic_exec.get()).size(), 2U);

    SqlEngine engine(*db);
    ExecSql(engine, defer_ctx, "INSERT INTO rtbl VALUES (3, 300, 30)");
    EXPECT_EQ(DrainExecutor(lm_defer_exec.get()).size(), 2U);
    EXPECT_EQ(DrainExecutor(prod_defer_exec.get()).size(), 2U);
    ASSERT_SUCCESS(defer_ctx.txn_.Abort());
  }
}

TEST(ExecutorRelationalDirectTest, UpsertNonUniqueFkAndGroupedCteScalarAgg) {
  const std::string db_name = "reldir_ups_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE up_p (id INT64 PRIMARY KEY, grp INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE up_c (cid INT64 PRIMARY KEY, pgrp INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx, "INSERT INTO up_p VALUES (1, 10), (2, 10), (3, 20)");
    ExecSql(engine, ctx, "INSERT INTO up_c VALUES (100, 10)");

    ExecSql(engine, ctx,
            "CREATE TABLE gc_d (k INT64 PRIMARY KEY, tag STRING, dval DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE gc_f (fk INT64, iv INT64, dv DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx,
            "INSERT INTO gc_d VALUES (1, 'a', 1.5), (2, 'b', NULL), "
            "(3, NULL, 2.5), (4, 'c', 0.5)");
    ExecSql(engine, ctx,
            "INSERT INTO gc_f VALUES (1, 10, 1.0), (1, 20, 2.0), "
            "(2, 30, 3.0), (3, 40, 4.0)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "gc_d"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "gc_f"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Insert kUpsert with non-unique referenced column + error paths.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, up_p, db->GetTable(ctx, "up_p"));
    ASSIGN_OR_ASSERT_FAIL(Table, up_c, db->GetTable(ctx, "up_c"));
    std::vector<ReferencedByCheck> refs{ReferencedByCheck{
        .child = &up_c, .child_offset = 1, .parent_offset = 1}};

    Insert ups_ok(ctx.txn_, &up_p,
                  std::make_shared<ValuesExecutor>(std::vector<Row>{
                      Row({Value(int64_t{1}), Value(int64_t{99})})}),
                  InsertExecutionMode::kUpsert, true, {1}, -1, {}, refs);
    EXPECT_EQ(DrainExecutor(&ups_ok).size(), 1U);
    EXPECT_EQ(ups_ok.GetStatus(), Status::kSuccess);

    Insert ups_bad_off(ctx.txn_, &up_p,
                       std::make_shared<ValuesExecutor>(std::vector<Row>{
                           Row({Value(int64_t{1}), Value(int64_t{88})})}),
                       InsertExecutionMode::kUpsert, true, {99}, -1, {}, refs);
    DrainExecutor(&ups_bad_off);
    EXPECT_EQ(ups_bad_off.GetStatus().GetCode(), StatusCode::kInvalidArgument);

    Insert ups_conflict(ctx.txn_, &up_p,
                        std::make_shared<ValuesExecutor>(std::vector<Row>{
                            Row({Value(int64_t{2}), Value(int64_t{77})})}),
                        InsertExecutionMode::kUpsert, true, {1}, -1, {}, refs);
    DrainExecutor(&ups_conflict);
    EXPECT_EQ(ups_conflict.GetStatus().GetCode(), StatusCode::kConflicts);
    ASSERT_SUCCESS(ctx.txn_.Abort());
  }

  // Grouped CTE pushed scalar agg + ORDER BY LIMIT + arithmetic folding.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "WITH c AS (SELECT fk, SUM(iv) AS siv, SUM(dv) AS sdv "
             "FROM gc_f GROUP BY fk) "
             "SELECT SUM(c.siv), SUM(d.dval), SUM(c.sdv), COUNT(*) "
             "FROM gc_d d JOIN c ON d.k = c.fk",
             "WITH c AS (SELECT fk, SUM(iv) AS siv FROM gc_f "
             "WHERE iv > (-1 + 2 * 3 - 4 / 2) GROUP BY fk) "
             "SELECT d.k, d.tag, d.dval, c.siv "
             "FROM gc_d d JOIN c ON d.k = c.fk "
             "ORDER BY d.dval NULLS FIRST, d.tag DESC, d.k LIMIT 2",
             "SELECT k, dval, SUM(dv) "
             "FROM gc_d d JOIN gc_f f ON d.k = f.fk "
             "WHERE (k != 4 AND (k < 3 OR k >= 2)) AND dval > 0.0 "
             "GROUP BY ROLLUP(k, dval)",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      EXPECT_FALSE(DrainExecutor(&rel).empty()) << q;
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

}  // namespace
}  // namespace tinylamb

namespace tinylamb {
namespace {

TEST(ExecutorRelationalDirectTest,
     ParallelScanForWidthFoldAndColumnarSetOpsCoverage) {
  const std::string db_name = "reldir_pset_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE for_tbl (id INT64 PRIMARY KEY, f1 INT64, f2 INT64, "
            "f4 INT64, dv DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE for_same (id INT64 PRIMARY KEY, f1 INT64) "
            "USING LSTABLE");
    std::string fsql = "INSERT INTO for_tbl VALUES ";
    std::string ssql = "INSERT INTO for_same VALUES ";
    for (int i = 0; i < 320; ++i) {
      if (i > 0) {
        fsql += ",";
        ssql += ",";
      }
      fsql += "(" + std::to_string(i) + ", " + std::to_string(10 + (i % 120)) +
              ", " + std::to_string(1000 + (i * 4)) + ", " +
              std::to_string(100000 + (i * 500)) + ", " +
              std::to_string(static_cast<double>(i % 25) + 0.5) + ")";
      ssql += "(" + std::to_string(i) + ", " +
              std::to_string(i == 0 ? 51 : 50) + ")";
    }
    ExecSql(engine, ctx, fsql);
    ExecSql(engine, ctx, ssql);

    ExecSql(engine, ctx,
            "CREATE TABLE so1 (k INT64 PRIMARY KEY, dv DOUBLE, sv STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE so2 (k INT64 PRIMARY KEY, dv DOUBLE, sv STRING) "
            "USING LSTABLE");
    std::string q1 = "INSERT INTO so1 VALUES ";
    std::string q2 = "INSERT INTO so2 VALUES ";
    for (int i = 0; i < 240; ++i) {
      if (i > 0) {
        q1 += ",";
        q2 += ",";
      }
      const std::string dv1 =
          (i % 10 == 0) ? "NULL"
                        : std::to_string(static_cast<double>(i % 8) + 0.25);
      const std::string sv1 =
          (i % 12 == 0) ? "NULL" : ("'s_" + std::to_string(i % 6) + "'");
      q1 += "(";
      q1 += std::to_string(i);
      q1 += ", ";
      q1 += dv1;
      q1 += ", ";
      q1 += sv1;
      q1 += ")";
      const int k2 = (i < 120) ? i : (i + 5000);
      const std::string dv2 =
          (i % 10 == 0) ? "NULL"
                        : std::to_string(static_cast<double>(k2 % 8) + 0.25);
      const std::string sv2 =
          (i % 12 == 0) ? "NULL" : ("'s_" + std::to_string(k2 % 6) + "'");
      q2 += "(";
      q2 += std::to_string(k2);
      q2 += ", ";
      q2 += dv2;
      q2 += ", ";
      q2 += sv2;
      q2 += ")";
    }
    ExecSql(engine, ctx, q1);
    ExecSql(engine, ctx, q2);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "so1"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "so2"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ft, db->GetTable(ro, "for_tbl"));
    ASSIGN_OR_ASSERT_FAIL(Table, fs, db->GetTable(ro, "for_same"));
    ASSERT_NE(ft.RebuildLSTableStore(ro.txn_), nullptr);
    ASSERT_NE(fs.RebuildLSTableStore(ro.txn_), nullptr);

    auto run_fold = [&](const Table& tbl, const std::string& col,
                        BinaryOperation op, const Value& rhs, bool double_pred,
                        bool fail_consume) {
      ParallelScan scan(ro.txn_, tbl, 2, 1);
      auto pred = std::make_shared<BinaryExpression>(
          ColumnValueExp(ColumnName(tbl.GetSchema().Name(), col)), op,
          ConstantValueExp(rhs));
      std::vector<Expression> conjs{pred};
      auto compiled =
          relational_detail::CompileScanFilter(conjs, tbl.GetSchema());
      scan.SetRowFilter(std::move(conjs), std::move(compiled), {});
      (void)double_pred;
      std::atomic<size_t> matched{0};
      auto res = scan.TryFoldLSTableBlocks(
          2,
          [&](size_t, const LSTablePageBlock& blk, const uint32_t*,
              size_t count) -> Status {
            matched.fetch_add(count, std::memory_order_relaxed);
            (void)blk;
            if (fail_consume) {
              return StatusError(StatusCode::kInvalidArgument, "inject_fail");
            }
            return Status::kSuccess;
          });
      return std::make_pair(res, matched.load());
    };

    // FOR 1-byte, 2-byte, 4-byte equality + full-block match + error consume.
    EXPECT_GT(run_fold(ft, "f1", BinaryOperation::kEquals, Value(int64_t{15}),
                       false, false)
                  .second,
              0U);
    EXPECT_GT(run_fold(ft, "f2", BinaryOperation::kEquals, Value(int64_t{1200}),
                       false, false)
                  .second,
              0U);
    EXPECT_GT(run_fold(ft, "f4", BinaryOperation::kEquals,
                       Value(int64_t{120000}), false, false)
                  .second,
              0U);
    EXPECT_GT(run_fold(fs, "f1", BinaryOperation::kEquals, Value(int64_t{50}),
                       false, false)
                  .second,
              0U);
    auto err_res = run_fold(fs, "f1", BinaryOperation::kEquals,
                            Value(int64_t{50}), false, true);
    EXPECT_FALSE(err_res.first.HasValue());
    auto err_partial = run_fold(ft, "f1", BinaryOperation::kEquals,
                                Value(int64_t{15}), false, true);
    EXPECT_FALSE(err_partial.first.HasValue());

    // DOUBLE zone-map + scan predicates across ops.
    for (BinaryOperation op :
         {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
          BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
          BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
      (void)run_fold(ft, "dv", op, Value(2.5), true, false);
    }

    for (std::string_view q : {
             "SELECT k, dv, sv FROM so1 INTERSECT DISTINCT "
             "SELECT k, dv, sv FROM so2",
             "SELECT k, dv, sv FROM so1 EXCEPT DISTINCT "
             "SELECT k, dv, sv FROM so2",
             "SELECT k, dv, sv FROM so1 EXCEPT ALL SELECT k, dv, sv FROM so2",
             "SELECT k, NULL, NULL FROM so1 UNION ALL SELECT k, dv, sv FROM "
             "so2",
             "SELECT dv, sv FROM so1 INTERSECT ALL SELECT dv, sv FROM so2",
             "SELECT dv, sv FROM so1 UNION DISTINCT SELECT dv, sv FROM so2",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      EXPECT_FALSE(DrainExecutor(&rel).empty()) << q;
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

}  // namespace
}  // namespace tinylamb

#include "executor/index_scan.hpp"

namespace tinylamb {
namespace {

TEST(ExecutorRelationalDirectTest,
     IndexScanConflictPreaggNullCountsAndBandCteCoverage) {
  const std::string db_name = "reldir_final_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE is_lock (id INT64 PRIMARY KEY, val INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx, "INSERT INTO is_lock VALUES (1, 10), (2, 20)");

    ExecSql(engine, ctx,
            "CREATE TABLE nul_t (id INT64 PRIMARY KEY, a INT64, b INT64, "
            "c INT64, dv DOUBLE) USING LSTABLE");
    std::string nsql = "INSERT INTO nul_t VALUES ";
    for (int i = 0; i < 120; ++i) {
      if (i > 0) {
        nsql += ",";
      }
      const std::string a = (i % 3 == 0) ? "NULL" : std::to_string(i);
      const std::string b = (i % 4 == 0) ? "NULL" : std::to_string(i * 2);
      const std::string c = (i % 5 == 0) ? "NULL" : std::to_string(i * 3);
      nsql += "(";
      nsql += std::to_string(i);
      nsql += ", ";
      nsql += a;
      nsql += ", ";
      nsql += b;
      nsql += ", ";
      nsql += c;
      nsql += ", ";
      nsql += std::to_string(static_cast<double>(i % 10) + 0.5);
      nsql += ")";
    }
    ExecSql(engine, ctx, nsql);

    ExecSql(engine, ctx,
            "CREATE TABLE for_pg (id INT64 PRIMARY KEY, f1 INT64, pad STRING) "
            "USING LSTABLE");
    std::string psql = "INSERT INTO for_pg VALUES ";
    const std::string pad(64, 'x');
    for (int i = 0; i < 600; ++i) {
      if (i > 0) {
        psql += ",";
      }
      psql += "(" + std::to_string(i) + ", " +
              std::to_string(i == 0 ? 51 : 50) + ", '" + pad + "')";
    }
    ExecSql(engine, ctx, psql);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "nul_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // IndexScan write-intent conflict branch.
  {
    TransactionContext holder = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, holder, "UPDATE is_lock SET val = 99 WHERE id = 1");

    TransactionContext waiter = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(waiter, "is_lock"));
    IndexScan locked_scan(waiter.txn_, tbl, tbl.GetIndex(0), Value(int64_t{1}),
                          Value(int64_t{2}), true, nullptr, tbl.GetSchema(),
                          /*lock_rows=*/true,
                          /*wait_for_write_intent=*/false);
    (void)DrainExecutor(&locked_scan);
    EXPECT_EQ(locked_scan.GetStatus().GetCode(), StatusCode::kConflicts);
    ASSERT_SUCCESS(waiter.txn_.Abort());
    ASSERT_SUCCESS(holder.txn_.Abort());
  }

  // Multi-page FOR full-block match in ParallelScan::TryFoldLSTableBlocks.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, fp, db->GetTable(ro, "for_pg"));
    ASSERT_NE(fp.RebuildLSTableStore(ro.txn_), nullptr);
    ParallelScan scan(ro.txn_, fp, 2, 1);
    auto pred = std::make_shared<BinaryExpression>(
        ColumnValueExp(ColumnName("for_pg", "f1")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{50})));
    std::vector<Expression> conjs{pred};
    auto compiled = relational_detail::CompileScanFilter(conjs, fp.GetSchema());
    scan.SetRowFilter(std::move(conjs), std::move(compiled), {});
    std::atomic<size_t> matched{0};
    auto res = scan.TryFoldLSTableBlocks(
        2, [&](size_t, const LSTablePageBlock&, const uint32_t*, size_t count) {
          matched.fetch_add(count, std::memory_order_relaxed);
          return Status::kSuccess;
        });
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(matched.load(), 599U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Null-filtered scalar counts, multi-bucket preagg, and posting-band CTE.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "SELECT COUNT(*) FROM nul_t "
             "WHERE a IS NOT NULL AND (b IS NOT NULL OR c IS NULL)",
             "SELECT * FROM "
             "(SELECT SUM(dv) AS s1, COUNT(*) AS c1, COUNT(DISTINCT a) AS d1 "
             " FROM nul_t WHERE 10 <= id AND 80 >= id AND "
             " (b != 10 OR dv > 3.5)) AS b1, "
             "(SELECT AVG(dv) AS a2, SUM(a) AS sa2 "
             " FROM nul_t WHERE id < 50 AND dv <= 8.5 AND dv >= 1.5) AS b2",
             "WITH cte AS (SELECT id, dv FROM nul_t WHERE a IS NOT NULL) "
             "SELECT COUNT(*), SUM(c.dv) "
             "FROM nul_t f JOIN cte c ON f.id >= c.id AND f.id <= c.id + 1",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      EXPECT_FALSE(DrainExecutor(&rel).empty()) << q;
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorRelationalDirectTest,
     SurrogateChannelPivotAndMixedSetOpsCoverage) {
  const std::string db_name = "reldir_scp_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE cust_scp (c_sk INT64 PRIMARY KEY, c_id STRING, "
            "c_ord INT64, c_dbl DOUBLE) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE dt_scp (d_date_sk INT64 PRIMARY KEY, d_year INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE fact_s (f_csk INT64, f_dsk INT64, f_amt DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE fact_w (w_csk INT64, w_dsk INT64, w_amt DOUBLE) "
            "USING LSTABLE");

    ExecSql(engine, ctx, "INSERT INTO dt_scp VALUES (1, 2001), (2, 2002)");
    ExecSql(engine, ctx,
            "INSERT INTO cust_scp VALUES "
            "(1, 'c1', 10, 1.5), (2, 'c2', 20, NULL), (3, 'c3', 30, 0.5), "
            "(4, 'c4', 40, NULL)");
    ExecSql(engine, ctx,
            "INSERT INTO fact_s VALUES "
            "(1, 1, 10.0), (1, 2, 50.0), (2, 1, 10.0), (2, 2, 40.0), "
            "(3, 1, 10.0), (3, 2, 30.0), (4, 1, 10.0), (4, 2, 20.0)");
    ExecSql(engine, ctx,
            "INSERT INTO fact_w VALUES "
            "(1, 1, 10.0), (1, 2, 15.0), (2, 1, 10.0), (2, 2, 15.0), "
            "(3, 1, 10.0), (3, 2, 15.0), (4, 1, 10.0), (4, 2, 15.0)");

    ExecSql(engine, ctx,
            "CREATE TABLE ms1 (k INT64 PRIMARY KEY, dv DOUBLE, sv STRING) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE ms2 (k INT64 PRIMARY KEY, dv DOUBLE, sv STRING) "
            "USING LSTABLE");
    std::string m1 = "INSERT INTO ms1 VALUES ";
    std::string m2 = "INSERT INTO ms2 VALUES ";
    for (int i = 0; i < 160; ++i) {
      if (i > 0) {
        m1 += ",";
        m2 += ",";
      }
      m1 += "(" + std::to_string(i) + ", " +
            (i % 7 == 0 ? "NULL"
                        : std::to_string(static_cast<double>(i % 5) + 0.5)) +
            ", " +
            (i % 9 == 0 ? "NULL" : ("'m_" + std::to_string(i % 4) + "'")) + ")";
      m2 += "(" + std::to_string(i < 80 ? i : i + 2000) + ", " +
            std::to_string(static_cast<double>(i % 6) + 0.5) + ", 'm_" +
            std::to_string(i % 5) + "')";
    }
    ExecSql(engine, ctx, m1);
    ExecSql(engine, ctx, m2);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    for (std::string_view tbl :
         {"cust_scp", "dt_scp", "fact_s", "fact_w", "ms1", "ms2"}) {
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, tbl));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "WITH ch0 AS ("
             "  SELECT c.c_id, c.c_ord, c.c_dbl, d.d_year, SUM(f.f_amt) AS yt "
             "  FROM cust_scp c, fact_s f, dt_scp d "
             "  WHERE c.c_sk = f.f_csk AND f.f_dsk = d.d_date_sk "
             "    AND d.d_year IN (2001, 2002) "
             "  GROUP BY c.c_id, c.c_ord, c.c_dbl, d.d_year"
             "), ch1 AS ("
             "  SELECT c.c_id, c.c_ord, c.c_dbl, d.d_year, SUM(w.w_amt) AS yt "
             "  FROM cust_scp c, fact_w w, dt_scp d "
             "  WHERE c.c_sk = w.w_csk AND w.w_dsk = d.d_date_sk "
             "    AND d.d_year IN (2001, 2002) "
             "  GROUP BY c.c_id, c.c_ord, c.c_dbl, d.d_year"
             ") "
             "SELECT a0.c_id, a0.c_ord, a0.c_dbl "
             "FROM ch0 a0, ch0 a1, ch1 b0, ch1 b1 "
             "WHERE a0.c_id = a1.c_id AND a0.c_id = b0.c_id AND a0.c_id = "
             "b1.c_id "
             "  AND a0.d_year = 2001 AND a1.d_year = (2000 + 2) "
             "  AND b0.d_year = (2002 - 1) AND b1.d_year = ((1000 * 2) + 2) "
             "  AND a0.yt > (-1 + 1) AND b0.yt > 0 "
             "  AND (CASE WHEN a0.yt > 0 THEN a1.yt / a0.yt ELSE NULL END) > "
             "      (CASE WHEN b0.yt > 0 THEN b1.yt / b0.yt ELSE NULL END) "
             "ORDER BY a0.c_dbl NULLS FIRST, a0.c_id DESC, a0.c_ord LIMIT 3",
             "SELECT k, dv, sv FROM ms1 "
             "UNION DISTINCT "
             "SELECT k, 1.5, 'const' FROM ms2",
             "SELECT k, dv, sv FROM ms1 "
             "EXCEPT DISTINCT "
             "SELECT k, 1.5, 'const' FROM ms2",
             "SELECT a.k, a.dv, a.sv FROM ms1 a JOIN ms2 b ON a.k = b.k "
             "UNION DISTINCT "
             "SELECT k, CAST(2.5 AS DOUBLE), sv FROM ms1",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr) << q;
      RelationalExecutor rel(ro, stmt);
      EXPECT_FALSE(DrainExecutor(&rel).empty()) << q;
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess) << q;
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

}  // namespace
}  // namespace tinylamb
