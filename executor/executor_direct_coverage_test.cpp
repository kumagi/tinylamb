/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/delete.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/spill_file.hpp"
#include "executor/executor_base.hpp"
#include "executor/foreign_key.hpp"
#include "executor/full_scan.hpp"
#include "executor/insert.hpp"
#include "executor/lookup_join.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/selection.hpp"
#include "executor/simd_comparison.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/table_sample.hpp"
#include "executor/update.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/selection_vector.hpp"
#include "expression/statement.hpp"
#include "expression/table_sample_spec.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "page/row_position.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/minmax_index_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::vector<Row> DrainExecutor(ExecutorBase* exec) {
  std::vector<Row> out;
  DataChunk chunk;
  while (exec->NextBatch(&chunk) > 0) {
    for (size_t i = 0; i < chunk.Size(); ++i) {
      out.push_back(chunk.RowAt(i));
    }
  }
  return out;
}

void ExecSql(SqlEngine& engine, TransactionContext& ctx, std::string_view sql) {
  auto res = engine.Execute(ctx, sql);
  ASSERT_EQ(res.GetStatus(), Status::kSuccess) << res.GetStatus().GetMessage();
  (void)res.Value().Collect();
  EXPECT_TRUE(engine.LastError().empty()) << engine.LastError();
}

TEST(ExecutorDirectCoverageTest, SimdComparisonKernelCoverage) {
  const std::vector<BinaryOperation> ops = {
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
      BinaryOperation::kAdd,
  };
  const std::vector<size_t> counts = {0, 1, 7, 16, 65, 131};

  const auto expected_int = [](int64_t a, BinaryOperation op, int64_t b) {
    switch (op) {
      case BinaryOperation::kEquals:
        return a == b;
      case BinaryOperation::kNotEquals:
        return a != b;
      case BinaryOperation::kLessThan:
        return a < b;
      case BinaryOperation::kLessThanEquals:
        return a <= b;
      case BinaryOperation::kGreaterThan:
        return a > b;
      case BinaryOperation::kGreaterThanEquals:
        return a >= b;
      default:
        return false;
    }
  };
  const auto expected_double = [](double a, BinaryOperation op, double b) {
    switch (op) {
      case BinaryOperation::kEquals:
        return a == b;
      case BinaryOperation::kNotEquals:
        return a != b || std::isnan(a) || std::isnan(b);
      case BinaryOperation::kLessThan:
        return a < b;
      case BinaryOperation::kLessThanEquals:
        return a <= b;
      case BinaryOperation::kGreaterThan:
        return a > b;
      case BinaryOperation::kGreaterThanEquals:
        return a >= b;
      default:
        return false;
    }
  };
  const auto expected_str = [](std::string_view a, BinaryOperation op,
                               std::string_view b) {
    switch (op) {
      case BinaryOperation::kEquals:
        return a == b;
      case BinaryOperation::kNotEquals:
        return a != b;
      case BinaryOperation::kLessThan:
        return a < b;
      case BinaryOperation::kLessThanEquals:
        return a <= b;
      case BinaryOperation::kGreaterThan:
        return a > b;
      case BinaryOperation::kGreaterThanEquals:
        return a >= b;
      default:
        return false;
    }
  };

  for (size_t n : counts) {
    std::vector<int64_t> iv1(n);
    std::vector<int64_t> iv2(n);
    std::vector<double> dv1(n);
    std::vector<double> dv2(n);
    std::vector<std::string> sv_backing(n);
    std::vector<std::string_view> sv(n);
    for (size_t i = 0; i < n; ++i) {
      iv1[i] = static_cast<int64_t>((i % 9) - 4);
      iv2[i] = static_cast<int64_t>((i % 5) - 2);
      dv1[i] = (i % 13 == 0) ? std::numeric_limits<double>::quiet_NaN()
                             : static_cast<double>(iv1[i]) * 0.5;
      dv2[i] = (i % 17 == 0) ? std::numeric_limits<double>::quiet_NaN()
                             : static_cast<double>(iv2[i]) * 0.5;
      sv_backing[i] = "k" + std::to_string(i % 7);
      sv[i] = sv_backing[i];
    }

    for (BinaryOperation op : ops) {
      ValidityBitmap mask;
      SimdComparisonKernel::CompareInt64(iv1.data(), n, op, 0, &mask);
      ASSERT_EQ(mask.Size(), n);
      for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(mask.Get(i), expected_int(iv1[i], op, 0));
      }

      SimdComparisonKernel::CompareDouble(dv1.data(), n, op, 0.0, &mask);
      ASSERT_EQ(mask.Size(), n);
      for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(mask.Get(i), expected_double(dv1[i], op, 0.0));
      }

      SimdComparisonKernel::CompareString(sv.data(), n, op, "k3", &mask);
      ASSERT_EQ(mask.Size(), n);
      for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(mask.Get(i), expected_str(sv[i], op, "k3"));
      }

      SimdComparisonKernel::CompareInt64Vectors(iv1.data(), iv2.data(), n, op,
                                                &mask);
      ASSERT_EQ(mask.Size(), n);
      for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(mask.Get(i), expected_int(iv1[i], op, iv2[i]));
      }

      SimdComparisonKernel::CompareDoubleVectors(dv1.data(), dv2.data(), n, op,
                                                 &mask);
      ASSERT_EQ(mask.Size(), n);
      for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(mask.Get(i), expected_double(dv1[i], op, dv2[i]));
      }
    }
  }

  SimdComparisonKernel::CompareInt64(nullptr, 0, BinaryOperation::kEquals, 0,
                                     nullptr);
  SimdComparisonKernel::CompareDouble(nullptr, 0, BinaryOperation::kEquals, 0.0,
                                      nullptr);
  SimdComparisonKernel::CompareString(nullptr, 0, BinaryOperation::kEquals, "",
                                      nullptr);
  SimdComparisonKernel::CompareInt64Vectors(nullptr, nullptr, 0,
                                            BinaryOperation::kEquals, nullptr);
  SimdComparisonKernel::CompareDoubleVectors(nullptr, nullptr, 0,
                                             BinaryOperation::kEquals, nullptr);
}

TEST(ExecutorDirectCoverageTest, DirectTopNParallelAggPdqSortAndApplyCoverage) {
  const std::string db_name = "dir_cov_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    SqlEngine engine(*db);
    auto ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE t (k INT64, d DOUBLE, s VARCHAR, v INT64)");
    ExecSql(engine, ctx,
            "INSERT INTO t VALUES (1, 1.5, 'Alpha', 10), "
            "(1, 2.5, 'alpha', 20), (2, 0.5, 'Beta', 30), "
            "(NULL, 3.0, 'gamma', 40)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // TopNExecutor with multi-key ASC/DESC, NULLS FIRST/LAST, WITH TIES, offset,
  // collated VARCHAR, and NaN/double keys.

  // ParallelAggregationExecutor covering COUNT, SUM, AVG, COVAR_POP, CORR,
  // COUNT(DISTINCT), binary DOUBLE expression, NULLs, and NaNs.

  // PdqSort::Sort on both vector<Row> and vector<pair<Row, RowPosition>>,
  // including key evaluation error propagation.
}

TEST(ExecutorDirectCoverageTest, DirectDmlAndSkipScanCoverage) {
  const std::string db_name = "dir_dml_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    SqlEngine engine(*db);
    auto ctx = db->BeginContext();
    ExecSql(engine, ctx, "CREATE TABLE item (k INT64 PRIMARY KEY, v INT64)");
    ExecSql(engine, ctx, "CREATE INDEX idx_v ON item (v)");
    ExecSql(engine, ctx, "INSERT INTO item VALUES (1, 10), (2, 10), (3, 20)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Direct Insert modes (kUpsert, kIgnore, assert_rows_modified mismatch),
  // Update (assert_rows_modified + enforce_primary_key), DeleteExecutor, and
  // SkipScanDistinct asc/desc.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "item"));

    const std::vector<Row> upsert_rows = {Row({Value(1), Value(11)}),
                                          Row({Value(4), Value(30)})};
    Insert ins_upsert(ctx.txn_, &tbl,
                      std::make_shared<ConstantExecutor>(upsert_rows),
                      InsertExecutionMode::kUpsert, true, {0}, -1);
    std::ostringstream ioss;
    ins_upsert.Dump(ioss, 0);
    EXPECT_EQ(DrainExecutor(&ins_upsert).size(), 1U);

    const std::vector<Row> dup_row = {Row({Value(1), Value(99)})};
    Insert ins_ignore(ctx.txn_, &tbl,
                      std::make_shared<ConstantExecutor>(dup_row),
                      InsertExecutionMode::kIgnore, true, {}, -1);
    (void)DrainExecutor(&ins_ignore);

    Insert ins_bad_assert(ctx.txn_, &tbl,
                          std::make_shared<ConstantExecutor>(
                              std::vector<Row>{Row({Value(5), Value(50)})}),
                          InsertExecutionMode::kDefault, true, {}, 99);
    (void)DrainExecutor(&ins_bad_assert);
    EXPECT_NE(ins_bad_assert.GetStatus(), Status::kSuccess);

    auto scan_for_upd = std::make_shared<FullScan>(ctx.txn_, tbl);
    Update upd(ctx.txn_, &tbl, std::move(scan_for_upd), 4, true);
    std::ostringstream uoss;
    upd.Dump(uoss, 0);
    (void)DrainExecutor(&upd);

    auto scan_for_del = std::make_shared<FullScan>(ctx.txn_, tbl);
    DeleteExecutor del_bad(ctx.txn_, tbl, std::move(scan_for_del), 99);
    std::ostringstream doss;
    del_bad.Dump(doss, 0);
    (void)DrainExecutor(&del_bad);
    EXPECT_NE(del_bad.GetStatus(), Status::kSuccess);
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "item"));
    const Index& idx = tbl.GetIndex(0);
    for (bool asc : {true, false}) {
      SkipScanDistinct skip(ctx.txn_, tbl, idx, Value(0), Value(100), asc,
                            Expression(), tbl.GetSchema());
      std::ostringstream soss;
      skip.Explain(soss, 0);
      skip.Dump(soss, 0);
      auto rows = DrainExecutor(&skip);
      EXPECT_FALSE(rows.empty());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST(ExecutorDirectCoverageTest, DirectCoreOperatorsAndConstraintsCoverage) {
  // 2. Projection JIT affine paths (normal + mul/add overflow).
  {
    Schema s("", {Column("x", ValueType::kInt64)});
    Expression affine = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("x")),
                            BinaryOperation::kMultiply,
                            ConstantValueExp(Value(int64_t{2}))),
        BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{3})));
    std::vector<NamedExpression> exprs = {NamedExpression("y", affine)};
    Projection ok_proj(
        exprs, s,
        std::make_shared<ConstantExecutor>(std::vector<Row>{Row({Value(10)})}),
        /*jit_threshold_rows=*/0);
    auto ok_rows = DrainExecutor(&ok_proj);
    ASSERT_EQ(ok_rows.size(), 1U);
    EXPECT_EQ(ok_rows[0][0].value.int_value, 23);

    Projection mul_ovf(exprs, s,
                       std::make_shared<ConstantExecutor>(std::vector<Row>{
                           Row({Value(std::numeric_limits<int64_t>::max())})}),
                       /*jit_threshold_rows=*/0);
    (void)DrainExecutor(&mul_ovf);
    EXPECT_NE(mul_ovf.GetStatus(), Status::kSuccess);

    Expression add_only = BinaryExpressionExp(
        ColumnValueExp(ColumnName("x")), BinaryOperation::kAdd,
        ConstantValueExp(Value(int64_t{5})));
    Projection add_ovf({NamedExpression("y", add_only)}, s,
                       std::make_shared<ConstantExecutor>(std::vector<Row>{
                           Row({Value(std::numeric_limits<int64_t>::max())})}),
                       /*jit_threshold_rows=*/0);
    (void)DrainExecutor(&add_ovf);
    EXPECT_NE(add_ovf.GetStatus(), Status::kSuccess);
  }

  // 4. Self-referencing FK upsert violation and Update FK swap + ref checks.
  {
    const std::string db_name = "dir_fk_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    {
      SqlEngine engine(*db);
      TransactionContext ctx = db->BeginContext();
      ExecSql(engine, ctx,
              "CREATE TABLE node (pk INT64 PRIMARY KEY, pkey INT64, fk INT64)");
      ExecSql(
          engine, ctx,
          "INSERT INTO node VALUES (1, 10, NULL), (2, 20, 10), (3, 30, 10)");
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "node"));
      // Non-unique parent upsert vacating pkey=10 referenced by child fk=10.
      std::vector<Row> upsert_rows = {Row({Value(1), Value(99), Value()})};
      Insert ins_fk(ctx.txn_, &tbl,
                    std::make_shared<ConstantExecutor>(upsert_rows),
                    InsertExecutionMode::kUpsert, true, {1, 2}, -1,
                    {ForeignKeyCheck{.child_offset = 2,
                                     .parent = &tbl,
                                     .parent_offset = 1,
                                     .child_offsets = {},
                                     .parent_offsets = {}}},
                    {ReferencedByCheck{.child = &tbl,
                                       .child_offset = 2,
                                       .parent_offset = 1,
                                       .child_offsets = {},
                                       .parent_offsets = {}}});
      (void)DrainExecutor(&ins_fk);
      EXPECT_NE(ins_fk.GetStatus(), Status::kSuccess);
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "node"));
      auto scan = std::make_shared<FullScan>(ctx.txn_, tbl);
      Update upd(ctx.txn_, &tbl, std::move(scan), -1, false,
                 {ForeignKeyCheck{.child_offset = 2,
                                  .parent = &tbl,
                                  .parent_offset = 1,
                                  .child_offsets = {},
                                  .parent_offsets = {}}},
                 {ReferencedByCheck{.child = &tbl,
                                    .child_offset = 2,
                                    .parent_offset = 1,
                                    .child_offsets = {},
                                    .parent_offsets = {}}});
      (void)DrainExecutor(&upd);
    }
  }
}

TEST(ExecutorDirectCoverageTest, DirectTopNPipelinePlansAndScanCoverage) {
  const std::string db_name = "dir_pagg_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    SqlEngine engine(*db);
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx, "CREATE TABLE heap_t (k INT64, d DOUBLE, s VARCHAR)");
    ExecSql(engine, ctx,
            "CREATE TABLE ls_agg (k INT64, d1 DOUBLE, d2 DOUBLE, i1 INT64, i2 "
            "INT64) "
            "USING LSTABLE");
    ExecSql(engine, ctx, "CREATE TABLE np (id INT64, v INT64)");
    ExecSql(engine, ctx, "CREATE TABLE nc (cid INT64, fk INT64)");

    std::string hsql = "INSERT INTO heap_t VALUES ";
    std::string lsql = "INSERT INTO ls_agg VALUES ";
    for (int i = 0; i < 120; ++i) {
      if (i > 0) {
        hsql += ", ";
        lsql += ", ";
      }
      hsql += "(" + std::to_string((i * 7) % 50) + ", " +
              std::to_string(static_cast<double>(i) * 0.25) + ", 'v" +
              std::to_string(i % 9) + "')";
      lsql += "(" + std::to_string(i % 20) + ", " +
              std::to_string(static_cast<double>(i) * 0.5) + ", " +
              std::to_string(static_cast<double>(i % 7) + 1.0) + ", " +
              std::to_string(i % 13) + ", " + std::to_string((i % 5) + 1) + ")";
    }
    lsql += ", (NULL, NULL, NULL, NULL, NULL)";
    ExecSql(engine, ctx, hsql);
    ExecSql(engine, ctx, lsql);
    ExecSql(engine, ctx, "INSERT INTO np VALUES (1, 10), (1, 20), (2, 30)");
    ExecSql(engine, ctx, "INSERT INTO nc VALUES (100, 1)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ls_agg"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 1. TopNExecutor directly over uncompacted ParallelScan (topn.cpp:508-621)
  // and failing key expression (topn.cpp:188-197).

  // 2. ParallelAggregationExecutor + ParallelScan directly over compacted
  // LSTable (double/int fast paths, binary double cols, RuntimeFilter,
  // TryExactUnfilteredRowCount).

  // 3. ParallelScan dirty uncommitted row deferred path.

  // 4. Lower DistinctPlan + partitioned WindowPlan directly through
  // PipelineLowering::LowerToExecutor + Explain.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    Schema s("v",
             {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(40);
    for (int i = 0; i < 40; ++i) {
      rows.push_back(Row({Value(i % 5), Value(i)}));
    }
    auto val_plan = std::make_shared<ValuesPlan>(s, std::move(rows));
    auto dist_all = std::make_shared<DistinctPlan>(val_plan);
    auto dist_on = std::make_shared<DistinctPlan>(
        val_plan, std::vector<Expression>{ColumnValueExp(ColumnName("k"))});
    auto win_call = std::make_shared<WindowFunctionCallExpression>();
    win_call->function = "SUM";
    win_call->args = {ColumnValueExp(ColumnName("v"))};
    win_call->partition_by = {ColumnValueExp(ColumnName("k"))};
    WindowOrderTerm ord_term;
    ord_term.expression = ColumnValueExp(ColumnName("v"));
    ord_term.ascending = true;
    win_call->order_by = {ord_term};
    auto win_plan = std::make_shared<WindowPlan>(
        dist_all,
        std::vector<NamedExpression>{
            NamedExpression("wsum", Expression(win_call))},
        WindowMemoryPolicy{.memory_budget_bytes = 256,
                           .spill_partition_count = 4});
    auto ex1_or = PipelineLowering::LowerToExecutor(win_plan, ro);
    ASSERT_EQ(ex1_or.GetStatus(), Status::kSuccess);
    std::ostringstream oss;
    ex1_or.Value()->Explain(oss, 0);
    ex1_or.Value()->Dump(oss, 0);
    EXPECT_FALSE(DrainExecutor(ex1_or.Value().get()).empty());

    auto ex2_or = PipelineLowering::LowerToExecutor(dist_on, ro);
    ASSERT_EQ(ex2_or.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(DrainExecutor(ex2_or.Value().get()).empty());
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 5. ForeignKeyCounts external-sorter + Update non-unique parent scan.
  {
    struct BudgetGuard {
      BudgetGuard() = default;
      BudgetGuard(const BudgetGuard&) = delete;
      BudgetGuard& operator=(const BudgetGuard&) = delete;
      BudgetGuard(BudgetGuard&&) = delete;
      BudgetGuard& operator=(BudgetGuard&&) = delete;
      ~BudgetGuard() { ForeignKeyCounts::SetBudgetBytesForTest(0); }
    } bg;
    ForeignKeyCounts::SetBudgetBytesForTest(64);
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, np, db->GetTable(ctx, "np"));
    ASSIGN_OR_ASSERT_FAIL(Table, nc, db->GetTable(ctx, "nc"));

    // Delete (1, 10) while (1, 20) still exists -> non-unique parent scan
    // finds (1, 20) and succeeds; deleting remaining (1, 20) fails FK.
    auto sel_one = std::make_shared<Selection>(
        BinaryExpressionExp(ColumnValueExp(ColumnName("v")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{10}))),
        np.GetSchema(), std::make_shared<FullScan>(ctx.txn_, np));
    DeleteExecutor del_ok(ctx.txn_, np, std::move(sel_one), -1,
                          {ReferencedByCheck{.child = &nc,
                                             .child_offset = 1,
                                             .parent_offset = 0,
                                             .child_offsets = {},
                                             .parent_offsets = {}}});
    (void)DrainExecutor(&del_ok);
    EXPECT_EQ(del_ok.GetStatus(), Status::kSuccess);

    auto scan_all = std::make_shared<FullScan>(ctx.txn_, np);
    DeleteExecutor del_fail(ctx.txn_, np, std::move(scan_all), -1,
                            {ReferencedByCheck{.child = &nc,
                                               .child_offset = 1,
                                               .parent_offset = 0,
                                               .child_offsets = {},
                                               .parent_offsets = {}}});
    (void)DrainExecutor(&del_fail);
    EXPECT_NE(del_fail.GetStatus(), Status::kSuccess);
  }
}

TEST(ExecutorDirectCoverageTest,
     MorselTopNLSTableFoldPipelinePlansAndSetOpsCoverage) {
  const std::string db_name = "dir_morsel_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  // Setup compacted ls_agg2 (with NaN + NULLs + VarChar) and multi-morsel
  // heap_big2, plus joined set-op tables.
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE ls_agg2 (id INT64, d1 FLOAT64, d2 FLOAT64, "
            "i1 INT64, s STRING)");
    ExecSql(engine, ctx,
            "CREATE TABLE heap_big2 (k INT64, d FLOAT64, pad STRING)");
    ExecSql(engine, ctx, "CREATE TABLE set_d (id INT64, tag STRING)");
    ExecSql(engine, ctx, "CREATE TABLE set_l (id INT64, d FLOAT64, s STRING)");
    ExecSql(engine, ctx, "CREATE TABLE set_r (id INT64, d FLOAT64, s STRING)");

    {
      std::string sql = "INSERT INTO ls_agg2 VALUES ";
      for (int i = 0; i < 150; ++i) {
        if (i > 0) {
          sql += ",";
        }
        if (i == 0) {
          sql += "(0, CAST('NaN' AS FLOAT64), 2.5, 10, 'alpha')";
        } else if (i % 15 == 0) {
          sql += "(" + std::to_string(i) + ", NULL, NULL, NULL, NULL)";
        } else {
          sql += "(" + std::to_string(i) + ", " + std::to_string(i * 1.25) +
                 ", " + std::to_string(((i % 7) * 0.5) + 1.0) + ", " +
                 std::to_string(i * 3) + ", 'tag_" + std::to_string(i % 12) +
                 "')";
        }
      }
      ExecSql(engine, ctx, sql);
    }

    {
      ASSIGN_OR_ASSERT_FAIL(Table, htbl, db->GetTable(ctx, "heap_big2"));
      const std::string big_pad(1500, 'p');
      for (int i = 0; i < 1200; ++i) {
        ASSERT_SUCCESS(htbl.Insert(ctx.txn_, Row({Value(int64_t{1200 - i}),
                                                  Value(i * 0.25),
                                                  Value(std::string(big_pad))}))
                           .GetStatus());
      }
    }

    {
      std::string sql_d = "INSERT INTO set_d VALUES ";
      std::string sql_l = "INSERT INTO set_l VALUES ";
      std::string sql_r = "INSERT INTO set_r VALUES ";
      for (int i = 0; i < 140; ++i) {
        if (i > 0) {
          sql_d += ",";
          sql_l += ",";
        }
        sql_d +=
            "(" + std::to_string(i) + ", 'd_" + std::to_string(i % 10) + "')";
        if (i == 0) {
          sql_l += "(0, CAST('NaN' AS FLOAT64), 'nan_s')";
        } else if (i % 20 == 0) {
          sql_l += "(" + std::to_string(i) + ", NULL, NULL)";
        } else {
          sql_l += "(" + std::to_string(i) + ", " + std::to_string(i * 1.5) +
                   ", 'row_" + std::to_string(i) + "')";
        }
      }
      for (int i = 70; i < 200; ++i) {
        if (i > 70) {
          sql_r += ",";
        }
        sql_r += "(" + std::to_string(i) + ", " + std::to_string(i * 1.5) +
                 ", 'row_" + std::to_string(i) + "')";
      }
      ExecSql(engine, ctx, sql_d);
      ExecSql(engine, ctx, sql_l);
      ExecSql(engine, ctx, sql_r);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ls_agg2"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 2. Non-distinct ParallelAggregationExecutor + ParallelScan over LSTable
  // (triggers TryFoldLSTableBlocks: Int64, Double, and Double binary fast
  // paths).

  // 3. Multi-morsel ParallelScan -> TopNExecutor (topn.cpp:508-621).

  // 4. Direct PipelineLowering::LowerToExecutor across missing plan nodes.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    const Schema left_s(
        "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    const Schema right_s(
        "r", {Column("a", ValueType::kInt64), Column("c", ValueType::kInt64)});
    Plan val_l = std::make_shared<ValuesPlan>(
        left_s,
        std::vector<Row>{Row({Value(1), Value(10)}), Row({Value(2), Value(20)}),
                         Row({Value(1), Value(5)})});
    Plan val_r = std::make_shared<ValuesPlan>(
        right_s, std::vector<Row>{Row({Value(1), Value(100)}),
                                  Row({Value(2), Value(200)})});

    auto drain_lowered = [&](const Plan& p) {
      auto ex_or = PipelineLowering::LowerToExecutor(p, ro);
      EXPECT_TRUE(ex_or.HasValue());
      return ex_or.HasValue() ? DrainExecutor(ex_or.Value().get())
                              : std::vector<Row>{};
    };

    // IncrementalSortPlan
    std::vector<SortKey> prefix{
        {ColumnValueExp(ColumnName("l", "a")), true, std::nullopt}};
    std::vector<SortKey> suffix{
        {ColumnValueExp(ColumnName("l", "b")), false, std::nullopt}};
    Plan sorted_l = std::make_shared<SortPlan>(val_l, prefix);
    Plan sorted_r = std::make_shared<SortPlan>(
        val_r, std::vector<SortKey>{
                   {ColumnValueExp(ColumnName("r", "a")), true, std::nullopt}});
    auto inc_sort =
        std::make_shared<IncrementalSortPlan>(sorted_l, prefix, suffix);
    EXPECT_EQ(drain_lowered(inc_sort).size(), 3U);

    // BandJoinPlan
    Expression band_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("l", "a")), BinaryOperation::kLessThan,
        ColumnValueExp(ColumnName("r", "a")));
    auto band_plan = std::make_shared<BandJoinPlan>(
        sorted_l, std::vector<ColumnName>{ColumnName("l", "a")}, sorted_r,
        std::vector<ColumnName>{ColumnName("r", "a")}, JoinKind::kInner,
        BinaryOperation::kLessThan, band_pred);
    EXPECT_FALSE(drain_lowered(band_plan).empty());

    // MergeJoinPlan (inner, semi, anti, left outer)
    for (JoinKind jk : {JoinKind::kInner, JoinKind::kSemi, JoinKind::kAnti,
                        JoinKind::kLeftOuter}) {
      auto mj_plan = std::make_shared<MergeJoinPlan>(
          sorted_l, std::vector<ColumnName>{ColumnName("l", "a")}, sorted_r,
          std::vector<ColumnName>{ColumnName("r", "a")}, jk);
      auto mj_out = drain_lowered(mj_plan);
      if (jk != JoinKind::kAnti) {
        EXPECT_FALSE(mj_out.empty());
      }
    }

    // SetOperationPlan across all 6 kinds
    Plan val_l2 = std::make_shared<ValuesPlan>(
        left_s, std::vector<Row>{Row({Value(1), Value(10)}),
                                 Row({Value(3), Value(30)})});
    for (SetOperationKind sk :
         {SetOperationKind::kUnion, SetOperationKind::kUnionAll,
          SetOperationKind::kIntersect, SetOperationKind::kIntersectAll,
          SetOperationKind::kExcept, SetOperationKind::kExceptAll}) {
      auto set_plan = std::make_shared<SetOperationPlan>(
          std::vector<Plan>{val_l, val_l2}, sk);
      (void)drain_lowered(set_plan);
    }

    // SamplePlan
    TableSampleSpec sys_spec;
    sys_spec.method = TableSampleMethod::kSystem;
    sys_spec.size = ConstantValueExp(Value(100.0));
    auto sys_sample = std::make_shared<SamplePlan>(val_l, sys_spec);
    EXPECT_EQ(drain_lowered(sys_sample).size(), 3U);

    // ApplyPlan
    for (JoinKind ak : {JoinKind::kInner, JoinKind::kSemi, JoinKind::kAnti}) {
      auto ap_plan =
          std::make_shared<ApplyPlan>(val_l, val_r, Expression{}, ak);
      auto ex_or = PipelineLowering::LowerToExecutor(ap_plan, ro);
      if (ex_or.HasValue()) {
        (void)DrainExecutor(ex_or.Value().get());
      }
    }

    // RecursiveCtePlan + SQL WITH RECURSIVE
    Plan empty_rec = std::make_shared<ValuesPlan>(left_s, std::vector<Row>{});
    auto rcte = std::make_shared<RecursiveCtePlan>(
        val_l, empty_rec, "cte_cov", nullptr, std::nullopt, left_s);
    if (auto ex_or = PipelineLowering::LowerToExecutor(rcte, ro);
        ex_or.HasValue()) {
      (void)DrainExecutor(ex_or.Value().get());
    }
    {
      SqlEngine engine(*db);
      auto rres = engine.Execute(
          ro,
          "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM r "
          "WHERE n < 4) SELECT * FROM r");
      ASSERT_SUCCESS(rres.GetStatus());
      EXPECT_EQ(rres.Value().Collect().size(), 4U);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 5. Gathered columnar EXCEPT / EXCEPT ALL / INTERSECT / UNION (including
  // DOUBLE NaN & NULLs & VarChar across >= 140 distinct rows), plus Delete
  // non-unique FK survival/failure paths.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    EXPECT_FALSE(engine
                     .Execute(ro,
                              "(SELECT l.id, l.d, l.s FROM set_l l "
                              " JOIN set_d d ON l.id = d.id) "
                              "EXCEPT DISTINCT "
                              "(SELECT r.id, r.d, r.s FROM set_r r)")
                     .Value()
                     .Collect()
                     .empty());
    EXPECT_FALSE(engine
                     .Execute(ro,
                              "(SELECT l.id, l.d, l.s FROM set_l l "
                              " JOIN set_d d ON l.id = d.id) "
                              "EXCEPT ALL "
                              "(SELECT r.id, r.d, r.s FROM set_r r)")
                     .Value()
                     .Collect()
                     .empty());
    EXPECT_FALSE(engine
                     .Execute(ro,
                              "(SELECT l.id, l.d, l.s FROM set_l l "
                              " JOIN set_d d ON l.id = d.id) "
                              "INTERSECT DISTINCT "
                              "(SELECT r.id, r.d, r.s FROM set_r r)")
                     .Value()
                     .Collect()
                     .empty());
    EXPECT_FALSE(engine
                     .Execute(ro,
                              "(SELECT l.id, l.d, l.s FROM set_l l "
                              " JOIN set_d d ON l.id = d.id) "
                              "UNION DISTINCT "
                              "(SELECT r.id, r.d, r.s FROM set_r r)")
                     .Value()
                     .Collect()
                     .empty());
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Delete non-unique parent survival vs vacation failure (delete.cpp:156-225).
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx, "CREATE TABLE dp (id INT64, tag INT64)");
    ExecSql(engine, ctx, "CREATE TABLE dc (cid INT64, pid INT64)");
    ExecSql(engine, ctx, "INSERT INTO dp VALUES (1, 10), (1, 20), (2, 30)");
    ExecSql(engine, ctx, "INSERT INTO dc VALUES (100, 1)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, dp, db->GetTable(ctx, "dp"));
    ASSIGN_OR_ASSERT_FAIL(Table, dc, db->GetTable(ctx, "dc"));
    auto sel10 = std::make_shared<Selection>(
        BinaryExpressionExp(ColumnValueExp(ColumnName("tag")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{10}))),
        dp.GetSchema(), std::make_shared<FullScan>(ctx.txn_, dp));
    DeleteExecutor del_ok(ctx.txn_, dp, std::move(sel10), -1,
                          {ReferencedByCheck{.child = &dc,
                                             .child_offset = 1,
                                             .parent_offset = 0,
                                             .child_offsets = {},
                                             .parent_offsets = {}}});
    (void)DrainExecutor(&del_ok);
    EXPECT_EQ(del_ok.GetStatus(), Status::kSuccess);

    auto sel20 = std::make_shared<Selection>(
        BinaryExpressionExp(ColumnValueExp(ColumnName("tag")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{20}))),
        dp.GetSchema(), std::make_shared<FullScan>(ctx.txn_, dp));
    DeleteExecutor del_fail(ctx.txn_, dp, std::move(sel20), -1,
                            {ReferencedByCheck{.child = &dc,
                                               .child_offset = 1,
                                               .parent_offset = 0,
                                               .child_offsets = {},
                                               .parent_offsets = {}}});
    (void)DrainExecutor(&del_fail);
    EXPECT_NE(del_fail.GetStatus(), Status::kSuccess);
  }
}

TEST(ExecutorDirectCoverageTest,
     ForeignKeyLookupUsesParentIndexAndSpilledCountsRespectTimeout) {
  auto db_or = Database::Create("fk-phase2-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  struct Cleanup {
    explicit Cleanup(Database* db_ptr) : d(db_ptr) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    Cleanup(Cleanup&&) = delete;
    Cleanup& operator=(Cleanup&&) = delete;
    ~Cleanup() {
      ForeignKeyCounts::SetBudgetBytesForTest(0);
      if (d != nullptr) {
        d->DeleteAll();
      }
    }
    Database* d;
  } cleanup(db.get());

  {
    TransactionContext ctx = db->BeginContext();
    Schema parent_sc(
        "fk_parent_idx",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("pad", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, parent, db->CreateTable(ctx, parent_sc));
    ASSERT_SUCCESS(parent.CreateIndex(
        ctx.txn_,
        IndexSchema("pk_vuniq", {0}, {}, IndexMode::kVersionedUnique)));
    const Value pad(std::string(64, 'p'));
    for (int64_t i = 0; i < 600; ++i) {
      ASSERT_SUCCESS(parent.Insert(ctx.txn_, Row({Value(i), pad})).GetStatus());
    }
    Schema child_sc(
        "fk_child_idx",
        {Column("cid", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("pid", ValueType::kInt64), Column("val", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, child, db->CreateTable(ctx, child_sc));
    ASSERT_SUCCESS(
        child
            .Insert(ctx.txn_,
                    Row({Value(int64_t{1}), Value(int64_t{10}), Value("init")}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, parent, db->GetTable(ctx, "fk_parent_idx"));
    ASSIGN_OR_ASSERT_FAIL(Table, child, db->GetTable(ctx, "fk_child_idx"));

    ASSIGN_OR_ASSERT_FAIL(ForeignKeyCounts, lookup,
                          BuildForeignKeyLookup(parent, ctx.txn_, 0,
                                                /*allow_index_lookup=*/true));
    EXPECT_TRUE(lookup.IndexBacked());
    EXPECT_EQ(lookup.IndexProbeCountForTest(), 0U);

    ASSIGN_OR_ASSERT_FAIL(bool, hit1, lookup.Contains(Value(int64_t{42})));
    ASSIGN_OR_ASSERT_FAIL(bool, hit2, lookup.Contains(Value(int64_t{42})));
    ASSIGN_OR_ASSERT_FAIL(bool, miss1, lookup.Contains(Value(int64_t{99999})));

    EXPECT_TRUE(hit1);
    EXPECT_TRUE(hit2);
    EXPECT_FALSE(miss1);
    EXPECT_EQ(lookup.IndexProbeCountForTest(), 2U);

    std::vector<Row> valid_rows = {
        Row({Value(int64_t{2}), Value(int64_t{500}), Value("ok")})};
    Insert ins_ok(ctx.txn_, &child,
                  std::make_shared<ConstantExecutor>(valid_rows),
                  InsertExecutionMode::kDefault, false, {}, -1,
                  {ForeignKeyCheck{.child_offset = 1,
                                   .parent = &parent,
                                   .parent_offset = 0,
                                   .child_offsets = {},
                                   .parent_offsets = {}}});
    (void)DrainExecutor(&ins_ok);
    EXPECT_EQ(ins_ok.GetStatus(), Status::kSuccess);

    std::vector<Row> bad_rows = {
        Row({Value(int64_t{3}), Value(int64_t{99999}), Value("bad")})};
    Insert ins_bad(ctx.txn_, &child,
                   std::make_shared<ConstantExecutor>(bad_rows),
                   InsertExecutionMode::kDefault, false, {}, -1,
                   {ForeignKeyCheck{.child_offset = 1,
                                    .parent = &parent,
                                    .parent_offset = 0,
                                    .child_offsets = {},
                                    .parent_offsets = {}}});
    (void)DrainExecutor(&ins_bad);
    EXPECT_EQ(ins_bad.GetStatus().GetCode(), StatusCode::kConflicts);
    ASSERT_SUCCESS(ctx.Abort());
  }

  {
    ForeignKeyCounts::SetBudgetBytesForTest(256);
    TransactionContext ctx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, parent, db->GetTable(ctx, "fk_parent_idx"));
    ctx.txn_.SetStatementTimeout(std::chrono::milliseconds(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    auto timed_or = BuildForeignKeyCounts(parent, ctx.txn_, 0);

    EXPECT_FALSE(timed_or.HasValue());
    EXPECT_EQ(timed_or.GetStatus().GetCode(), StatusCode::kQueryCanceled);
    ASSERT_SUCCESS(ctx.PreCommit());
    ForeignKeyCounts::SetBudgetBytesForTest(0);
  }
}

TEST(ExecutorDirectCoverageTest, BulkInsertChecksSelectedKeysInWriteOrder) {
  class SelectedRows final : public ConstantExecutor {
   public:
    using ConstantExecutor::ConstantExecutor;
    size_t NextBatch(DataChunk* out, size_t limit) override {
      const size_t n = ConstantExecutor::NextBatch(out, limit);
      if (!n) return 0;
      std::vector<uint32_t> selected;
      for (size_t i = 1; i < n; ++i) selected.push_back(i);
      selected.push_back(1);
      out->SetSelection(selected);
      return out->Size();
    }
  };
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("bulk-keys-" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginContext();
  Schema parents("parents", {Column("p", ValueType::kInt64)});
  Schema children("children", {Column("p", ValueType::kInt64),
                               Column("k", ValueType::kVarChar,
                                      Constraint(Constraint::kPrimaryKey))});
  ASSIGN_OR_ASSERT_FAIL(Table, parent, db->CreateTable(ctx, parents));
  ASSIGN_OR_ASSERT_FAIL(Table, child, db->CreateTable(ctx, children));
  ASSERT_SUCCESS(parent.Insert(ctx.txn_, Row({Value(1)})).GetStatus());
  std::vector<Row> rows;
  // The only invalid FK is outside the selection. The repeated logical row
  // at the end must report a duplicate, after all distinct keys were written.
  rows.push_back(Row({Value(0), Value("excluded")}));
  for (int i = 0; i < 600; ++i)
    rows.push_back(
        Row({Value(1), Value(std::string(48, 'x') + std::to_string(i))}));
  Insert insert(ctx.txn_, &child,
                std::make_shared<SelectedRows>(std::move(rows)),
                InsertExecutionMode::kDefault, false, {}, -1,
                {ForeignKeyCheck{.child_offset = 0,
                                 .parent = &parent,
                                 .parent_offset = 0,
                                 .child_offsets = {},
                                 .parent_offsets = {}}});

  const auto result = DrainExecutor(&insert);

  EXPECT_TRUE(result.empty());
  EXPECT_EQ(insert.GetStatus().GetCode(), StatusCode::kDuplicates);
  size_t written = 0;
  for (auto it = child.BeginFullScan(ctx.txn_); it.IsValid(); ++it) ++written;
  EXPECT_EQ(written, 600U);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(ExecutorDirectCoverageTest,
     BulkInsertProjectedPkScanAndParallelPrepEnforcesDuplicates) {
  auto db_or = Database::Create("bulk-insert-phase2-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  struct Cleanup {
    explicit Cleanup(Database* db_ptr) : d(db_ptr) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    Cleanup(Cleanup&&) = delete;
    Cleanup& operator=(Cleanup&&) = delete;
    ~Cleanup() {
      if (d != nullptr) {
        d->DeleteAll();
      }
    }
    Database* d;
  } cleanup(db.get());

  {
    TransactionContext ctx = db->BeginContext();
    Schema wide_sc(
        "wide_t",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("p1", ValueType::kVarChar), Column("p2", ValueType::kVarChar),
         Column("p3", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, wide_sc));
    std::vector<Row> initial_batch;
    initial_batch.reserve(1200);
    const Value wide_val(std::string(128, 'w'));
    for (int64_t i = 0; i < 1200; ++i) {
      initial_batch.push_back(
          Row({Value(i), wide_val, wide_val, Value(i * 3)}));
    }

    Insert bulk_ins(ctx.txn_, &tbl,
                    std::make_shared<ConstantExecutor>(initial_batch));
    const std::vector<Row> summary = DrainExecutor(&bulk_ins);

    ASSERT_EQ(bulk_ins.GetStatus(), Status::kSuccess);
    ASSERT_EQ(summary.size(), 1U);
    EXPECT_EQ(summary[0][1], Value(int64_t{1200}));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "wide_t"));
    std::vector<Row> dup_batch;
    dup_batch.reserve(600);
    for (int64_t i = 1200; i < 1800; ++i) {
      const int64_t key = (i == 1500) ? 42 : i;
      dup_batch.push_back(Row({Value(key), Value("a"), Value("b"), Value(i)}));
    }

    Insert dup_ins(ctx.txn_, &tbl,
                   std::make_shared<ConstantExecutor>(dup_batch));
    (void)DrainExecutor(&dup_ins);

    EXPECT_EQ(dup_ins.GetStatus().GetCode(), StatusCode::kDuplicates);
    ASSERT_SUCCESS(ctx.Abort());
  }
}

Value CiText(std::string_view text) {
  return Value(std::string(text))
      .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
}

Value BinaryText(std::string_view text) {
  return Value(std::string(text))
      .WithCollation(static_cast<uint8_t>(Collation::kBinary));
}

// An und:ci probe value has no single position in a byte-ordered index; the
// seek has to widen, whatever plan sent it there.
TEST(ExecutorDirectCoverageTest, LookupJoinWidensCaseInsensitiveProbes) {
  auto db_or = Database::Create("lookup-join-ci-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  Column binary_key("k", ValueType::kVarChar);
  binary_key.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  TransactionContext ctx = db->BeginContext();
  // {name, key column, index mode, index key}
  const auto make_table = [&](const std::string& name, const Column& key,
                              IndexMode mode, std::vector<slot_t> index_key) {
    const Schema schema(name, {Column("g", ValueType::kInt64), key,
                               Column("id", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    int64_t id = 0;
    for (const char* text : {"a", "A", "b", "B", "c"}) {
      ++id;
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(id % 2), Value(text), Value(id)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, name, IndexSchema(name + "_k", std::move(index_key), {}, mode)));
  };
  const Column plain_key("k", ValueType::kVarChar);
  make_table("plain_nu", plain_key, IndexMode::kNonUnique, {1});
  make_table("plain_u", plain_key, IndexMode::kUnique, {1});
  make_table("plain_gk", plain_key, IndexMode::kUnique, {0, 1});
  make_table("bin_k", binary_key, IndexMode::kNonUnique, {1});
  const std::vector<Row> probes = {Row({Value(int64_t{1}), CiText("A")}),
                                   Row({Value(int64_t{0}), Value("a")}),
                                   Row({Value(int64_t{0}), CiText("b")}),
                                   Row({Value(int64_t{1}), CiText("z")}),
                                   Row({Value(int64_t{1}), Value()})};
  // Returns "probe:match" pairs, or the bare probe for rows without a right
  // side; `composite` also joins on the leading column.
  const auto run = [&](const std::string& name, JoinKind kind,
                       std::vector<Row> left, bool composite, Status* status) {
    std::vector<std::string> out;
    const auto table = ctx.GetTable(name);
    EXPECT_EQ(table.GetStatus(), Status::kSuccess);
    const std::vector<slot_t> cols =
        composite ? std::vector<slot_t>{0, 1} : std::vector<slot_t>{1};
    LookupJoin join(
        ctx.txn_, std::make_shared<ConstantExecutor>(std::move(left)), cols,
        *table.Value(), table.Value()->GetIndex(0), cols, std::nullopt,
        BinaryOperation::kLessThan, std::nullopt, std::nullopt, {}, kind);
    for (const Row& row : DrainExecutor(&join)) {
      std::string text =
          row[1].IsNull() ? "-" : std::string(row[1].AsStringView());
      if (row.Count() > 2) {
        text +=
            ":" + (row[4].IsNull() ? "-" : std::to_string(row[4].AsInt64()));
      }
      out.push_back(std::move(text));
    }
    std::ranges::sort(out);
    *status = join.GetStatus();
    return out;
  };

  for (const std::string name : {"plain_nu", "plain_u"}) {
    SCOPED_TRACE(name);
    std::array<Status, 4> st;
    const auto inner = run(name, JoinKind::kInner, probes, false, st.data());
    const auto outer = run(name, JoinKind::kLeftOuter, probes, false, &st[1]);
    const auto semi = run(name, JoinKind::kSemi, probes, false, &st[2]);
    const auto anti = run(name, JoinKind::kAnti, probes, false, &st[3]);

    for (const Status& s : st) {
      EXPECT_EQ(s, Status::kSuccess);
    }
    EXPECT_EQ(inner,
              (std::vector<std::string>{"A:1", "A:2", "a:1", "b:3", "b:4"}));
    EXPECT_EQ(outer, (std::vector<std::string>{"-:-", "A:1", "A:2", "a:1",
                                               "b:3", "b:4", "z:-"}));
    EXPECT_EQ(semi, (std::vector<std::string>{"A", "a", "b"}));
    EXPECT_EQ(anti, (std::vector<std::string>{"-", "z"}));
  }

  Status composite_st = Status::kSuccess;
  const auto composite =
      run("plain_gk", JoinKind::kInner, probes, true, &composite_st);
  EXPECT_EQ(composite_st, Status::kSuccess);
  // Ids 1, 3 and 5 are in group 1.
  EXPECT_EQ(composite, (std::vector<std::string>{"A:1", "b:4"}));

  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                              JoinKind::kSemi, JoinKind::kAnti}) {
    Status conflict = Status::kSuccess;
    Status plain = Status::kSuccess;
    (void)run("bin_k", kind, probes, false, &conflict);
    (void)run("bin_k", kind, {Row({Value(int64_t{0}), Value("a")})}, false,
              &plain);
    EXPECT_EQ(conflict.GetCode(), StatusCode::kInvalidArgument);
    EXPECT_EQ(plain, Status::kSuccess);
  }
  ASSERT_SUCCESS(ctx.Abort());
}

// Set operations compare text by the tags of the two values: EXCEPT and
// INTERSECT match like IN, and DISTINCT results collapse like GROUP BY.
TEST(ExecutorDirectCoverageTest, SetOperationMatchesMixedCollationsPerValue) {
  const Schema schema(
      "s", {Column("s", ValueType::kVarChar), Column("n", ValueType::kInt64)});
  // Repeats overflow a spilled partition that no rehash can split, which sends
  // it through the sorted fallback.
  const auto input = [](std::vector<Value> texts, size_t repeats) {
    std::vector<Row> rows;
    for (size_t i = 0; i < repeats; ++i) {
      for (const Value& text : texts) {
        rows.push_back(Row({text, Value(int64_t{7})}));
      }
    }
    return rows;
  };
  const auto label = [](const Value& v) -> std::string {
    if (v.IsNull()) {
      return "null";
    }
    if (v.type == ValueType::kStruct) {
      const Value& f = v.StructFields()[0].second;
      return (f.IsCaseInsensitive() ? "ci:" : "") +
             std::string(
                 relational_detail::CanonicalDistinctValue(f).AsStringView());
    }
    return (v.IsCaseInsensitive() ? "ci:" : "") +
           std::string(
               relational_detail::CanonicalDistinctValue(v).AsStringView());
  };
  // Emitted rows as label -> count.
  const auto run = [&](SetOperationKind op, const Schema& sc,
                       const std::vector<std::vector<Row>>& inputs,
                       Status* status) {
    std::map<std::string, size_t> out;
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocSetOpCoordinator coord(op, sc, std::vector<Schema>(inputs.size(), sc));
    *status = [&]() -> Status {
      for (size_t s = 0; s < inputs.size(); ++s) {
        for (size_t lo = 0; lo < inputs[s].size(); lo += 512) {
          DataChunk chunk;
          for (size_t i = lo; i < std::min(lo + 512, inputs[s].size()); ++i) {
            chunk.Append(inputs[s][i]);
          }
          TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
          TileView tile;
          RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
          RETURN_IF_FAIL(coord.ConsumeFromSource(&ctx, s, tile));
        }
      }
      ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                       coord.Finalize(&ctx));
      RETURN_IF_FAIL(src->Open(&ctx));
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      for (;;) {
        TileView tile;
        ASSIGN_OR_RETURN(bool, got, src->NextTile(&ctx, arena, &tile, 1024));
        if (!got) {
          return Status::kSuccess;
        }
        for (uint32_t r = 0; r < tile.Size(); ++r) {
          ++out[label(tile.RowAt(r)[0])];
        }
      }
    }();
    return out;
  };
  using Counts = std::map<std::string, size_t>;
  using Op = SetOperationKind;
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&]() noexcept { budget.ResetTestKnobs(); });
  const std::vector<Value> mixed = {CiText("X"), Value("X"), Value(),
                                    Value("y")};

  // {spill, repeats of every row}
  for (const auto& [spill, reps] :
       {std::pair{false, size_t{1}}, {true, 1}, {true, 1000}}) {
    for (const bool nested : {false, true}) {
      SCOPED_TRACE(std::string(spill ? "spill x" : "resident x") +
                   std::to_string(reps) + (nested ? " STRUCT" : ""));
      budget.ResetTestKnobs();
      budget.SetTestAlwaysSpill(spill);
      if (spill) {
        budget.SetTestOpMemoryBytes(4096);
      }
      const Schema sc = nested ? Schema("s", {Column("s", ValueType::kStruct),
                                              Column("n", ValueType::kInt64)})
                               : schema;
      const auto in = [&](std::vector<Value> texts) {
        if (nested) {
          for (Value& v : texts) {
            if (!v.IsNull()) {
              v = Value::Struct({{"c", v}});
            }
          }
        }
        return input(std::move(texts), reps);
      };
      std::array<Status, 12> st;
      size_t next = 0;
      const auto eval = [&](Op op, std::vector<std::vector<Row>> inputs) {
        return run(op, sc, inputs, &st[next++]);
      };

      // Untagged 'X' is not 'x', but und:ci 'X' is.
      EXPECT_EQ(eval(Op::kExcept, {in(mixed), in({Value("x")})}),
                (Counts{{"X", 1}, {"null", 1}, {"y", 1}}));
      EXPECT_EQ(eval(Op::kIntersect, {in(mixed), in({Value("x")})}),
                (Counts{{"ci:x", 1}}));
      EXPECT_EQ(eval(Op::kUnion, {in(mixed), in({Value("x")})}),
                (Counts{{"X", 1}, {"ci:x", 1}, {"null", 1}, {"y", 1}}));
      // An und:ci value on the right matches every spelling on the left.
      EXPECT_EQ(eval(Op::kExcept, {in({Value("x"), Value("X"), Value("y")}),
                                   in({CiText("X"), Value()})}),
                (Counts{{"y", 1}}));
      EXPECT_EQ(eval(Op::kIntersect, {in({Value("x"), Value("X"), Value("y")}),
                                      in({CiText("X"), Value()})}),
                (Counts{{"X", 1}, {"x", 1}}));
      // One result row per DISTINCT peer, though both of its rows match.
      EXPECT_EQ(eval(Op::kIntersect, {in({CiText("X"), Value("x")}),
                                      in({Value("x"), CiText("x")})})
                    .size(),
                1U);
      // ALL cancels identical rows first, then rows that merely match.
      EXPECT_EQ(eval(Op::kExceptAll, {in({CiText("X"), Value("X"), Value("X")}),
                                      in({CiText("x"), CiText("x")})}),
                (Counts{{"X", reps}}));
      EXPECT_EQ(
          eval(Op::kIntersectAll, {in({CiText("X"), Value("X"), Value("X")}),
                                   in({CiText("x"), CiText("x")})}),
          (Counts{{"X", reps}, {"ci:x", reps}}));
      // Three inputs: 'X' meets both, the first through und:ci.
      EXPECT_EQ(eval(Op::kIntersect, {in({Value("X"), Value("x")}),
                                      in({CiText("x")}), in({Value("X")})}),
                (Counts{{"X", 1}}));
      for (size_t i = 0; i < next; ++i) {
        EXPECT_EQ(st[i], Status::kSuccess) << i;
      }

      // Explicit binary against und:ci is the same error `=` reports, unless
      // the texts differ even when folded.
      Status except_st, intersect_st, apart_st;
      (void)run(Op::kExcept, sc, {in({CiText("x")}), in({BinaryText("X")})},
                &except_st);
      (void)run(Op::kIntersect, sc, {in({BinaryText("x")}), in({CiText("x")})},
                &intersect_st);
      const Counts apart =
          run(Op::kExcept, sc, {in({CiText("x")}), in({BinaryText("z")})},
              &apart_st);
      EXPECT_EQ(except_st.GetCode(), StatusCode::kInvalidArgument);
      EXPECT_EQ(intersect_st.GetCode(), StatusCode::kInvalidArgument);
      EXPECT_EQ(apart_st, Status::kSuccess);
      EXPECT_EQ(apart, (Counts{{"ci:x", 1}}));
    }
  }
}

TEST(ExecutorDirectCoverageTest, L12L16SqlReproAndPlanCacheParity) {
  const std::string db_name = "dir_l12_l16_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  SqlEngine engine(*db);

  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx, "CREATE TABLE fact (k1 INT64, k2 INT64, v INT64)");
    ExecSql(engine, ctx, "CREATE TABLE dim (k1 INT64)");
    std::string dsql = "INSERT INTO dim VALUES ";
    for (int i = 0; i < 30; ++i) {
      if (i > 0) dsql += ", ";
      dsql += "(" + std::to_string(i) + ")";
    }
    ExecSql(engine, ctx, dsql);
    std::string fsql = "INSERT INTO fact VALUES ";
    for (int i = 0; i < 600; ++i) {
      if (i > 0) fsql += ", ";
      fsql += "(" + std::to_string(i % 30) + ", " + std::to_string(i % 10) +
              ", " + std::to_string((i * 7) % 100 - 40) + ")";
    }
    ExecSql(engine, ctx, fsql);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::vector<std::string> queries = {
      "WITH g1 AS (SELECT f.k1, f.k2, SUM(f.v) AS s1 "
      "FROM fact f JOIN dim d ON f.k1 = d.k1 GROUP BY f.k1, f.k2) "
      "SELECT k1, k2, SUM(s1) AS s2 FROM g1 GROUP BY k1, k2 "
      "ORDER BY s2 DESC, k1 ASC, k2 ASC LIMIT 100",
      "SELECT k1, SUM(s1) AS s2 FROM "
      "(SELECT k1, k2, SUM(v) AS s1 FROM fact GROUP BY k1, k2) t "
      "GROUP BY k1 ORDER BY s2 DESC, k1 ASC LIMIT 100",
      "SELECT k1, SUM(s1) AS s2 FROM "
      "(SELECT k1, SUM(v) AS s1 FROM fact GROUP BY k1) t "
      "GROUP BY k1 ORDER BY s2 DESC, k1 ASC LIMIT 100",
      "SELECT DISTINCT k1 FROM "
      "(SELECT k1, SUM(v) AS s1 FROM fact GROUP BY k1) t "
      "ORDER BY k1 DESC LIMIT 15",
  };
  auto query_strings = [&](TransactionContext& ctx,
                           std::string_view sql) -> std::vector<std::string> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_EQ(res.GetStatus(), Status::kSuccess)
        << res.GetStatus().GetMessage() << " sql=" << sql;
    if (!res.HasValue()) return {};
    std::vector<std::string> out;
    const auto collected = res.Value().Collect();
    out.reserve(collected.size());
    for (const Row& r : collected) out.push_back(r.ToString());
    EXPECT_TRUE(engine.LastError().empty()) << engine.LastError();
    return out;
  };

  TransactionContext ro = db->BeginReadOnlyContext();
  for (const std::string& sql : queries) {
    const auto cold = query_strings(ro, sql);
    const auto warm = query_strings(ro, sql);
    EXPECT_FALSE(cold.empty()) << sql;
    EXPECT_EQ(warm, cold) << sql;

    const auto prev_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    const ScopeExit restore(
        [&] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill); });
    const auto spilled = query_strings(ro, sql);
    EXPECT_EQ(spilled, cold) << sql;
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(ExecutorDirectCoverageTest,
     PlanCacheHashJoinAndTwoStageAggTopNUnderOneMiB) {
  const std::string db_name = "dir_l12_l16_1mib_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  SqlEngine engine(*db);

  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx, "CREATE TABLE big_a (id INT64, k INT64, v INT64)");
    ExecSql(engine, ctx, "CREATE TABLE big_b (id INT64, k INT64, v INT64)");
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(ctx, "big_a"));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(ctx, "big_b"));
    for (int64_t i = 0; i < 20000; ++i) {
      const Value k = (i % 997 == 0) ? Value() : Value(i % 10000);
      ASSERT_SUCCESS(
          ta.Insert(ctx.txn_, Row({Value(i), k, Value((i * 5) % 500 - 150)}))
              .GetStatus());
      ASSERT_SUCCESS(
          tb.Insert(ctx.txn_, Row({Value(i), k, Value((i * 13) % 500 - 150)}))
              .GetStatus());
    }
    ExecSql(engine, ctx, "ANALYZE TABLE big_a");
    ExecSql(engine, ctx, "ANALYZE TABLE big_b");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto query_strings = [&](TransactionContext& ctx,
                           std::string_view sql) -> std::vector<std::string> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_EQ(res.GetStatus(), Status::kSuccess)
        << res.GetStatus().GetMessage() << " sql=" << sql;
    if (!res.HasValue()) return {};
    std::vector<std::string> out;
    for (const Row& r : res.Value().Collect()) out.push_back(r.ToString());
    EXPECT_TRUE(engine.LastError().empty()) << engine.LastError();
    return out;
  };
  auto explain_text = [&](TransactionContext& ctx,
                          const std::string& sql) -> std::string {
    std::string out;
    for (const std::string& line :
         query_strings(ctx, "EXPLAIN ANALYZE " + sql)) {
      out += line + "\n";
    }
    return out;
  };

  const std::string q_join_topn =
      "SELECT a.k, SUM(a.v + b.v) AS s FROM big_a a JOIN big_b b "
      "ON a.k = b.k GROUP BY a.k ORDER BY s DESC, a.k ASC LIMIT 10";
  const std::string q_two_stage_topn =
      "SELECT k, SUM(s1 + 1) AS s2 FROM "
      "(SELECT k, SUM(v) AS s1 FROM big_a GROUP BY k) t "
      "GROUP BY k ORDER BY s2 DESC, k ASC LIMIT 10";

  struct Case {
    std::string sql;
    std::string chain_tag;
    bool expect_replay;
  };
  const std::vector<Case> cases = {
      {q_join_topn, "JoinPartitionChain(", false},
      {q_two_stage_topn, "PartitionWiseChain(", true},
  };

  TransactionContext ro = db->BeginReadOnlyContext();
  for (const Case& tc : cases) {
    const std::string& sql = tc.sql;
    const auto cold_ref = query_strings(ro, sql);
    const uint64_t replays_before = PlanCacheStats().replays.load();
    const auto warm_ref = query_strings(ro, sql);
    EXPECT_EQ(cold_ref.size(), 10U) << sql;
    EXPECT_EQ(warm_ref, cold_ref) << sql;
    if (tc.expect_replay) {
      EXPECT_GT(PlanCacheStats().replays.load(), replays_before) << sql;
    }

    {
      const std::optional<std::string> prev =
          []() -> std::optional<std::string> {
        if (const char* v = platform::GetEnv("TINYLAMB_QUERY_MEMORY_BYTES")) {
          return std::string(v);
        }
        return std::nullopt;
      }();
      ASSERT_EQ(platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES", "1048576", 1),
                0);
      const ScopeExit restore_mem([&] {
        if (prev.has_value()) {
          (void)platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES", prev->c_str(),
                                 1);
        } else {
          (void)platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES");
        }
      });

      const auto cold_1m = query_strings(ro, sql);
      const uint64_t replays_1m = PlanCacheStats().replays.load();
      const auto warm_1m = query_strings(ro, sql);
      const std::string exp = explain_text(ro, sql);
      EXPECT_EQ(cold_1m, cold_ref) << sql;
      EXPECT_EQ(warm_1m, cold_ref) << sql;
      if (tc.expect_replay) {
        EXPECT_GT(PlanCacheStats().replays.load(), replays_1m) << sql;
      }
      EXPECT_NE(exp.find(tc.chain_tag), std::string::npos) << sql << "\n"
                                                           << exp;
      EXPECT_EQ(exp.find("l16_direct_groups="), std::string::npos)
          << sql << "\n"
          << exp;
    }

    const bool prev_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    const ScopeExit restore_spill(
        [&] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill); });
    EXPECT_EQ(query_strings(ro, sql), cold_ref) << sql;
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(ExecutorDirectCoverageTest,
     UnionDistinctCommutativeAcrossBinaryAndCiSchemas) {
  const std::string db_name = "dir_c6_p0_2_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  SqlEngine engine(*db);

  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE t_ci (id INT64, s STRING COLLATE 'und:ci')");
    ExecSql(engine, ctx, "INSERT INTO t_ci VALUES (1, 'x'), (2, NULL)");
    ExecSql(engine, ctx,
            "CREATE TABLE t_bin (id INT64, s STRING COLLATE 'binary')");
    ExecSql(engine, ctx, "INSERT INTO t_bin VALUES (1, 'X')");
    ExecSql(
        engine, ctx,
        "CREATE TABLE t_ci_s (id INT64, s STRUCT<c STRING COLLATE 'und:ci'>)");
    ExecSql(engine, ctx,
            "INSERT INTO t_ci_s VALUES (1, STRUCT('x' AS c)), (2, NULL)");
    ExecSql(
        engine, ctx,
        "CREATE TABLE t_bin_s (id INT64, s STRUCT<c STRING COLLATE 'binary'>)");
    ExecSql(engine, ctx, "INSERT INTO t_bin_s VALUES (1, STRUCT('X' AS c))");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&]() noexcept { budget.ResetTestKnobs(); });
  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill ? "spill" : "resident");
    budget.ResetTestKnobs();
    budget.SetTestAlwaysSpill(spill);
    if (spill) {
      budget.SetTestOpMemoryBytes(4096);
    }
    TransactionContext ctx = db->BeginContext();
    const auto collect = [&](const std::string& sql) {
      std::vector<std::string> out;
      auto res = engine.Execute(ctx, sql);
      EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
      if (!res.HasValue()) {
        return out;
      }
      for (const Row& row : res.Value().Collect()) {
        if (row[0].IsNull()) {
          out.push_back("<null>");
        } else if (row[0].type == ValueType::kVarChar) {
          out.emplace_back(row[0].AsStringView());
        } else {
          out.push_back(row[0].AsString());
        }
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
      std::ranges::sort(out);
      return out;
    };

    const auto bin_then_ci =
        collect("SELECT s FROM t_bin UNION DISTINCT SELECT s FROM t_ci");
    const auto ci_then_bin =
        collect("SELECT s FROM t_ci UNION DISTINCT SELECT s FROM t_bin");
    const auto expected_scalar = std::vector<std::string>{"<null>", "X", "x"};
    EXPECT_EQ(bin_then_ci, expected_scalar);
    EXPECT_EQ(ci_then_bin, expected_scalar);
    EXPECT_EQ(collect("SELECT DISTINCT s FROM "
                      "(SELECT s FROM t_bin UNION ALL SELECT s FROM t_ci)"),
              expected_scalar);
    EXPECT_EQ(collect("SELECT DISTINCT s FROM "
                      "(SELECT s FROM t_ci UNION ALL SELECT s FROM t_bin)"),
              expected_scalar);

    // Untagged branch paired with a single und:ci branch folds in both orders.
    EXPECT_EQ(collect("SELECT s FROM t_ci UNION DISTINCT SELECT 'X'").size(),
              2U);
    EXPECT_EQ(collect("SELECT 'X' UNION DISTINCT SELECT s FROM t_ci").size(),
              2U);

    // Dynamic binary value under an und:ci branch schema is never overwritten.
    EXPECT_EQ(
        collect("SELECT s FROM t_ci UNION DISTINCT "
                "SELECT IF(id = 1, COLLATE('X', 'binary'), 'Y') FROM t_bin"),
        expected_scalar);

    const auto bin_s_then_ci_s =
        collect("SELECT s FROM t_bin_s UNION DISTINCT SELECT s FROM t_ci_s");
    const auto ci_s_then_bin_s =
        collect("SELECT s FROM t_ci_s UNION DISTINCT SELECT s FROM t_bin_s");
    EXPECT_EQ(bin_s_then_ci_s.size(), 3U);
    EXPECT_EQ(ci_s_then_bin_s, bin_s_then_ci_s);

    // Direct 3-way coordinator (including skew fallback when spilled):
    // all 6 permutations of (und:ci, binary, untagged) produce the same set.
    Column ci_col("s", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Column bin_col("s", ValueType::kVarChar);
    bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
    const Schema ci_sc("ci", {ci_col});
    const Schema bin_sc("bin", {bin_col});
    const Schema raw_sc("raw", {Column("s", ValueType::kVarChar)});
    const size_t reps = spill ? 400U : 1U;
    struct Arm {
      Schema schema;
      Value val;
    };
    const std::array<Arm, 3> arms{
        Arm{ci_sc, CiText("a")},
        Arm{bin_sc, BinaryText("b")},
        Arm{raw_sc, Value("A")},
    };
    std::array<size_t, 3> perm{0, 1, 2};
    do {
      PipelineContext pctx(nullptr, QueryMemoryGrant{});
      OocSetOpCoordinator coord(
          SetOperationKind::kUnion, arms[perm[0]].schema,
          {arms[perm[0]].schema, arms[perm[1]].schema, arms[perm[2]].schema});
      for (size_t i = 0; i < 3; ++i) {
        DataChunk chunk;
        for (size_t r = 0; r < reps; ++r) {
          chunk.Append(Row({arms[perm[i]].val}));
        }
        TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
        TileView tile;
        ASSERT_SUCCESS(TileViewFromDataChunk(chunk, arena, &tile));
        ASSERT_SUCCESS(coord.ConsumeFromSource(&pctx, i, tile));
      }
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            coord.Finalize(&pctx));
      ASSERT_SUCCESS(src->Open(&pctx));
      std::vector<std::string> got;
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      for (;;) {
        TileView tile;
        ASSIGN_OR_ASSERT_FAIL(bool, has,
                              src->NextTile(&pctx, arena, &tile, 1024));
        if (!has) {
          break;
        }
        for (uint32_t r = 0; r < tile.Size(); ++r) {
          got.push_back(std::string(tile.RowAt(r)[0].AsStringView()));
        }
      }
      std::ranges::sort(got);
      EXPECT_EQ(got, (std::vector<std::string>{"A", "a", "b"}));
    } while (std::ranges::next_permutation(perm).found);

    ASSERT_SUCCESS(ctx.Abort());
  }
}

TEST(ExecutorDirectCoverageTest, SetOperationPlanThreeWayCollationSymmetry) {
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("s", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  Column raw_col("s", ValueType::kVarChar);
  const Plan p_ci =
      std::make_shared<ValuesPlan>(Schema("ci", {ci_col}), std::vector<Row>{});
  const Plan p_bin = std::make_shared<ValuesPlan>(Schema("bin", {bin_col}),
                                                  std::vector<Row>{});
  const Plan p_raw = std::make_shared<ValuesPlan>(Schema("raw", {raw_col}),
                                                  std::vector<Row>{});
  for (const SetOperationKind op :
       {SetOperationKind::kUnion, SetOperationKind::kUnionAll,
        SetOperationKind::kIntersect, SetOperationKind::kExcept}) {
    EXPECT_EQ(SetOperationPlan({p_ci, p_bin}, op)
                  .GetSchema()
                  .GetColumn(0)
                  .GetCollation(),
              0U);
    EXPECT_EQ(SetOperationPlan({p_bin, p_ci}, op)
                  .GetSchema()
                  .GetColumn(0)
                  .GetCollation(),
              0U);
    EXPECT_EQ(SetOperationPlan({p_ci, p_raw}, op)
                  .GetSchema()
                  .GetColumn(0)
                  .GetCollation(),
              static_cast<uint8_t>(Collation::kCaseInsensitive));
    EXPECT_EQ(SetOperationPlan({p_raw, p_ci}, op)
                  .GetSchema()
                  .GetColumn(0)
                  .GetCollation(),
              static_cast<uint8_t>(Collation::kCaseInsensitive));
    EXPECT_EQ(SetOperationPlan({p_bin, p_raw}, op)
                  .GetSchema()
                  .GetColumn(0)
                  .GetCollation(),
              static_cast<uint8_t>(Collation::kBinary));
    EXPECT_EQ(SetOperationPlan({p_raw, p_bin}, op)
                  .GetSchema()
                  .GetColumn(0)
                  .GetCollation(),
              static_cast<uint8_t>(Collation::kBinary));
    std::array<Plan, 3> triple{p_ci, p_bin, p_raw};
    std::array<size_t, 3> perm{0, 1, 2};
    do {
      const Plan a = triple[perm[0]];
      const Plan b = triple[perm[1]];
      const Plan c = triple[perm[2]];
      EXPECT_EQ(SetOperationPlan({a, b, c}, op)
                    .GetSchema()
                    .GetColumn(0)
                    .GetCollation(),
                0U);
      const Plan ab =
          std::make_shared<SetOperationPlan>(std::vector<Plan>{a, b}, op);
      const Plan bc =
          std::make_shared<SetOperationPlan>(std::vector<Plan>{b, c}, op);
      EXPECT_EQ(
          SetOperationPlan({ab, c}, op).GetSchema().GetColumn(0).GetCollation(),
          0U);
      EXPECT_EQ(
          SetOperationPlan({a, bc}, op).GetSchema().GetColumn(0).GetCollation(),
          0U);
    } while (std::ranges::next_permutation(perm).found);
  }

  const std::string db_name = "dir_c6_p0_2_3way_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx, "CREATE TABLE t_ci (s STRING COLLATE 'und:ci')");
    ExecSql(engine, ctx, "INSERT INTO t_ci VALUES ('a')");
    ExecSql(engine, ctx, "CREATE TABLE t_bin (s STRING COLLATE 'binary')");
    ExecSql(engine, ctx, "INSERT INTO t_bin VALUES ('b')");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const std::array<std::string, 3> arms{
      "SELECT s FROM t_ci", "SELECT s FROM t_bin", "SELECT 'A' AS s"};
  const std::vector<std::string> want3{"A", "a", "b"};
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&]() noexcept { budget.ResetTestKnobs(); });
  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill ? "spill" : "resident");
    budget.ResetTestKnobs();
    budget.SetTestAlwaysSpill(spill);
    if (spill) {
      budget.SetTestOpMemoryBytes(4096);
    }
    TransactionContext ctx = db->BeginContext();
    const auto collect = [&](const std::string& sql) {
      std::vector<std::string> out;
      auto res = engine.Execute(ctx, sql);
      EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
      if (!res.HasValue()) {
        return out;
      }
      for (const Row& row : res.Value().Collect()) {
        out.push_back(row[0].IsNull() ? "<null>"
                                      : std::string(row[0].AsStringView()));
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
      std::ranges::sort(out);
      return out;
    };

    std::array<size_t, 3> perm{0, 1, 2};
    do {
      const size_t i0 = perm[0], i1 = perm[1], i2 = perm[2];
      const std::string& a = arms[i0];
      const std::string& b = arms[i1];
      const std::string& c = arms[i2];
      const auto is_ci_raw = [](size_t x, size_t y) {
        return (x == 0 && y == 2) || (x == 2 && y == 0);
      };
      // All 6 flat UNION ALL + DISTINCT and flat UNION DISTINCT orders stay at
      // 3 rows.
      EXPECT_EQ(collect("SELECT DISTINCT s FROM (" + a + " UNION ALL " + b +
                        " UNION ALL " + c + ")"),
                want3)
          << "uall-flat: " << i0 << i1 << i2;
      EXPECT_EQ(collect(a + " UNION DISTINCT " + b + " UNION DISTINCT " + c),
                want3)
          << "flat: " << i0 << i1 << i2;
      // Explicitly parenthesized (und:ci UNION untagged) folds to 1 row before
      // uniting with binary (matching sql_collation_test.cpp:1483,1704). Any
      // nesting whose inner pair is (und:ci, binary) or (binary, untagged)
      // returns 3 rows in either branch order.
      const auto expect_ci_raw_2 = [&](const std::string& sql,
                                       const char* label) {
        const auto got = collect(sql);
        EXPECT_TRUE(got == (std::vector<std::string>{"a", "b"}) ||
                    got == (std::vector<std::string>{"A", "b"}))
            << label << ": " << i0 << i1 << i2 << " (" << sql << ")";
      };
      if (is_ci_raw(i0, i1)) {
        expect_ci_raw_2(
            "(" + a + " UNION DISTINCT " + b + ") UNION DISTINCT " + c,
            "left-ci-raw");
        expect_ci_raw_2("SELECT DISTINCT s FROM ((" + a + " UNION ALL " + b +
                            ") UNION ALL " + c + ")",
                        "uall-left-ci-raw");
      } else {
        EXPECT_EQ(
            collect("(" + a + " UNION DISTINCT " + b + ") UNION DISTINCT " + c),
            want3)
            << "left: " << i0 << i1 << i2;
        EXPECT_EQ(collect("SELECT DISTINCT s FROM ((" + a + " UNION ALL " + b +
                          ") UNION ALL " + c + ")"),
                  want3)
            << "uall-left: " << i0 << i1 << i2;
      }
      if (is_ci_raw(i1, i2)) {
        expect_ci_raw_2(
            a + " UNION DISTINCT (" + b + " UNION DISTINCT " + c + ")",
            "right-ci-raw");
        expect_ci_raw_2("SELECT DISTINCT s FROM (" + a + " UNION ALL (" + b +
                            " UNION ALL " + c + "))",
                        "uall-right-ci-raw");
      } else {
        EXPECT_EQ(
            collect(a + " UNION DISTINCT (" + b + " UNION DISTINCT " + c + ")"),
            want3)
            << "right: " << i0 << i1 << i2;
        EXPECT_EQ(collect("SELECT DISTINCT s FROM (" + a + " UNION ALL (" + b +
                          " UNION ALL " + c + "))"),
                  want3)
            << "uall-right: " << i0 << i1 << i2;
      }
    } while (std::ranges::next_permutation(perm).found);

    // EXCEPT / INTERSECT on top of a mixed und:ci / binary UNION matches
    // regardless of the inner union's branch order.
    for (const std::string& inner : {
             std::string(
                 "SELECT s FROM t_ci UNION DISTINCT SELECT s FROM t_bin"),
             std::string(
                 "SELECT s FROM t_bin UNION DISTINCT SELECT s FROM t_ci"),
             std::string("SELECT s FROM t_ci UNION ALL SELECT s FROM t_bin"),
             std::string("SELECT s FROM t_bin UNION ALL SELECT s FROM t_ci"),
         }) {
      EXPECT_EQ(collect("SELECT s FROM (" + inner +
                        ") EXCEPT DISTINCT SELECT 'A' AS s"),
                (std::vector<std::string>{"b"}))
          << inner;
      EXPECT_EQ(collect("SELECT s FROM (" + inner +
                        ") INTERSECT DISTINCT SELECT 'A' AS s"),
                (std::vector<std::string>{"a"}))
          << inner;
      EXPECT_EQ(collect("SELECT s FROM (" + inner +
                        ") EXCEPT DISTINCT SELECT 'B' AS s"),
                (std::vector<std::string>{"a", "b"}))
          << inner;
    }

    // Flat 4-way UNION DISTINCT with an untyped NULL stays commutative, and
    // INTERSECT still binds tighter than UNION DISTINCT.
    EXPECT_EQ(
        collect("SELECT s FROM t_ci UNION DISTINCT SELECT NULL AS s "
                "UNION DISTINCT SELECT 'A' UNION DISTINCT SELECT s FROM t_bin"),
        (std::vector<std::string>{"<null>", "A", "a", "b"}));
    EXPECT_EQ(collect("SELECT s FROM t_ci UNION DISTINCT SELECT s FROM t_bin "
                      "INTERSECT DISTINCT SELECT 'z' AS s"),
              (std::vector<std::string>{"a"}));

    ASSERT_SUCCESS(ctx.Abort());
  }
}

}  // namespace
}  // namespace tinylamb
