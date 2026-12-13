/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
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
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/apply.hpp"
#include "executor/band_join.hpp"
#include "executor/constant_executor.hpp"
#include "executor/data_chunk.hpp"
#include "executor/delete.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/executor_base.hpp"
#include "executor/foreign_key.hpp"
#include "executor/full_scan.hpp"
#include "executor/grouped_aggregate.hpp"
#include "executor/hash_join.hpp"
#include "executor/hash_join_mode.hpp"
#include "executor/insert.hpp"
#include "executor/merge_join.hpp"
#include "executor/minmax_index.hpp"
#include "executor/parallel_aggregation.hpp"
#include "executor/parallel_hash_join.hpp"
#include "executor/parallel_merge_join.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/pdqsort.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/query_memory.hpp"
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
#include "executor/zigzag_join.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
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
#include "query/sql_engine.hpp"
#include "query/statement.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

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

TEST(ExecutorDirectCoverageTest, DirectJoinExecutorsCoverage) {
  Schema left_schema(
      "l", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  Schema right_schema(
      "r", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  Schema joined_schema = left_schema + right_schema;
  Expression residual = BinaryExpressionExp(ColumnValueExp(ColumnName("lv")),
                                            BinaryOperation::kLessThan,
                                            ColumnValueExp(ColumnName("rv")));

  const std::vector<Row> left_rows = {
      Row({Value(1), Value(10)}), Row({Value(2), Value(20)}),
      Row({Value(2), Value(30)}), Row({Value(3), Value(5)}),
      Row({Value(), Value(99)}),
  };
  const std::vector<Row> right_rows = {
      Row({Value(2), Value(25)}),
      Row({Value(4), Value(40)}),
      Row({Value(), Value(50)}),
  };

  for (JoinKind kind :
       {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
        JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti,
        JoinKind::kNullAwareAnti, JoinKind::kMark}) {
    auto hj = std::make_shared<HashJoin>(
        std::make_shared<ConstantExecutor>(left_rows), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(right_rows), std::vector<slot_t>{0},
        HashJoinMode::kInMemory, kind, 2, 2, 2);
    if (kind != JoinKind::kMark) {
      hj->SetJoinResidual(residual, joined_schema);
    }
    if (kind == JoinKind::kSemi || kind == JoinKind::kAnti ||
        kind == JoinKind::kNullAwareAnti) {
      hj->EnableSemiReduction();
    }
    hj->MaterializePipeline();
    EXPECT_TRUE(hj->IsMaterialized());
    std::ostringstream oss;
    hj->Dump(oss, 0);
    EXPECT_FALSE(oss.str().empty());
    (void)DrainExecutor(hj.get());

    auto hj_empty_build = std::make_shared<HashJoin>(
        std::make_shared<ConstantExecutor>(left_rows), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(std::vector<Row>{}),
        std::vector<slot_t>{0}, HashJoinMode::kHybrid, kind, 1, 2, 2, 4);
    (void)DrainExecutor(hj_empty_build.get());
  }

  // MergeJoin and ParallelMergeJoin on sorted inputs, including 70x70 >= 4096
  // hot-run tile path.
  std::vector<Row> sorted_left;
  std::vector<Row> sorted_right;
  for (int i = 0; i < 70; ++i) {
    sorted_left.push_back(Row({Value(2), Value(i)}));
    sorted_right.push_back(Row({Value(2), Value(100 - i)}));
  }
  sorted_left.push_back(Row({Value(3), Value(1)}));
  sorted_left.push_back(Row({Value(), Value(2)}));
  sorted_right.push_back(Row({Value(4), Value(1)}));
  sorted_right.push_back(Row({Value(), Value(2)}));

  for (JoinKind kind :
       {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
        JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti}) {
    auto mj = std::make_shared<MergeJoin>(
        std::make_shared<ConstantExecutor>(sorted_left), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(sorted_right),
        std::vector<slot_t>{0}, kind, 2, 2, residual, joined_schema);
    std::ostringstream moss;
    mj->Dump(moss, 0);
    auto mrows = DrainExecutor(mj.get());
    EXPECT_FALSE(mrows.empty());

    auto pmj = std::make_shared<ParallelMergeJoin>(
        std::make_shared<ConstantExecutor>(left_rows), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(right_rows), std::vector<slot_t>{0},
        2, kind, residual, joined_schema, 2, 2);
    pmj->MaterializePipeline();
    std::ostringstream poss;
    pmj->Explain(poss, 0);
    pmj->Dump(poss, 0);
    (void)DrainExecutor(pmj.get());

    auto bj = std::make_shared<BandJoin>(
        std::make_shared<ConstantExecutor>(left_rows), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(right_rows), std::vector<slot_t>{0},
        BinaryOperation::kLessThan, residual, joined_schema, kind, 2, 2,
        joined_schema);
    std::ostringstream boss;
    bj->Dump(boss, 0);
    (void)DrainExecutor(bj.get());
  }

  // SharedBuildParallelHashJoin byte-key & multi-int-key paths.
  std::vector<Row> str_left = {Row({Value("a"), Value(1)}),
                               Row({Value("b"), Value(2)}),
                               Row({Value(), Value(3)})};
  std::vector<Row> str_right = {Row({Value("b"), Value(10)}),
                                Row({Value("c"), Value(20)}),
                                Row({Value(), Value(30)})};
  for (JoinKind kind :
       {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
        JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti,
        JoinKind::kNullAwareAnti}) {
    auto pbhj = std::make_shared<SharedBuildParallelHashJoin>(
        std::make_shared<ConstantExecutor>(str_left), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(str_right), std::vector<slot_t>{0},
        2, kind, 2);
    pbhj->SetJoinResidual(residual, joined_schema);
    pbhj->MaterializePipeline();
    std::ostringstream oss;
    pbhj->Explain(oss, 0);
    pbhj->Dump(oss, 0);
    (void)DrainExecutor(pbhj.get());
  }

  std::vector<Row> int2_left = {Row({Value(1), Value(2)}),
                                Row({Value(3), Value(4)})};
  std::vector<Row> int2_right = {Row({Value(1), Value(2)}),
                                 Row({Value(5), Value(6)})};
  auto pbhj_i2 = std::make_shared<SharedBuildParallelHashJoin>(
      std::make_shared<ConstantExecutor>(int2_left), std::vector<slot_t>{0, 1},
      std::make_shared<ConstantExecutor>(int2_right), std::vector<slot_t>{0, 1},
      2, JoinKind::kInner, 2);
  EXPECT_EQ(DrainExecutor(pbhj_i2.get()).size(), 1U);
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

  // ApplyExecutor demand cache (kSemi and kAnti).
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    auto inner_stmt = ParseSelectStmt("SELECT 1 FROM t WHERE k = o.ok");
    ASSERT_NE(inner_stmt, nullptr);
    Schema outer_schema("o", {Column("ok", ValueType::kInt64)});
    const std::vector<Row> outer_rows = {Row({Value(1)}), Row({Value(1)}),
                                         Row({Value(999)}), Row({Value(999)})};
    for (JoinKind kind : {JoinKind::kSemi, JoinKind::kAnti}) {
      ApplyExecutor apply(
          ctx, outer_schema, std::make_shared<ConstantExecutor>(outer_rows),
          inner_stmt, "o", nullptr, Expression(), kind, outer_schema);
      auto res = DrainExecutor(&apply);
      EXPECT_EQ(res.size(), 2U);
      EXPECT_GE(apply.DemandCacheHits(), 2U);
      std::ostringstream oss;
      apply.Dump(oss, 0);
      EXPECT_FALSE(oss.str().empty());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // TopNExecutor with multi-key ASC/DESC, NULLS FIRST/LAST, WITH TIES, offset,
  // collated VARCHAR, and NaN/double keys.
  {
    Schema s("",
             {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble),
              Column("s", ValueType::kVarChar)});
    const std::vector<Row> rows = {
        Row({Value(1), Value(1.0), Value("Beta")}),
        Row({Value(1), Value(1.0), Value("alpha")}),
        Row({Value(2), Value(std::numeric_limits<double>::quiet_NaN()),
             Value("Gamma")}),
        Row({Value(), Value(2.0), Value("delta")}),
        Row({Value(2), Value(3.0), Value("Delta")}),
    };
    std::vector<TopNExecutor::Key> keys = {
        TopNExecutor::Key{.expression = ColumnValueExp(ColumnName("k")),
                          .ascending = false,
                          .nulls_first = true,
                          .collation = Collation::kNone},
        TopNExecutor::Key{.expression = ColumnValueExp(ColumnName("s")),
                          .ascending = true,
                          .nulls_first = false,
                          .collation = Collation::kCaseInsensitive},
        TopNExecutor::Key{.expression = ColumnValueExp(ColumnName("d")),
                          .ascending = true,
                          .nulls_first = std::nullopt,
                          .collation = Collation::kNone},
    };
    TopNExecutor topn(std::make_shared<ConstantExecutor>(rows), s, keys, 2, 1,
                      /*with_ties=*/true);
    std::ostringstream toss;
    topn.Dump(toss, 0);
    auto out = DrainExecutor(&topn);
    EXPECT_GE(out.size(), 2U);

    TopNExecutor top_zero(std::make_shared<ConstantExecutor>(rows), s, keys, 0,
                          0, false);
    EXPECT_TRUE(DrainExecutor(&top_zero).empty());
  }

  // ParallelAggregationExecutor covering COUNT, SUM, AVG, COVAR_POP, CORR,
  // COUNT(DISTINCT), binary DOUBLE expression, NULLs, and NaNs.
  {
    Schema s("",
             {Column("a", ValueType::kInt64), Column("b", ValueType::kDouble)});
    std::vector<Row> rows;
    rows.reserve(60);
    for (int i = 0; i < 60; ++i) {
      rows.push_back(
          Row({Value(i + 1), Value(static_cast<double>(i % 10) * 1.5)}));
    }
    rows.push_back(
        Row({Value(), Value(std::numeric_limits<double>::quiet_NaN())}));

    Expression col_a = ColumnValueExp(ColumnName("a"));
    Expression col_b = ColumnValueExp(ColumnName("b"));
    Expression prod_b =
        BinaryExpressionExp(col_b, BinaryOperation::kMultiply, col_b);
    auto cov_agg = std::make_shared<AggregateExpression>(
        AggregationType::kCovarPop, col_b, false);
    cov_agg->SetTrailingArgs({col_b});
    auto corr_agg = std::make_shared<AggregateExpression>(
        AggregationType::kCorr, col_b, false);
    corr_agg->SetTrailingArgs({col_b});

    std::vector<NamedExpression> aggs = {
        NamedExpression("cnt", AggregateExpressionExp(
                                   AggregationType::kCount,
                                   ColumnValueExp(ColumnName("*")), false)),
        NamedExpression("sum_a", AggregateExpressionExp(AggregationType::kSum,
                                                        col_a, false)),
        NamedExpression("avg_b", AggregateExpressionExp(AggregationType::kAvg,
                                                        col_b, false)),
        NamedExpression("sum_mul", AggregateExpressionExp(AggregationType::kSum,
                                                          prod_b, false)),
        NamedExpression("dist_a", AggregateExpressionExp(
                                      AggregationType::kCount, col_a, true)),
        NamedExpression("cov", Expression(cov_agg)),
        NamedExpression("cor", Expression(corr_agg)),
    };
    ParallelAggregationExecutor pagg(std::make_shared<ConstantExecutor>(rows),
                                     s, std::move(aggs), 2);
    std::ostringstream poss;
    pagg.Dump(poss, 0);
    auto res = DrainExecutor(&pagg);
    ASSERT_EQ(res.size(), 1U);
    EXPECT_EQ(res[0][0].value.int_value, 61);
  }

  // PdqSort::Sort on both vector<Row> and vector<pair<Row, RowPosition>>,
  // including key evaluation error propagation.
  {
    Schema s("", {Column("k", ValueType::kInt64)});
    std::vector<Row> rows = {Row({Value(3)}), Row({Value(1)}), Row({Value(2)})};
    std::vector<SortExecutor::Key> keys = {
        SortExecutor::Key{.expression = ColumnValueExp(ColumnName("k")),
                          .ascending = true,
                          .nulls_first = std::nullopt,
                          .collation = Collation::kNone}};
    Status st = Status::kSuccess;
    PdqSort::Sort(rows, s, keys, &st);
    EXPECT_EQ(st, Status::kSuccess);
    EXPECT_EQ(rows[0][0].value.int_value, 1);

    std::vector<std::pair<Row, RowPosition>> pos_rows = {
        {Row({Value(2)}), RowPosition{}}, {Row({Value(1)}), RowPosition{}}};
    std::vector<SortExecutor::Key> bad_keys = {SortExecutor::Key{
        .expression = BinaryExpressionExp(ColumnValueExp(ColumnName("k")),
                                          BinaryOperation::kDivide,
                                          ConstantValueExp(Value(0))),
        .ascending = true,
        .nulls_first = std::nullopt,
        .collation = Collation::kNone}};
    Status bad_st = Status::kSuccess;
    PdqSort::Sort(pos_rows, s, bad_keys, &bad_st);
    EXPECT_NE(bad_st, Status::kSuccess);
  }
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

TEST(ExecutorDirectCoverageTest, DirectRelationalFastPathsCoverage) {
  const std::string db_name = "dir_rel_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    SqlEngine engine(*db);
    auto ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE ls_dim (id INT64, cat VARCHAR, "
            "tag VARCHAR, cid INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE ls_fact (dim_id INT64, val INT64, dval DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE ls_fact2 (dim_id INT64, val INT64, dval DOUBLE) "
            "USING LSTABLE");
    std::string dim_sql = "INSERT INTO ls_dim VALUES ";
    for (int i = 1; i <= 40; ++i) {
      if (i > 1) {
        dim_sql += ", ";
      }
      dim_sql += "(" + std::to_string(i) + ", '" + (i % 2 == 0 ? "A" : "B") +
                 "', '" + (i % 3 == 0 ? "X" : "Y") + "', " +
                 std::to_string(i % 7) + ")";
    }
    ExecSql(engine, ctx, dim_sql);

    std::string f1_sql = "INSERT INTO ls_fact VALUES ";
    std::string f2_sql = "INSERT INTO ls_fact2 VALUES ";
    for (int i = 0; i < 80; ++i) {
      if (i > 0) {
        f1_sql += ", ";
        f2_sql += ", ";
      }
      int64_t did = (i % 40) + 1;
      int64_t huge = int64_t{3000000000LL} + (i % 5);
      f1_sql += "(" + std::to_string(did) + ", " + std::to_string(huge) + ", " +
                std::to_string((i % 9) + 1) + ".5)";
      f2_sql += "(" + std::to_string(did) + ", " + std::to_string(huge) + ", " +
                std::to_string((i % 7) + 1) + ".5)";
    }
    ExecSql(engine, ctx, f1_sql);
    ExecSql(engine, ctx, f2_sql);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    for (const std::pair<std::string_view, size_t> spec :
         {std::pair<std::string_view, size_t>{"ls_dim", 50000},
          std::pair<std::string_view, size_t>{"ls_fact", 6000000},
          std::pair<std::string_view, size_t>{"ls_fact2", 6000000}}) {
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, spec.first));
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, spec.first));
      auto st_or = db->GetStatistics(ctx, spec.first);
      ASSERT_EQ(st_or.GetStatus(), Status::kSuccess);
      TableStatistics ts = st_or.Value();
      ts = ts.ScaleToRows(spec.second);
      ASSERT_SUCCESS(db->UpdateStatistics(ctx, spec.first, ts));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();

    // 1. Direct RelationalExecutor on INTERSECT Dim-Key Semifilter.
    {
      auto stmt = ParseSelectStmt(
          "SELECT f.dim_id FROM ls_fact f JOIN ls_dim d ON f.dim_id = d.id "
          "WHERE d.cat = 'A' "
          "INTERSECT DISTINCT "
          "SELECT f2.dim_id FROM ls_fact2 f2 JOIN ls_dim d ON f2.dim_id = d.id "
          "WHERE d.tag = 'X'");
      ASSERT_NE(stmt, nullptr);
      RelationalExecutor rel(ro, stmt);
      auto rows = DrainExecutor(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
      EXPECT_FALSE(rows.empty());
    }

    // 2. Direct RelationalExecutor for RollupPartitionPrefixTopK with 3
    // UnionAll() branches and NULLS FIRST/LAST + ASC/DESC.
    {
      auto b0 = ParseSelectStmt(
          "SELECT d.cat AS cat, d.tag AS tag, SUM(f.val) AS s "
          "FROM ls_fact f JOIN ls_dim d ON f.dim_id = d.id GROUP BY d.cat, "
          "d.tag");
      auto b1 = ParseSelectStmt(
          "SELECT d.cat AS cat, CAST(NULL AS VARCHAR) AS tag, SUM(f.val) AS s "
          "FROM ls_fact f JOIN ls_dim d ON f.dim_id = d.id GROUP BY d.cat");
      auto b2 = ParseSelectStmt(
          "SELECT CAST(NULL AS VARCHAR) AS cat, CAST(NULL AS VARCHAR) AS tag, "
          "SUM(f.val) AS s FROM ls_fact f JOIN ls_dim d ON f.dim_id = d.id");
      ASSERT_NE(b0, nullptr);
      ASSERT_NE(b1, nullptr);
      ASSERT_NE(b2, nullptr);
      b0->AddUnionAll(b1);
      b0->AddUnionAll(b2);
      b0->SetSetOperationTree(nullptr);
      b0->SetOrderBy({SelectStatement::OrderByTerm{
          .expression = ColumnValueExp(ColumnName("cat")),
          .ascending = false,
          .nulls_first = true}});
      b0->SetLimit(3);
      RelationalExecutor rel(ro, b0);
      auto rows = DrainExecutor(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
      EXPECT_EQ(rows.size(), 3U);
    }

    // 3. Direct RelationalExecutor for UnionAllOrderLimitBand (FULL OUTER JOIN
    // COALESCE).
    {
      auto stmt = ParseSelectStmt(
          "SELECT COALESCE(a.dim_id, b.dim_id) AS k, a.val, b.val "
          "FROM ls_fact a FULL OUTER JOIN ls_fact2 b ON a.dim_id = b.dim_id "
          "ORDER BY k LIMIT 5");
      ASSERT_NE(stmt, nullptr);
      RelationalExecutor rel(ro, stmt);
      auto rows = DrainExecutor(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
      EXPECT_EQ(rows.size(), 5U);
    }

    // 4. Direct RelationalExecutor for TryPushGroupedCteJoins const arith.
    {
      auto stmt = ParseSelectStmt(
          "WITH cte AS (SELECT f.dim_id AS did, SUM(f.val) AS s, "
          "SUM(f.dval) AS ds FROM ls_fact f GROUP BY f.dim_id) "
          "SELECT d.cat, cte.s + 10 AS s1, cte.ds * 2.0 AS d1 "
          "FROM cte JOIN ls_dim d ON cte.did = d.id ORDER BY s1 LIMIT 5");
      ASSERT_NE(stmt, nullptr);
      RelationalExecutor rel(ro, stmt);
      auto rows = DrainExecutor(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
      EXPECT_EQ(rows.size(), 5U);
    }

    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 5. TryExecuteQuotientGidDistinctSetOpCount mixed set ops + dirty ls_dim
  // (!dim_fast fallback).
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx, "INSERT INTO ls_dim VALUES (41, 'C', 'Z', 8)");
    for (std::string_view q : {
             "SELECT COUNT(*) FROM ("
             "SELECT d.cat, f.val FROM ls_fact f JOIN ls_dim d ON f.dim_id = "
             "d.id "
             "WHERE d.tag = 'X' "
             "UNION DISTINCT "
             "SELECT d.cat, f.val FROM ls_fact2 f JOIN ls_dim d ON f.dim_id = "
             "d.id "
             "WHERE d.tag = 'Y')",
             "SELECT COUNT(*) FROM ("
             "SELECT d.cat, f.val FROM ls_fact f JOIN ls_dim d ON f.dim_id = "
             "d.id "
             "WHERE d.tag = 'X' "
             "INTERSECT DISTINCT "
             "SELECT d.cat, f.val FROM ls_fact2 f JOIN ls_dim d ON f.dim_id = "
             "d.id "
             "EXCEPT DISTINCT "
             "SELECT d.cat, f.val FROM ls_fact f JOIN ls_dim d ON f.dim_id = "
             "d.id "
             "WHERE d.cat = 'Z')",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr);
      RelationalExecutor rel(ctx, stmt);
      auto rows = DrainExecutor(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
      EXPECT_EQ(rows.size(), 1U);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST(ExecutorDirectCoverageTest, DirectCoreOperatorsAndConstraintsCoverage) {
  // 1. SharedBuildParallelHashJoin kNullAwareAnti with >= 2 join columns +
  // NULLs.
  {
    std::vector<Row> left = {Row({Value(1), Value(2)}),
                             Row({Value(1), Value()}),
                             Row({Value(3), Value(4)})};
    std::vector<Row> right = {Row({Value(1), Value(2)}),
                              Row({Value(5), Value()})};
    SharedBuildParallelHashJoin phj(
        std::make_shared<ConstantExecutor>(left), std::vector<slot_t>{0, 1},
        std::make_shared<ConstantExecutor>(right), std::vector<slot_t>{0, 1}, 2,
        JoinKind::kNullAwareAnti, 2);
    auto rows = DrainExecutor(&phj);
    EXPECT_FALSE(rows.empty());
  }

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

  // 3. HashJoin reactive spill under tiny QueryMemoryBudget + parallel spill.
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
    QueryMemoryBudget::Global().ResetForTest(1024);

    const std::string payload(256, 'p');
    std::vector<Row> left;
    std::vector<Row> right;
    for (int i = 0; i < 40; ++i) {
      left.push_back(Row({Value(i), Value(payload + std::to_string(i))}));
      right.push_back(Row({Value(i % 20), Value(payload + std::to_string(i))}));
    }
    HashJoin hj(
        std::make_shared<ConstantExecutor>(left), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(right), std::vector<slot_t>{0},
        HashJoinMode::kInMemory, JoinKind::kInner, 2, 2, 2);
    auto rows = DrainExecutor(&hj);
    EXPECT_FALSE(rows.empty());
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
                    {ForeignKeyCheck{
                        .child_offset = 2, .parent = &tbl, .parent_offset = 1}},
                    {ReferencedByCheck{
                        .child = &tbl, .child_offset = 2, .parent_offset = 1}});
      (void)DrainExecutor(&ins_fk);
      EXPECT_NE(ins_fk.GetStatus(), Status::kSuccess);
    }
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "node"));
      auto scan = std::make_shared<FullScan>(ctx.txn_, tbl);
      Update upd(ctx.txn_, &tbl, std::move(scan), -1, false,
                 {ForeignKeyCheck{
                     .child_offset = 2, .parent = &tbl, .parent_offset = 1}},
                 {ReferencedByCheck{
                     .child = &tbl, .child_offset = 2, .parent_offset = 1}});
      (void)DrainExecutor(&upd);
    }
  }
}

TEST(ExecutorDirectCoverageTest, LegacyTopNPipelineAndSetOpsCoverage) {
  const std::string db_name = "dir_pipe_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    SqlEngine engine(*db);
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE ls_fact (k INT64, d1 DOUBLE, d2 DOUBLE, s VARCHAR) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE ls_fact2 (k INT64, d1 DOUBLE, d2 DOUBLE, s VARCHAR) "
            "USING LSTABLE");
    std::string sql1 = "INSERT INTO ls_fact VALUES ";
    std::string sql2 = "INSERT INTO ls_fact2 VALUES ";
    for (int i = 0; i < 60; ++i) {
      if (i > 0) {
        sql1 += ", ";
        sql2 += ", ";
      }
      sql1 += "(" + std::to_string(i % 15) + ", " +
              std::to_string(static_cast<double>(i) * 0.5) + ", " +
              std::to_string(static_cast<double>(i % 7) + 1.0) + ", 'cat_" +
              std::to_string(i % 5) + "')";
      sql2 += "(" + std::to_string(i % 5) + ", " +
              std::to_string(static_cast<double>(i) * 0.25) + ", 1.0, 'cat_" +
              std::to_string(i % 3) + "')";
    }
    sql1 += ", (NULL, NULL, NULL, NULL)";
    ExecSql(engine, ctx, sql1);
    ExecSql(engine, ctx, sql2);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ls_fact"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ls_fact2"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ls_fact"));
    auto st_or = db->GetStatistics(ctx, "ls_fact");
    ASSERT_EQ(st_or.GetStatus(), Status::kSuccess);
    TableStatistics ts = st_or.Value();
    ts = ts.ScaleToRows(200000);
    ASSERT_SUCCESS(db->UpdateStatistics(ctx, "ls_fact", ts));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 1. Legacy TopNExecutor over LSTable + ParallelAggregationExecutor DOUBLE &
  // binary columns + DISTINCT statistical aggregates.
  {
    ScopedEnvVar legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
    ScopedEnvVar tlcs_guard("TINYLAMB_DISABLE_COLUMNAR_TLCS_AGG", "1");
    SqlEngine engine(*db);
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "SELECT k, d1, s FROM ls_fact ORDER BY k LIMIT 5 OFFSET 1",
             "SELECT k, d1, s FROM ls_fact ORDER BY d1 DESC NULLS LAST LIMIT 5",
             "SELECT k, s FROM ls_fact ORDER BY s FETCH FIRST 3 ROWS WITH TIES",
             "SELECT MIN(d1), MAX(d1), COUNT(d1), SUM(d1), AVG(d1), "
             "SUM(d1 * d2), SUM(d1 + d2), SUM(d1 - d2), COUNT(d1 * d2), "
             "VAR_POP(DISTINCT d1), COVAR_POP(DISTINCT d1, d2) FROM ls_fact",
         }) {
      ExecSql(engine, ro, q);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 2. Default PipelineLowering over TABLESAMPLE, recursive CTE, DISTINCT ON,
  // Window, EXPLAIN ANALYZE.
  {
    SqlEngine engine(*db);
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "SELECT k FROM ls_fact TABLESAMPLE BERNOULLI (50 PERCENT)",
             "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL "
             "SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r ORDER BY n",
             "WITH RECURSIVE u AS (SELECT 1 AS n UNION DISTINCT "
             "SELECT n + 1 FROM u WHERE n < 5) SELECT n FROM u ORDER BY n",
             "SELECT DISTINCT ON (s) s, k FROM ls_fact ORDER BY s, k",
             "SELECT k, SUM(d1) OVER (PARTITION BY s ORDER BY k "
             "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM ls_fact "
             "ORDER BY k LIMIT 10",
             "EXPLAIN ANALYZE SELECT k, SUM(d1) OVER (PARTITION BY s ORDER BY "
             "k) "
             "FROM ls_fact ORDER BY k LIMIT 5",
             "SELECT k, d1, s FROM ls_fact WHERE k >= 2 ORDER BY d1 DESC "
             "LIMIT 5 OFFSET 2",
             "SELECT k, d1 FROM ls_fact WHERE k = 2 AND d1 >= 1.0 AND "
             "d1 <= 5.0",
             "SELECT DISTINCT s FROM ls_fact",
         }) {
      ExecSql(engine, ro, q);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 3. Direct RelationalExecutor: HAVING SUM > (SELECT SUM * factor),
  // EXCEPT/INTERSECT ALL spill fallback, EXCEPT DISTINCT, derived agg
  // substitution (SubstituteProjectionColumns in relational_derived.cpp).
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "SELECT s, SUM(k) AS sk FROM ls_fact GROUP BY s "
             "HAVING SUM(k) > (SELECT SUM(k) * 0.05 FROM ls_fact)",
             "SELECT s, SUM(k) AS sk FROM ls_fact GROUP BY s "
             "HAVING SUM(k) <= (SELECT SUM(k) * 2 FROM ls_fact)",
             "SELECT k FROM ls_fact EXCEPT DISTINCT SELECT k FROM ls_fact2",
             "SELECT sub.k2, "
             "ARRAY_AGG(sub.k2 IGNORE NULLS ORDER BY sub.d2 LIMIT 2), "
             "ANY_VALUE(sub.k2 HAVING MAX sub.d2), "
             "COVAR_POP(sub.d2, sub.d3) "
             "FROM (SELECT k AS k2, d1 AS d2, d2 AS d3 FROM ls_fact) sub "
             "GROUP BY sub.k2 ORDER BY sub.k2 LIMIT 5",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr);
      RelationalExecutor rel(ro, stmt);
      (void)DrainExecutor(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
    }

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
      QueryMemoryBudget::Global().ResetForTest(64);
      for (std::string_view q : {
               "SELECT k, s FROM ls_fact EXCEPT ALL SELECT k, s FROM ls_fact2",
               "SELECT k, s FROM ls_fact INTERSECT ALL SELECT k, s FROM "
               "ls_fact2",
           }) {
        auto stmt = ParseSelectStmt(q);
        ASSERT_NE(stmt, nullptr);
        RelationalExecutor rel(ro, stmt);
        (void)DrainExecutor(&rel);
      }
    }
    ASSERT_SUCCESS(ro.PreCommit());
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
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, htbl, db->GetTable(ro, "heap_t"));
    auto scan = std::make_shared<ParallelScan>(ro.txn_, htbl, 2);
    std::vector<TopNExecutor::Key> keys = {
        TopNExecutor::Key{.expression = ColumnValueExp(ColumnName("k")),
                          .ascending = true,
                          .nulls_first = std::nullopt,
                          .collation = Collation::kNone},
    };
    TopNExecutor topn(scan, htbl.GetSchema(), keys, 5, 1, false);
    auto out = DrainExecutor(&topn);
    EXPECT_EQ(out.size(), 5U);

    std::vector<TopNExecutor::Key> bad_keys = {
        TopNExecutor::Key{
            .expression = BinaryExpressionExp(
                ColumnValueExp(ColumnName("k")), BinaryOperation::kDivide,
                ConstantValueExp(Value(int64_t{0}))),
            .ascending = true,
            .nulls_first = true,
            .collation = Collation::kNone},
    };
    TopNExecutor bad_topn(std::make_shared<ConstantExecutor>(std::vector<Row>{
                              Row({Value(1), Value(1.0), Value("a")})}),
                          htbl.GetSchema(), bad_keys, 1, 0, true);
    EXPECT_TRUE(DrainExecutor(&bad_topn).empty());
    EXPECT_NE(bad_topn.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 2. ParallelAggregationExecutor + ParallelScan directly over compacted
  // LSTable (double/int fast paths, binary double cols, RuntimeFilter,
  // TryExactUnfilteredRowCount).
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ltbl, db->GetTable(ro, "ls_agg"));
    ParallelScan clean_scan(ro.txn_, ltbl, 2);
    auto exact_cnt = clean_scan.TryExactUnfilteredRowCount();
    EXPECT_TRUE(exact_cnt.has_value());

    std::vector<int64_t> rf_keys = {1, 3, 5, 7};
    std::vector<std::unique_ptr<RuntimeFilter>> rf_parts;
    rf_parts.push_back(std::make_unique<MinMaxRuntimeFilter>(1, 7, 4));
    rf_parts.push_back(std::make_unique<ExactSetRuntimeFilter>(rf_keys, true));
    auto rf = std::make_shared<const RuntimeFilterGroup>(std::move(rf_parts),
                                                         &rf_keys);
    (void)clean_scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64);
    std::ostringstream soss;
    clean_scan.Dump(soss, 0);
    auto rf_rows = DrainExecutor(&clean_scan);
    EXPECT_FALSE(rf_rows.empty());

    ASSIGN_OR_ASSERT_FAIL(Table, htbl_rf, db->GetTable(ro, "heap_t"));
    ParallelScan heap_rf_scan(ro.txn_, htbl_rf, 2);
    (void)heap_rf_scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64);
    EXPECT_FALSE(DrainExecutor(&heap_rf_scan).empty());

    auto agg_scan = std::make_shared<ParallelScan>(ro.txn_, ltbl, 2);
    Expression col_d1 = ColumnValueExp(ColumnName("d1"));
    Expression col_d2 = ColumnValueExp(ColumnName("d2"));
    Expression col_i1 = ColumnValueExp(ColumnName("i1"));
    Expression mul_d =
        BinaryExpressionExp(col_d1, BinaryOperation::kMultiply, col_d2);
    Expression add_d =
        BinaryExpressionExp(col_d1, BinaryOperation::kAdd, col_d2);
    Expression sub_d =
        BinaryExpressionExp(col_d1, BinaryOperation::kSubtract, col_d2);
    auto var_dist = std::make_shared<AggregateExpression>(
        AggregationType::kVarPop, col_d1, true);
    std::vector<NamedExpression> aggs = {
        NamedExpression("min_d", AggregateExpressionExp(AggregationType::kMin,
                                                        col_d1, false)),
        NamedExpression("max_d", AggregateExpressionExp(AggregationType::kMax,
                                                        col_d1, false)),
        NamedExpression("cnt_d", AggregateExpressionExp(AggregationType::kCount,
                                                        col_d1, false)),
        NamedExpression("sum_d", AggregateExpressionExp(AggregationType::kSum,
                                                        col_d1, false)),
        NamedExpression("avg_d", AggregateExpressionExp(AggregationType::kAvg,
                                                        col_d1, false)),
        NamedExpression("min_i", AggregateExpressionExp(AggregationType::kMin,
                                                        col_i1, false)),
        NamedExpression("max_i", AggregateExpressionExp(AggregationType::kMax,
                                                        col_i1, false)),
        NamedExpression("cnt_i", AggregateExpressionExp(AggregationType::kCount,
                                                        col_i1, false)),
        NamedExpression("sum_i", AggregateExpressionExp(AggregationType::kSum,
                                                        col_i1, false)),
        NamedExpression("avg_i", AggregateExpressionExp(AggregationType::kAvg,
                                                        col_i1, false)),
        NamedExpression(
            "sm", AggregateExpressionExp(AggregationType::kSum, mul_d, false)),
        NamedExpression(
            "sa", AggregateExpressionExp(AggregationType::kSum, add_d, false)),
        NamedExpression(
            "ss", AggregateExpressionExp(AggregationType::kSum, sub_d, false)),
        NamedExpression("cm", AggregateExpressionExp(AggregationType::kCount,
                                                     mul_d, false)),
        NamedExpression("vd", Expression(var_dist)),
    };
    ParallelAggregationExecutor pagg(agg_scan, ltbl.GetSchema(),
                                     std::move(aggs), 2);
    auto ares = DrainExecutor(&pagg);
    ASSERT_EQ(ares.size(), 1U);

    // Worker=1 DISTINCT two-input statistical aggregate.
    auto cov_dist = std::make_shared<AggregateExpression>(
        AggregationType::kCovarPop, col_d1, true);
    cov_dist->SetTrailingArgs({col_d2});
    ParallelAggregationExecutor pcov(
        std::make_shared<ParallelScan>(ro.txn_, ltbl, 1), ltbl.GetSchema(),
        {NamedExpression("cd", Expression(cov_dist))}, 1);
    EXPECT_EQ(DrainExecutor(&pcov).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 3. ParallelScan dirty uncommitted row deferred path.
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx, "INSERT INTO ls_agg VALUES (99, 1.0, 2.0, 3, 4)");
    ASSIGN_OR_ASSERT_FAIL(Table, ltbl, db->GetTable(ctx, "ls_agg"));
    ParallelScan dirty_scan(ctx.txn_, ltbl, 2);
    auto rows = DrainExecutor(&dirty_scan);
    EXPECT_GE(rows.size(), 121U);
  }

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
    DeleteExecutor del_ok(
        ctx.txn_, np, std::move(sel_one), -1,
        {ReferencedByCheck{
            .child = &nc, .child_offset = 1, .parent_offset = 0}});
    (void)DrainExecutor(&del_ok);
    EXPECT_EQ(del_ok.GetStatus(), Status::kSuccess);

    auto scan_all = std::make_shared<FullScan>(ctx.txn_, np);
    DeleteExecutor del_fail(
        ctx.txn_, np, std::move(scan_all), -1,
        {ReferencedByCheck{
            .child = &nc, .child_offset = 1, .parent_offset = 0}});
    (void)DrainExecutor(&del_fail);
    EXPECT_NE(del_fail.GetStatus(), Status::kSuccess);
  }
}

TEST(ExecutorDirectCoverageTest, DirectPlanEmittersLoweringAndSpillCoverage) {
  const std::string db_name = "dir_emit_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  {
    SqlEngine engine(*db);
    TransactionContext ctx = db->BeginContext();
    ExecSql(engine, ctx,
            "CREATE TABLE heap_big (k INT64, ord INT64, pad VARCHAR)");
    ExecSql(engine, ctx,
            "CREATE TABLE ls_fetch (k INT64, ord INT64, wide VARCHAR) "
            "USING LSTABLE");
    ExecSql(engine, ctx, "CREATE TABLE np (id INT64, v INT64)");
    ExecSql(engine, ctx, "CREATE TABLE nc (cid INT64, fk INT64)");
    ExecSql(engine, ctx,
            "CREATE TABLE parts (part INT64, qty INT64, region INT64)");

    const std::string pad(600, 'p');
    std::string hsql = "INSERT INTO heap_big VALUES ";
    std::string lsql = "INSERT INTO ls_fetch VALUES ";
    std::string psql = "INSERT INTO parts VALUES ";
    for (int i = 0; i < 1200; ++i) {
      if (i > 0) {
        hsql += ", ";
        lsql += ", ";
        psql += ", ";
      }
      hsql += "(" + std::to_string(i) + ", " + std::to_string(600 - i) + ", '" +
              pad + std::to_string(i) + "')";
      lsql += "(" + std::to_string(i) + ", " + std::to_string(600 - i) + ", '" +
              (i % 5 == 0 ? "pat_" : "no_") + pad + std::to_string(i) + "')";
      psql += "(" + std::to_string(i % 200) + ", " + std::to_string(i % 150) +
              ", " + std::to_string(i % 50) + ")";
    }
    ExecSql(engine, ctx, hsql);
    ExecSql(engine, ctx, lsql);
    ExecSql(engine, ctx, psql);
    ExecSql(engine, ctx, "INSERT INTO np VALUES (1, 10), (1, 20), (2, 30)");
    ExecSql(engine, ctx, "INSERT INTO nc VALUES (100, 1)");
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "parts", IndexSchema("IdxPart", {0}, {1}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "parts", IndexSchema("IdxQty", {1}, {2}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "ls_fetch"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ls_fetch"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "parts"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 1. TopNExecutor over multi-morsel uncompacted ParallelScan
  // (topn.cpp:508-621).
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, htbl, db->GetTable(ro, "heap_big"));
    auto scan = std::make_shared<ParallelScan>(ro.txn_, htbl, 8);
    EXPECT_GE(scan->MorselCount(), 1U);
    std::vector<TopNExecutor::Key> keys = {
        TopNExecutor::Key{.expression = ColumnValueExp(ColumnName("ord")),
                          .ascending = true,
                          .nulls_first = std::nullopt,
                          .collation = Collation::kNone},
    };
    TopNExecutor topn(scan, htbl.GetSchema(), keys, 5, 1, false);
    EXPECT_EQ(DrainExecutor(&topn).size(), 5U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 2. OrderedFetch TopN + grouped recursive spill in RelationalExecutor.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    auto fetch_stmt = ParseSelectStmt(
        "SELECT k, wide FROM ls_fetch WHERE wide LIKE '%pat%' "
        "ORDER BY ord DESC NULLS FIRST LIMIT 5 OFFSET 1");
    ASSERT_NE(fetch_stmt, nullptr);
    RelationalExecutor fetch_rel(ro, fetch_stmt);
    EXPECT_EQ(DrainExecutor(&fetch_rel).size(), 5U);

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
      auto grp_stmt =
          ParseSelectStmt("SELECT pad, COUNT(*) FROM heap_big GROUP BY pad");
      ASSERT_NE(grp_stmt, nullptr);
      RelationalExecutor grp_rel(ro, grp_stmt);
      EXPECT_EQ(DrainExecutor(&grp_rel).size(), 1200U);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 3. EmitScalarAggregation AVG(CAST(k AS DOUBLE)) & MinMaxIndexExecutor/Plan.
  {
    SqlEngine engine(*db);
    TransactionContext ro = db->BeginReadOnlyContext();
    ExecSql(engine, ro, "SELECT AVG(CAST(k AS DOUBLE)) FROM heap_big");

    Schema s("m", {Column("k", ValueType::kInt64)});
    auto vplan = std::make_shared<ValuesPlan>(
        s, std::vector<Row>{Row({Value(10)}), Row({Value(20)})});
    MinMaxIndexExecutor mm_fwd(vplan->EmitExecutor(ro), 0, false);
    std::ostringstream moss;
    mm_fwd.Dump(moss, 0);
    EXPECT_EQ(DrainExecutor(&mm_fwd).size(), 1U);

    MinMaxIndexExecutor mm_rev(vplan->EmitExecutor(ro), 0, true);
    (void)DrainExecutor(&mm_rev);

    MinMaxIndexPlan mm_plan(
        vplan,
        NamedExpression("mn", AggregateExpressionExp(
                                  AggregationType::kMin,
                                  ColumnValueExp(ColumnName("k")), false)),
        0, false);
    EXPECT_EQ(DrainExecutor(mm_plan.EmitExecutor(ro).get()).size(), 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 4. MultiIndexCoveringScanPlan with ParameterSlot fallback + dirty version
  // chain.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, parts, db->GetTable(ctx, "parts"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, pstats,
                          db->GetStatistics(ctx, "parts"));

    std::vector<BitmapIndexRange> ranges;
    BitmapIndexRange r0;
    r0.index = &parts.GetIndex(0);
    r0.begin_key.emplace_back(int64_t{10});
    r0.end_key.emplace_back(int64_t{50});
    ranges.push_back(std::move(r0));
    BitmapIndexRange r1;
    r1.index = &parts.GetIndex(1);
    r1.begin_key.emplace_back(int64_t{10});
    r1.end_key.emplace_back(int64_t{50});
    ranges.push_back(std::move(r1));

    // With ParameterSlot that fails rebind (missing bound equality/range) ->
    // fallback.
    Expression param_where = BinaryExpressionExp(
        ColumnValueExp(ColumnName("region")), BinaryOperation::kLessThan,
        std::make_shared<ParameterSlot>(0, Value(int64_t{25})));
    MultiIndexCoveringScanPlan p_fallback(parts, pstats, ranges, param_where,
                                          64, 128);
    EXPECT_FALSE(DrainExecutor(p_fallback.EmitExecutor(ctx).get()).empty());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 5. Update non-unique parent scan & vacated_keys (update.cpp:372-406).
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, np, db->GetTable(ctx, "np"));
    ASSIGN_OR_ASSERT_FAIL(Table, nc, db->GetTable(ctx, "nc"));

    // Update row (1, 10) -> (9, 10) while (1, 20) keeps id=1 alive.
    auto sel_one = std::make_shared<Selection>(
        BinaryExpressionExp(ColumnValueExp(ColumnName("v")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{10}))),
        np.GetSchema(), std::make_shared<FullScan>(ctx.txn_, np));
    auto proj_upd = std::make_shared<Projection>(
        std::vector<NamedExpression>{
            NamedExpression("id", ConstantValueExp(Value(int64_t{9}))),
            NamedExpression("v", ColumnValueExp(ColumnName("v"))),
        },
        np.GetSchema(), std::move(sel_one));
    Update upd_ok(ctx.txn_, &np, std::move(proj_upd), -1, false, {},
                  {ReferencedByCheck{
                      .child = &nc, .child_offset = 1, .parent_offset = 0}});
    (void)DrainExecutor(&upd_ok);
    EXPECT_EQ(upd_ok.GetStatus(), Status::kSuccess);

    // Now update remaining row (1, 20) -> (8, 20); id=1 is vacated &
    // referenced!
    auto sel_two = std::make_shared<Selection>(
        BinaryExpressionExp(ColumnValueExp(ColumnName("v")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{20}))),
        np.GetSchema(), std::make_shared<FullScan>(ctx.txn_, np));
    auto proj_fail = std::make_shared<Projection>(
        std::vector<NamedExpression>{
            NamedExpression("id", ConstantValueExp(Value(int64_t{8}))),
            NamedExpression("v", ColumnValueExp(ColumnName("v"))),
        },
        np.GetSchema(), std::move(sel_two));
    Update upd_fail(ctx.txn_, &np, std::move(proj_fail), -1, false, {},
                    {ReferencedByCheck{
                        .child = &nc, .child_offset = 1, .parent_offset = 0}});
    (void)DrainExecutor(&upd_fail);
    EXPECT_NE(upd_fail.GetStatus(), Status::kSuccess);
  }
}

TEST(ExecutorDirectCoverageTest,
     MorselTopNLSTableFoldPipelinePlansAndSetOpsCoverage) {
  // 1. ColumnVector::AppendBoolBatch (null + unsigned paths).
  {
    ColumnVector bv(ValueType::kNull);
    constexpr std::array<uint8_t, 8> bits = {0, 1, 0, 1, 1, 0, 1, 0};
    bv.AppendBoolBatch(bits.data(), 8);
    EXPECT_EQ(bv.Size(), 8U);

    ColumnVector uvec(ValueType::kInt64);
    uvec.SetUnsigned(true);
    uvec.Append(Value(int64_t{1}).WithUnsigned());
    uvec.AppendBoolBatch(bits.data(), 4);
    EXPECT_EQ(uvec.Size(), 5U);
  }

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
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ltbl, db->GetTable(ro, "ls_agg2"));
    Expression col_d1 = ColumnValueExp(ColumnName("d1"));
    Expression col_d2 = ColumnValueExp(ColumnName("d2"));
    Expression col_i1 = ColumnValueExp(ColumnName("i1"));
    Expression mul_d =
        BinaryExpressionExp(col_d1, BinaryOperation::kMultiply, col_d2);
    Expression add_d =
        BinaryExpressionExp(col_d1, BinaryOperation::kAdd, col_d2);
    Expression sub_d =
        BinaryExpressionExp(col_d1, BinaryOperation::kSubtract, col_d2);
    std::vector<NamedExpression> aggs = {
        NamedExpression(
            "cnt_star",
            AggregateExpressionExp(AggregationType::kCount,
                                   ColumnValueExp(ColumnName("*")), false)),
        NamedExpression("min_d", AggregateExpressionExp(AggregationType::kMin,
                                                        col_d1, false)),
        NamedExpression("max_d", AggregateExpressionExp(AggregationType::kMax,
                                                        col_d1, false)),
        NamedExpression("cnt_d", AggregateExpressionExp(AggregationType::kCount,
                                                        col_d1, false)),
        NamedExpression("sum_d", AggregateExpressionExp(AggregationType::kSum,
                                                        col_d1, false)),
        NamedExpression("avg_d", AggregateExpressionExp(AggregationType::kAvg,
                                                        col_d1, false)),
        NamedExpression("min_i", AggregateExpressionExp(AggregationType::kMin,
                                                        col_i1, false)),
        NamedExpression("max_i", AggregateExpressionExp(AggregationType::kMax,
                                                        col_i1, false)),
        NamedExpression("cnt_i", AggregateExpressionExp(AggregationType::kCount,
                                                        col_i1, false)),
        NamedExpression("sum_i", AggregateExpressionExp(AggregationType::kSum,
                                                        col_i1, false)),
        NamedExpression("avg_i", AggregateExpressionExp(AggregationType::kAvg,
                                                        col_i1, false)),
        NamedExpression(
            "sm", AggregateExpressionExp(AggregationType::kSum, mul_d, false)),
        NamedExpression(
            "sa", AggregateExpressionExp(AggregationType::kSum, add_d, false)),
        NamedExpression(
            "ss", AggregateExpressionExp(AggregationType::kSum, sub_d, false)),
        NamedExpression("cm", AggregateExpressionExp(AggregationType::kCount,
                                                     mul_d, false)),
    };
    auto agg_scan = std::make_shared<ParallelScan>(ro.txn_, ltbl, 2);
    ParallelAggregationExecutor pagg(agg_scan, ltbl.GetSchema(),
                                     std::move(aggs), 2);
    auto ares = DrainExecutor(&pagg);
    ASSERT_EQ(ares.size(), 1U);
    EXPECT_EQ(ares[0][0].value.int_value, 150);

    // ParallelScan row filters on DOUBLE, INT64, and VarChar LIKE over LSTable.
    {
      ParallelScan vscan(ro.txn_, ltbl, 2);
      Expression like_expr = BinaryExpressionExp(
          ColumnValueExp(ColumnName("s")), BinaryOperation::kLike,
          ConstantValueExp(Value("%tag_1%")));
      auto cf =
          relational_detail::CompileScanFilter({like_expr}, ltbl.GetSchema());
      vscan.SetRowFilter({like_expr}, std::move(cf), {});
      EXPECT_FALSE(DrainExecutor(&vscan).empty());
    }
    {
      ParallelScan dscan(ro.txn_, ltbl, 2);
      Expression gt_expr = BinaryExpressionExp(ColumnValueExp(ColumnName("d1")),
                                               BinaryOperation::kGreaterThan,
                                               ConstantValueExp(Value(50.0)));
      Expression lt_expr = BinaryExpressionExp(
          ColumnValueExp(ColumnName("i1")), BinaryOperation::kLessThanEquals,
          ConstantValueExp(Value(int64_t{300})));
      auto cf = relational_detail::CompileScanFilter({gt_expr, lt_expr},
                                                     ltbl.GetSchema());
      dscan.SetRowFilter({gt_expr, lt_expr}, std::move(cf), {});
      auto rows = DrainExecutor(&dscan);
      EXPECT_FALSE(rows.empty());
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 3. Multi-morsel ParallelScan -> TopNExecutor (topn.cpp:508-621).
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, htbl, db->GetTable(ro, "heap_big2"));
    auto pscan = std::make_shared<ParallelScan>(ro.txn_, htbl, 2);
    EXPECT_GE(pscan->MorselCount(), 2U);
    std::vector<TopNExecutor::Key> keys = {
        TopNExecutor::Key{.expression = ColumnValueExp(ColumnName("k")),
                          .ascending = true,
                          .nulls_first = std::nullopt,
                          .collation = Collation::kNone},
    };
    TopNExecutor topn(pscan, htbl.GetSchema(), keys, 6, 1, false);
    auto out = DrainExecutor(&topn);
    EXPECT_EQ(out.size(), 6U);

    auto pscan2 = std::make_shared<ParallelScan>(ro.txn_, htbl, 2);
    TopNExecutor topn_ties(pscan2, htbl.GetSchema(), keys, 5, 0, true);
    auto ties_out = DrainExecutor(&topn_ties);
    EXPECT_EQ(ties_out.size(), 5U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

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
  // non-unique FK survival/failure, ZigZagJoin, and BandJoin offset paths.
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
    DeleteExecutor del_ok(
        ctx.txn_, dp, std::move(sel10), -1,
        {ReferencedByCheck{
            .child = &dc, .child_offset = 1, .parent_offset = 0}});
    (void)DrainExecutor(&del_ok);
    EXPECT_EQ(del_ok.GetStatus(), Status::kSuccess);

    auto sel20 = std::make_shared<Selection>(
        BinaryExpressionExp(ColumnValueExp(ColumnName("tag")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{20}))),
        dp.GetSchema(), std::make_shared<FullScan>(ctx.txn_, dp));
    DeleteExecutor del_fail(
        ctx.txn_, dp, std::move(sel20), -1,
        {ReferencedByCheck{
            .child = &dc, .child_offset = 1, .parent_offset = 0}});
    (void)DrainExecutor(&del_fail);
    EXPECT_NE(del_fail.GetStatus(), Status::kSuccess);
  }

  // Direct ZigZagJoin + BandJoin offset arithmetic & overflow guards.
  {
    const Schema ls("l", {Column("k", ValueType::kInt64)});
    const Schema rs("r", {Column("k", ValueType::kInt64)});
    const Schema combined = ls + rs;
    std::vector<Row> lrows = {
        Row({Value(int64_t{1})}),
        Row({Value(int64_t{2})}),
        Row({Value(int64_t{3})}),
        Row({Value()}),
    };
    std::vector<Row> rrows = {
        Row({Value()}),
        Row({Value(int64_t{1})}),
        Row({Value(int64_t{2})}),
        Row({Value(int64_t{5})}),
    };
    Expression zz_lt = BinaryExpressionExp(
        ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kLessThan,
        ColumnValueExp(ColumnName("r", "k")));
    Expression zz_eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("r", "k")));
    ZigZagJoin zz(std::make_shared<ConstantExecutor>(lrows), 0,
                  std::make_shared<ConstantExecutor>(rrows), 0,
                  BinaryOperation::kLessThan, zz_lt, combined, combined);
    std::ostringstream zoss;
    zz.Dump(zoss, 0);
    EXPECT_FALSE(DrainExecutor(&zz).empty());

    // Unordered right -> error.
    std::vector<Row> bad_r = {Row({Value(int64_t{5})}),
                              Row({Value(int64_t{1})})};
    ZigZagJoin zz_bad_r(std::make_shared<ConstantExecutor>(lrows), 0,
                        std::make_shared<ConstantExecutor>(bad_r), 0,
                        BinaryOperation::kEquals, zz_eq, combined, combined);
    (void)DrainExecutor(&zz_bad_r);
    EXPECT_NE(zz_bad_r.GetStatus(), Status::kSuccess);

    // BandJoin with arithmetic offset `l.k + 1 < r.k AND l.k - 1 <= r.k`
    // and near-INT64_MAX overflow row forcing all_covered = false fallback.
    Expression lo_pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k")),
                            BinaryOperation::kAdd,
                            ConstantValueExp(Value(int64_t{1}))),
        BinaryOperation::kLessThan, ColumnValueExp(ColumnName("r", "k")));
    Expression hi_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("r", "k")), BinaryOperation::kLessThanEquals,
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k")),
                            BinaryOperation::kAdd,
                            ConstantValueExp(Value(int64_t{4}))));
    Expression band_both =
        BinaryExpressionExp(lo_pred, BinaryOperation::kAnd, hi_pred);
    BandJoin bj_off(std::make_shared<ConstantExecutor>(lrows),
                    std::vector<slot_t>{0},
                    std::make_shared<ConstantExecutor>(rrows),
                    std::vector<slot_t>{0}, BinaryOperation::kLessThan,
                    band_both, combined, JoinKind::kInner, 1, 1, combined);
    EXPECT_FALSE(DrainExecutor(&bj_off).empty());

    std::vector<Row> ov_l = {
        Row({Value(std::numeric_limits<int64_t>::max() - 1)})};
    BandJoin bj_ov(std::make_shared<ConstantExecutor>(ov_l),
                   std::vector<slot_t>{0},
                   std::make_shared<ConstantExecutor>(rrows),
                   std::vector<slot_t>{0}, BinaryOperation::kLessThan, hi_pred,
                   combined, JoinKind::kLeftOuter, 1, 1, combined);
    (void)DrainExecutor(&bj_ov);
  }
}

TEST(ExecutorDirectCoverageTest,
     TopNMorselUpsertFKDataChunkAndFastPathsCoverage) {
  const std::string db_name = "dir_fast2_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  // 1. DataChunk / ColumnVector::AppendRange & AppendIntBatch coverage.
  {
    constexpr std::array<uint8_t, 65> ones = {1, 0, 1, 0};
    ColumnVector c_int(ValueType::kInt64);
    ColumnVector src_int(ValueType::kInt64);
    std::vector<int64_t> ivals(66);
    std::vector<uint8_t> inulls(66, 0);
    inulls[3] = 1;
    inulls[65] = 1;
    for (size_t i = 0; i < 66; ++i) {
      ivals[i] = static_cast<int64_t>(i);
    }
    src_int.AppendIntBatch(ValueType::kInt64, false, ivals.data(),
                           inulls.data(), 66, nullptr);
    c_int.AppendRange(src_int);
    EXPECT_EQ(c_int.Size(), 66U);

    // Misaligned AppendRange (old_size % 64 != 0) + unsigned mismatch fallback.
    ColumnVector c_int2(ValueType::kInt64);
    c_int2.Append(Value(int64_t{7}));
    c_int2.AppendRange(src_int);
    EXPECT_EQ(c_int2.Size(), 67U);

    ColumnVector u_dst(ValueType::kInt64);
    u_dst.SetUnsigned(true);
    u_dst.Append(Value(int64_t{1}).WithUnsigned());
    u_dst.AppendRange(src_int);
    EXPECT_EQ(u_dst.Size(), 67U);

    // Double + VarChar + Array + Null AppendRange.
    ColumnVector d1(ValueType::kDouble);
    d1.Append(Value(1.5));
    ColumnVector d2(ValueType::kDouble);
    d2.Append(Value(2.5));
    d2.Append(Value());
    d1.AppendRange(d2);
    EXPECT_EQ(d1.Size(), 3U);

    ColumnVector s1(ValueType::kVarChar);
    s1.Append(Value("a"));
    ColumnVector s2(ValueType::kVarChar);
    s2.Append(Value("b"));
    s1.AppendRange(s2);
    EXPECT_EQ(s1.Size(), 2U);

    ColumnVector a1(ValueType::kArray);
    a1.Append(Value::Array({Value(1)}, "INT64"));
    ColumnVector a2(ValueType::kArray);
    a2.Append(Value::Array({Value(2)}, "INT64"));
    a1.AppendRange(a2);
    EXPECT_EQ(a1.Size(), 2U);

    ColumnVector n1(ValueType::kNull);
    ColumnVector n2(ValueType::kNull);
    n2.AppendNullBatch(4);
    n1.AppendRange(n2);
    EXPECT_EQ(n1.Size(), 4U);

    // AppendIntBatch on kDate and heterogeneous fallback.
    ColumnVector dt(ValueType::kDate);
    dt.AppendIntBatch(ValueType::kDate, false, ivals.data(), inulls.data(), 4,
                      nullptr);
    EXPECT_EQ(dt.Size(), 4U);
    ColumnVector het(ValueType::kInt64);
    het.Append(Value("str"));
    het.AppendIntBatch(ValueType::kInt64, false, ivals.data(), inulls.data(), 4,
                       nullptr);
    het.AppendIntBatch(ValueType::kDate, false, ivals.data(), inulls.data(), 2,
                       nullptr);
    het.AppendBoolBatch(ones.data(), 4);
    EXPECT_EQ(het.Size(), 11U);
  }

  // 2. AggregateGroupTable::Merge / Clear / Finish (grouped_aggregate.cpp).
  {
    const Schema gs(
        "g", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    auto agg_sum = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp(ColumnName("v")), false);
    auto agg_cnt = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp(ColumnName("v")), false);
    const std::vector<const AggregateExpression*> aggs = {agg_sum.get(),
                                                          agg_cnt.get()};
    AggregateGroupTable t1(&gs, &aggs);
    AggregateGroupTable t2(&gs, &aggs);
    const size_t g1a = t1.FindOrCreate(Row({Value(int64_t{1})})).Value();
    EXPECT_EQ(t1.Accumulate(g1a, Row({Value(int64_t{1}), Value(int64_t{10})})),
              Status::kSuccess);
    const size_t g2a = t2.FindOrCreate(Row({Value(int64_t{1})})).Value();
    const size_t g2b = t2.FindOrCreate(Row({Value(int64_t{2})})).Value();
    EXPECT_EQ(t2.Accumulate(g2a, Row({Value(int64_t{1}), Value(int64_t{20})})),
              Status::kSuccess);
    EXPECT_EQ(t2.Accumulate(g2b, Row({Value(int64_t{2}), Value(int64_t{30})})),
              Status::kSuccess);
    EXPECT_EQ(t1.Merge(t2), Status::kSuccess);
    EXPECT_EQ(t1.size(), 2U);
    auto r0 = t1.Finish(0);
    ASSERT_SUCCESS(r0.GetStatus());
    EXPECT_EQ(r0.Value()[1].value.int_value, 30);
    t1.Clear();
    EXPECT_TRUE(t1.empty());
  }

  // 3. Setup tables for:
  // - multi-morsel dirty-txn TopN (topn.cpp:508-621)
  // - projected/filtered ParallelScan over compacted LSTable
  // (parallel_scan.cpp)
  // - UPSERT/REPLACE FK ref check (insert.cpp:455-597) + BuildForeignKeyCounts
  // - Q38/Q14 quotient set counts, Q67 rollup prefix TopK, Q72 return counts,
  //   sparse span>=20M intersect counts
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(
        engine, ctx,
        "CREATE TABLE big_morsel (k INT64, d FLOAT64, s STRING, pad STRING)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, bm, db->GetTable(ctx, "big_morsel"));
      const std::string pad(1500, 'm');
      for (int i = 0; i < 1200; ++i) {
        ASSERT_SUCCESS(
            bm.Insert(ctx.txn_, Row({Value(int64_t{1200 - i}), Value(i * 0.5),
                                     Value("s_" + std::to_string(i % 7)),
                                     Value(std::string(pad))}))
                .GetStatus());
      }
    }

    ExecSql(engine, ctx, "CREATE TABLE np2 (pk INT64 PRIMARY KEY, ref INT64)");
    ExecSql(engine, ctx,
            "CREATE TABLE nc2 (cid INT64 PRIMARY KEY, "
            "p INT64 REFERENCES np2(ref))");
    ExecSql(engine, ctx, "INSERT INTO np2 VALUES (10, 1), (20, 1), (30, 2)");
    ExecSql(engine, ctx, "INSERT INTO nc2 VALUES (100, 1), (101, 2)");

    ExecSql(engine, ctx,
            "CREATE TABLE fk_big (k INT64 PRIMARY KEY, grp INT64, pad STRING)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, fkb, db->GetTable(ctx, "fk_big"));
      for (int i = 0; i < 200; ++i) {
        ASSERT_SUCCESS(
            fkb.Insert(ctx.txn_, Row({Value(int64_t{i}), Value(int64_t{i % 50}),
                                      Value("k_" + std::to_string(i))}))
                .GetStatus());
      }
    }

    // Q38/Q14 quotient set count + Q04/Q11/Q74 sparse intersect tables.
    ExecSql(engine, ctx,
            "CREATE TABLE q_cust (c_sk INT64 PRIMARY KEY, c_id INT64, "
            "c_last STRING, c_first STRING)");
    ExecSql(engine, ctx,
            "CREATE TABLE q_date (d_sk INT64 PRIMARY KEY, d_date DATE, "
            "d_month_seq INT64)");
    ExecSql(engine, ctx,
            "CREATE TABLE q_f1 (f_csk INT64, f_dsk INT64, amt FLOAT64)");
    ExecSql(engine, ctx,
            "CREATE TABLE q_f2 (f_csk INT64, f_dsk INT64, amt FLOAT64)");
    ExecSql(engine, ctx,
            "CREATE TABLE q_f3 (f_csk INT64, f_dsk INT64, amt FLOAT64)");
    ExecSql(engine, ctx,
            "INSERT INTO q_cust VALUES (1, 1, 'Baggins', 'Frodo'), "
            "(25000001, 2, 'Gamgee', 'Sam'), (25000002, 3, 'Took', 'Pippin')");
    ExecSql(engine, ctx,
            "INSERT INTO q_date VALUES (1, DATE '2020-01-01', 1200), "
            "(2, DATE '2020-02-01', 1201), (3, DATE '2021-01-01', 1212)");
    ExecSql(engine, ctx,
            "INSERT INTO q_f1 VALUES (1, 1, 10.0), (25000001, 2, 20.0), "
            "(25000002, 1, 30.0)");
    ExecSql(engine, ctx,
            "INSERT INTO q_f2 VALUES (1, 1, 15.0), (25000001, 2, 25.0)");
    ExecSql(engine, ctx, "INSERT INTO q_f3 VALUES (25000002, 1, 5.0)");

    // Q67 ROLLUP partition prefix tables.
    ExecSql(engine, ctx,
            "CREATE TABLE q_item (i_sk INT64 PRIMARY KEY, i_cat STRING, "
            "i_cls STRING)");
    ExecSql(engine, ctx, "CREATE TABLE q_sales (s_isk INT64, s_amt FLOAT64)");
    ExecSql(engine, ctx,
            "INSERT INTO q_item VALUES (1, 'Books', 'Fiction'), "
            "(2, 'Books', 'SciFi'), (3, 'Music', 'Jazz'), "
            "(4, 'Games', 'Board')");
    ExecSql(engine, ctx,
            "INSERT INTO q_sales VALUES (1, 10.0), (2, 20.0), "
            "(3, 30.0), (4, 40.0)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Uncompacted dirty-txn multi-morsel TopN (ForEachTypedMorselBatch
  // topn.cpp:508-621) BEFORE CompactTableToTlcs collapses heap pages.
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, bm, db->GetTable(ctx, "big_morsel"));
    ASSERT_SUCCESS(
        bm.Insert(ctx.txn_, Row({Value(int64_t{-5}), Value(0.25),
                                 Value("s_dirty"), Value("p_dirty")}))
            .GetStatus());
    auto pscan = std::make_shared<ParallelScan>(ctx.txn_, bm, 2, 1);
    EXPECT_GE(pscan->MorselCount(), 2U);
    std::vector<TopNExecutor::Key> keys = {
        TopNExecutor::Key{.expression = ColumnValueExp(ColumnName("k")),
                          .ascending = true,
                          .nulls_first = std::nullopt,
                          .collation = Collation::kNone},
    };
    TopNExecutor topn_morsel(pscan, bm.GetSchema(), keys, 8, 0, false);
    EXPECT_EQ(DrainExecutor(&topn_morsel).size(), 8U);

    // Expression key + offset/ties fallback (topn.cpp:650-678).
    auto pscan_expr = std::make_shared<ParallelScan>(ctx.txn_, bm, 2, 1);
    std::vector<TopNExecutor::Key> expr_keys = {
        TopNExecutor::Key{
            .expression = BinaryExpressionExp(
                ColumnValueExp(ColumnName("k")), BinaryOperation::kAdd,
                ConstantValueExp(Value(int64_t{1}))),
            .ascending = false,
            .nulls_first = true,
            .collation = Collation::kNone},
    };
    TopNExecutor topn_expr(pscan_expr, bm.GetSchema(), expr_keys, 5, 1, false);
    EXPECT_EQ(DrainExecutor(&topn_expr).size(), 5U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Compact big_morsel for LSTable scan + filter + projected dirty scan.
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "big_morsel"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, bm, db->GetTable(ctx, "big_morsel"));
    ASSERT_SUCCESS(
        bm.Insert(ctx.txn_, Row({Value(int64_t{-6}), Value(0.5),
                                 Value("s_dirty2"), Value("p_dirty2")}))
            .GetStatus());
    ParallelScan proj_dirty(ctx.txn_, bm, 2, 1, std::vector<slot_t>{0, 2});
    EXPECT_EQ(DrainExecutor(&proj_dirty).size(), 1202U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Clean read-only filtered ParallelScan over compacted LSTable (SetRowFilter
  // requires an unprojected scan matching table schema slots).
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, bm, db->GetTable(ro, "big_morsel"));
    for (BinaryOperation op :
         {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
          BinaryOperation::kLessThan, BinaryOperation::kGreaterThanEquals}) {
      ParallelScan pscan(ro.txn_, bm, 2, 1);
      Expression pred = BinaryExpressionExp(ColumnValueExp(ColumnName("s")), op,
                                            ConstantValueExp(Value("s_2")));
      auto cf = relational_detail::CompileScanFilter({pred}, bm.GetSchema());
      pscan.SetRowFilter({pred}, std::move(cf), {});
      (void)DrainExecutor(&pscan);
    }
    {
      ParallelScan pscan(ro.txn_, bm, 2, 1);
      Expression pred = BinaryExpressionExp(ColumnValueExp(ColumnName("d")),
                                            BinaryOperation::kLessThan,
                                            ConstantValueExp(Value(10.0)));
      auto cf = relational_detail::CompileScanFilter({pred}, bm.GetSchema());
      pscan.SetRowFilter({pred}, std::move(cf), {});
      EXPECT_FALSE(DrainExecutor(&pscan).empty());
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Spilled BuildForeignKeyCounts + DecrementKey + Contains
  // (foreign_key.cpp:661-820, 1158-1179).
  {
    ForeignKeyCounts::SetBudgetBytesForTest(2048);
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, fkb, db->GetTable(ctx, "fk_big"));
    auto cnt_or = BuildForeignKeyCounts(fkb, ctx.txn_, 0);
    ASSERT_SUCCESS(cnt_or.GetStatus());
    auto cnt = cnt_or.MoveValue();
    EXPECT_TRUE(cnt.Contains(Value(int64_t{5})).Value());
    EXPECT_EQ(cnt.DecrementKey(Value(int64_t{5})), Status::kSuccess);
    EXPECT_FALSE(cnt.Contains(Value(int64_t{5})).Value());
    ForeignKeyCounts::SetBudgetBytesForTest(0);
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // INSERT OR REPLACE / ON CONFLICT DO UPDATE on referenced parent np2
  // (insert.cpp:420-597).
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    // Replaces (10, 1) -> (10, 99), while (20, 1) keeps ref=1 alive!
    ExecSql(engine, ctx, "INSERT OR REPLACE INTO np2 VALUES (10, 99)");
    // Now replacing (20, 1) -> (20, 98) vacates ref=1 referenced by nc2 ->
    // fail!
    auto fail_r =
        engine.Execute(ctx, "INSERT OR REPLACE INTO np2 VALUES (20, 98)");
    if (fail_r.HasValue()) {
      (void)fail_r.Value().Collect();
    }
  }

  // Quotient set count (Q38 shape), ROLLUP partition prefix TopK (Q67), and
  // sparse intersect counts (span >= 20M) routed directly through
  // RelationalExecutor.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "SELECT COUNT(*) FROM ("
             "  SELECT q_cust.c_last, q_cust.c_first, q_date.d_date "
             "  FROM q_f1 JOIN q_cust ON q_f1.f_csk = q_cust.c_sk "
             "  JOIN q_date ON q_f1.f_dsk = q_date.d_sk "
             "  INTERSECT DISTINCT "
             "  SELECT q_cust.c_last, q_cust.c_first, q_date.d_date "
             "  FROM q_f2 JOIN q_cust ON q_f2.f_csk = q_cust.c_sk "
             "  JOIN q_date ON q_f2.f_dsk = q_date.d_sk "
             "  EXCEPT DISTINCT "
             "  SELECT q_cust.c_last, q_cust.c_first, q_date.d_date "
             "  FROM q_f3 JOIN q_cust ON q_f3.f_csk = q_cust.c_sk "
             "  JOIN q_date ON q_f3.f_dsk = q_date.d_sk"
             ") qsub",
             "SELECT i_cat, i_cls, rk FROM ("
             "  SELECT i_cat, i_cls, "
             "         RANK() OVER (PARTITION BY i_cat ORDER BY ss DESC) AS rk "
             "  FROM ("
             "    SELECT i_cat, i_cls, SUM(s_amt) AS ss "
             "    FROM q_sales JOIN q_item ON s_isk = i_sk "
             "    GROUP BY ROLLUP(i_cat, i_cls)"
             "  ) dw1"
             ") dw2 WHERE rk <= 2 ORDER BY i_cat, i_cls LIMIT 4",
             "SELECT COUNT(*) FROM ("
             "  SELECT c_last, c_first, d_date FROM q_f1, q_cust, q_date "
             "  WHERE f_csk = c_sk AND f_dsk = d_sk "
             "  INTERSECT DISTINCT "
             "  SELECT c_last, c_first, d_date FROM q_f2, q_cust, q_date "
             "  WHERE f_csk = c_sk AND f_dsk = d_sk"
             ")",
         }) {
      auto stmt = ParseSelectStmt(q);
      if (stmt != nullptr) {
        RelationalExecutor rel(ro, stmt);
        (void)DrainExecutor(&rel);
      }
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorDirectCoverageTest, QuotientParallelMergeZoneMapFKSpillCoverage) {
  const std::string db_name = "dir_quot_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));

  // 1. Setup sequential PK dimension + facts for QuotientGidDistinctSetOpCount
  // (max_allowed_pk satisfied) & ZoneMap Kleene + LSTable filters.
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecSql(engine, ctx,
            "CREATE TABLE q2_cust (c_sk INT64 PRIMARY KEY, c_last STRING, "
            "c_first STRING) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE q2_date (d_sk INT64 PRIMARY KEY, d_date DATE, "
            "d_month_seq INT64) USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE q2_f1 (f_csk INT64, f_dsk INT64, amt DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE q2_f2 (f_csk INT64, f_dsk INT64, amt DOUBLE) "
            "USING LSTABLE");
    ExecSql(engine, ctx,
            "CREATE TABLE q2_f3 (f_csk INT64, f_dsk INT64, amt DOUBLE) "
            "USING LSTABLE");

    std::string csql = "INSERT INTO q2_cust VALUES ";
    for (int i = 1; i <= 30; ++i) {
      if (i > 1) {
        csql += ",";
      }
      csql += "(" + std::to_string(i) + ", 'Last_" + std::to_string(i % 10) +
              "', 'First_" + std::to_string(i % 6) + "')";
    }
    ExecSql(engine, ctx, csql);
    ExecSql(engine, ctx,
            "INSERT INTO q2_date VALUES (1, DATE '2020-01-01', 1200), "
            "(2, DATE '2020-02-01', 1201), (3, DATE '2020-03-01', 1202)");
    std::string f1sql = "INSERT INTO q2_f1 VALUES ";
    std::string f2sql = "INSERT INTO q2_f2 VALUES ";
    std::string f3sql = "INSERT INTO q2_f3 VALUES ";
    for (int i = 0; i < 40; ++i) {
      if (i > 0) {
        f1sql += ",";
        f2sql += ",";
        f3sql += ",";
      }
      const int c1 = (i % 25) + 1;
      const int c2 = ((i + 5) % 25) + 1;
      const int c3 = (i % 5) + 1;
      f1sql += "(" + std::to_string(c1) + ", " + std::to_string((i % 3) + 1) +
               ", 10.5)";
      f2sql += "(" + std::to_string(c2) + ", " + std::to_string((i % 3) + 1) +
               ", 20.5)";
      f3sql += "(" + std::to_string(c3) + ", " + std::to_string((i % 2) + 1) +
               ", 5.5)";
    }
    ExecSql(engine, ctx, f1sql);
    ExecSql(engine, ctx, f2sql);
    ExecSql(engine, ctx, f3sql);

    ExecSql(engine, ctx,
            "CREATE TABLE fk_many (k INT64 PRIMARY KEY, p INT64, s STRING)");
    {
      ASSIGN_OR_ASSERT_FAIL(Table, fm, db->GetTable(ctx, "fk_many"));
      for (int i = 0; i < 320; ++i) {
        ASSERT_SUCCESS(
            fm.Insert(ctx.txn_, Row({Value(int64_t{i}), Value(int64_t{i % 40}),
                                     Value("fk_" + std::to_string(i))}))
                .GetStatus());
      }
    }
    ExecSql(engine, ctx, "CREATE TABLE fk_ch (cid INT64 PRIMARY KEY, p INT64)");
    ExecSql(engine, ctx, "INSERT INTO fk_ch VALUES (1, 0), (2, 1)");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    for (std::string_view t :
         {"q2_cust", "q2_date", "q2_f1", "q2_f2", "q2_f3"}) {
      ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, t));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 2. QuotientGidDistinctSetOpCount directly via RelationalExecutor.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    for (std::string_view q : {
             "SELECT COUNT(*) FROM ("
             "  SELECT c_last, c_first, d_date FROM q2_f1, q2_cust, q2_date "
             "  WHERE f_csk = c_sk AND f_dsk = d_sk "
             "  INTERSECT DISTINCT "
             "  SELECT c_last, c_first, d_date FROM q2_f2, q2_cust, q2_date "
             "  WHERE f_csk = c_sk AND f_dsk = d_sk "
             "  EXCEPT DISTINCT "
             "  SELECT c_last, c_first, d_date FROM q2_f3, q2_cust, q2_date "
             "  WHERE f_csk = c_sk AND f_dsk = d_sk"
             ")",
             "SELECT COUNT(*) FROM ("
             "  SELECT c_last, d_month_seq FROM q2_f1 JOIN q2_cust ON f_csk = "
             "  c_sk JOIN q2_date ON f_dsk = d_sk WHERE d_month_seq >= 1200 "
             "  UNION DISTINCT "
             "  SELECT c_last, d_month_seq FROM q2_f2 JOIN q2_cust ON f_csk = "
             "  c_sk JOIN q2_date ON f_dsk = d_sk "
             "  EXCEPT DISTINCT "
             "  SELECT c_last, d_month_seq FROM q2_f3 JOIN q2_cust ON f_csk = "
             "  c_sk JOIN q2_date ON f_dsk = d_sk"
             ")",
         }) {
      auto stmt = ParseSelectStmt(q);
      ASSERT_NE(stmt, nullptr);
      RelationalExecutor rel(ro, stmt);
      auto rows = DrainExecutor(&rel);
      EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
      EXPECT_EQ(rows.size(), 1U);
    }

    // ZoneMap Kleene predicates over compacted q2_cust & q2_f1.
    ASSIGN_OR_ASSERT_FAIL(Table, cust, db->GetTable(ro, "q2_cust"));
    ASSIGN_OR_ASSERT_FAIL(Table, f1, db->GetTable(ro, "q2_f1"));
    Expression col_csk = ColumnValueExp(ColumnName("c_sk"));
    Expression not_eq_pred = std::make_shared<UnaryExpression>(
        BinaryExpressionExp(col_csk, BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{5}))),
        UnaryOperation::kNot);
    Expression is_true = std::make_shared<UnaryExpression>(
        BinaryExpressionExp(col_csk, BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{10}))),
        UnaryOperation::kIsTrue);
    Expression is_not_false = std::make_shared<UnaryExpression>(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{3})),
                            BinaryOperation::kLessThan, col_csk),
        UnaryOperation::kIsNotFalse);
    Expression in_list = std::make_shared<InExpression>(
        col_csk, std::vector<Expression>{ConstantValueExp(Value(int64_t{1})),
                                         ConstantValueExp(Value(int64_t{2})),
                                         ConstantValueExp(Value(int64_t{30}))});
    Expression is_null =
        std::make_shared<UnaryExpression>(col_csk, UnaryOperation::kIsNull);
    Expression xor_exp =
        BinaryExpressionExp(is_true, BinaryOperation::kXor, is_not_false);
    Expression dist_from = BinaryExpressionExp(
        ColumnValueExp(ColumnName("amt")), BinaryOperation::kIsDistinctFrom,
        ConstantValueExp(Value(99.5)));

    for (const Expression& pred :
         {not_eq_pred, is_true, is_not_false, in_list, is_null, xor_exp}) {
      ParallelScan ps(ro.txn_, cust, 2);
      auto cf = relational_detail::CompileScanFilter({pred}, cust.GetSchema());
      ps.SetRowFilter({pred}, std::move(cf), {});
      (void)DrainExecutor(&ps);
    }
    {
      ParallelScan ps(ro.txn_, f1, 2);
      auto cf =
          relational_detail::CompileScanFilter({dist_from}, f1.GetSchema());
      ps.SetRowFilter({dist_from}, std::move(cf), {});
      EXPECT_FALSE(DrainExecutor(&ps).empty());
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 3. Multi-partition ParallelMergeJoin (worker_count=3, left_n=40 ->
  // num_partitions=2) across join kinds, cross-numeric, NULL/NaN, and residual.
  {
    const Schema ls(
        "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema rs(
        "r", {Column("k", ValueType::kDouble), Column("v", ValueType::kInt64)});
    const Schema rs_int(
        "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    std::vector<Row> lrows;
    std::vector<Row> rrows_d;
    std::vector<Row> rrows_i;
    lrows.push_back(Row({Value(), Value(int64_t{0})}));
    rrows_d.push_back(Row({Value(), Value(int64_t{0})}));
    rrows_d.push_back(
        Row({Value(std::numeric_limits<double>::quiet_NaN()), Value(1)}));
    rrows_i.push_back(Row({Value(), Value(int64_t{0})}));
    for (int i = 0; i < 40; ++i) {
      lrows.push_back(
          Row({Value(int64_t{i}), Value(static_cast<int64_t>(i) * 10)}));
      rrows_d.push_back(
          Row({Value(static_cast<double>(i % 20) * 2.0), Value(int64_t{i})}));
      rrows_i.push_back(
          Row({Value(static_cast<int64_t>(i) * 2), Value(int64_t{i})}));
    }
    const Schema comb = ls + rs;
    const Schema comb_i = ls + rs_int;
    for (JoinKind jk :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
          JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti}) {
      ParallelMergeJoin pmj(
          std::make_shared<ConstantExecutor>(lrows), std::vector<slot_t>{0},
          std::make_shared<ConstantExecutor>(rrows_d), std::vector<slot_t>{0},
          3, jk, Expression{}, comb, 2, 2);
      EXPECT_FALSE(DrainExecutor(&pmj).empty());
    }
    Expression bad_res = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "v")),
                            BinaryOperation::kDivide,
                            ConstantValueExp(Value(int64_t{0}))),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    ParallelMergeJoin pmj_err(
        std::make_shared<ConstantExecutor>(lrows), std::vector<slot_t>{0},
        std::make_shared<ConstantExecutor>(rrows_i), std::vector<slot_t>{0}, 3,
        JoinKind::kInner, bad_res, comb_i, 2, 2);
    (void)DrainExecutor(&pmj_err);
    EXPECT_NE(pmj_err.GetStatus(), Status::kSuccess);
  }

  // 4. TableSampleExecutor kReservoir partitioned + eviction + SpillFile.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    const Schema s("ts", {Column("p", ValueType::kInt64),
                          Column("v", ValueType::kVarChar)});
    std::vector<Row> rows;
    rows.reserve(40);
    for (int i = 0; i < 40; ++i) {
      rows.push_back(
          Row({Value(int64_t{i % 4}), Value("val_" + std::to_string(i))}));
    }
    TableSampleSpec spec;
    spec.method = TableSampleMethod::kReservoir;
    spec.unit = TableSampleUnit::kRows;
    spec.size = ConstantValueExp(Value(int64_t{2}));
    spec.repeatable_seed = ConstantValueExp(Value(int64_t{42}));
    spec.partition_by = {ColumnValueExp(ColumnName("p"))};
    TableSampleExecutor samp(ro, std::make_shared<ConstantExecutor>(rows), s,
                             spec);
    EXPECT_EQ(DrainExecutor(&samp).size(), 8U);

    SpillFile empty_sf;
    EXPECT_EQ(empty_sf.FinishWriting(), Status::kSuccess);
    auto erdr = empty_sf.OpenRowReader();
    ASSERT_SUCCESS(erdr.GetStatus());
    EXPECT_EQ(erdr.Value().Remaining(), 0U);
    EXPECT_EQ(empty_sf.ForEachPositioned([](const Row&, const RowPosition&) {
      return Status::kSuccess;
    }),
              Status::kSuccess);

    SpillFile pos_sf;
    EXPECT_EQ(pos_sf.Append(Row({Value(1)}), RowPosition(1, 0)),
              Status::kSuccess);
    EXPECT_EQ(pos_sf.FinishWriting(), Status::kSuccess);
    EXPECT_NE(pos_sf.OpenRowReader().GetStatus(), Status::kSuccess);
    size_t pos_seen = 0;
    EXPECT_EQ(pos_sf.ForEachPositioned([&](const Row&, const RowPosition&) {
      ++pos_seen;
      return Status::kSuccess;
    }),
              Status::kSuccess);
    EXPECT_EQ(pos_seen, 1U);
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // 5. ForeignKeyCounts RebuildWithDeltas + SpillableRowPositionList spill +
  // Insert kReplace with ref_checks.
  {
    ForeignKeyCounts::SetBudgetBytesForTest(2048);
    {
      TransactionContext ctx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, fm, db->GetTable(ctx, "fk_many"));
      ASSIGN_OR_ASSERT_FAIL(Table, fch, db->GetTable(ctx, "fk_ch"));
      auto cnt_or = BuildForeignKeyCounts(fm, ctx.txn_, 0);
      ASSERT_SUCCESS(cnt_or.GetStatus());
      auto cnt = cnt_or.MoveValue();
      for (int i = 0; i < 200; ++i) {
        EXPECT_EQ(cnt.DecrementKey(Value(int64_t{i})), Status::kSuccess);
      }
      for (int i = 0; i < 150; ++i) {
        EXPECT_EQ(cnt.IncrementKey(Value(int64_t{i})), Status::kSuccess);
      }
      EXPECT_TRUE(cnt.Contains(Value(int64_t{10})).Value());
      EXPECT_FALSE(cnt.Contains(Value(int64_t{190})).Value());

      SpillableRowPositionList spilled_list;
      for (uint32_t i = 0; i < 800; ++i) {
        EXPECT_EQ(spilled_list.PushBack(
                      RowPosition((i / 32) + 1, static_cast<slot_t>(i % 32))),
                  Status::kSuccess);
      }
      EXPECT_TRUE(spilled_list.Spilled());
      size_t list_cnt = 0;
      EXPECT_EQ(spilled_list.ForEach([&](const RowPosition&) {
        ++list_cnt;
        return Status::kSuccess;
      }),
                Status::kSuccess);
      EXPECT_EQ(list_cnt, 800U);

      // Non-unique parent upsert survival on fk_many(p=0, supplied by k=40):
      std::vector<Row> rep_ok = {
          Row({Value(int64_t{0}), Value(int64_t{99}), Value("new0")})};
      Insert ins_ok(ctx.txn_, &fm, std::make_shared<ConstantExecutor>(rep_ok),
                    InsertExecutionMode::kReplace, true, {1, 2}, -1, {},
                    {ReferencedByCheck{
                        .child = &fch, .child_offset = 1, .parent_offset = 1}});
      (void)DrainExecutor(&ins_ok);
      EXPECT_EQ(ins_ok.GetStatus(), Status::kSuccess);
      ASSERT_SUCCESS(ctx.PreCommit());
    }
    ForeignKeyCounts::SetBudgetBytesForTest(0);
  }
}

TEST(ExecutorDirectCoverageTest,
     ForeignKeyLookupUsesParentIndexAndSpilledCountsRespectTimeout) {
  auto db_or = Database::Create("fk-phase2-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  struct Cleanup {
    Database* d;
    ~Cleanup() {
      ForeignKeyCounts::SetBudgetBytesForTest(0);
      if (d != nullptr) {
        d->DeleteAll();
      }
    }
  } cleanup{.d = db.get()};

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
    Insert ins_ok(
        ctx.txn_, &child, std::make_shared<ConstantExecutor>(valid_rows),
        InsertExecutionMode::kDefault, false, {}, -1,
        {ForeignKeyCheck{
            .child_offset = 1, .parent = &parent, .parent_offset = 0}});
    (void)DrainExecutor(&ins_ok);
    EXPECT_EQ(ins_ok.GetStatus(), Status::kSuccess);

    std::vector<Row> bad_rows = {
        Row({Value(int64_t{3}), Value(int64_t{99999}), Value("bad")})};
    Insert ins_bad(
        ctx.txn_, &child, std::make_shared<ConstantExecutor>(bad_rows),
        InsertExecutionMode::kDefault, false, {}, -1,
        {ForeignKeyCheck{
            .child_offset = 1, .parent = &parent, .parent_offset = 0}});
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

TEST(ExecutorDirectCoverageTest,
     BulkInsertProjectedPkScanAndParallelPrepEnforcesDuplicates) {
  auto db_or = Database::Create("bulk-insert-phase2-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  struct Cleanup {
    Database* d;
    ~Cleanup() {
      if (d != nullptr) {
        d->DeleteAll();
      }
    }
  } cleanup{.d = db.get()};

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

}  // namespace
}  // namespace tinylamb
