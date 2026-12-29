/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "plan/plan.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "aggregation_plan.hpp"
#include "bitmap_scan_plan.hpp"
#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "distinct_plan.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/executor_base.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_schema.hpp"
#include "full_scan_plan.hpp"
#include "gtest/gtest.h"
#include "index/index.hpp"
#include "index_only_scan_plan.hpp"
#include "index_scan_plan.hpp"
#include "merge_join_plan.hpp"
#include "page/page_manager.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/optimizer_test.hpp"
#include "plan/output_statistics.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "plan/vector_search_plan.hpp"
#include "product_plan.hpp"
#include "projection_plan.hpp"
#include "selection_plan.hpp"
#include "set_operation_plan.hpp"
#include "sort_distinct_plan.hpp"
#include "sort_plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "topn_plan.hpp"
#include "transaction/transaction.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"
#include "values_plan.hpp"

namespace tinylamb {

class PlanTest : public ::testing::Test {
 public:
  void SetUp() override {
    prefix_ = "plan_test-" + RandomString();
    Recover();
    TransactionContext ctx = rs_->BeginContext();
    {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          rs_->CreateTable(ctx,
                           Schema("Sc1", {Column("c1", ValueType::kInt64),
                                          Column("c2", ValueType::kVarChar),
                                          Column("c3", ValueType::kDouble)})));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(12), Value("hello"), Value(2.3)}))
              .GetStatus());
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(10), Value("world"), Value(4.5)}))
              .GetStatus());
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(52), Value("ought"), Value(5.3)}))
              .GetStatus());
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(242), Value("arise"), Value(6.0)}))
              .GetStatus());
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(431), Value("vivid"), Value(2.03)}))
              .GetStatus());
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(100), Value("aster"), Value(1.2)}))
              .GetStatus());
    }
    {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          rs_->CreateTable(ctx,
                           Schema("Sc2", {Column("d1", ValueType::kInt64),
                                          Column("d2", ValueType::kDouble),
                                          Column("d3", ValueType::kVarChar),
                                          Column("d4", ValueType::kInt64)})));
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(52), Value(53.4),
                                               Value("ou"), Value(16)}))
                         .GetStatus());
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(242), Value(6.1),
                                               Value("ai"), Value(32)}))
                         .GetStatus());
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(12), Value(5.3),
                                               Value("heo"), Value(4)}))
                         .GetStatus());
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(10), Value(6.5),
                                               Value("wld"), Value(8)}))
                         .GetStatus());
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(33), Value(2.5),
                                               Value("vid"), Value(64)}))
                         .GetStatus());
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(1), Value(7.2),
                                               Value("aer"), Value(128)}))
                         .GetStatus());
    }
    {
      ASSIGN_OR_ASSERT_FAIL(
          Table, tbl,
          rs_->CreateTable(ctx,
                           Schema("Sc3", {Column("e1", ValueType::kInt64),
                                          Column("e2", ValueType::kDouble)})));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(52), Value(53.4)})).GetStatus());
    }
    ASSERT_SUCCESS(rs_->CreateIndex(ctx, "Sc2", IndexSchema("Sc2PK", {0})));
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  void Recover() {
    if (rs_) {
      rs_->EmulateCrash();
      rs_.reset();
    }
    rs_ = Database::Create(prefix_).MoveValue();
  }

  void TearDown() override { rs_->DeleteAll(); }

  void DumpAll(const Plan& plan) const {
    DumpLog(*plan, 0);
    TransactionContext ctx = rs_->BeginContext();
    Executor scan = plan->EmitExecutor(ctx);
    Row result;
    LOG(INFO) << plan->GetSchema();
    while (scan->Next(&result, nullptr)) {
      LOG(INFO) << result;
    }
  }

  std::string prefix_;
  std::unique_ptr<Database> rs_;
};

// SeekOf() is shared with optimizer_test.hpp (already included above), so the
// clang-tidy optional-unwrap workaround lives in exactly one place.
TEST(PlanCardinalityTest,
     SemiReductionCostsRoundedProbeWithoutChangingItsEstimate) {
  const auto input = [](const std::string& name, size_t n) {
    std::vector<Row> rows;
    rows.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      rows.emplace_back(Row({Value(static_cast<int64_t>(i))}));
    }
    return std::make_shared<ValuesPlan>(
        Schema(name, {Column("k", ValueType::kInt64)}), std::move(rows));
  };
  const std::vector<ColumnName> left{ColumnName("l", "k")};
  const std::vector<ColumnName> right{ColumnName("r", "k")};
  const std::vector<ColumnName> keys{ColumnName("b", "k")};
  const auto probe = std::make_shared<ProductPlan>(
      input("l", 2), left, input("r", 2), right, JoinKind::kInner, 0);
  const auto build = input("b", 256);

  const bool reduce = SemiReductionProfitable(probe, left, build, keys);

  EXPECT_TRUE(reduce);
  EXPECT_EQ(probe->EmitRowCount(), 0U);
  EXPECT_FALSE(SemiReductionProfitable(input("l", 0), left, build, keys));
  EXPECT_FALSE(SemiReductionProfitable(probe, left, input("b", 2), keys));
}

TEST_F(PlanTest, OuterJoinCardinalityDoesNotDoubleCountMatchedRows) {
  const Schema left_schema("left", {Column("id", ValueType::kInt64),
                                    Column("value", ValueType::kInt64)});
  const Schema right_schema("right", {Column("id", ValueType::kInt64),
                                      Column("value", ValueType::kInt64)});
  auto left = std::make_shared<ValuesPlan>(
      left_schema,
      std::vector<Row>{Row({Value(1), Value(10)}), Row({Value(2), Value(20)}),
                       Row({Value(3), Value(30)}), Row({Value(4), Value(40)}),
                       Row({Value(5), Value(50)})});
  auto right = std::make_shared<ValuesPlan>(
      right_schema,
      std::vector<Row>{Row({Value(1), Value(100)}), Row({Value(2), Value(200)}),
                       Row({Value(3), Value(300)})});

  ProductPlan left_join(left, {ColumnName("left", "id")}, right,
                        {ColumnName("right", "id")}, JoinKind::kLeftOuter, 3);
  ProductPlan right_join(left, {ColumnName("left", "id")}, right,
                         {ColumnName("right", "id")}, JoinKind::kRightOuter, 3);
  ProductPlan full_join(left, {ColumnName("left", "id")}, right,
                        {ColumnName("right", "id")}, JoinKind::kFullOuter, 3);
  EXPECT_EQ(left_join.EmitRowCount(), 5U);
  EXPECT_EQ(right_join.EmitRowCount(), 3U);
  EXPECT_EQ(full_join.EmitRowCount(), 5U);

  ProductPlan many_left(left, {ColumnName("left", "id")}, right,
                        {ColumnName("right", "id")}, JoinKind::kLeftOuter, 12);
  ProductPlan many_full(left, {ColumnName("left", "id")}, right,
                        {ColumnName("right", "id")}, JoinKind::kFullOuter, 12);
  EXPECT_EQ(many_left.EmitRowCount(), 12U);
  EXPECT_EQ(many_full.EmitRowCount(), 12U);
}

TEST_F(PlanTest, FullOuterJoinCardinalityCountsSurplusMatchedPairs) {
  const Schema left_schema("left", {Column("id", ValueType::kInt64)});
  const Schema right_schema("right", {Column("id", ValueType::kInt64)});
  auto left = std::make_shared<ValuesPlan>(
      left_schema,
      std::vector<Row>{Row({Value(1)}), Row({Value(2)}), Row({Value(3)})});
  std::vector<Row> right_rows;
  for (int64_t i = 1; i <= 10; ++i) {
    right_rows.emplace_back(Row({Value(i)}));
  }
  auto right =
      std::make_shared<ValuesPlan>(right_schema, std::move(right_rows));

  // Many-to-many estimate: 8 matched pairs against 3 left / 10 right rows.
  // Full outer must emit 8 pairs + 0 unmatched left + 2 unmatched right = 10;
  // charging matched_left pair-slots instead of `matches` yields 8.
  ProductPlan full_join(left, {ColumnName("left", "id")}, right,
                        {ColumnName("right", "id")}, JoinKind::kFullOuter, 8);
  EXPECT_EQ(full_join.EmitRowCount(), 10U);
}

TEST_F(PlanTest, Construct) {
  // Arrange -- nothing to set up; default database created by SetUp()
  // Act -- nothing to execute; default constructed via SetUp()
  // Assert -- nothing to verify; gtest green on pass, death on crash
}

TEST_F(PlanTest, ValuesPlanConstructionSmokeTest) {
  const Schema schema("values", {Column("id", ValueType::kInt64),
                                 Column("name", ValueType::kVarChar)});
  ValuesPlan values(
      schema, {Row({Value(1), Value("one")}), Row({Value(2), Value("two")})});
  EXPECT_EQ(values.AccessRowCount(), 2U);
  EXPECT_EQ(values.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(values.ToString(), "Values (rows=2)");

  TransactionContext context = rs_->BeginContext();
  Executor executor = values.EmitExecutor(context);
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(1), Value("one")}));
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(2), Value("two")}));
  EXPECT_FALSE(executor->Next(&row, nullptr));

  EXPECT_DEATH(ValuesPlan(schema, {Row({Value(1)})}), "width mismatch");
}

TEST_F(PlanTest, SetOperationPlanPublishesNumericCommonSchema) {
  Plan left = std::make_shared<ValuesPlan>(
      Schema("left", {Column("v", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1)})});
  Plan right = std::make_shared<ValuesPlan>(
      Schema("right", {Column("v", ValueType::kDouble)}),
      std::vector<Row>{Row({Value(2.5)})});
  SetOperationPlan plan({std::move(left), std::move(right)},
                        SetOperationKind::kUnionAll);
  ASSERT_EQ(plan.GetSchema().ColumnCount(), 1U);
  EXPECT_EQ(plan.GetSchema().GetColumn(0).Type(), ValueType::kDouble);

  TransactionContext context = rs_->BeginContext();
  Executor executor = plan.EmitExecutor(context);
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(1.0)}));
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(2.5)}));
  EXPECT_FALSE(executor->Next(&row, nullptr));
}

TEST_F(PlanTest, ScanPlan) {
  // Arrange -- begin context, get Sc1 table, empty statistics
  TableStatistics ts((Schema()));
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();

  // Act -- construct FullScanPlan and dump via LOG(INFO)
  Plan fs(new FullScanPlan(*tbl, ts));
  DumpAll(fs);

  // Assert -- implicit; no crash, no explicit assertions; gtest green on pass
}

TEST_F(PlanTest, ProjectPlan) {
  // Arrange -- begin context, get Sc1 table, empty statistics
  TableStatistics ts((Schema()));
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();

  // Act -- construct ProjectionPlan projecting c1, dump via LOG(INFO)
  Plan pp(new ProjectionPlan(std::make_shared<FullScanPlan>(*tbl, ts),
                             {NamedExpression("c1")}));
  DumpAll(pp);

  // Assert -- implicit; no crash, no explicit assertions; gtest green on pass
}

TEST_F(PlanTest, ProjectionConstructionSmokeTest) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc1"));
  Plan source = std::make_shared<FullScanPlan>(*table, *stats);
  Plan projection = std::make_shared<ProjectionPlan>(
      source, std::vector<NamedExpression>{
                  NamedExpression("", ColumnValueExp(ColumnName("Sc1.c3"))),
                  NamedExpression("", ColumnValueExp(ColumnName("Sc1.c1")))});

  ASSERT_EQ(projection->GetStats().Rows(), source->GetStats().Rows());
  ASSERT_EQ(projection->GetStats().Columns(), 2U);
  const int c3 = table->GetSchema().Offset(ColumnName("Sc1.c3"));
  const int c1 = table->GetSchema().Offset(ColumnName("Sc1.c1"));
  ASSERT_GE(c3, 0);
  ASSERT_GE(c1, 0);
  EXPECT_EQ(projection->GetStats().Column(0).Distinct(),
            stats->Column(static_cast<size_t>(c3)).Distinct());
  EXPECT_EQ(projection->GetStats().Column(1).Distinct(),
            stats->Column(static_cast<size_t>(c1)).Distinct());
}

TEST_F(PlanTest, ProjectionKeepsEstimatesAliveThroughComputedColumns) {
  // A type-preserving transform of one column (c1 + 1) carries the source
  // column's row mass and NDV as a prior; a type-changing transform (c3 as
  // double from ... or c1 * 1.0) stays honestly unmeasured; and a Selection
  // above either projection must never collapse to a proven-empty zero.
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  // Measure the fixture table in-memory: the catalog stats are absent until
  // ANALYZE, and this test needs real per-column mass to observe the carry.
  TableStatistics measured(table->GetSchema());
  ASSERT_SUCCESS(measured.Update(ctx.txn_, *table));
  Plan source = std::make_shared<FullScanPlan>(*table, measured);
  const int c1 = table->GetSchema().Offset(ColumnName("Sc1.c1"));
  ASSERT_GE(c1, 0);
  ASSERT_GT(measured.Column(static_cast<size_t>(c1)).NonNullCount(), 0U);

  // Type-preserving arithmetic: INT64 + INT64 stays INT64.
  Expression shifted = BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1.c1")),
                                           BinaryOperation::kAdd,
                                           ConstantValueExp(Value(int64_t{1})));
  Plan carried = std::make_shared<ProjectionPlan>(
      source, std::vector<NamedExpression>{NamedExpression("", shifted)});
  EXPECT_FALSE(carried->GetStats().Column(0).Unmeasured());
  EXPECT_EQ(carried->GetStats().Column(0).NonNullCount(),
            measured.Column(static_cast<size_t>(c1)).NonNullCount());
  // A transform can only merge distinct values, so the source NDV is a
  // legitimate prior.
  EXPECT_EQ(carried->GetStats().Column(0).Distinct(),
            measured.Column(static_cast<size_t>(c1)).Distinct());
  // The per-value payloads describe the pre-transform domain and must not
  // survive (they would fabricate selectivities for the shifted values).
  EXPECT_TRUE(carried->GetStats().Column(0).MostCommonValues().empty());
  EXPECT_TRUE(carried->GetStats().Column(0).Histogram().empty());

  // A Selection over the computed column keeps a non-zero row estimate.
  const ColumnName shifted_name = carried->GetSchema().GetColumn(0).Name();
  Expression filter = BinaryExpressionExp(ColumnValueExp(shifted_name),
                                          BinaryOperation::kEquals,
                                          ConstantValueExp(Value(int64_t{5})));
  Plan selection =
      std::make_shared<SelectionPlan>(carried, filter, carried->GetStats());
  EXPECT_GT(selection->GetStats().Rows(), 0U);

  // Type-changing arithmetic (INT64 * DOUBLE -> DOUBLE) must not carry the
  // integer stats into a double column: the prior's domain would be wrong.
  Expression widened = BinaryExpressionExp(ColumnValueExp(ColumnName("Sc1.c1")),
                                           BinaryOperation::kMultiply,
                                           ConstantValueExp(Value(1.0)));
  Plan changed = std::make_shared<ProjectionPlan>(
      source, std::vector<NamedExpression>{NamedExpression("", widened)});
  EXPECT_TRUE(changed->GetStats().Column(0).Unmeasured());
  Expression changed_filter = BinaryExpressionExp(
      ColumnValueExp(changed->GetSchema().GetColumn(0).Name()),
      BinaryOperation::kEquals, ConstantValueExp(Value(5.0)));
  Plan changed_selection = std::make_shared<SelectionPlan>(
      changed, changed_filter, changed->GetStats());
  // Unknown, not empty.
  EXPECT_GT(changed_selection->GetStats().Rows(), 0U);
}

TEST_F(PlanTest, SelectionPlan) {
  // Arrange -- begin context, get Sc1 table, empty statistics
  TableStatistics ts((Schema()));
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();

  // Act -- construct SelectionPlan with filter c1 >= 100, dump via LOG(INFO)
  Expression exp = BinaryExpressionExp(ColumnValueExp("c1"),
                                       BinaryOperation::kGreaterThanEquals,
                                       ConstantValueExp(Value(100)));
  Plan sp(new SelectionPlan(std::make_shared<FullScanPlan>(*tbl, ts), exp, ts));
  DumpAll(sp);

  // Assert -- implicit; no crash, no explicit assertions; gtest green on pass
}

TEST_F(PlanTest, HashBuildCostIgnoresLayoutGenerationSeed) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, left, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right, ctx.GetTable("Sc2"));
  Plan a =
      std::make_shared<FullScanPlan>(*left, TableStatistics(left->GetSchema()));
  Plan b = std::make_shared<FullScanPlan>(
      *right, TableStatistics(right->GetSchema()).ScaleToRows(5000));

  ProductPlan join(a, {ColumnName("Sc1.c1")}, b, {ColumnName("Sc2.d1")});

  EXPECT_TRUE(join.BuildLeft());
  EXPECT_EQ(a->EmitRowCount(), 0U);
  EXPECT_EQ(b->EmitRowCount(), 5000U);
}

TEST_F(PlanTest, ExistenceBuildPreservesResidualShortCircuitAndProbeRows) {
  auto ctx = rs_->BeginReadOnlyContext();
  const auto left = std::make_shared<ValuesPlan>(
      Schema("a", {Column("k", ValueType::kInt64),
                   Column("tag", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1), Value(10)}), Row({Value(1), Value(11)}),
                       Row({Value(2), Value(12)}), Row({Value(), Value(13)})});
  const auto right = std::make_shared<ValuesPlan>(
      Schema("b",
             {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1), Value(2)}), Row({Value(1), Value(0)}),
                       Row({Value(1), Value(3)})});
  // Both traversal directions encounter a match before the zero divisor.
  // A left build would evaluate every pair, including the failing middle row.
  const auto residual = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a.k"), BinaryOperation::kModulo,
                          ColumnValueExp("b.d")),
      BinaryOperation::kEquals, ConstantValueExp(Value(1)));
  enum class Mode { kPlain, kResidual, kReduced };
  for (auto kind : {JoinKind::kSemi, JoinKind::kAnti}) {
    for (auto mode : {Mode::kPlain, Mode::kResidual, Mode::kReduced}) {
      SCOPED_TRACE(static_cast<int>(kind));
      SCOPED_TRACE(static_cast<int>(mode));
      ProductPlan join(left, {ColumnName("a.k")}, right, {ColumnName("b.k")},
                       HashJoinMode::kHybrid, kind);
      if (mode == Mode::kReduced) join.PreferSemiReduction();
      join.PreferBuildLeft();
      if (mode == Mode::kResidual) join.SetJoinNotes({}, residual);

      EXPECT_EQ(join.CanBuildLeftForExistence(), mode == Mode::kPlain);
      EXPECT_EQ(join.BuildLeft(), mode == Mode::kPlain);
      auto exec = join.EmitExecutor(ctx);
      std::vector<int64_t> tags;
      Row row;
      while (exec->Next(&row, nullptr)) {
        ASSERT_EQ(row.Count(), 2U);
        ASSERT_EQ(row[1].type, ValueType::kInt64);
        tags.push_back(row[1].value.int_value);
      }

      ASSERT_SUCCESS(exec->GetStatus());
      std::sort(tags.begin(), tags.end());
      const std::vector<int64_t> expected = kind == JoinKind::kSemi
                                                ? std::vector<int64_t>{10, 11}
                                                : std::vector<int64_t>{12, 13};
      EXPECT_EQ(tags, expected);
    }
  }
  for (bool mark_null_aware : {false, true}) {
    ProductPlan mark_join(left, {ColumnName("a.k")}, right, {ColumnName("b.k")},
                          HashJoinMode::kHybrid, JoinKind::kMark);
    mark_join.SetMarkMetadata(ColumnName("", "__mark"), mark_null_aware);
    mark_join.PreferBuildLeft();
    EXPECT_EQ(mark_join.CanBuildLeftForExistence(), !mark_null_aware);
    EXPECT_EQ(mark_join.BuildLeft(), !mark_null_aware);
  }
}

TEST_F(PlanTest, UnknownJoinRowsDoNotMakeTheWiderBuildFree) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, left, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right, ctx.GetTable("Sc2"));
  Plan a =
      std::make_shared<FullScanPlan>(*left, TableStatistics(left->GetSchema()));
  Plan b = std::make_shared<FullScanPlan>(*right,
                                          TableStatistics(right->GetSchema()));
  const std::vector<ColumnName> ak{ColumnName("Sc1.c1")};
  const std::vector<ColumnName> bk{ColumnName("Sc2.d1")};
  Plan joined = std::make_shared<ProductPlan>(a, ak, b, bk);

  ProductPlan narrow_left(a, ak, joined, bk);
  ProductPlan narrow_right(joined, bk, a, ak);

  EXPECT_EQ(joined->EmitRowCount(), 0U);
  EXPECT_TRUE(narrow_left.BuildLeft());
  EXPECT_FALSE(narrow_right.BuildLeft());
  narrow_left.PreferDynamicFilter(false);
  EXPECT_FALSE(narrow_left.BuildLeft());
}

TEST_F(PlanTest, ZeroMatchEstimateKeepsItsBuildWeight) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, left, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right, ctx.GetTable("Sc2"));
  Plan a = std::make_shared<FullScanPlan>(
      *left, TableStatistics(left->GetSchema()).ScaleToRows(100));
  Plan b = std::make_shared<FullScanPlan>(
      *right, TableStatistics(right->GetSchema()).ScaleToRows(100));
  const std::vector<ColumnName> ak{ColumnName("Sc1.c1")};
  const std::vector<ColumnName> bk{ColumnName("Sc2.d1")};
  Plan empty = std::make_shared<ProductPlan>(
      a, ak, b, bk, HashJoinMode::kInMemory, size_t{0});

  ProductPlan join(a, ak, empty, bk);

  ASSERT_EQ(empty->EmitRowCount(), 0U);
  EXPECT_FALSE(join.BuildLeft());
}

TEST_F(PlanTest, BuildLeftUsesEstimatedRowBytes) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, left, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right, ctx.GetTable("Sc2"));
  TableStatistics narrow_stats(left->GetSchema());
  narrow_stats.Assign(
      100, {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                      {}, {}, 0.0, 0.0, 0.0, 8.0),
            ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                      {}, {}, 0.0, 0.0, 0.0, 8.0),
            ColumnStats::FromRawParts(ValueType::kVarChar, 100, 0, 100, {}, {},
                                      {}, {}, 0.0, 0.0, 0.0, 8.0)});
  TableStatistics wide_stats(right->GetSchema());
  wide_stats.Assign(
      100, {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                      {}, {}, 0.0, 0.0, 0.0, 8.0),
            ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                      {}, {}, 0.0, 0.0, 0.0, 8.0),
            ColumnStats::FromRawParts(ValueType::kVarChar, 100, 0, 100, {}, {},
                                      {}, {}, 0.0, 0.0, 0.0, 512.0)});
  Plan narrow = std::make_shared<FullScanPlan>(*left, narrow_stats);
  Plan wide = std::make_shared<FullScanPlan>(*right, wide_stats);
  const std::vector<ColumnName> ak{ColumnName("Sc1.c1")};
  const std::vector<ColumnName> bk{ColumnName("Sc2.d1")};

  ProductPlan narrow_on_left(narrow, ak, wide, bk);
  ProductPlan wide_on_left(wide, bk, narrow, ak);

  EXPECT_TRUE(narrow_on_left.BuildLeft());
  EXPECT_FALSE(wide_on_left.BuildLeft());
}

TEST_F(PlanTest, FilterRangeDetectsContradictoryEqualities) {
  plan_detail::FilterRange range;
  range.Update(BinaryOperation::kEquals, Value(int64_t{1}), false);
  EXPECT_TRUE(range.IsEq());
  EXPECT_FALSE(range.IsContradictory());

  range.Update(BinaryOperation::kEquals, Value(int64_t{2}), false);

  EXPECT_FALSE(range.IsEq());
  EXPECT_TRUE(range.IsContradictory());
}

TEST_F(PlanTest, NullAwareAntiEstimatesZeroWhenRightKeyHasNulls) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, left, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right, ctx.GetTable("Sc2"));
  TableStatistics lstats(left->GetSchema());
  lstats.Assign(100, {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100,
                                                {}, {}, {}, {}, 0.0),
                      ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10,
                                                {}, {}, {}, {}, 0.0),
                      ColumnStats::FromRawParts(ValueType::kVarChar, 100, 0, 10,
                                                {}, {}, {}, {}, 0.0)});
  TableStatistics rstats_with_null(right->GetSchema());
  rstats_with_null.Assign(
      10, {ColumnStats::FromRawParts(ValueType::kInt64, 9, 1, 9, {}, {}, {}, {},
                                     0.0),
           ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {}, {},
                                     {}, 0.0),
           ColumnStats::FromRawParts(ValueType::kVarChar, 10, 0, 10, {}, {}, {},
                                     {}, 0.0)});
  Plan lplan = std::make_shared<FullScanPlan>(*left, lstats);
  Plan rplan = std::make_shared<FullScanPlan>(*right, rstats_with_null);
  ProductPlan naa(lplan, {ColumnName("Sc1.c1")}, rplan, {ColumnName("Sc2.d1")},
                  JoinKind::kNullAwareAnti, size_t{9});

  EXPECT_EQ(naa.EmitRowCount(), 0U);
}

TEST_F(PlanTest, HashJoinPlanConstructionSmokeTest) {
  // Arrange -- begin context, get Sc1 and Sc2 tables, empty statistics
  TableStatistics ts((Schema()));
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl1_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl1 = tbl1_or.Value();
  const auto tbl2_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl2_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl2 = tbl2_or.Value();

  // Act -- construct ProductPlan (hash join on Sc1.c1 = Sc2.d1), dump via
  // LOG(INFO)
  Plan prop(new ProductPlan(
      std::make_shared<FullScanPlan>(*tbl1, ts), {ColumnName("Sc1.c1")},
      std::make_shared<FullScanPlan>(*tbl2, ts), {ColumnName("Sc2.d1")}));
  DumpAll(prop);

  // Assert -- implicit; no crash, no explicit assertions; gtest green on pass
}

TEST_F(PlanTest, IndexJoinPlanConstructionSmokeTest) {
  // Arrange -- begin context, get Sc1 and Sc2 tables, empty statistics
  TableStatistics ts((Schema()));
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl1_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl1 = tbl1_or.Value();
  const auto tbl2_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl2_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl2 = tbl2_or.Value();

  // Act -- construct ProductPlan (index join on Sc2PK index), dump via
  // LOG(INFO)
  Plan prop(new ProductPlan(std::make_shared<FullScanPlan>(*tbl1, ts),
                            {ColumnName("Sc1.c1")}, *tbl2, tbl2->GetIndex(0),
                            {ColumnName("Sc2.d1")}, ts));
  DumpAll(prop);

  // Assert -- implicit; no crash, no explicit assertions; gtest green on pass
}

TEST_F(PlanTest, ProductPlanCrossJoinConstructionSmokeTest) {
  // Arrange -- begin context, get Sc1 and Sc2 tables, empty statistics
  TableStatistics ts((Schema()));
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl1_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl1 = tbl1_or.Value();
  const auto tbl2_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl2_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl2 = tbl2_or.Value();

  // Act -- construct ProductPlan (cross join), dump via LOG(INFO)
  Plan prop(new ProductPlan(std::make_shared<FullScanPlan>(*tbl1, ts),
                            std::make_shared<FullScanPlan>(*tbl2, ts)));
  DumpAll(prop);

  // Assert -- implicit; no crash, no explicit assertions; gtest green on pass
}

TEST_F(PlanTest, UnaryPlanConstructionSmokeTest) {
  // Arrange -- begin context, get Sc1 table, empty statistics
  TableStatistics ts((Schema()));
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();

  // Act -- construct SelectionPlan with IS NULL filter on c1, dump via
  // LOG(INFO)
  Expression exp =
      UnaryExpressionExp(ColumnValueExp("c1"), UnaryOperation::kIsNull);
  Plan sp(new SelectionPlan(std::make_shared<FullScanPlan>(*tbl, ts), exp, ts));
  DumpAll(sp);

  // Assert -- implicit; no crash, no explicit assertions; gtest green on pass
}

TEST_F(PlanTest, AggregationPlanConstructionSmokeTest) {
  // Arrange -- begin context, get Sc1 table, empty statistics
  TableStatistics ts((Schema()));
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();

  // Act -- construct AggregationPlan with count/sum/avg/min/max on c1/c3, dump
  // via LOG(INFO)
  std::vector<NamedExpression> aggregates = {
      NamedExpression("count", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp("c1"))),
      NamedExpression("sum", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("c3"))),
      NamedExpression("avg", AggregateExpressionExp(AggregationType::kAvg,
                                                    ColumnValueExp("c3"))),
      NamedExpression("min", AggregateExpressionExp(AggregationType::kMin,
                                                    ColumnValueExp("c3"))),
      NamedExpression("max", AggregateExpressionExp(AggregationType::kMax,
                                                    ColumnValueExp("c3")))};
  Plan ap(new AggregationPlan(std::make_shared<FullScanPlan>(*tbl, ts),
                              std::move(aggregates)));
  DumpAll(ap);

  // Assert -- implicit; no crash, no explicit assertions; gtest green on pass
}

TEST_F(PlanTest, AggregatePhysicalStrategiesHaveDistinctPlanContracts) {
  auto ctx = rs_->BeginContext();
  const auto table_or = ctx.GetTable("Sc1");
  ASSERT_TRUE(table_or.HasValue());
  const auto stats_or = ctx.GetStats("Sc1");
  ASSERT_TRUE(stats_or.HasValue());
  const Plan child =
      std::make_shared<FullScanPlan>(*table_or.Value(), *stats_or.Value());
  std::vector<NamedExpression> aggregates = {NamedExpression(
      "n",
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("c1")))};

  const HashAggregatePlan hash(child, aggregates);
  const StreamAggregatePlan stream(child, aggregates);
  EXPECT_EQ(hash.Strategy(), AggregationStrategy::kHash);
  EXPECT_EQ(stream.Strategy(), AggregationStrategy::kStream);
  EXPECT_NE(hash.ToString(), stream.ToString());
}

TEST_F(PlanTest, FullScanAccessors) {
  // Arrange -- begin context, get Sc1 table and its real statistics
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc1"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();

  // Act -- construct FullScanPlan and query its accessors
  Plan fs(new FullScanPlan(*tbl, *ts));

  // Assert -- schema, row counts, stats, and dump output are consistent
  EXPECT_EQ(fs->GetSchema().Name(), "Sc1");
  EXPECT_EQ(fs->AccessRowCount(), ts->Rows());
  EXPECT_EQ(fs->EmitRowCount(), ts->Rows());
  EXPECT_EQ(fs->GetStats().Rows(), ts->Rows());
  EXPECT_NE(fs->ScanSource(), nullptr);
  EXPECT_NE(fs->ToString().find("FullScan: Sc1"), std::string::npos);
  std::ostringstream oss;
  fs->Dump(oss, 0);
  EXPECT_NE(oss.str().find("FullScan: Sc1"), std::string::npos);
}

TEST_F(PlanTest, FullScanWithRowLimit_ReportsCappedCostAndCardinality) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc1"));

  FullScanPlan scan(*table, *stats, 2);
  EXPECT_EQ(scan.MaxRows(), 2U);
  const size_t expected = stats->Rows() < 2 ? stats->Rows() : 2;
  EXPECT_EQ(scan.AccessRowCount(), expected);
  EXPECT_EQ(scan.EmitRowCount(), expected);
  EXPECT_NE(scan.ToString().find("max rows: 2"), std::string::npos);
}

TEST_F(PlanTest, ScanPlanDumpShowsIndexBoundsAndFullScanPeeks) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc2"));

  FullScanPlan full_with_peek(
      *table, *stats,
      std::vector<IntegerPeekCompare>{
          IntegerPeekCompare{.column = 0,
                             .op = BinaryOperation::kGreaterThanEquals,
                             .constant = 10}});
  IndexScanPlan bounded_rev(*table, table->GetIndex(0), *stats,
                            {Value(int64_t{1})}, {Value(int64_t{5})},
                            /*ascending=*/false, nullptr);

  const std::string full_str = full_with_peek.ToString();
  EXPECT_NE(full_str.find("peek: [d1 >= 10]"), std::string::npos) << full_str;
  const std::string idx_str = bounded_rev.ToString();
  EXPECT_NE(idx_str.find("[1..5]"), std::string::npos) << idx_str;
  EXPECT_NE(idx_str.find("reverse"), std::string::npos) << idx_str;
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, ProjectionExpressionColumn) {
  // Arrange -- begin context, get Sc1 table
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  TableStatistics ts((Schema()));

  // Act -- project a synthetic expression (non-column) and a named column
  std::vector<NamedExpression> columns;
  columns.emplace_back("", ConstantValueExp(Value(1)));
  columns.emplace_back("c1");
  Plan pp(new ProjectionPlan(std::make_shared<FullScanPlan>(*tbl, ts),
                             std::move(columns)));

  // Assert -- the synthetic column is auto-named "$col<index>"
  const Schema& sc = pp->GetSchema();
  EXPECT_EQ(sc.ColumnCount(), 2);
  EXPECT_EQ(sc.GetColumn(0).Name().name, "$col0");
  EXPECT_EQ(sc.GetColumn(1).Name().name, "c1");
}

TEST_F(PlanTest, ProjectionToString) {
  // Arrange -- begin context, get Sc1 table
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  TableStatistics ts((Schema()));

  // Act -- construct ProjectionPlan and render it
  Plan pp(new ProjectionPlan(std::make_shared<FullScanPlan>(*tbl, ts),
                             {NamedExpression("c1", ColumnValueExp("c1"))}));
  std::ostringstream oss;
  pp->Dump(oss, 0);

  // Assert -- both the tree dump and the string form carry the projection
  EXPECT_NE(pp->ToString().find("Project: {c1}"), std::string::npos);
  EXPECT_NE(oss.str().find("Project: {c1}"), std::string::npos);
}

TEST_F(PlanTest, SelectionToString) {
  // Arrange -- begin context, get Sc1 table
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  TableStatistics ts((Schema()));

  // Act -- construct SelectionPlan with a >= filter and render it
  Expression exp = BinaryExpressionExp(ColumnValueExp("c1"),
                                       BinaryOperation::kGreaterThanEquals,
                                       ConstantValueExp(Value(100)));
  Plan sp(new SelectionPlan(std::make_shared<FullScanPlan>(*tbl, ts), exp, ts));
  std::ostringstream oss;
  sp->Dump(oss, 0);

  // Assert -- the predicate and cost are rendered
  EXPECT_NE(sp->ToString().find("Select: ["), std::string::npos);
  EXPECT_NE(sp->ToString().find(">="), std::string::npos);
  EXPECT_EQ(sp->AccessRowCount(), ts.Rows());
  EXPECT_NE(oss.str().find("Select: ["), std::string::npos);
}

TEST_F(PlanTest, AggregationAccessors) {
  // Arrange -- begin context, get Sc1 table
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  TableStatistics ts((Schema()));
  auto child = std::make_shared<FullScanPlan>(*tbl, ts);

  // Act -- construct AggregationPlan with typed aggregates over c1 (int) and
  // c3 (double)
  std::vector<NamedExpression> aggregates = {
      NamedExpression("count", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp("c1"))),
      NamedExpression("sum", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("c3"))),
      NamedExpression("avg", AggregateExpressionExp(AggregationType::kAvg,
                                                    ColumnValueExp("c3"))),
      NamedExpression("min", AggregateExpressionExp(AggregationType::kMin,
                                                    ColumnValueExp("c1"))),
      NamedExpression("max", AggregateExpressionExp(AggregationType::kMax,
                                                    ColumnValueExp("c1")))};
  Plan ap(new AggregationPlan(child, std::move(aggregates)));

  // Assert -- per-aggregate result types and delegation of accessors
  const Schema& sc = ap->GetSchema();
  EXPECT_EQ(sc.ColumnCount(), 5);
  EXPECT_EQ(sc.GetColumn(0).Type(), ValueType::kInt64);
  EXPECT_EQ(sc.GetColumn(1).Type(), ValueType::kDouble);
  EXPECT_EQ(sc.GetColumn(2).Type(), ValueType::kDouble);
  EXPECT_EQ(sc.GetColumn(3).Type(), ValueType::kInt64);
  EXPECT_EQ(sc.GetColumn(4).Type(), ValueType::kInt64);
  EXPECT_EQ(ap->AccessRowCount(), child->AccessRowCount());
  EXPECT_EQ(ap->EmitRowCount(), 1);
  EXPECT_EQ(ap->ScanSource(), child->ScanSource());
  EXPECT_EQ(ap->GetStats().Rows(), 1U);
  EXPECT_EQ(ap->GetStats().Columns(), sc.ColumnCount());
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    EXPECT_EQ(ap->GetStats().Column(i).Type(), sc.GetColumn(i).Type());
  }
  EXPECT_NE(ap->ToString().find("HashAggregate {"), std::string::npos);
  std::ostringstream oss;
  ap->Dump(oss, 0);
  EXPECT_NE(oss.str().find("HashAggregate {"), std::string::npos);
}

TEST_F(PlanTest, SortPlanOrdersRowsAndReportsOrdering) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc1"));
  Plan child(new FullScanPlan(*table, *stats));
  Plan sorted(new SortPlan(
      child, {SortKey{.expression = ColumnValueExp(ColumnName("Sc1.c1")),
                      .ascending = true,
                      .nulls_first = std::nullopt}}));

  EXPECT_TRUE(
      sorted->IsOrderedBy({ColumnValueExp(ColumnName("Sc1.c1"))}, {true}));
  EXPECT_FALSE(
      sorted->IsOrderedBy({ColumnValueExp(ColumnName("Sc1.c1"))}, {false}));
  EXPECT_NE(sorted->ToString().find("Sort"), std::string::npos);

  Executor executor = sorted->EmitExecutor(ctx);
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row[0], Value(10));
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row[0], Value(12));
}

TEST_F(PlanTest, SortAndTopNPlansReportSortedPrefixes) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc1"));
  Plan scan = std::make_shared<FullScanPlan>(*table, *stats);
  const Expression first = ColumnValueExp(ColumnName("Sc1.c1"));
  const Expression second = ColumnValueExp(ColumnName("Sc1.c2"));
  Plan sorted = std::make_shared<SortPlan>(
      scan, std::vector<SortKey>{{first, true, std::nullopt},
                                 {second, true, std::nullopt}});
  Plan topn = std::make_shared<TopNPlan>(
      scan,
      std::vector<TopNKey>{{first, true, std::nullopt},
                           {second, true, std::nullopt}},
      3, 0);

  for (const Plan& plan : {sorted, topn}) {
    EXPECT_TRUE(plan->IsOrderedBy({first}, {true}));
    EXPECT_TRUE(plan->IsOrderedBy({first, second}, {true, true}));
    EXPECT_FALSE(plan->IsOrderedBy({first}, {false}));
    EXPECT_FALSE(plan->IsOrderedBy({nullptr}, {true}, {std::nullopt}));
  }
  const SortPlan sort_missing(scan, {{nullptr, true, std::nullopt}});
  const TopNPlan topn_missing(scan, {{nullptr, true, std::nullopt}}, 3, 0);
  EXPECT_FALSE(sort_missing.IsOrderedBy({first}, {true}, {std::nullopt}));
  EXPECT_FALSE(topn_missing.IsOrderedBy({first}, {true}, {std::nullopt}));
  EXPECT_NE(sort_missing.ToString().find("<missing expression>"),
            std::string::npos);
  EXPECT_NE(topn_missing.ToString().find("<missing expression>"),
            std::string::npos);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, IsOrderedByComparesNullPlacement) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc1"));
  const Expression key = ColumnValueExp(ColumnName("Sc1.c1"));
  // Explicit NULLS LAST on an ascending key: only a matching request (or an
  // explicitly matching one) reports ordered.
  Plan sorted_last =
      std::make_shared<SortPlan>(std::make_shared<FullScanPlan>(*table, *stats),
                                 std::vector<SortKey>{{key, true, false}});
  EXPECT_TRUE(
      sorted_last->IsOrderedBy({key}, {true}, {std::optional<bool>(false)}));
  EXPECT_FALSE(
      sorted_last->IsOrderedBy({key}, {true}, {std::optional<bool>(true)}));
  // A bare request resolves to the engine default (NULLS FIRST for ASC),
  // which this plan does not provide.
  EXPECT_FALSE(sorted_last->IsOrderedBy({key}, {true}, {}));
  // Defaulted keys keep the legacy behavior: bare and default requests match.
  Plan sorted_default = std::make_shared<SortPlan>(
      std::make_shared<FullScanPlan>(*table, *stats),
      std::vector<SortKey>{{key, true, std::nullopt}});
  EXPECT_TRUE(sorted_default->IsOrderedBy({key}, {true}, {}));
  EXPECT_TRUE(
      sorted_default->IsOrderedBy({key}, {true}, {std::optional<bool>(true)}));
  EXPECT_FALSE(
      sorted_default->IsOrderedBy({key}, {true}, {std::optional<bool>(false)}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, ProjectionTranslatesAliasedOrderKeysToChildExpressions) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc1"));
  const Expression source_key = ColumnValueExp(ColumnName("Sc1.c1"));
  Plan sorted = std::make_shared<SortPlan>(
      std::make_shared<FullScanPlan>(*table, *stats),
      std::vector<SortKey>{{source_key, true, std::nullopt}});
  Plan projected = std::make_shared<ProjectionPlan>(
      sorted, std::vector<NamedExpression>{NamedExpression(
                  "$order0", ColumnValueExp(ColumnName("Sc1.c1")))});

  EXPECT_TRUE(
      projected->IsOrderedBy({ColumnValueExp(ColumnName("$order0"))}, {true}));
  EXPECT_FALSE(
      projected->IsOrderedBy({ColumnValueExp(ColumnName("$order0"))}, {false}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, ProjectionRejectsAmbiguousOrderKeys) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc1"));
  const Expression source_key = ColumnValueExp(ColumnName("Sc1.c1"));
  Plan sorted = std::make_shared<SortPlan>(
      std::make_shared<FullScanPlan>(*table, *stats),
      std::vector<SortKey>{{source_key, true, std::nullopt}});
  Plan projected = std::make_shared<ProjectionPlan>(
      sorted, std::vector<NamedExpression>{
                  NamedExpression("duplicate", source_key),
                  NamedExpression("duplicate", ColumnValueExp("Sc1.c2")),
                  NamedExpression("unique", source_key)});
  const Expression duplicate = ColumnValueExp("duplicate");
  const Expression unique = ColumnValueExp("unique");
  EXPECT_FALSE(projected->IsOrderedBy({duplicate}, {true}));
  EXPECT_FALSE(projected->IsOrderedBy({duplicate}, {true}, {std::nullopt}));
  EXPECT_TRUE(projected->IsOrderedBy({unique}, {true}));
  EXPECT_TRUE(projected->IsOrderedBy({unique}, {true}, {std::nullopt}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, CompositeIndexRangeUsesTrailingKeyWithDampedCorrelation) {
  auto ctx = rs_->BeginContext();
  const Schema schema("composite_range",
                      {Column("group_id", ValueType::kInt64),
                       Column("sequence_id", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(ctx, schema));
  for (int64_t i = 0; i < 1000; ++i) {
    ASSERT_SUCCESS(
        table.Insert(ctx.txn_, Row({Value(i % 10), Value(i)})).GetStatus());
  }
  ASSERT_SUCCESS(table.CreateIndex(
      ctx.txn_,
      IndexSchema("composite_range_idx", {0, 1}, {}, IndexMode::kNonUnique)));
  TableStatistics statistics(schema);
  ASSERT_SUCCESS(statistics.Update(ctx.txn_, table));
  const Index& index = table.GetIndex(0);
  const Expression predicate = BinaryExpressionExp(
      BinaryExpressionExp(
          ColumnValueExp(ColumnName("composite_range.group_id")),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          ColumnValueExp(ColumnName("composite_range.sequence_id")),
          BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(Value(int64_t{20}))));
  IndexScanPlan scan(table, index, statistics,
                     {Value(int64_t{1}), Value(int64_t{20})},
                     {Value(int64_t{1}), Value(int64_t{30})}, true, predicate);
  IndexOnlyScanPlan index_only(
      table, index, statistics, {Value(int64_t{1}), Value(int64_t{20})},
      {Value(int64_t{1}), Value(int64_t{30})}, true, predicate);
  EXPECT_LT(scan.EmitRowCount(), 100U);
  EXPECT_GT(scan.EmitRowCount(), 10U);
  EXPECT_EQ(scan.EmitRowCount(), index_only.EmitRowCount());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, AuditAffineOrderingRejectsMultiplierOverflow) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc2"));
  IndexScanPlan scan(*table, table->GetIndex(0), *stats, {}, {}, true, nullptr,
                     {ColumnName("Sc2.d1")});
  const auto factor = ConstantValueExp(Value(INT64_MAX));
  const auto key = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("Sc2.d1"), BinaryOperation::kMultiply,
                          factor),
      BinaryOperation::kMultiply, factor);
  EXPECT_FALSE(scan.IsOrderedBy({key}, {true}));
}

TEST_F(PlanTest, IndexOnlyScanRejectsOrderWithTrailingDoubleKey) {
  auto ctx = rs_->BeginContext();
  const Schema schema("trailing_double", {Column("a", ValueType::kInt64),
                                          Column("b", ValueType::kInt64),
                                          Column("c", ValueType::kDouble)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(ctx, schema));
  ASSERT_SUCCESS(table.CreateIndex(
      ctx.txn_, IndexSchema("abc_idx", {0, 1, 2}, {}, IndexMode::kNonUnique)));
  TableStatistics stats(schema);
  const ColumnName b("trailing_double.b");
  const ColumnName c("trailing_double.c");
  IndexOnlyScanPlan scan(table, table.GetIndex(0), stats, {Value(1)},
                         {Value(1)}, true, nullptr, {b, c});
  EXPECT_TRUE(scan.IsOrderedBy({ColumnValueExp(b)}, {true}));
  EXPECT_FALSE(
      scan.IsOrderedBy({ColumnValueExp(b), ColumnValueExp(c)}, {true, true}));
  EXPECT_FALSE(scan.IsOrderedBy({ColumnValueExp(b), ColumnValueExp(c)},
                                {true, true}, {true, true}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, DoubleKeyIndexDoesNotAdvertiseNaNIncompatibleOrder) {
  auto ctx = rs_->BeginContext();
  const Schema schema("double_key", {Column("f", ValueType::kDouble)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(ctx, schema));
  for (const double d : {1.0, 2.0, std::numeric_limits<double>::quiet_NaN()}) {
    ASSERT_SUCCESS(table.Insert(ctx.txn_, Row({Value(d)})).GetStatus());
  }
  ASSERT_SUCCESS(table.CreateIndex(
      ctx.txn_, IndexSchema("f_idx", {0}, {}, IndexMode::kUnique)));
  TableStatistics statistics(schema);
  ASSERT_SUCCESS(statistics.Update(ctx.txn_, table));
  const Index& index = table.GetIndex(0);
  const ColumnName key("double_key.f");
  const Expression order_key = ColumnValueExp(key);

  // Statistics show a NaN in the column; an unbounded scan may visit it, and
  // memcomparable encodes it above every number, so byte order != ORDER BY.
  IndexScanPlan unbounded(table, index, statistics, {}, {}, true, nullptr,
                          {key});
  EXPECT_FALSE(unbounded.IsOrderedBy({order_key}, {true}));
  EXPECT_FALSE(
      unbounded.IsOrderedBy({order_key}, {true}, {std::optional<bool>(true)}));

  // A finite upper bound excludes NaN, so the index order is reusable.
  IndexScanPlan bounded(table, index, statistics, {}, {Value(2.0)}, true,
                        nullptr, {key});
  EXPECT_TRUE(bounded.IsOrderedBy({order_key}, {true}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, AuditLeadingRangeIndexOnlyUsesUndampedSelectivity) {
  auto ctx = rs_->BeginContext();
  const Schema schema("composite_range",
                      {Column("group_id", ValueType::kInt64),
                       Column("sequence_id", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(ctx, schema));
  for (int64_t i = 0; i < 1000; ++i) {
    ASSERT_SUCCESS(
        table.Insert(ctx.txn_, Row({Value(i % 10), Value(i)})).GetStatus());
  }
  ASSERT_SUCCESS(table.CreateIndex(
      ctx.txn_,
      IndexSchema("composite_range_idx", {0, 1}, {}, IndexMode::kNonUnique)));
  TableStatistics statistics(schema);
  ASSERT_SUCCESS(statistics.Update(ctx.txn_, table));
  const Index& index = table.GetIndex(0);
  const Expression predicate = BinaryExpressionExp(
      BinaryExpressionExp(
          ColumnValueExp(ColumnName("composite_range.group_id")),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          ColumnValueExp(ColumnName("composite_range.sequence_id")),
          BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(Value(int64_t{20}))));
  IndexScanPlan scan(table, index, statistics, {Value(int64_t{1})},
                     {Value(int64_t{2})}, true, predicate);
  IndexOnlyScanPlan index_only(table, index, statistics, {Value(int64_t{1})},
                               {Value(int64_t{2})}, true, predicate);
  EXPECT_LT(scan.EmitRowCount(), 500U);
  EXPECT_GT(scan.EmitRowCount(), 10U);
  EXPECT_EQ(scan.EmitRowCount(), index_only.EmitRowCount());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, DistinctPlansEstimateProjectedNdv) {
  auto ctx = rs_->BeginContext();
  const Schema schema("cardinality_distinct",
                      {Column("group_id", ValueType::kInt64),
                       Column("payload", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(ctx, schema));
  for (int64_t i = 0; i < 100; ++i) {
    ASSERT_SUCCESS(
        table.Insert(ctx.txn_, Row({Value(i % 10), Value(i)})).GetStatus());
  }
  TableStatistics statistics(schema);
  ASSERT_SUCCESS(statistics.Update(ctx.txn_, table));
  Plan scan = std::make_shared<FullScanPlan>(table, statistics);
  Plan projection = std::make_shared<ProjectionPlan>(
      scan, std::vector<NamedExpression>{NamedExpression(
                "group_id", ColumnValueExp(ColumnName("cardinality_distinct",
                                                      "group_id")))});
  DistinctPlan distinct(projection);
  SortDistinctPlan sort_distinct(projection);
  EXPECT_EQ(distinct.EmitRowCount(), 10U);
  EXPECT_EQ(sort_distinct.EmitRowCount(), 10U);
  EXPECT_EQ(distinct.GetStats().Rows(), 10U);
  EXPECT_EQ(sort_distinct.GetStats().Rows(), 10U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, DistinctOnEstimatesKeyNdv) {
  auto ctx = rs_->BeginContext();
  const Schema schema("cardinality_distinct_on",
                      {Column("group_id", ValueType::kInt64),
                       Column("payload", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(ctx, schema));
  for (int64_t i = 0; i < 100; ++i) {
    ASSERT_SUCCESS(
        table.Insert(ctx.txn_, Row({Value(i % 10), Value(i)})).GetStatus());
  }
  TableStatistics statistics(schema);
  ASSERT_SUCCESS(statistics.Update(ctx.txn_, table));
  Plan scan = std::make_shared<FullScanPlan>(table, statistics);

  DistinctPlan plain(scan);
  DistinctPlan distinct_on(
      scan,
      {ColumnValueExp(ColumnName("cardinality_distinct_on", "group_id"))});

  EXPECT_EQ(plain.EmitRowCount(), 100U);
  EXPECT_EQ(distinct_on.EmitRowCount(), 10U);
  EXPECT_EQ(distinct_on.GetStats().Rows(), 10U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, DistinctPlanUsesHashExecutorAndPreservesOrderingMetadata) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Sc1"));
  Plan child(new FullScanPlan(*table, *stats));
  Plan distinct(new DistinctPlan(child));

  EXPECT_EQ(distinct->EmitRowCount(), child->EmitRowCount());
  EXPECT_FALSE(
      distinct->IsOrderedBy({ColumnValueExp(ColumnName("Sc1.c1"))}, {true}));
  EXPECT_EQ(distinct->ToString(), "HashDistinct");

  Executor executor = distinct->EmitExecutor(ctx);
  Row row;
  size_t count = 0;
  while (executor->Next(&row, nullptr)) {
    ++count;
  }
  EXPECT_EQ(count, 6U);
}

TEST_F(PlanTest, ProductCrossJoinAccessors) {
  // Arrange -- begin context, get Sc1 and Sc2 tables
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl1_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl1 = tbl1_or.Value();
  const auto tbl2_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl2_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl2 = tbl2_or.Value();
  TableStatistics ts((Schema()));
  auto left = std::make_shared<FullScanPlan>(*tbl1, ts);
  auto right = std::make_shared<FullScanPlan>(*tbl2, ts);

  // Act -- construct a cross-join ProductPlan and query its accessors
  Plan prop(new ProductPlan(left, right));

  // Assert -- schema is the concatenation and costs reflect the cross join
  EXPECT_EQ(prop->GetSchema().ColumnCount(), 7);
  EXPECT_NE(prop->ToString().find("Cross Join"), std::string::npos);
  EXPECT_EQ(prop->EmitRowCount(), left->EmitRowCount() * right->EmitRowCount());
  EXPECT_EQ(prop->AccessRowCount(),
            left->AccessRowCount() +
                (1 + left->EmitRowCount() * right->AccessRowCount()));
  EXPECT_EQ(prop->ScanSource(), nullptr);
  std::ostringstream oss;
  prop->Dump(oss, 0);
  EXPECT_NE(oss.str().find("Cross Join"), std::string::npos);
}

TEST_F(PlanTest, ProductHashJoinAccessors) {
  // Arrange -- begin context, get Sc1 and Sc2 tables
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl1_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl1 = tbl1_or.Value();
  const auto tbl2_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl2_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl2 = tbl2_or.Value();
  TableStatistics ts((Schema()));
  auto left = std::make_shared<FullScanPlan>(*tbl1, ts);
  auto right = std::make_shared<FullScanPlan>(*tbl2, ts);

  // Act -- construct a hash-join ProductPlan and query its accessors
  Plan prop(new ProductPlan(left, {ColumnName("Sc1.c1")}, right,
                            {ColumnName("Sc2.d1")}));

  // Assert -- costs and rendered join keys are correct
  EXPECT_EQ(prop->GetSchema().ColumnCount(), 7);
  EXPECT_NE(prop->ToString().find("Hash Join"), std::string::npos);
  EXPECT_NE(prop->ToString().find("left:{Sc1.c1}"), std::string::npos);
  EXPECT_NE(prop->ToString().find("right:{Sc2.d1}"), std::string::npos);
  EXPECT_EQ(prop->EmitRowCount(),
            std::min(left->EmitRowCount(), right->EmitRowCount()));
  EXPECT_EQ(prop->AccessRowCount(),
            left->AccessRowCount() + right->AccessRowCount());
  std::ostringstream oss;
  prop->Dump(oss, 0);
  EXPECT_NE(oss.str().find("right:{Sc2.d1}"), std::string::npos);
}

TEST_F(PlanTest, JoinPlansPreserveExplicitManyToManyCardinality) {
  const Schema left_schema("l", {Column("id", ValueType::kInt64)});
  const Schema right_schema("r", {Column("id", ValueType::kInt64)});
  std::vector<Row> left_rows;
  left_rows.reserve(10);
  std::vector<Row> right_rows;
  right_rows.reserve(10);
  for (int64_t i = 0; i < 10; ++i) {
    left_rows.push_back(Row({Value(i % 2)}));
    right_rows.push_back(Row({Value(i % 2)}));
  }
  Plan left = std::make_shared<ValuesPlan>(left_schema, left_rows);
  Plan right = std::make_shared<ValuesPlan>(right_schema, right_rows);

  Plan hash(new ProductPlan(left, {ColumnName("l.id")}, right,
                            {ColumnName("r.id")}, HashJoinMode::kInMemory,
                            static_cast<size_t>(100)));
  EXPECT_EQ(hash->EmitRowCount(), 100U);
  EXPECT_EQ(hash->GetStats().Rows(), 100U);

  Plan merge(new MergeJoinPlan(left, {ColumnName("l.id")}, right,
                               {ColumnName("r.id")}, JoinKind{}, Expression(),
                               static_cast<size_t>(100)));
  EXPECT_EQ(merge->EmitRowCount(), 100U);
  EXPECT_EQ(merge->GetStats().Rows(), 100U);
}

TEST_F(PlanTest, MergeJoinPlanChecksChildrenBeforeDereferencing) {
  // The initializer list reads child schemas/stats before the constructor
  // body, so a null child used to segfault instead of failing the CHECK.
  EXPECT_DEATH(MergeJoinPlan(nullptr, {ColumnName("l.id")}, nullptr,
                             {ColumnName("r.id")}, JoinKind{}, Expression()),
               "non-null children");
}

TEST_F(PlanTest, MergeJoinPlanCarriesSortedKeyContractAndOutputSchema) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, ctx.GetTable("Sc2"));
  TableStatistics ts((Schema()));
  auto left_scan = std::make_shared<FullScanPlan>(*tbl1, ts);
  auto left = std::make_shared<SortPlan>(
      left_scan, std::vector<SortKey>{{ColumnValueExp(ColumnName("Sc1.c1")),
                                       true, std::nullopt}});
  auto right = std::make_shared<FullScanPlan>(*tbl2, ts);

  Plan plan(new MergeJoinPlan(left, {ColumnName("Sc1.c1")}, right,
                              {ColumnName("Sc2.d1")}));
  EXPECT_EQ(plan->GetSchema().ColumnCount(), 7U);
  EXPECT_EQ(plan->EmitRowCount(),
            std::min(left->EmitRowCount(), right->EmitRowCount()));
  EXPECT_TRUE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc1.c1"))}, {true}));
  EXPECT_FALSE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {true}));
  EXPECT_NE(plan->ToString().find("MergeJoin"), std::string::npos);
  std::ostringstream dump;
  plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("keys=1"), std::string::npos);
}

TEST_F(PlanTest, MergeJoinPlanSupportsDescAndNullSafeContract) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, ctx.GetTable("Sc2"));
  TableStatistics ts((Schema()));
  auto left_scan = std::make_shared<FullScanPlan>(*tbl1, ts);
  auto left_desc = std::make_shared<SortPlan>(
      left_scan, std::vector<SortKey>{
                     {ColumnValueExp(ColumnName("Sc1.c1")), false, false}});
  auto left_mixed = std::make_shared<SortPlan>(
      left_scan,
      std::vector<SortKey>{{ColumnValueExp(ColumnName("Sc1.c1")), false, false},
                           {ColumnValueExp(ColumnName("Sc1.c2")), true, true}});
  auto right = std::make_shared<FullScanPlan>(*tbl2, ts);

  MergeJoinPlan desc_mj(left_desc, {ColumnName("Sc1.c1")}, right,
                        {ColumnName("Sc2.d1")}, JoinKind::kInner, Expression(),
                        std::nullopt, std::nullopt, std::nullopt, false, false,
                        {true}, {false});
  MergeJoinPlan mixed_mj(
      left_mixed, {ColumnName("Sc1.c1"), ColumnName("Sc1.c2")}, right,
      {ColumnName("Sc2.d1"), ColumnName("Sc2.d3")}, JoinKind::kLeftOuter,
      Expression(), std::nullopt, std::nullopt, std::nullopt, false, false,
      {true, false}, {false, true});

  EXPECT_EQ(desc_mj.KeyNullSafe(), (std::vector<bool>{true}));
  EXPECT_EQ(desc_mj.KeyAscending(), (std::vector<bool>{false}));
  EXPECT_FALSE(desc_mj.IsKeyAscending(0));
  EXPECT_TRUE(desc_mj.IsOrderedBy({ColumnValueExp(ColumnName("Sc1.c1"))},
                                  {false}, {false}));
  EXPECT_FALSE(desc_mj.IsOrderedBy({ColumnValueExp(ColumnName("Sc1.c1"))},
                                   {true}, {true}));
  EXPECT_NE(desc_mj.ToString().find("desc"), std::string::npos);
  EXPECT_NE(desc_mj.ToString().find("null_safe"), std::string::npos);
  EXPECT_TRUE(mixed_mj.IsOrderedBy({ColumnValueExp(ColumnName("Sc1.c1")),
                                    ColumnValueExp(ColumnName("Sc1.c2"))},
                                   {false, true}, {false, true}));
  EXPECT_FALSE(mixed_mj.IsOrderedBy({ColumnValueExp(ColumnName("Sc1.c1")),
                                     ColumnValueExp(ColumnName("Sc1.c2"))},
                                    {false, false}, {false, false}));
  EXPECT_NE(mixed_mj.ToString().find("dirs=[DESC,ASC]"), std::string::npos);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(PlanTest, MergeSemiAndAntiJoinPlansExposeProbeSchema) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, left_table,
                        ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right_table,
                        ctx.GetTable("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, left_stats,
                        ctx.GetStats("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, right_stats,
                        ctx.GetStats("Sc2"));
  Plan left = std::make_shared<FullScanPlan>(*left_table, *left_stats);
  Plan right = std::make_shared<FullScanPlan>(*right_table, *right_stats);

  MergeJoinPlan semi(left, {ColumnName("Sc1.c1")}, right,
                     {ColumnName("Sc2.d1")}, SemiJoinKind());
  MergeJoinPlan anti(left, {ColumnName("Sc1.c1")}, right,
                     {ColumnName("Sc2.d1")}, AntiJoinKind());
  EXPECT_EQ(semi.GetSchema().ColumnCount(), left->GetSchema().ColumnCount());
  EXPECT_EQ(anti.GetSchema().ColumnCount(), left->GetSchema().ColumnCount());
  EXPECT_EQ(semi.Kind(), SemiJoinKind());
  EXPECT_EQ(anti.Kind(), AntiJoinKind());
  EXPECT_NE(semi.ToString().find("MergeSemiJoin"), std::string::npos);
  EXPECT_NE(anti.ToString().find("MergeAntiJoin"), std::string::npos);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(PlanTest, ProductSemiAndAntiJoinPreserveProbeSchemaAndCardinalityBound) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, ctx.GetTable("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ts1,
                        ctx.GetStats("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ts2,
                        ctx.GetStats("Sc2"));
  auto left = std::make_shared<FullScanPlan>(*tbl1, *ts1);
  auto right = std::make_shared<FullScanPlan>(*tbl2, *ts2);

  Plan semi(new ProductPlan(left, {ColumnName("Sc1.c1")}, right,
                            {ColumnName("Sc2.d1")}, SemiJoinKind()));
  Plan anti(new ProductPlan(left, {ColumnName("Sc1.c1")}, right,
                            {ColumnName("Sc2.d1")}, AntiJoinKind()));

  EXPECT_EQ(semi->GetSchema().ColumnCount(), left->GetSchema().ColumnCount());
  EXPECT_EQ(anti->GetSchema().ColumnCount(), left->GetSchema().ColumnCount());
  EXPECT_EQ(semi->EmitRowCount(),
            std::min(left->EmitRowCount(), right->EmitRowCount()));
  EXPECT_EQ(anti->EmitRowCount(), left->EmitRowCount());
  EXPECT_NE(semi->ToString().find("Semi Join"), std::string::npos);
  EXPECT_NE(anti->ToString().find("Anti Join"), std::string::npos);
}

TEST_F(PlanTest, ProductOuterJoinPreservesBothSchemasAndOuterCardinalityBound) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, ctx.GetTable("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ts1,
                        ctx.GetStats("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ts2,
                        ctx.GetStats("Sc2"));
  auto left = std::make_shared<FullScanPlan>(*tbl1, *ts1);
  auto right = std::make_shared<FullScanPlan>(*tbl2, *ts2);

  Plan left_outer(new ProductPlan(left, {ColumnName("Sc1.c1")}, right,
                                  {ColumnName("Sc2.d1")}, LeftOuterJoinKind()));
  Plan right_outer(new ProductPlan(left, {ColumnName("Sc1.c1")}, right,
                                   {ColumnName("Sc2.d1")},
                                   RightOuterJoinKind()));
  Plan full_outer(new ProductPlan(left, {ColumnName("Sc1.c1")}, right,
                                  {ColumnName("Sc2.d1")}, FullOuterJoinKind()));

  const size_t left_rows = left->EmitRowCount();
  const size_t right_rows = right->EmitRowCount();
  const size_t cross_rows = left_rows * right_rows;
  for (const Plan& plan : {left_outer, right_outer, full_outer}) {
    EXPECT_EQ(
        plan->GetSchema().ColumnCount(),
        left->GetSchema().ColumnCount() + right->GetSchema().ColumnCount());
    EXPECT_GE(plan->EmitRowCount(), std::max(left_rows, right_rows));
    EXPECT_GE(plan->EmitRowCount(), cross_rows);
  }
  EXPECT_NE(left_outer->ToString().find("Left Outer Join"), std::string::npos);
  EXPECT_NE(right_outer->ToString().find("Right Outer Join"),
            std::string::npos);
  EXPECT_NE(full_outer->ToString().find("Full Outer Join"), std::string::npos);
}

TEST_F(PlanTest, ProductHybridHashJoinPreferredUnderTinyBudget) {
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl1_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl1 = tbl1_or.Value();
  const auto tbl2_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl2_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl2 = tbl2_or.Value();
  // Non-zero row estimates so hash-join costing sees a real build footprint.
  TableStatistics left_ts((Schema()));
  TableStatistics right_ts((Schema()));
  left_ts = left_ts.ScaleToRows(10'000);
  right_ts = right_ts.ScaleToRows(10'000);
  auto left = std::make_shared<FullScanPlan>(*tbl1, left_ts);
  auto right = std::make_shared<FullScanPlan>(*tbl2, right_ts);

  QueryMemoryBudget::Global().ResetForTest(static_cast<size_t>(64) *
                                           static_cast<size_t>(1024));
  Plan in_memory(new ProductPlan(left, {ColumnName("Sc1.c1")}, right,
                                 {ColumnName("Sc2.d1")},
                                 HashJoinMode::kInMemory));
  Plan hybrid(new ProductPlan(left, {ColumnName("Sc1.c1")}, right,
                              {ColumnName("Sc2.d1")}, HashJoinMode::kHybrid));
  EXPECT_GT(in_memory->AccessRowCount(), hybrid->AccessRowCount());
  EXPECT_NE(hybrid->ToString().find("Hybrid Hash Join"), std::string::npos);
  QueryMemoryBudget::Global().ResetForTest(0);
}

TEST_F(PlanTest, ProductIndexJoinAccessors) {
  // Arrange -- begin context, get Sc1 and Sc2 tables and the Sc2PK index
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl1_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl1 = tbl1_or.Value();
  const auto tbl2_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl2_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl2 = tbl2_or.Value();
  const auto ts2_or = (ctx.GetStats("Sc2"));
  ASSERT_EQ(ts2_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts2 = ts2_or.Value();
  TableStatistics ts((Schema()));
  auto left = std::make_shared<FullScanPlan>(*tbl1, ts);

  // Act -- construct an index-join ProductPlan and query its accessors
  Plan prop(new ProductPlan(left, {ColumnName("Sc1.c1")}, *tbl2,
                            tbl2->GetIndex(0), {ColumnName("Sc2.d1")}, *ts2));

  // Assert -- index join cost model and rendered keys are correct
  EXPECT_EQ(prop->EmitRowCount(), std::min(left->EmitRowCount(), ts2->Rows()));
  EXPECT_EQ(prop->AccessRowCount(), left->AccessRowCount() * 3);
  EXPECT_NE(prop->ToString().find("left:{Sc1.c1}"), std::string::npos);
  EXPECT_NE(prop->ToString().find("right:{Sc2.d1}"), std::string::npos);
  std::ostringstream oss;
  prop->Dump(oss, 0);
  EXPECT_NE(oss.str().find("left:{Sc1.c1}"), std::string::npos);
}

TEST_F(PlanTest, NullSafeIndexJoinShapeFallsBackToHashJoin) {
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = ctx.GetTable("Sc1");
  const auto tbl2_or = ctx.GetTable("Sc2");
  const auto stats2_or = ctx.GetStats("Sc2");
  ASSERT_TRUE(tbl1_or.HasValue());
  ASSERT_TRUE(tbl2_or.HasValue());
  ASSERT_TRUE(stats2_or.HasValue());
  Plan prop(new ProductPlan(
      std::make_shared<FullScanPlan>(
          *tbl1_or.Value(), TableStatistics(tbl1_or.Value()->GetSchema())),
      {ColumnName("Sc1.c1")}, *tbl2_or.Value(), tbl2_or.Value()->GetIndex(0),
      {ColumnName("Sc2.d1")}, *stats2_or.Value()));
  dynamic_cast<ProductPlan&>(*prop).SetJoinNotes(
      {true},
      Expression());  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
  Executor executor = prop->EmitExecutor(ctx);
  std::ostringstream dump;
  executor->Dump(dump, 0);
  EXPECT_EQ(dump.str().find("IndexJoin"), std::string::npos) << dump.str();
  EXPECT_EQ(dump.str().find("LookupJoin"), std::string::npos) << dump.str();
  EXPECT_NE(dump.str().find("HashJoin"), std::string::npos) << dump.str();
}

// The index nested-loop probe is derived in the INDEX's key order, not in the
// order the equi-join lists its keys. This is what makes a composite index
// usable when only some of its key columns are join keys: the seek key has to
// be a prefix of the stored key image, and the join's own key order need not be
// one.
TEST_F(PlanTest, LookupProbeDerivesPrefixInIndexKeyOrder) {
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = ctx.GetTable("Sc1");
  const auto stats2_or = ctx.GetStats("Sc2");
  ASSERT_TRUE(tbl1_or.HasValue());
  ASSERT_TRUE(stats2_or.HasValue());
  ASSERT_EQ(rs_->CreateIndex(
                ctx, "Sc2",
                IndexSchema("Sc2D1D4", {0, 3}, {}, IndexMode::kNonUnique)),
            Status::kSuccess);
  const auto reloaded = ctx.GetTable("Sc2");
  ASSERT_TRUE(reloaded.HasValue());
  ASSERT_EQ(reloaded.Value()->IndexCount(), 2U);
  const TableStatistics left_stats(tbl1_or.Value()->GetSchema());
  // The join lists (d4, d1) -- the reverse of the (d1, d4) index key order --
  // and adds c2 = d3, which is no index key column at all.
  Plan plan(new ProductPlan(
      std::make_shared<FullScanPlan>(*tbl1_or.Value(), left_stats),
      {ColumnName("Sc1.c3"), ColumnName("Sc1.c1"), ColumnName("Sc1.c2")},
      *reloaded.Value(), reloaded.Value()->GetIndex(1),
      {ColumnName("Sc2.d4"), ColumnName("Sc2.d1"), ColumnName("Sc2.d3")},
      *stats2_or.Value()));
  auto& product = dynamic_cast<ProductPlan&>(
      *plan);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
  const std::optional<LookupSeek>& probe = product.Lookup();
  ASSERT_TRUE(probe.has_value());
  assert(probe.has_value());
  // Both index key columns are pinned, so the probe covers the complete key --
  // walked in index order, with each column paired to the join key that pins
  // it.
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  ASSERT_EQ(probe->right_columns.size(), 2U);
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(probe->right_columns[0], ColumnName("Sc2.d1"));
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(probe->left_columns[0], ColumnName("Sc1.c1"));
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(probe->right_columns[1], ColumnName("Sc2.d4"));
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(probe->left_columns[1], ColumnName("Sc1.c3"));
  // d3 is not an index key column, so it never enters the probe: the
  // `c2 = d3` conjunct is the residual predicate's business.
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_EQ(probe->range_position, std::nullopt);
  EXPECT_NE(product.ToString().find("probe:{Sc2.d1, Sc2.d4}"),
            std::string::npos)
      << product.ToString();

  // A range needs a position to land on, and the complete key is already
  // pinned, so there is none left.
  EXPECT_FALSE(product.SetLookupRange(2, ColumnName("Sc1.c1"),
                                      ColumnName("Sc2.d2"),
                                      BinaryOperation::kLessThan));
  EXPECT_EQ(SeekOf(product.Lookup()).range_position, std::nullopt);
}

TEST_F(PlanTest, LookupRangeAcceptsOnlyInt64AndDate) {
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = ctx.GetTable("Sc1");
  const auto stats2_or = ctx.GetStats("Sc2");
  ASSERT_TRUE(tbl1_or.HasValue());
  ASSERT_TRUE(stats2_or.HasValue());
  ASSERT_EQ(rs_->CreateIndex(
                ctx, "Sc2",
                IndexSchema("Sc2D1D4", {0, 3}, {}, IndexMode::kNonUnique)),
            Status::kSuccess);
  const auto reloaded = ctx.GetTable("Sc2");
  ASSERT_TRUE(reloaded.HasValue());
  ASSERT_EQ(reloaded.Value()->IndexCount(), 2U);
  const TableStatistics left_stats(tbl1_or.Value()->GetSchema());
  // Prefix (d1); the next index key column is the INT64 d4.
  Plan plan(new ProductPlan(
      std::make_shared<FullScanPlan>(*tbl1_or.Value(), left_stats),
      {ColumnName("Sc1.c1"), ColumnName("Sc1.c2")}, *reloaded.Value(),
      reloaded.Value()->GetIndex(1),
      {ColumnName("Sc2.d1"), ColumnName("Sc2.d3")}, *stats2_or.Value()));
  auto& product = dynamic_cast<ProductPlan&>(
      *plan);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
  ASSERT_EQ(SeekOf(product.Lookup()).right_columns.size(), 1U);
  // The bound has to land on the index key column at that offset; d3 is a
  // plain column of the table, so a bound there cannot order the seek.
  EXPECT_FALSE(product.SetLookupRange(1, ColumnName("Sc1.c2"),
                                      ColumnName("Sc2.d3"),
                                      BinaryOperation::kLessThan));
  // ... and the operands must share a type, or the per-row re-check could not
  // decide the comparison (c3 is DOUBLE, d4 is INT64).
  EXPECT_FALSE(product.SetLookupRange(1, ColumnName("Sc1.c3"),
                                      ColumnName("Sc2.d4"),
                                      BinaryOperation::kLessThan));
  EXPECT_EQ(SeekOf(product.Lookup()).range_position, std::nullopt);
  // INT64 on both sides: adopted, and the position is now occupied.
  EXPECT_TRUE(product.SetLookupRange(1, ColumnName("Sc1.c1"),
                                     ColumnName("Sc2.d4"),
                                     BinaryOperation::kLessThanEquals));
  ASSERT_EQ(SeekOf(product.Lookup()).range_position, 1U);
  EXPECT_EQ(SeekOf(product.Lookup()).left_columns[1], ColumnName("Sc1.c1"));
  EXPECT_EQ(SeekOf(product.Lookup()).right_columns[1], ColumnName("Sc2.d4"));
  EXPECT_EQ(SeekOf(product.Lookup()).range_operation,
            BinaryOperation::kLessThanEquals);
  EXPECT_EQ(SeekOf(product.Lookup()).right_columns.size(), 2U);
  EXPECT_NE(product.ToString().find("probe:{Sc2.d1, Sc1.c1 >= Sc2.d4}"),
            std::string::npos)
      << product.ToString();
  // The opposite side is the interval's other end: a lower bound joins the
  // upper one and the probe becomes an interval.  The rendered form reads
  // `lower < key <= upper`.
  EXPECT_TRUE(product.SetLookupRange(1, ColumnName("Sc1.c1"),
                                     ColumnName("Sc2.d4"),
                                     BinaryOperation::kGreaterThan));
  EXPECT_EQ(SeekOf(product.Lookup()).second_range_left_column,
            ColumnName("Sc1.c1"));
  EXPECT_EQ(SeekOf(product.Lookup()).second_range_operation,
            BinaryOperation::kGreaterThan);
  EXPECT_NE(
      product.ToString().find("probe:{Sc2.d1, Sc1.c1 < Sc2.d4 <= Sc1.c1}"),
      std::string::npos)
      << product.ToString();
  // A same-side second bound does not narrow the interval and stays a
  // residual; a third bound has nowhere to go either.
  EXPECT_FALSE(product.SetLookupRange(1, ColumnName("Sc1.c1"),
                                      ColumnName("Sc2.d4"),
                                      BinaryOperation::kLessThan));
  EXPECT_FALSE(product.SetLookupRange(2, ColumnName("Sc1.c1"),
                                      ColumnName("Sc2.d4"),
                                      BinaryOperation::kGreaterThan));
  EXPECT_EQ(SeekOf(product.Lookup()).range_position, 1U);
  EXPECT_EQ(SeekOf(product.Lookup()).right_columns.size(), 2U);
  EXPECT_EQ(SeekOf(product.Lookup()).range_operation,
            BinaryOperation::kLessThanEquals);
}

TEST_F(PlanTest, LookupRangeRejectsNonWhitelistedKeyColumnType) {
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = ctx.GetTable("Sc1");
  const auto stats2_or = ctx.GetStats("Sc2");
  ASSERT_TRUE(tbl1_or.HasValue());
  ASSERT_TRUE(stats2_or.HasValue());
  // A composite index whose second key column is the VARCHAR d3.
  ASSERT_EQ(rs_->CreateIndex(
                ctx, "Sc2",
                IndexSchema("Sc2D1D3", {0, 2}, {}, IndexMode::kNonUnique)),
            Status::kSuccess);
  const auto reloaded = ctx.GetTable("Sc2");
  ASSERT_TRUE(reloaded.HasValue());
  ASSERT_EQ(reloaded.Value()->IndexCount(), 2U);
  const TableStatistics left_stats(tbl1_or.Value()->GetSchema());
  // Only d1 is a join key, so the prefix stops there and the first unpinned
  // index key column is the VARCHAR d3.
  Plan plan(new ProductPlan(
      std::make_shared<FullScanPlan>(*tbl1_or.Value(), left_stats),
      {ColumnName("Sc1.c1"), ColumnName("Sc1.c3")}, *reloaded.Value(),
      reloaded.Value()->GetIndex(1),
      {ColumnName("Sc2.d1"), ColumnName("Sc2.d4")}, *stats2_or.Value()));
  auto& product = dynamic_cast<ProductPlan&>(
      *plan);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
  ASSERT_EQ(SeekOf(product.Lookup()).right_columns.size(), 1U);
  // d3 is the right index key column at that offset and both operands are
  // VARCHAR, but
  // VARCHAR is outside the range whitelist: its memcomparable encoding has no
  // collation contract, so the comparison could order rows outside the seek.
  EXPECT_FALSE(SupportsLookupRangeType(ValueType::kVarChar));
  EXPECT_FALSE(product.SetLookupRange(1, ColumnName("Sc1.c2"),
                                      ColumnName("Sc2.d3"),
                                      BinaryOperation::kLessThan));
  EXPECT_EQ(SeekOf(product.Lookup()).range_position, std::nullopt);
  EXPECT_EQ(SeekOf(product.Lookup()).right_columns.size(), 1U);
  EXPECT_TRUE(SupportsLookupRangeType(ValueType::kInt64));
  EXPECT_TRUE(SupportsLookupRangeType(ValueType::kDate));
}

TEST_F(PlanTest, LookupSeekIsAbsentWithoutALeadingKeyJoinColumn) {
  auto ctx = rs_->BeginContext();
  const auto tbl1_or = ctx.GetTable("Sc1");
  const auto tbl2_or = ctx.GetTable("Sc2");
  const auto stats2_or = ctx.GetStats("Sc2");
  ASSERT_TRUE(tbl1_or.HasValue());
  ASSERT_TRUE(tbl2_or.HasValue());
  ASSERT_TRUE(stats2_or.HasValue());
  const TableStatistics left_stats(tbl1_or.Value()->GetSchema());
  // The only index is Sc2PK on d1; joining on d4 offers no point lookup, so the
  // factory must fall back to the hash join over a full scan.
  Plan plan(new ProductPlan(
      std::make_shared<FullScanPlan>(*tbl1_or.Value(), left_stats),
      {ColumnName("Sc1.c3")}, *tbl2_or.Value(), tbl2_or.Value()->GetIndex(0),
      {ColumnName("Sc2.d4")}, *stats2_or.Value()));
  EXPECT_EQ(
      dynamic_cast<ProductPlan&>(*plan).Lookup(),
      std::nullopt);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
  Executor executor = plan->EmitExecutor(ctx);
  std::ostringstream dump;
  executor->Dump(dump, 0);
  EXPECT_EQ(dump.str().find("LookupJoin"), std::string::npos) << dump.str();
  EXPECT_NE(dump.str().find("HashJoin"), std::string::npos) << dump.str();
}

TEST_F(PlanTest, IndexOnlyScanPlanBasic) {
  // Arrange -- begin context, get Sc2 table and its Sc2PK index
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();

  // Act -- construct an unbounded index-only scan
  Plan plan(new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, true,
                                  nullptr));

  // Assert -- the output schema covers the indexed key and costs follow stats
  EXPECT_EQ(plan->GetSchema().ColumnCount(), 1);
  EXPECT_EQ(plan->GetSchema().GetColumn(0).Name().name, "d1");
  EXPECT_NE(plan->ToString().find("IndexOnlyScan: Sc2"), std::string::npos);
  EXPECT_NE(plan->ToString().find("Sc2PK"), std::string::npos);
  EXPECT_EQ(plan->EmitRowCount(), ts->Rows());
  EXPECT_EQ(plan->AccessRowCount(), ts->Rows());
  ASSERT_EQ(plan->GetStats().Columns(), 1U);
  EXPECT_EQ(plan->GetStats().Column(0).Distinct(), ts->Column(0).Distinct());
  std::ostringstream oss;
  plan->Dump(oss, 0);
  EXPECT_NE(oss.str().find("IndexOnlyScan: Sc2"), std::string::npos);
}

TEST_F(PlanTest, IndexOnlyScanPlanUniqueLookup) {
  // Arrange -- begin context, get Sc2 table and its unique Sc2PK index
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();

  // Act -- construct a point lookup on the unique key
  Plan plan(new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {Value(52)},
                                  {Value(52)}, true, nullptr));

  // Assert -- a unique full-key lookup emits exactly one row
  EXPECT_EQ(plan->EmitRowCount(), 1);
  EXPECT_EQ(plan->GetStats().Rows(), 1U);
  EXPECT_EQ(plan->AccessRowCount(), 1);
}

TEST_F(PlanTest, IndexOnlyScanPlanOrderedBy) {
  // Arrange -- begin context, get Sc2 table and its Sc2PK index
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();

  // Act -- construct an ascending index-only scan advertising its order
  std::vector<ColumnName> provided{ColumnName("Sc2.d1")};
  Plan plan(new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, true,
                                  nullptr, provided));

  // Assert -- order matches only for the same column and direction
  EXPECT_TRUE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {true}));
  EXPECT_FALSE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {false}));
  EXPECT_FALSE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d2"))}, {true}));
  EXPECT_FALSE(plan->IsOrderedBy({}, {true}));
  EXPECT_FALSE(plan->IsOrderedBy({nullptr}, {true}));
  EXPECT_FALSE(plan->IsOrderedBy({nullptr}, {true}, {std::nullopt}));
  EXPECT_FALSE(plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {}));
}

TEST_F(PlanTest, IndexOnlyAndSkipScanRejectStructKeyOrder) {
  auto ctx = rs_->BeginContext();
  Schema struct_schema("StructIdx", {Column("s", ValueType::kStruct),
                                     Column("v", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, struct_schema));
  ASSERT_SUCCESS(
      rs_->CreateIndex(ctx, "StructIdx", IndexSchema("StructIdxKey", {0}, {})));
  ASSERT_SUCCESS(ctx.PreCommit());

  auto read_ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        read_ctx.GetTable("StructIdx"));
  TableStatistics stats(struct_schema);
  const std::vector<ColumnName> provided{ColumnName("StructIdx.s")};
  const std::vector<Expression> req{ColumnValueExp(ColumnName("StructIdx.s"))};

  IndexOnlyScanPlan index_only(*table, table->GetIndex(0), stats, {}, {}, true,
                               nullptr, provided);
  SkipScanDistinctPlan skip_scan(
      *table, table->GetIndex(0), stats, /*ascending=*/true,
      {NamedExpression("s", ColumnValueExp(ColumnName("StructIdx.s")))},
      Schema("StructIdxOut", {Column("s", ValueType::kStruct)}));

  EXPECT_FALSE(index_only.IsOrderedBy(req, {true}));
  EXPECT_FALSE(index_only.IsOrderedBy(req, {true}, {true}));
  EXPECT_FALSE(skip_scan.IsOrderedBy(req, {true}));
  EXPECT_FALSE(skip_scan.IsOrderedBy(req, {true}, {true}));
}

// An explicit NULLS FIRST/LAST must not be mistaken for a direction check:
// a reverse scan puts NULLs last but also reverses the value order, so it
// cannot serve `ASC NULLS LAST`, and a forward scan cannot serve
// `DESC NULLS FIRST`.  IndexOnlyScanPlan used to drop the Sort for both.
TEST_F(PlanTest, IndexOnlyScanRejectsNullPlacementReversingValueOrder) {
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();

  const std::vector<Expression> key{ColumnValueExp(ColumnName("Sc2.d1"))};
  const std::vector<ColumnName> provided{ColumnName("Sc2.d1")};
  Plan forward(new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, true,
                                     nullptr, provided));
  Plan reverse(new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, false,
                                     nullptr, provided));

  // Matching NULL placement and value direction: both plans may keep order.
  EXPECT_TRUE(forward->IsOrderedBy(key, {true}, {true}));
  EXPECT_TRUE(reverse->IsOrderedBy(key, {false}, {false}));
  // NULL placement matches the scan direction while the value order does
  // not: these used to be advertised as ordered and lost the Sort.
  EXPECT_FALSE(reverse->IsOrderedBy(key, {true}, {false}));  // ASC NULLS LAST
  EXPECT_FALSE(forward->IsOrderedBy(key, {false}, {true}));  // DESC NULLS FIRST
  // The complementary mixed cases are rejected by the NULL check already.
  EXPECT_FALSE(forward->IsOrderedBy(key, {true}, {false}));
  EXPECT_FALSE(reverse->IsOrderedBy(key, {false}, {true}));
}

// A provided order name belongs to the scanned relation: a request qualified
// with a *different* relation must not match on the bare column name
// (self-join / cross-relation ORDER BY safety). IndexOnlyScanPlan previously
// compared only the bare name, so `other.d1` matched a `Sc2.d1` index order.
TEST_F(PlanTest, IndexScanPlansRejectForeignRelationQualifier) {
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();

  const std::vector<ColumnName> provided{ColumnName("Sc2.d1")};
  Plan covering(new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, true,
                                      nullptr, provided));
  Plan heap(new IndexScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, true,
                              nullptr, provided));

  for (const Plan& plan : {covering, heap}) {
    EXPECT_TRUE(
        plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {true}));
    EXPECT_TRUE(plan->IsOrderedBy({ColumnValueExp(ColumnName("d1"))}, {true}));
    EXPECT_FALSE(
        plan->IsOrderedBy({ColumnValueExp(ColumnName("other", "d1"))}, {true}));
    EXPECT_FALSE(
        plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2", "d2"))}, {true}));
  }
}

TEST_F(PlanTest, IndexScanPlanRejectsAffineOrderOnNonNumericColumn) {
  auto ctx = rs_->BeginContext();
  const auto tbl_or = ctx.GetTable("Sc2");
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = ctx.GetStats("Sc2");
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();

  const Plan int_scan(new IndexScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {},
                                        true, nullptr, {ColumnName("Sc2.d1")}));
  const Plan str_scan(new IndexScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {},
                                        true, nullptr, {ColumnName("Sc2.d3")}));
  const Expression int_scaled = BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc2.d1")), BinaryOperation::kMultiply,
      ConstantValueExp(Value(2)));
  const Expression str_scaled = BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc2.d3")), BinaryOperation::kMultiply,
      ConstantValueExp(Value(2)));

  // Multiplying by two can overflow before LIMIT. Only the identity
  // multiplier proves an ordered INT64 expression for every input.
  EXPECT_FALSE(int_scan->IsOrderedBy({int_scaled}, {true}));
  const auto identity = BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc2.d1")), BinaryOperation::kMultiply,
      ConstantValueExp(Value(1)));
  EXPECT_TRUE(int_scan->IsOrderedBy({identity}, {true}));
  EXPECT_FALSE(str_scan->IsOrderedBy({str_scaled}, {true}));
}

TEST_F(PlanTest, IndexOnlyScanPlanHistoricalRead) {
  // Arrange -- begin a writer that inserts an uncommitted row into Sc2
  TransactionContext writer = rs_->BeginContext();
  const auto tbl_or = (writer.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  ASSERT_SUCCESS(tbl->Insert(writer.txn_, Row({Value(999), Value(1.0),
                                               Value("new"), Value(8)}))
                     .GetStatus());

  // Act -- a later transaction must not see the uncommitted index entry.
  // Pending writers do not force a FullScan plan gate.
  TransactionContext reader = rs_->BeginContext();
  ASSERT_FALSE(reader.txn_.RequiresHistoricalRead());
  const auto ts_or = (reader.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();
  Expression where = BinaryExpressionExp(ColumnValueExp("d1"),
                                         BinaryOperation::kGreaterThanEquals,
                                         ConstantValueExp(Value(0)));
  Plan plan(
      new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, true, where));
  Executor scan = plan->EmitExecutor(reader);
  Row result;
  size_t count = 0;
  while (scan->Next(&result, nullptr)) {
    ++count;
  }

  // Assert -- only the 6 committed rows are visible to the reader
  ASSERT_EQ(count, 6);
  ASSERT_SUCCESS(reader.txn_.Abort());
  ASSERT_SUCCESS(writer.txn_.Abort());
}

TEST_F(PlanTest, ProjectionExpressionCtorAccessors) {
  // Arrange -- begin context, get Sc1 table and its real statistics
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc1"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();
  auto child = std::make_shared<FullScanPlan>(*tbl, *ts);

  // Act -- project a column value, a renamed constant, and an anonymous one
  std::vector<NamedExpression> columns;
  columns.emplace_back("first", ColumnValueExp("c1"));
  columns.emplace_back("second", ConstantValueExp(Value(7)));
  columns.emplace_back("", ConstantValueExp(Value(9)));
  Plan pp(new ProjectionPlan(child, std::move(columns)));

  // Assert -- named columns keep their names, anonymous ones become $col<i>
  const Schema& sc = pp->GetSchema();
  EXPECT_EQ(sc.ColumnCount(), 3);
  EXPECT_EQ(sc.GetColumn(0).Name().name, "first");
  EXPECT_EQ(sc.GetColumn(1).Name().name, "second");
  EXPECT_EQ(sc.GetColumn(2).Name().name, "$col2");
  // Assert -- accessors delegate to the child plan
  EXPECT_EQ(pp->GetStats().Rows(), child->GetStats().Rows());
  EXPECT_EQ(pp->GetStats().Rows(), ts->Rows());
  EXPECT_EQ(pp->AccessRowCount(), child->AccessRowCount());
  EXPECT_EQ(pp->EmitRowCount(), child->EmitRowCount());
  EXPECT_EQ(pp->ScanSource(), child->ScanSource());
  // Assert -- ordering is delegated (FullScanPlan advertises no order)
  EXPECT_FALSE(pp->IsOrderedBy({ColumnValueExp("c1")}, {true}));
  EXPECT_FALSE(pp->IsOrderedBy({ColumnValueExp("c1")}, {false}));
  // Assert -- ToString and Dump render every projected column
  EXPECT_NE(pp->ToString().find("Project: {first, second, }"),
            std::string::npos);
  std::ostringstream oss;
  pp->Dump(oss, 0);
  EXPECT_NE(oss.str().find("c1 AS first"), std::string::npos);
  EXPECT_NE(oss.str().find("7 AS second"), std::string::npos);
  EXPECT_NE(oss.str().find("FullScan"), std::string::npos);
}

TEST_F(PlanTest, ProjectionQualifiedColumnValueNames) {
  // Arrange -- begin context, get Sc1 table and its real statistics
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc1"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();
  auto child = std::make_shared<FullScanPlan>(*tbl, *ts);

  // Act -- project a qualified ColumnValue (auto-named by its column) and an
  // explicitly renamed column
  std::vector<NamedExpression> columns;
  columns.emplace_back("", ColumnValueExp(ColumnName("Sc1.c1")));
  columns.emplace_back("renamed", ColumnValueExp(ColumnName("Sc1.c2")));
  Plan pp(new ProjectionPlan(child, std::move(columns)));

  // Assert -- the schema carries the qualified name / the alias
  const Schema& sc = pp->GetSchema();
  EXPECT_EQ(sc.ColumnCount(), 2);
  EXPECT_EQ(sc.GetColumn(0).Name().ToString(), "Sc1.c1");
  EXPECT_EQ(sc.GetColumn(0).Name().schema, "Sc1");
  EXPECT_EQ(sc.GetColumn(1).Name().name, "renamed");
  EXPECT_EQ(pp->GetStats().Rows(), ts->Rows());
}

TEST_F(PlanTest, ProjectionEmitExecutorProjectsValues) {
  // Arrange -- begin context, get Sc1 table and its real statistics
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc1"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();
  auto child = std::make_shared<FullScanPlan>(*tbl, *ts);

  // Act -- project the int column and a constant 5
  std::vector<NamedExpression> columns;
  columns.emplace_back("c1");
  columns.emplace_back("", ConstantValueExp(Value(5)));
  Plan pp(new ProjectionPlan(child, std::move(columns)));

  // Assert -- each source row becomes a two-column projected row
  Executor executor = pp->EmitExecutor(ctx);
  Row result;
  size_t count = 0;
  int64_t sum = 0;
  while (executor->Next(&result, nullptr)) {
    ASSERT_EQ(result.values_.size(), 2);
    EXPECT_EQ(result[0].type, ValueType::kInt64);
    EXPECT_EQ(result[1], Value(5));
    sum += result[0].value.int_value;
    ++count;
  }
  EXPECT_EQ(count, 6);
  EXPECT_EQ(sum, 847);  // 12 + 10 + 52 + 242 + 431 + 100
}

TEST_F(PlanTest, ProjectionPlanIsOrderedByDelegatesToChild) {
  // Arrange -- begin context, get Sc2 table and its Sc2PK index; the index
  // scan advertises an ascending order on d1
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();
  std::vector<ColumnName> provided{ColumnName("Sc2.d1")};
  auto scan = std::make_shared<IndexOnlyScanPlan>(
      *tbl, tbl->GetIndex(0), *ts, std::vector<Value>{}, std::vector<Value>{},
      true, nullptr, provided);

  // Act -- project the index key column over the ordered scan
  std::vector<NamedExpression> columns;
  columns.emplace_back("d1");
  Plan pp(new ProjectionPlan(scan, std::move(columns)));

  // Assert -- ordering is delegated to the child plan
  EXPECT_TRUE(pp->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {true}));
  EXPECT_FALSE(
      pp->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {false}));
  EXPECT_FALSE(pp->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d2"))}, {true}));
  // Assert -- Dump renders the whole tree, including the ordered child scan
  std::ostringstream oss;
  pp->Dump(oss, 0);
  EXPECT_NE(oss.str().find("IndexOnlyScan: Sc2"), std::string::npos);
}

TEST_F(PlanTest, IndexOnlyScanPlanDescendingOrder) {
  // Arrange -- begin context, get Sc2 table and its Sc2PK index
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();

  // Act -- construct a descending index-only scan advertising d1 order
  std::vector<ColumnName> provided{ColumnName("Sc2.d1")};
  Plan plan(new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, false,
                                  nullptr, provided));

  // Assert -- the order matches only for the descending direction
  EXPECT_TRUE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {false}));
  EXPECT_FALSE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d1"))}, {true}));
  EXPECT_FALSE(
      plan->IsOrderedBy({ColumnValueExp(ColumnName("Sc2.d2"))}, {false}));
  EXPECT_NE(plan->ToString().find("IndexOnlyScan: Sc2"), std::string::npos);
}

TEST_F(PlanTest, IndexOnlyScanPlanStaleIndexKeysFallback) {
  // Arrange -- begin a reader BEFORE a concurrent writer commits so the
  // reader's snapshot predates the committed index mutation
  TransactionContext reader = rs_->BeginContext();
  const auto tbl_or = (reader.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (reader.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();
  {
    TransactionContext writer = rs_->BeginContext();
    ASSERT_SUCCESS(tbl->Insert(writer.txn_, Row({Value(999), Value(1.0),
                                                 Value("new"), Value(8)}))
                       .GetStatus());
    ASSERT_SUCCESS(writer.txn_.PreCommit());
  }
  ASSERT_TRUE(reader.txn_.IndexKeysMayBeStale());

  // Act -- emit an index-only scan; stale index keys must degrade to the
  // FullScan + Selection + Projection fallback path
  Expression where = BinaryExpressionExp(ColumnValueExp("d1"),
                                         BinaryOperation::kGreaterThanEquals,
                                         ConstantValueExp(Value(0)));
  Plan plan(
      new IndexOnlyScanPlan(*tbl, tbl->GetIndex(0), *ts, {}, {}, true, where));
  Executor scan = plan->EmitExecutor(reader);
  Row result;
  size_t count = 0;
  while (scan->Next(&result, nullptr)) {
    ASSERT_EQ(result.values_.size(), 1);
    ++count;
  }

  // Assert -- the reader's snapshot hides the committed row: 6 rows visible
  ASSERT_EQ(count, 6);
  ASSERT_SUCCESS(reader.txn_.Abort());
}

TEST_F(PlanTest, IndexOnlyScanPlanStaleFallbackProjectsIncludedColumns) {
  // Arrange -- add a covering index whose key is d1 and includes d2 and d3
  {
    TransactionContext setup = rs_->BeginContext();
    ASSERT_SUCCESS(
        rs_->CreateIndex(setup, "Sc2", IndexSchema("Sc2Inc", {0}, {1, 2})));
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }

  // Act -- a reader begun before a later committed writer must use the
  // FullScan fallback, which projects both key and included columns
  TransactionContext reader = rs_->BeginContext();
  const auto tbl_or = (reader.GetTable("Sc2"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (reader.GetStats("Sc2"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();
  ASSERT_GE(tbl->IndexCount(), 2);
  {
    TransactionContext writer = rs_->BeginContext();
    ASSERT_SUCCESS(tbl->Insert(writer.txn_, Row({Value(777), Value(2.5),
                                                 Value("inc"), Value(9)}))
                       .GetStatus());
    ASSERT_SUCCESS(writer.txn_.PreCommit());
  }
  ASSERT_TRUE(reader.txn_.IndexKeysMayBeStale());

  // NOTE: the stale fallback passes the where expression straight to a
  // Selection executor; a null where crashes (see Selection/BytecodeCompiler
  // handling of an empty expression), so supply a real predicate.
  Expression where = BinaryExpressionExp(ColumnValueExp("d1"),
                                         BinaryOperation::kGreaterThanEquals,
                                         ConstantValueExp(Value(0)));
  Plan plan(
      new IndexOnlyScanPlan(*tbl, tbl->GetIndex(1), *ts, {}, {}, true, where));
  EXPECT_EQ(plan->GetSchema().ColumnCount(), 3);

  Executor scan = plan->EmitExecutor(reader);
  Row result;
  size_t count = 0;
  while (scan->Next(&result, nullptr)) {
    ASSERT_EQ(result.values_.size(), 3);
    ++count;
  }

  // Assert -- only the 6 snapshot-visible rows are returned
  ASSERT_EQ(count, 6);
  ASSERT_SUCCESS(reader.txn_.Abort());
}

TEST_F(PlanTest, IndexScanPlanPendingOrdinaryKeyReplacementPreservesSnapshot) {
  const std::string table_name = "PendingIndexReplacement";
  RowPosition row_position;
  {
    TransactionContext setup = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, table,
        rs_->CreateTable(
            setup,
            Schema(table_name, {Column("id", ValueType::kInt64),
                                Column("search_key", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(RowPosition, inserted,
                          table.Insert(setup.txn_, Row({Value(1), Value(10)})));
    row_position = inserted;
    ASSERT_SUCCESS(rs_->CreateIndex(
        setup, table_name,
        IndexSchema("by_search_key", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }

  page_id_t index_root = 0;
  TransactionContext writer = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, writer_table,
                        writer.GetTable(table_name));
  index_root = writer_table->GetIndex(0).Root();
  ASSERT_SUCCESS(
      writer_table
          ->Update(writer.txn_, row_position, Row({Value(1), Value(20)}))
          .GetStatus());
  EXPECT_TRUE(writer.txn_.IndexKeysMayBeStale(index_root));

  TransactionContext reader = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, reader_table,
                        reader.GetTable(table_name));
  const auto stats_or = reader.GetStats(table_name);
  ASSERT_EQ(stats_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& stats = stats_or.Value();
  EXPECT_TRUE(reader.txn_.IndexKeysMayBeStale(index_root));
  Expression where = BinaryExpressionExp(ColumnValueExp("search_key"),
                                         BinaryOperation::kEquals,
                                         ConstantValueExp(Value(10)));
  IndexScanPlan plan(*reader_table, reader_table->GetIndex(0), *stats,
                     {Value(10)}, {Value(10)}, true, where);
  Executor executor = plan.EmitExecutor(reader);
  Row result;
  ASSERT_TRUE(executor->Next(&result, nullptr));
  EXPECT_EQ(result, Row({Value(1), Value(10)}));
  EXPECT_FALSE(executor->Next(&result, nullptr));
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);

  IndexOnlyScanPlan only_plan(*reader_table, reader_table->GetIndex(0), *stats,
                              {Value(10)}, {Value(10)}, true, where);
  Executor only_executor = only_plan.EmitExecutor(reader);
  ASSERT_TRUE(only_executor->Next(&result, nullptr));
  EXPECT_EQ(result, Row({Value(10)}));
  EXPECT_FALSE(only_executor->Next(&result, nullptr));
  EXPECT_EQ(only_executor->GetStatus(), Status::kSuccess);

  BitmapScanPlan bitmap_plan(
      *reader_table, *stats,
      std::vector<BitmapIndexRange>{
          {&reader_table->GetIndex(0), {Value(10)}, {Value(10)}}},
      BitmapCombine::kOr, where, 1, 1);
  Executor bitmap_executor = bitmap_plan.EmitExecutor(reader);
  Row bitmap_result;
  ASSERT_TRUE(bitmap_executor->Next(&bitmap_result, nullptr));
  EXPECT_EQ(bitmap_result, Row({Value(1), Value(10)}));
  EXPECT_FALSE(bitmap_executor->Next(&bitmap_result, nullptr));
  EXPECT_EQ(bitmap_executor->GetStatus(), Status::kSuccess);

  Schema left_schema("left", {Column("search_key", ValueType::kInt64)});
  Plan left = std::make_shared<ValuesPlan>(left_schema,
                                           std::vector<Row>{Row({Value(10)})});
  ProductPlan index_join_plan(left, {ColumnName("left.search_key")},
                              *reader_table, reader_table->GetIndex(0),
                              {reader_table->GetSchema().GetColumn(1).Name()},
                              *stats);
  Executor index_join_executor = index_join_plan.EmitExecutor(reader);
  Row index_join_result;
  ASSERT_TRUE(index_join_executor->Next(&index_join_result, nullptr));
  EXPECT_EQ(index_join_result, Row({Value(10), Value(1), Value(10)}));
  EXPECT_FALSE(index_join_executor->Next(&index_join_result, nullptr));
  EXPECT_EQ(index_join_executor->GetStatus(), Status::kSuccess);

  ASSERT_SUCCESS(writer.txn_.Abort());
  EXPECT_FALSE(reader.txn_.IndexKeysMayBeStale(index_root));
  ASSERT_SUCCESS(reader.txn_.Abort());

  TransactionContext after_abort = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, current_table,
                        after_abort.GetTable(table_name));
  const auto current_stats_or = after_abort.GetStats(table_name);
  ASSERT_EQ(current_stats_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& current_stats =
      current_stats_or.Value();
  EXPECT_FALSE(after_abort.txn_.IndexKeysMayBeStale(index_root));
  IndexScanPlan current_plan(*current_table, current_table->GetIndex(0),
                             *current_stats, {Value(10)}, {Value(10)}, true,
                             where);
  Executor current_executor = current_plan.EmitExecutor(after_abort);
  ASSERT_TRUE(current_executor->Next(&result, nullptr));
  EXPECT_EQ(result, Row({Value(1), Value(10)}));
  EXPECT_FALSE(current_executor->Next(&result, nullptr));
  EXPECT_EQ(current_executor->GetStatus(), Status::kSuccess);
  ASSERT_SUCCESS(after_abort.txn_.Abort());
}

// ProjectionPlan(Plan, vector<ColumnName>) used to dereference a moved-from
// src; fixed in projection_plan.cpp (stats_/CalcSchema ordering).
TEST_F(PlanTest, ProjectionColumnNameCtorBuildsSchema) {
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  TableStatistics ts((Schema()));
  auto child = std::make_shared<FullScanPlan>(*tbl, ts);

  // Constructing through the ColumnName overload must not crash and must
  // preserve child statistics and schema.
  Plan pp(
      new ProjectionPlan(child, {ColumnName("Sc1.c1"), ColumnName("Sc1.c2")}));

  const Schema& sc = pp->GetSchema();
  EXPECT_EQ(sc.ColumnCount(), 2);
  EXPECT_EQ(sc.GetColumn(0).Name().name, "c1");
  EXPECT_EQ(sc.GetColumn(1).Name().name, "c2");
  EXPECT_EQ(pp->AccessRowCount(), child->AccessRowCount());
  EXPECT_EQ(pp->EmitRowCount(), child->EmitRowCount());
  std::ostringstream oss;
  pp->Dump(oss, 0);
  EXPECT_NE(oss.str().find("Project: {Sc1.c1, Sc1.c2}"), std::string::npos);
}

TEST_F(PlanTest, ProjectionQualifiedColumnValueAccessorsAndRender) {
  // Arrange -- begin context, get Sc1 table and its real statistics
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const auto ts_or = (ctx.GetStats("Sc1"));
  ASSERT_EQ(ts_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<TableStatistics>& ts = ts_or.Value();
  auto child = std::make_shared<FullScanPlan>(*tbl, *ts);

  // Act -- project a fully qualified ColumnValue (auto-named by its column)
  std::vector<NamedExpression> columns;
  columns.emplace_back("", ColumnValueExp(ColumnName("Sc1.c3")));
  Plan pp(new ProjectionPlan(child, std::move(columns)));

  // Assert -- the schema carries the qualified name and all accessors delegate
  // to the child plan
  const Schema& sc = pp->GetSchema();
  EXPECT_EQ(sc.ColumnCount(), 1);
  EXPECT_EQ(sc.GetColumn(0).Name().ToString(), "Sc1.c3");
  EXPECT_EQ(sc.GetColumn(0).Name().schema, "Sc1");
  EXPECT_EQ(pp->AccessRowCount(), child->AccessRowCount());
  EXPECT_EQ(pp->EmitRowCount(), child->EmitRowCount());
  EXPECT_EQ(pp->GetStats().Rows(), child->GetStats().Rows());
  EXPECT_EQ(pp->GetStats().Rows(), ts->Rows());
  EXPECT_EQ(pp->ScanSource(), child->ScanSource());
  // Assert -- ordering is delegated (FullScanPlan advertises no order)
  EXPECT_FALSE(pp->IsOrderedBy({ColumnValueExp("c3")}, {true}));
  // Assert -- both renderings name the projected column.  ToString uses the
  // NamedExpression name (empty for an anonymous ColumnValue) while Dump
  // renders the underlying expression's qualified column name.
  EXPECT_NE(pp->ToString().find("Project: {}"), std::string::npos);
  std::ostringstream oss;
  pp->Dump(oss, 0);
  EXPECT_NE(oss.str().find("Sc1.c3"), std::string::npos);
  EXPECT_NE(oss.str().find("FullScan"), std::string::npos);
}

TEST_F(PlanTest, ProjectionAllAnonymousColumnsRenderAndEmit) {
  // Arrange -- begin context, get Sc1 table
  auto ctx = rs_->BeginContext();
  const auto tbl_or = (ctx.GetTable("Sc1"));
  ASSERT_EQ(tbl_or.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  TableStatistics ts((Schema()));
  auto child = std::make_shared<FullScanPlan>(*tbl, ts);

  // Act -- project three anonymous constants so every column is auto-named
  std::vector<NamedExpression> columns;
  columns.emplace_back("", ConstantValueExp(Value(1)));
  columns.emplace_back("", ConstantValueExp(Value(2)));
  columns.emplace_back("", ConstantValueExp(Value(3)));
  Plan pp(new ProjectionPlan(child, std::move(columns)));

  // Assert -- the schema auto-names each anonymous column
  const Schema& sc = pp->GetSchema();
  EXPECT_EQ(sc.ColumnCount(), 3);
  EXPECT_EQ(sc.GetColumn(0).Name().name, "$col0");
  EXPECT_EQ(sc.GetColumn(1).Name().name, "$col1");
  EXPECT_EQ(sc.GetColumn(2).Name().name, "$col2");
  // Assert -- ToString joins empty names with commas
  EXPECT_NE(pp->ToString().find("Project: {, , }"), std::string::npos);
  EXPECT_EQ(pp->EmitRowCount(), child->EmitRowCount());
  // Assert -- executing the plan emits one row per source row
  Executor executor = pp->EmitExecutor(ctx);
  Row result;
  size_t count = 0;
  while (executor->Next(&result, nullptr)) {
    ASSERT_EQ(result.values_.size(), 3);
    EXPECT_EQ(result[0], Value(1));
    EXPECT_EQ(result[1], Value(2));
    EXPECT_EQ(result[2], Value(3));
    ++count;
  }
  EXPECT_EQ(count, 6);
  std::ostringstream oss;
  pp->Dump(oss, 0);
  EXPECT_NE(oss.str().find("Project: {"), std::string::npos);
  EXPECT_NE(oss.str().find("FullScan"), std::string::npos);
}

TEST_F(PlanTest, LateralJoinExpansion) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, ctx.GetTable("Sc2"));
  TableStatistics ts((Schema()));
  Plan left = std::make_shared<FullScanPlan>(*tbl1, ts);
  Plan right = std::make_shared<FullScanPlan>(*tbl2, ts);
  Plan join_plan(new MergeJoinPlan(left, {ColumnName("Sc1.c1")}, right,
                                   {ColumnName("Sc2.d1")}));
  EXPECT_EQ(join_plan->GetSchema().ColumnCount(), 7U);
  Executor exec = join_plan->EmitExecutor(ctx);
  Row r;
  size_t cnt = 0;
  while (exec->Next(&r, nullptr)) {
    ++cnt;
  }
  EXPECT_GT(cnt, 0U);
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST_F(PlanTest, BatchInsertChunking) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("Sc1"));
  // Insert multi-row values in chunks
  std::vector<Row> batch_rows;
  batch_rows.reserve(70);
  for (int i = 0; i < 70; ++i) {
    batch_rows.emplace_back(
        Row({Value(1000 + i), Value("batch_" + std::to_string(i)),
             Value(static_cast<double>(i) * 1.5)}));
  }
  for (const auto& r : batch_rows) {
    ASSERT_SUCCESS(tbl->Insert(ctx.txn_, r).GetStatus());
  }
  TableStatistics ts((Schema()));
  Plan scan(new FullScanPlan(*tbl, ts));
  Executor exec = scan->EmitExecutor(ctx);
  Row r;
  size_t cnt = 0;
  while (exec->Next(&r, nullptr)) {
    ++cnt;
  }
  EXPECT_EQ(cnt, 6 + 70);
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST_F(PlanTest, IndexPlansRejectUnboundedBinaryVarCharOrderForEnumBand) {
  ScopedComplianceEnumOrdering enum_ordering;

  auto ctx = rs_->BeginContext();
  const Schema schema("EnumBandTbl", {Column("k", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(ctx, schema));
  for (const char* s : {"TESTENUMNEGATIVE", "TESTENUM0", "TESTENUM1"}) {
    ASSERT_SUCCESS(table.Insert(ctx.txn_, Row({Value(s)})).GetStatus());
  }
  ASSERT_SUCCESS(
      rs_->CreateIndex(ctx, "EnumBandTbl",
                       IndexSchema("k_idx", {0}, {}, IndexMode::kNonUnique)));

  Column ci_col("k", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema ci_schema("EnumBandCiTbl", {ci_col});
  ASSIGN_OR_ASSERT_FAIL(Table, ci_table, rs_->CreateTable(ctx, ci_schema));
  IndexSchema ci_idx("ci_k_idx", {0}, {}, IndexMode::kNonUnique);
  ci_idx.PopulateKeyCollations(ci_schema);
  ASSERT_SUCCESS(rs_->CreateIndex(ctx, "EnumBandCiTbl", ci_idx));

  TableStatistics stats(schema);
  ASSERT_SUCCESS(stats.Update(ctx.txn_, table));
  TableStatistics ci_stats(ci_schema);
  ASSERT_SUCCESS(ci_stats.Update(ctx.txn_, ci_table));
  ASSERT_SUCCESS(ctx.PreCommit());

  auto read_ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                        read_ctx.GetTable("EnumBandTbl"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ci_tbl,
                        read_ctx.GetTable("EnumBandCiTbl"));
  const Index& idx = tbl->GetIndex(0);
  const ColumnName key("EnumBandTbl", "k");
  const Expression order_key = ColumnValueExp(key);

  IndexScanPlan unbounded_scan(*tbl, idx, stats, {}, {}, true, nullptr, {key});
  IndexOnlyScanPlan unbounded_only(*tbl, idx, stats, {}, {}, true, nullptr,
                                   {key});
  SkipScanDistinctPlan skip_scan(*tbl, idx, stats, true,
                                 {NamedExpression("k", order_key)}, schema);
  IndexScanPlan below_band(*tbl, idx, stats, {}, {Value("TESTENUL")}, true,
                           nullptr, {key});
  IndexOnlyScanPlan above_band(*tbl, idx, stats, {Value("TESTENUN")}, {}, true,
                               nullptr, {key});
  const ColumnName ci_key("EnumBandCiTbl", "k");
  IndexOnlyScanPlan ci_only(*ci_tbl, ci_tbl->GetIndex(0), ci_stats, {}, {},
                            true, nullptr, {ci_key});

  EXPECT_FALSE(unbounded_scan.IsOrderedBy({order_key}, {true}));
  EXPECT_FALSE(unbounded_scan.IsOrderedBy({order_key}, {true},
                                          {std::optional<bool>(true)}));
  EXPECT_FALSE(unbounded_only.IsOrderedBy({order_key}, {true}));
  EXPECT_FALSE(unbounded_only.IsOrderedBy({order_key}, {true},
                                          {std::optional<bool>(true)}));
  EXPECT_FALSE(skip_scan.IsOrderedBy({order_key}, {true}));
  EXPECT_TRUE(below_band.IsOrderedBy({order_key}, {true}));
  EXPECT_TRUE(above_band.IsOrderedBy({order_key}, {true}));
  EXPECT_TRUE(ci_only.IsOrderedBy({ColumnValueExp(ci_key)}, {true}));

  // Because unbounded binary VARCHAR index scans no longer claim ORDER BY
  // compatibility, SortPlan stays above IndexOnlyScanPlan and both fresh and
  // stale index states produce the exact same ENUM-rank order.
  const Plan fresh_scan = std::make_shared<IndexOnlyScanPlan>(
      *tbl, idx, stats, std::vector<Value>{}, std::vector<Value>{}, true,
      nullptr, std::vector<ColumnName>{key});
  const Plan sorted_plan = std::make_shared<SortPlan>(
      fresh_scan,
      std::vector<SortKey>{
          {.expression = order_key, .ascending = true, .nulls_first = {}}});
  auto collect_keys = [](const Executor& exec) {
    std::vector<std::string> out;
    Row r;
    while (exec->Next(&r, nullptr)) {
      out.emplace_back(r[0].value.varchar_value);
    }
    return out;
  };
  const std::vector<std::string> fresh_out =
      collect_keys(sorted_plan->EmitExecutor(read_ctx));

  {
    auto writer = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wtbl,
                          writer.GetTable("EnumBandTbl"));
    ASSERT_SUCCESS(
        wtbl->Insert(writer.txn_, Row({Value("TESTENUM2")})).GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());
  }
  const std::vector<std::string> stale_out =
      collect_keys(sorted_plan->EmitExecutor(read_ctx));

  EXPECT_EQ(fresh_out.size(), 3U);
  EXPECT_EQ(fresh_out, stale_out);

  ASSERT_SUCCESS(read_ctx.Abort());
}

TEST_F(PlanTest, IndexOnlyScanDoubleOrderRequiresFiniteUpperBound) {
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            ctx,
            Schema("DblIdxTbl", {Column("d", ValueType::kDouble,
                                        Constraint(Constraint::kNotNull))})));
    for (const double v : {1.0, 2.5, 4.0}) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(v)})).GetStatus());
    }
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "DblIdxTbl",
        IndexSchema("DblIdx", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, "DblIdxTbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("DblIdxTbl"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("DblIdxTbl"));
  const Index& idx = tbl->GetIndex(0);
  const ColumnName key("DblIdxTbl", "d");
  const Expression key_expr = ColumnValueExp(key);

  IndexOnlyScanPlan unbounded(*tbl, idx, *stats, {}, {}, true, nullptr, {key});
  IndexOnlyScanPlan lower_only(*tbl, idx, *stats, {Value(0.0)}, {}, true,
                               nullptr, {key});
  IndexOnlyScanPlan finite_upper(*tbl, idx, *stats, {}, {Value(10.0)}, true,
                                 nullptr, {key});
  IndexOnlyScanPlan nan_upper(*tbl, idx, *stats, {},
                              {Value(std::numeric_limits<double>::quiet_NaN())},
                              true, nullptr, {key});

  EXPECT_FALSE(unbounded.IsOrderedBy({key_expr}, {true}));
  EXPECT_FALSE(lower_only.IsOrderedBy({key_expr}, {true}));
  EXPECT_FALSE(nan_upper.IsOrderedBy({key_expr}, {true}));
  EXPECT_TRUE(finite_upper.IsOrderedBy({key_expr}, {true}));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(PlanTest, OrderIsMeasuredPropagatesThroughBandLateMatAndSetOp) {
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            ctx, Schema("MeasTbl", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("v", ValueType::kInt64)})));
    for (int i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, "MeasTbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("MeasTbl"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("MeasTbl"));
  const Index& idx = tbl->GetIndex(0);
  auto measured = std::make_shared<FullScanPlan>(*tbl, *stats);
  auto unmeasured = std::make_shared<FullScanPlan>(*tbl, *stats);
  unmeasured->DisableClusteredOrder();
  ASSERT_TRUE(measured->OrderIsMeasured());
  ASSERT_FALSE(unmeasured->OrderIsMeasured());
  const ColumnName id_col("MeasTbl", "id");
  const Expression id_expr = ColumnValueExp(id_col);
  const Expression le_pred =
      BinaryExpressionExp(id_expr, BinaryOperation::kLessThanEquals, id_expr);

  BandJoinPlan band_left(measured, {id_col}, unmeasured, {id_col},
                         JoinKind::kInner, BinaryOperation::kLessThanEquals,
                         le_pred);
  BandJoinPlan band_right(unmeasured, {id_col}, measured, {id_col},
                          JoinKind::kInner, BinaryOperation::kLessThanEquals,
                          le_pred);
  BandJoinPlan band_none(unmeasured, {id_col}, unmeasured, {id_col},
                         JoinKind::kInner, BinaryOperation::kLessThanEquals,
                         le_pred);
  LateMaterializationJoinPlan lm_meas(measured, {id_col}, *tbl, idx, {id_col},
                                      *stats, nullptr);
  LateMaterializationJoinPlan lm_none(unmeasured, {id_col}, *tbl, idx, {id_col},
                                      *stats, nullptr);
  SetOperationPlan set_ordered(
      {unmeasured, measured}, SetOperationKind::kUnionAll,
      {SortKey{.expression = id_expr, .ascending = true, .nulls_first = {}}});
  SetOperationPlan set_unordered({unmeasured, measured},
                                 SetOperationKind::kUnionAll);

  EXPECT_TRUE(band_left.OrderIsMeasured());
  EXPECT_TRUE(band_right.OrderIsMeasured());
  EXPECT_FALSE(band_none.OrderIsMeasured());
  EXPECT_TRUE(lm_meas.OrderIsMeasured());
  EXPECT_FALSE(lm_none.OrderIsMeasured());
  EXPECT_TRUE(set_ordered.OrderIsMeasured());
  EXPECT_FALSE(set_unordered.OrderIsMeasured());
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(PlanTest, WaveE1SearchEffectiveDopAndRowBytesAndBudgetSplit) {
  // 1. effective_dop = 1 vs 8 flips MergeJoin (24000) vs HashJoin
  //    (35000 at 1T vs 35000 / ParallelSpeedup(8, 0.88) at 8T).
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, left_table,
                          ctx.GetTable("Sc1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right_table,
                          ctx.GetTable("Sc2"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, left_stats,
                          ctx.GetStats("Sc1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, right_stats,
                          ctx.GetStats("Sc2"));
    Plan left = std::make_shared<SortPlan>(
        std::make_shared<FullScanPlan>(*left_table, *left_stats),
        std::vector<SortKey>{
            {ColumnValueExp(ColumnName("Sc1", "c1")), true, std::nullopt}});
    Plan right = std::make_shared<SortPlan>(
        std::make_shared<FullScanPlan>(*right_table, *right_stats),
        std::vector<SortKey>{
            {ColumnValueExp(ColumnName("Sc2", "d1")), true, std::nullopt}});
    cascades::Memo memo;
    const cascades::GroupId root = memo.Build({"Sc1", "Sc2"});
    cascades::LogicalExpression logical = memo.Get(root).expressions.front();
    logical.predicate = BinaryExpressionExp(
        ColumnValueExp(ColumnName("Sc1", "c1")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("Sc2", "d1")));
    const std::vector<cascades::BestPlan> children{
        cascades::BestPlan{.plan = left, .estimated_rows = 10000.0},
        cascades::BestPlan{.plan = right, .estimated_rows = 20000.0}};
    const cascades::ImplementationRule* hash_rule = nullptr;
    const cascades::ImplementationRule* merge_rule = nullptr;
    for (const auto& rule : DefaultImplementationRules().Rules()) {
      if (rule.Name() == "hash_join") {
        hash_rule = &rule;
      } else if (rule.Name() == "merge_join") {
        merge_rule = &rule;
      }
    }
    ASSERT_NE(hash_rule, nullptr);
    ASSERT_NE(merge_rule, nullptr);
    cascades::RuleContext ctx_1t;
    ctx_1t.effective_dop = 1;
    cascades::RuleContext ctx_8t;
    ctx_8t.effective_dop = 8;
    const auto hj_1t = hash_rule->Apply(memo, root, logical, children,
                                        cascades::PhysicalProperties{}, ctx_1t);
    const auto hj_8t = hash_rule->Apply(memo, root, logical, children,
                                        cascades::PhysicalProperties{}, ctx_8t);
    const auto mj_1t = merge_rule->Apply(
        memo, root, logical, children, cascades::PhysicalProperties{}, ctx_1t);
    ASSERT_FALSE(hj_1t.empty());
    ASSERT_FALSE(hj_8t.empty());
    ASSERT_FALSE(mj_1t.empty());
    EXPECT_DOUBLE_EQ(mj_1t[0].local_cost, 24000.0);
    EXPECT_NEAR(hj_1t[0].local_cost, 35000.0, 1e-5);
    EXPECT_GT(hj_1t[0].local_cost, mj_1t[0].local_cost);
    EXPECT_NEAR(hj_8t[0].local_cost,
                35000.0 / cost_model::ParallelSpeedup(8, 0.88), 1e-6);
    EXPECT_LT(hj_8t[0].local_cost, mj_1t[0].local_cost);
    ASSERT_SUCCESS(ctx.Abort());
  }

  // 2. EffectiveEstimatedRowBytes avoids 16B/col double-counting and applies
  //    U3 widths for unmeasured TIMESTAMP/DATETIME/TIME/INTERVAL columns.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            ctx, Schema("RowBytesTbl", {Column("i", ValueType::kInt64),
                                        Column("ts", ValueType::kTimestamp),
                                        Column("dt", ValueType::kDatetime),
                                        Column("tm", ValueType::kTime),
                                        Column("iv", ValueType::kInterval)})));
    ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(int64_t{42}), Value(),
                                             Value(), Value(), Value()}))
                       .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, "RowBytesTbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                          ctx.GetTable("RowBytesTbl"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats("RowBytesTbl"));
    cascades::RuleContext rctx;
    rctx.tables["RowBytesTbl"] = tbl;
    rctx.statistics["RowBytesTbl"] = stats;
    // 16 (header) + 8 (measured kInt64) + 16 (ts) + 16 (dt) + 8 (tm) +
    // 24 (iv) == 88 (matches EstimatePlanRowBytes without spurious +8B/col).
    EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(rctx, tbl->GetSchema(), 64),
              88U);
    ASSERT_SUCCESS(ctx.Abort());
  }

  // 3. DefaultPlannerOperatorMemoryBudgetBytes splits across concurrent ops.
  const size_t budget_1 = cascades::DefaultPlannerOperatorMemoryBudgetBytes(1);
  const size_t budget_4 = cascades::DefaultPlannerOperatorMemoryBudgetBytes(4);
  EXPECT_LT(budget_4, budget_1);
  EXPECT_EQ(budget_4, budget_1 / 4);
}

TEST_F(PlanTest, EffectiveEstimatedRowBytesResolvesAliases) {
  auto make_payload_col = [](ColumnName name) {
    Column col(std::move(name), ValueType::kVarChar);
    col.SetMaxLength(2000);
    return col;
  };
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        rs_->CreateTable(
            ctx,
            Schema("AliasFact", {Column("id", ValueType::kInt64),
                                 make_payload_col(ColumnName("payload"))})));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value("short_val")}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, "AliasFact"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("AliasFact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("AliasFact"));
  // Measured width: 16 (header) + 8 (id) + 9 (payload) == 33, above floor 32
  // — whereas unmeasured VARCHAR(2000) estimates 1024B+.
  constexpr size_t kFloor = 32;
  constexpr size_t kExpectedMeasured = 16 + 8 + 9;

  QueryData q;
  q.aliases_["a"] = "AliasFact";
  q.aliases_["b"] = "AliasFact";

  // Forward alias: schema carries alias "a", maps keyed by physical name.
  cascades::RuleContext phys_ctx;
  phys_ctx.query = &q;
  phys_ctx.tables["AliasFact"] = tbl;
  phys_ctx.statistics["AliasFact"] = stats;
  const Schema aliased_sc("", {Column(ColumnName("a", "id"), ValueType::kInt64),
                               make_payload_col(ColumnName("a", "payload"))});
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(phys_ctx, aliased_sc, kFloor),
            kExpectedMeasured);

  // Reverse alias: schema carries physical FullScanPlan name, maps keyed by
  // query aliases "a"/"b" (matches OptimizeQuery's rctx layout).
  cascades::RuleContext alias_ctx;
  alias_ctx.query = &q;
  alias_ctx.tables["a"] = tbl;
  alias_ctx.tables["b"] = tbl;
  alias_ctx.statistics["a"] = stats;
  alias_ctx.statistics["b"] = stats;
  EXPECT_EQ(
      cascades::EffectiveEstimatedRowBytes(alias_ctx, tbl->GetSchema(), kFloor),
      kExpectedMeasured);

  // Fallback without QueryData: match aliased entry by Table::GetSchema().Name.
  alias_ctx.query = nullptr;
  EXPECT_EQ(
      cascades::EffectiveEstimatedRowBytes(alias_ctx, tbl->GetSchema(), kFloor),
      kExpectedMeasured);

  // Unrelated empty qualifier must not guess across tables.
  const Schema unqual_sc("", {make_payload_col(ColumnName("payload"))});
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(alias_ctx, unqual_sc, kFloor),
            kFloor);

  // With an explicit operator memory budget, unresolved columns fall back to
  // EstimatePlanRowBytes(schema, nullptr, floor) instead of guessing stats.
  alias_ctx.operator_memory_budget_bytes = size_t{1} << 20;
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(alias_ctx, unqual_sc, kFloor),
            plan_detail::EstimatePlanRowBytes(unqual_sc, nullptr, kFloor));

  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(PlanTest, EffectiveEstimatedRowBytesMatchesEstimatePlanRowBytes) {
  std::vector<Column> ten_cols;
  ten_cols.reserve(10);
  std::vector<ColumnStats> ten_cs;
  ten_cs.reserve(10);
  for (int i = 0; i < 10; ++i) {
    ten_cols.emplace_back("c" + std::to_string(i), ValueType::kInt64);
    ten_cs.push_back(ColumnStats::FromRawParts(
        ValueType::kInt64, 100, 0, 100, {}, {}, {}, {}, 0.0, 0.0, 0.0, 8.0));
  }
  const Schema ten_sc("TenInt", std::move(ten_cols));
  auto ten_st = std::make_shared<TableStatistics>(ten_sc);
  ten_st->Assign(100, std::move(ten_cs), 1, true);

  Column vc("payload", ValueType::kVarChar);
  vc.SetMaxLength(2000);
  const Schema var_sc("VarTbl", {vc});
  auto var_st = std::make_shared<TableStatistics>(var_sc);
  var_st->Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kVarChar, 100, 0, 100, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 9.5)},
      1, true);

  auto huge_st = std::make_shared<TableStatistics>(var_sc);
  huge_st->Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kVarChar, 100, 0, 100, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 1e20)},
      1, true);

  auto nan_st = std::make_shared<TableStatistics>(var_sc);
  nan_st->Assign(100,
                 {ColumnStats::FromRawParts(
                     ValueType::kVarChar, 100, 0, 100, {}, {}, {}, {}, 0.0, 0.0,
                     0.0, std::numeric_limits<double>::quiet_NaN())},
                 1, true);

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, ten_tbl, rs_->CreateTable(ctx, ten_sc));
  ASSIGN_OR_ASSERT_FAIL(Table, var_tbl, rs_->CreateTable(ctx, var_sc));
  ASSERT_SUCCESS(ctx.PreCommit());

  TransactionContext rtx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ten_ptr,
                        rtx.GetTable("TenInt"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, var_ptr,
                        rtx.GetTable("VarTbl"));

  cascades::RuleContext rc;
  rc.tables["TenInt"] = ten_ptr;
  rc.statistics["TenInt"] = ten_st;
  rc.tables["VarTbl"] = var_ptr;
  rc.statistics["VarTbl"] = var_st;

  EXPECT_EQ(plan_detail::EstimatePlanRowBytes(ten_sc, ten_st.get(), 0), 96U);
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(rc, ten_sc, 0), 96U);
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(rc, ten_sc, 128), 128U);
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(rc, var_sc, 0), 26U);
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(rc, var_sc, 64), 64U);

  rc.statistics["VarTbl"] = huge_st;
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(rc, var_sc, 64),
            std::numeric_limits<size_t>::max());

  rc.statistics["VarTbl"] = nan_st;
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(rc, var_sc, 64), 64U);
  rc.operator_memory_budget_bytes = size_t{1} << 20;
  EXPECT_EQ(cascades::EffectiveEstimatedRowBytes(rc, var_sc, 64),
            plan_detail::EstimatePlanRowBytes(var_sc, nullptr, 64));

  ASSERT_SUCCESS(rtx.Abort());
}

TEST_F(PlanTest, WaveE1SearchReviewRuleAndIndexFixes) {
  // 2 & 4 & 7. Pinned-key und:ci IndexScan, SkipScanDistinct DESC/und:ci, and
  // clustered und:ci FullScan must not falsely satisfy binary ordering.
  {
    Column k0("k0", ValueType::kInt64, Constraint(Constraint::kNotNull));
    Column k1("k1", ValueType::kVarChar, Constraint(Constraint::kNotNull));
    k1.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Schema sc("PinnedCiTbl", {k0, k1});
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, sc));
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value("a")})).GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{1}), Value("b")})).GetStatus());
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "PinnedCiTbl",
        IndexSchema("idx_k0_k1", {0, 1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "PinnedCiTbl",
        IndexSchema("idx_k1_uniq", {1}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, "PinnedCiTbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                          ctx.GetTable("PinnedCiTbl"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats("PinnedCiTbl"));
    cascades::Memo memo;
    memo.SetTableSchemas({{"PinnedCiTbl", tbl->GetSchema()}});
    const cascades::GroupId root = memo.Build({"PinnedCiTbl"});
    const cascades::RuleSet empty_rules;
    cascades::SearchEngine engine(memo, empty_rules);

    auto run_for_plan = [&](Plan p, const cascades::PhysicalProperties& req) {
      auto impl = [&](cascades::GroupId, const cascades::Memo&,
                      const cascades::LogicalExpression&,
                      const std::vector<cascades::BestPlan>&,
                      const cascades::PhysicalProperties&,
                      const cascades::RuleContext&) {
        return std::vector<cascades::PlanAlternative>{cascades::PlanAlternative{
            .plan = p, .local_cost = 1.0, .estimated_rows = 2.0}};
      };
      return engine.Optimize(root, req, impl, cascades::RuleContext::Empty());
    };

    cascades::PhysicalProperties req_k1_bin;
    req_k1_bin.ordering = {ColumnName("PinnedCiTbl", "k1")};
    req_k1_bin.sort_ascending = {true};
    req_k1_bin.sort_collations = {"binary"};
    req_k1_bin.ordering_required = true;

    // Pinned k0 = 1, trailing k1 is und:ci.
    const Index& comp_idx = tbl->GetIndex(0);
    auto iscan = std::make_shared<IndexScanPlan>(
        *tbl, comp_idx, *stats, std::vector<Value>{Value(int64_t{1})},
        std::vector<Value>{Value(int64_t{1})}, true, Expression(),
        std::vector<ColumnName>{ColumnName("PinnedCiTbl", "k1")});
    const auto iscan_best = run_for_plan(iscan, req_k1_bin);
    ASSERT_TRUE(iscan_best.has_value());
    EXPECT_EQ(iscan_best->plan->NodeKind(), PlanKind::kSort);

    // SkipScanDistinct DESC and und:ci.
    const Index& k1_idx = tbl->GetIndex(1);
    Schema k1_sc("PinnedCiTbl", {tbl->GetSchema().GetColumn(1)});
    std::vector<NamedExpression> sel_k1{
        NamedExpression("k1", ColumnValueExp("PinnedCiTbl.k1"))};
    auto ss_desc = std::make_shared<SkipScanDistinctPlan>(*tbl, k1_idx, *stats,
                                                          false, sel_k1, k1_sc);
    cascades::PhysicalProperties req_k1_ci_desc;
    req_k1_ci_desc.ordering = {ColumnName("PinnedCiTbl", "k1")};
    req_k1_ci_desc.sort_ascending = {false};
    req_k1_ci_desc.sort_collations = {"und:ci"};
    req_k1_ci_desc.ordering_required = true;
    const auto ss_desc_best = run_for_plan(ss_desc, req_k1_ci_desc);
    ASSERT_TRUE(ss_desc_best.has_value());
    EXPECT_EQ(ss_desc_best->plan->NodeKind(), PlanKind::kSort);

    auto ss_asc_ci = std::make_shared<SkipScanDistinctPlan>(
        *tbl, k1_idx, *stats, true, sel_k1, k1_sc);
    const auto ss_bin_best = run_for_plan(ss_asc_ci, req_k1_bin);
    ASSERT_TRUE(ss_bin_best.has_value());
    EXPECT_EQ(ss_bin_best->plan->NodeKind(), PlanKind::kSort);

    // Clustered und:ci FullScan.
    auto fscan = std::make_shared<FullScanPlan>(*tbl, *stats);
    ASSERT_TRUE(fscan->ReportsClusteredOrder());
    const auto fscan_best = run_for_plan(fscan, req_k1_bin);
    ASSERT_TRUE(fscan_best.has_value());
    EXPECT_EQ(fscan_best->plan->NodeKind(), PlanKind::kSort);
    ASSERT_SUCCESS(ctx.Abort());
  }

  // 8 & 11 & 13. HashJoin startup excludes probe work, EffectivePlannerDop(0)
  // honors ParallelWorkerCount, and MergeJoin keeps kUnknownSortRowsFloor.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, left_table,
                          ctx.GetTable("Sc1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right_table,
                          ctx.GetTable("Sc2"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, left_stats,
                          ctx.GetStats("Sc1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, right_stats,
                          ctx.GetStats("Sc2"));
    Plan left_u = std::make_shared<FullScanPlan>(*left_table, *left_stats);
    Plan right_u = std::make_shared<FullScanPlan>(*right_table, *right_stats);
    cascades::Memo memo;
    const cascades::GroupId root = memo.Build({"Sc1", "Sc2"});
    cascades::LogicalExpression logical = memo.Get(root).expressions.front();
    logical.predicate = BinaryExpressionExp(
        ColumnValueExp(ColumnName("Sc1", "c1")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("Sc2", "d1")));
    const std::vector<cascades::BestPlan> children{
        cascades::BestPlan{.plan = left_u, .estimated_rows = 10000.0},
        cascades::BestPlan{.plan = right_u, .estimated_rows = 20000.0}};
    const cascades::ImplementationRule* hash_rule = nullptr;
    const cascades::ImplementationRule* merge_rule = nullptr;
    for (const auto& rule : DefaultImplementationRules().Rules()) {
      if (rule.Name() == "hash_join") {
        hash_rule = &rule;
      } else if (rule.Name() == "merge_join") {
        merge_rule = &rule;
      }
    }
    ASSERT_NE(hash_rule, nullptr);
    ASSERT_NE(merge_rule, nullptr);

    cascades::RuleContext ctx_1t;
    ctx_1t.effective_dop = 1;
    const auto hj_1t = hash_rule->Apply(memo, root, logical, children,
                                        cascades::PhysicalProperties{}, ctx_1t);
    ASSERT_FALSE(hj_1t.empty());
    EXPECT_TRUE(hj_1t[0].has_startup_cost);
    EXPECT_NEAR(hj_1t[0].local_cost, 35000.0, 1e-5);
    EXPECT_NEAR(hj_1t[0].startup_cost, 15000.0, 1e-5);

    const size_t auto_dop = ParallelWorkerCount(2);
    cascades::RuleContext ctx_auto;
    cascades::RuleContext ctx_explicit;
    ctx_explicit.effective_dop = auto_dop;
    const auto hj_auto =
        hash_rule->Apply(memo, root, logical, children,
                         cascades::PhysicalProperties{}, ctx_auto);
    const auto hj_exp =
        hash_rule->Apply(memo, root, logical, children,
                         cascades::PhysicalProperties{}, ctx_explicit);
    ASSERT_FALSE(hj_auto.empty());
    ASSERT_FALSE(hj_exp.empty());
    EXPECT_DOUBLE_EQ(hj_auto[0].local_cost, hj_exp[0].local_cost);
    if (auto_dop > 1) {
      EXPECT_LT(hj_auto[0].local_cost, hj_1t[0].local_cost);
    }

    const std::vector<cascades::BestPlan> zero_children{
        cascades::BestPlan{.plan = left_u, .estimated_rows = 0.0},
        cascades::BestPlan{.plan = right_u, .estimated_rows = 0.0}};
    const auto mj_zero =
        merge_rule->Apply(memo, root, logical, zero_children,
                          cascades::PhysicalProperties{}, ctx_1t);
    ASSERT_FALSE(mj_zero.empty());
    EXPECT_TRUE(std::isfinite(mj_zero[0].local_cost));
    EXPECT_GT(mj_zero[0].local_cost, 0.0);

    const double nan = std::numeric_limits<double>::quiet_NaN();
    const std::vector<cascades::BestPlan> nan_children{
        cascades::BestPlan{.plan = left_u, .estimated_rows = nan},
        cascades::BestPlan{.plan = right_u, .estimated_rows = nan}};
    const auto mj_nan =
        merge_rule->Apply(memo, root, logical, nan_children,
                          cascades::PhysicalProperties{}, ctx_1t);
    ASSERT_FALSE(mj_nan.empty());
    EXPECT_TRUE(std::isfinite(mj_nan[0].local_cost));
    ASSERT_SUCCESS(ctx.Abort());
  }
}

TEST_F(PlanTest, WaveE2DefaultBudgetPoolFallbackAndFloor) {
  const auto& pb = ProcessMemoryBudget::Global();
  const size_t ov = pb.OpMemoryOverrideBytes();
  const size_t qlim = QueryMemoryBudget::Global().Limit();
  const size_t b1 = cascades::DefaultPlannerOperatorMemoryBudgetBytes(1);
  const size_t b4 = cascades::DefaultPlannerOperatorMemoryBudgetBytes(4);
  const size_t b_huge =
      cascades::DefaultPlannerOperatorMemoryBudgetBytes(100000000);

  if (!pb.AlwaysSpillEnabled() && ov == 0 && qlim == 0) {
    const size_t coord = QueryMemoryCoordinator::Global().MaxGrantFromEnv();
    const size_t pool =
        coord > 0 ? coord : pb.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
    const size_t expected_base = pool > 0 ? pool : (size_t{64} << 20);
    EXPECT_EQ(b1, std::max<size_t>(size_t{256} << 10, expected_base));
    EXPECT_EQ(b4, std::max<size_t>(size_t{256} << 10, expected_base / 4));
  }
  EXPECT_GE(b_huge, size_t{256} << 10);
}

TEST_F(PlanTest, ProductPlanBuildLeftIncludesFixedRowHeader) {
  Schema narrow("l", {Column("k", ValueType::kInt64)});
  Schema wide("r",
              {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
               Column("b", ValueType::kInt64)});
  // 4 narrow rows: 4 * (16 + 8) = 96B > 2 wide rows: 2 * (16 + 24) = 80B.
  auto left = std::make_shared<ValuesPlan>(
      narrow,
      std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                       Row({Value(int64_t{3})}), Row({Value(int64_t{4})})});
  auto right = std::make_shared<ValuesPlan>(
      wide,
      std::vector<Row>{
          Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{20})}),
          Row({Value(int64_t{2}), Value(int64_t{30}), Value(int64_t{40})})});
  ProductPlan join(left, {ColumnName("l", "k")}, right, {ColumnName("r", "k")},
                   HashJoinMode::kInMemory, JoinKind::kInner);
  EXPECT_FALSE(join.BuildLeft());
}

TEST_F(PlanTest, SearchIndexCboSelectivityCrossoverAndSafetyGuards) {
  auto make_search_tbl = [&](const std::string& name, size_t nrows,
                             size_t body_len, bool ci_col) {
    Column id("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    Column body("body", ValueType::kVarChar);
    if (ci_col) {
      body.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    }
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl,
                          rs_->CreateTable(ctx, Schema(name, {id, body})));
    const std::string pad(body_len, 'x');
    for (size_t i = 0; i < nrows; ++i) {
      std::string text = pad;
      text += (i % 7 == 0) ? " alpha" : " beta";
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(static_cast<int64_t>(i)),
                                               Value(std::move(text))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, name,
        IndexSchema(name + "_sidx", {1}, {}, IndexMode::kSearchBigram)));
    ASSERT_SUCCESS(ctx.PreCommit());
    TransactionContext sctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(sctx, name));
    ASSERT_SUCCESS(sctx.PreCommit());
  };

  make_search_tbl("SearchCboTbl", 1000, 100, false);
  make_search_tbl("SearchWideTbl", 400, 600, false);
  make_search_tbl("SearchCiTbl", 1000, 100, true);

  const cascades::ImplementationRule* scan_rule = nullptr;
  for (const auto& rule : DefaultImplementationRules().Rules()) {
    if (rule.Name() == "scan") {
      scan_rule = &rule;
      break;
    }
  }
  ASSERT_NE(scan_rule, nullptr);

  auto cost_for = [&](const std::string& rel, const Expression& pred,
                      size_t dop = 1,
                      size_t limit_hint = std::numeric_limits<size_t>::max()) {
    TransactionContext ctx = rs_->BeginContext();
    auto tbl = ctx.GetTable(rel);
    auto st = ctx.GetStats(rel);
    EXPECT_TRUE(tbl.HasValue());
    EXPECT_TRUE(st.HasValue());
    cascades::Memo memo;
    const cascades::GroupId root = memo.Build({rel});
    if (pred) {
      EXPECT_TRUE(memo.MergeScanFilter(root, pred));
    }
    const cascades::LogicalExpression le = memo.Get(root).expressions.front();
    cascades::RuleContext rctx;
    rctx.tables[rel] = tbl.Value();
    rctx.statistics[rel] = st.Value();
    rctx.effective_dop = dop;
    cascades::PhysicalProperties props;
    props.limit_hint = limit_hint;
    const auto alts = scan_rule->Apply(memo, root, le, {}, props, rctx);
    EXPECT_EQ(ctx.Abort(), Status::kSuccess);
    std::vector<cascades::PlanAlternative> full;
    for (const auto& alt : alts) {
      const PlanBase* cur = alt.plan.get();
      while (cur != nullptr && cur->PlanChildren().size() == 1 &&
             cur->NodeKind() != PlanKind::kFullScan) {
        cur = cur->PlanChildren().front();
      }
      if (cur != nullptr && cur->NodeKind() == PlanKind::kFullScan) {
        full.push_back(alt);
      }
    }
    return full;
  };

  // Baseline unindexed cost for SearchCboTbl.
  const auto base = cost_for("SearchCboTbl", Expression());
  ASSERT_EQ(base.size(), 1U);
  EXPECT_TRUE(base[0].has_startup_cost);
  EXPECT_LE(base[0].startup_cost, base[0].local_cost);

  // High-selectivity multi-bigram SEARCH_SUBSTRING beats FullScan.
  const Expression rare_search = FunctionCallExp(
      "SEARCH_SUBSTRING", {ColumnValueExp(ColumnName("SearchCboTbl", "body")),
                           ConstantValueExp(Value("rare_unique_token_xyz"))});
  const auto rare_alts = cost_for("SearchCboTbl", rare_search);
  ASSERT_EQ(rare_alts.size(), 1U);
  EXPECT_TRUE(rare_alts[0].has_startup_cost);
  EXPECT_LE(rare_alts[0].startup_cost, rare_alts[0].local_cost);
  EXPECT_LT(rare_alts[0].local_cost, base[0].local_cost);
  const auto rare_lim = cost_for("SearchCboTbl", rare_search, 1, 1);
  ASSERT_EQ(rare_lim.size(), 1U);
  EXPECT_GE(rare_lim[0].local_cost, rare_alts[0].startup_cost);
  EXPECT_DOUBLE_EQ(rare_lim[0].startup_cost, rare_alts[0].startup_cost);

  // 1-char query yields zero bigrams -> falls back to FullScan (same scan I/O
  // and startup as unfiltered baseline, plus pushed-down filter CPU).
  const Expression short_search = FunctionCallExp(
      "SEARCH_SUBSTRING", {ColumnValueExp(ColumnName("SearchCboTbl", "body")),
                           ConstantValueExp(Value("a"))});
  const auto short_alts = cost_for("SearchCboTbl", short_search);
  ASSERT_EQ(short_alts.size(), 1U);
  EXPECT_DOUBLE_EQ(short_alts[0].cost_breakdown.rand_io, 0.0);
  EXPECT_DOUBLE_EQ(short_alts[0].cost_breakdown.seq_io,
                   base[0].cost_breakdown.seq_io);
  EXPECT_GT(short_alts[0].cost_breakdown.cpu, 0.0);
  EXPECT_DOUBLE_EQ(short_alts[0].local_cost - short_alts[0].cost_breakdown.cpu,
                   base[0].local_cost);

  // Low-selectivity LIKE on a wide column (est_sel > 0.25) falls back.
  // Use a bigram ("xx") present in every row so BigramDfStats also reports
  // high frequency (df = 1.0) rather than a 0-df miss.
  const auto wide_base = cost_for("SearchWideTbl", Expression());
  ASSERT_EQ(wide_base.size(), 1U);
  const Expression broad_like = BinaryExpressionExp(
      ColumnValueExp(ColumnName("SearchWideTbl", "body")),
      BinaryOperation::kLike, ConstantValueExp(Value("%xx%")));
  const auto wide_like = cost_for("SearchWideTbl", broad_like);
  ASSERT_EQ(wide_like.size(), 1U);
  EXPECT_DOUBLE_EQ(wide_like[0].cost_breakdown.rand_io, 0.0);
  EXPECT_DOUBLE_EQ(wide_like[0].cost_breakdown.seq_io,
                   wide_base[0].cost_breakdown.seq_io);
  EXPECT_GT(wide_like[0].cost_breakdown.cpu, 0.0);
  EXPECT_DOUBLE_EQ(wide_like[0].local_cost - wide_like[0].cost_breakdown.cpu,
                   wide_base[0].local_cost);

  // Collated und:ci column skips non-exact LIKE search-index costing.
  const auto ci_base = cost_for("SearchCiTbl", Expression());
  ASSERT_EQ(ci_base.size(), 1U);
  const Expression ci_like = BinaryExpressionExp(
      ColumnValueExp(ColumnName("SearchCiTbl", "body")), BinaryOperation::kLike,
      ConstantValueExp(Value("%rare_unique_token_xyz%")));
  const auto ci_alts = cost_for("SearchCiTbl", ci_like);
  ASSERT_EQ(ci_alts.size(), 1U);
  EXPECT_DOUBLE_EQ(ci_alts[0].cost_breakdown.rand_io, 0.0);
  EXPECT_DOUBLE_EQ(ci_alts[0].cost_breakdown.seq_io,
                   ci_base[0].cost_breakdown.seq_io);
  EXPECT_GT(ci_alts[0].cost_breakdown.cpu, 0.0);
  EXPECT_DOUBLE_EQ(ci_alts[0].local_cost - ci_alts[0].cost_breakdown.cpu,
                   ci_base[0].local_cost);
}

TEST_F(PlanTest, MergeJoinPricesUnsortedSortAndWidthSymmetricallyWithHashJoin) {
  {
    TransactionContext w = rs_->BeginContext();
    Schema wide_l("WideL", {Column("k", ValueType::kInt64),
                            Column("p1", ValueType::kVarChar),
                            Column("p2", ValueType::kVarChar)});
    Schema wide_r("WideR", {Column("k", ValueType::kInt64),
                            Column("p1", ValueType::kVarChar),
                            Column("p2", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, tl, rs_->CreateTable(w, wide_l));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, rs_->CreateTable(w, wide_r));
    const std::string pad(256, 'x');
    for (int64_t i = 0; i < 4; ++i) {
      ASSERT_SUCCESS(tl.Insert(w.txn_, Row({Value(i), Value(std::string(pad)),
                                            Value(std::string(pad))}))
                         .GetStatus());
      ASSERT_SUCCESS(tr.Insert(w.txn_, Row({Value(i), Value(std::string(pad)),
                                            Value(std::string(pad))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
    TransactionContext sw = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(sw, "WideL"));
    ASSERT_SUCCESS(rs_->RefreshStatistics(sw, "WideR"));
    ASSERT_SUCCESS(sw.PreCommit());
  }

  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, lt, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rt, ctx.GetTable("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ls,
                        ctx.GetStats("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, rs,
                        ctx.GetStats("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wlt, ctx.GetTable("WideL"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wrt, ctx.GetTable("WideR"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, wls,
                        ctx.GetStats("WideL"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, wrs,
                        ctx.GetStats("WideR"));

  const cascades::ImplementationRule* hash_rule = nullptr;
  const cascades::ImplementationRule* merge_rule = nullptr;
  for (const auto& rule : DefaultImplementationRules().Rules()) {
    if (rule.Name() == "hash_join") {
      hash_rule = &rule;
    } else if (rule.Name() == "merge_join") {
      merge_rule = &rule;
    }
  }
  ASSERT_NE(hash_rule, nullptr);
  ASSERT_NE(merge_rule, nullptr);

  cascades::Memo narrow_memo;
  const cascades::GroupId narrow_root = narrow_memo.Build({"Sc1", "Sc2"});
  cascades::LogicalExpression narrow_le =
      narrow_memo.Get(narrow_root).expressions.front();
  narrow_le.predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("Sc1", "c1")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("Sc2", "d1")));

  Plan lu = std::make_shared<FullScanPlan>(*lt, *ls);
  Plan ru = std::make_shared<FullScanPlan>(*rt, *rs);
  cascades::RuleContext rctx;
  rctx.effective_dop = 1;

  for (const auto& [lr, rr] :
       std::vector<std::pair<double, double>>{{1.0, 1.0}, {2.0, 1.0}}) {
    const std::vector<cascades::BestPlan> ch{
        cascades::BestPlan{.plan = lu, .estimated_rows = lr},
        cascades::BestPlan{.plan = ru, .estimated_rows = rr}};
    const auto hj = hash_rule->Apply(narrow_memo, narrow_root, narrow_le, ch,
                                     cascades::PhysicalProperties{}, rctx);
    const auto mj = merge_rule->Apply(narrow_memo, narrow_root, narrow_le, ch,
                                      cascades::PhysicalProperties{}, rctx);
    ASSERT_FALSE(hj.empty());
    ASSERT_FALSE(mj.empty());
    EXPECT_LT(hj[0].local_cost, mj[0].local_cost)
        << "unsorted (" << lr << ", " << rr << ")";
  }

  Plan ls_ord = std::make_shared<SortPlan>(
      lu, std::vector<SortKey>{
              {ColumnValueExp(ColumnName("Sc1", "c1")), true, std::nullopt}});
  Plan rs_ord = std::make_shared<SortPlan>(
      ru, std::vector<SortKey>{
              {ColumnValueExp(ColumnName("Sc2", "d1")), true, std::nullopt}});
  const std::vector<cascades::BestPlan> sorted_1x1{
      cascades::BestPlan{.plan = ls_ord, .estimated_rows = 1.0},
      cascades::BestPlan{.plan = rs_ord, .estimated_rows = 1.0}};
  const auto hj_s =
      hash_rule->Apply(narrow_memo, narrow_root, narrow_le, sorted_1x1,
                       cascades::PhysicalProperties{}, rctx);
  const auto mj_s =
      merge_rule->Apply(narrow_memo, narrow_root, narrow_le, sorted_1x1,
                        cascades::PhysicalProperties{}, rctx);
  ASSERT_FALSE(hj_s.empty());
  ASSERT_FALSE(mj_s.empty());
  EXPECT_LT(mj_s[0].local_cost, hj_s[0].local_cost);

  cascades::Memo wide_memo;
  const cascades::GroupId wide_root = wide_memo.Build({"WideL", "WideR"});
  cascades::LogicalExpression wide_le =
      wide_memo.Get(wide_root).expressions.front();
  wide_le.predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("WideL", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("WideR", "k")));
  Plan wlu = std::make_shared<FullScanPlan>(*wlt, *wls);
  Plan wru = std::make_shared<FullScanPlan>(*wrt, *wrs);
  const std::vector<cascades::BestPlan> narrow_2x2{
      cascades::BestPlan{.plan = lu, .estimated_rows = 2.0},
      cascades::BestPlan{.plan = ru, .estimated_rows = 2.0}};
  const std::vector<cascades::BestPlan> wide_2x2{
      cascades::BestPlan{.plan = wlu, .estimated_rows = 2.0},
      cascades::BestPlan{.plan = wru, .estimated_rows = 2.0}};
  cascades::RuleContext wide_rctx;
  wide_rctx.effective_dop = 1;
  wide_rctx.tables = {{"WideL", wlt}, {"WideR", wrt}};
  wide_rctx.statistics = {{"WideL", wls}, {"WideR", wrs}};
  const auto mj_narrow =
      merge_rule->Apply(narrow_memo, narrow_root, narrow_le, narrow_2x2,
                        cascades::PhysicalProperties{}, rctx);
  const auto mj_wide =
      merge_rule->Apply(wide_memo, wide_root, wide_le, wide_2x2,
                        cascades::PhysicalProperties{}, wide_rctx);
  const auto hj_wide =
      hash_rule->Apply(wide_memo, wide_root, wide_le, wide_2x2,
                       cascades::PhysicalProperties{}, wide_rctx);
  ASSERT_FALSE(mj_narrow.empty());
  ASSERT_FALSE(mj_wide.empty());
  ASSERT_FALSE(hj_wide.empty());
  EXPECT_GT(mj_wide[0].local_cost, mj_narrow[0].local_cost);
  EXPECT_LT(hj_wide[0].local_cost, mj_wide[0].local_cost);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(PlanTest, JoinedStatsPreservesDistinctL4NormOnSubsetSides) {
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("w", ValueType::kInt64)});
  TableStatistics lts(lsc);
  TableStatistics rts(rsc);
  ColumnStats lk =
      ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 20, {},
                                {{.value = Value(int64_t{1}), .count = 1}},
                                {{.value = Value(int64_t{100}), .count = 1}},
                                {}, 0.0, 25.0, 10.0, 8.0, 0, true, true);
  lk.SetNormsV9(/*l1=*/100.0, /*l2=*/25.0, /*l4=*/14.5, /*linf=*/10.0,
                /*l2_est=*/24.0, /*norms_exact_upper=*/true,
                /*linf_exact_upper=*/true);
  ColumnStats lv =
      ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10, {}, {}, {}, {},
                                0.0, 32.0, 12.0, 8.0, 0, true, true);
  lv.SetNormsV9(/*l1=*/100.0, /*l2=*/32.0, /*l4=*/18.25, /*linf=*/12.0,
                /*l2_est=*/31.0, /*norms_exact_upper=*/true,
                /*linf_exact_upper=*/true);
  lts.Assign(100, {lk, lv}, /*layout_generation=*/1, /*is_measured=*/true);

  ColumnStats rk =
      ColumnStats::FromRawParts(ValueType::kInt64, 50, 0, 50, {},
                                {{.value = Value(int64_t{10}), .count = 1}},
                                {{.value = Value(int64_t{80}), .count = 1}}, {},
                                0.0, 7.5, 1.0, 8.0, 0, true, true);
  rk.SetNormsV9(/*l1=*/50.0, /*l2=*/7.5, /*l4=*/3.25, /*linf=*/1.0,
                /*l2_est=*/7.5, /*norms_exact_upper=*/true,
                /*linf_exact_upper=*/true);
  ColumnStats rw =
      ColumnStats::FromRawParts(ValueType::kInt64, 50, 0, 25, {}, {}, {}, {},
                                0.0, 11.0, 4.0, 8.0, 0, true, true);
  rw.SetNormsV9(/*l1=*/50.0, /*l2=*/11.0, /*l4=*/5.75, /*linf=*/4.0,
                /*l2_est=*/11.0, /*norms_exact_upper=*/true,
                /*linf_exact_upper=*/true);
  rts.Assign(50, {rk, rw}, /*layout_generation=*/1, /*is_measured=*/true);

  plan_detail::JoinedStatsOptions opts;
  opts.left_unique_on_keys = true;
  opts.right_unique_on_keys = true;
  const TableStatistics joined = plan_detail::JoinedStats(
      lts, lsc, rts, rsc, JoinKind::kInner, 50, {ColumnName("l", "k")},
      {ColumnName("r", "k")}, opts);

  ASSERT_EQ(joined.Columns(), 4U);
  EXPECT_DOUBLE_EQ(joined.Column(0).DegreeL2Norm(), 25.0);
  EXPECT_DOUBLE_EQ(joined.Column(0).DegreeL4Norm(), 14.5);
  EXPECT_DOUBLE_EQ(joined.Column(1).DegreeL2Norm(), 32.0);
  EXPECT_DOUBLE_EQ(joined.Column(1).DegreeL4Norm(), 18.25);
  EXPECT_DOUBLE_EQ(joined.Column(2).DegreeL2Norm(), 7.5);
  EXPECT_DOUBLE_EQ(joined.Column(2).DegreeL4Norm(), 3.25);
  EXPECT_DOUBLE_EQ(joined.Column(3).DegreeL2Norm(), 11.0);
  EXPECT_DOUBLE_EQ(joined.Column(3).DegreeL4Norm(), 5.75);
  EXPECT_TRUE(joined.Column(0).NormsExactUpper());
  EXPECT_TRUE(joined.Column(2).NormsExactUpper());
}

TEST_F(PlanTest, SerialIndexJoinPreservesLeftOrderingAndCollation) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl1, ctx.GetTable("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, ctx.GetTable("Sc2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ts1,
                        ctx.GetStats("Sc1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ts2,
                        ctx.GetStats("Sc2"));

  const Expression c1_expr = ColumnValueExp(ColumnName("Sc1", "c1"));
  const Expression d1_expr = ColumnValueExp(ColumnName("Sc2", "d1"));
  Plan sorted_left = std::make_shared<SortPlan>(
      std::make_shared<FullScanPlan>(*tbl1, *ts1),
      std::vector<SortKey>{{c1_expr, /*ascending=*/true,
                            /*nulls_first=*/true, Collation::kBinary}});

  for (JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSemi,
                        JoinKind::kAnti}) {
    const Schema out_sc = plan_detail::BuildJoinOutputSchema(
        sorted_left->GetSchema(), tbl2->GetSchema(), kind);
    auto ij = std::make_shared<ProductPlan>(
        sorted_left, std::vector<ColumnName>{ColumnName("Sc1", "c1")}, *tbl2,
        tbl2->GetIndex(0), std::vector<ColumnName>{ColumnName("Sc2", "d1")},
        *ts2, out_sc, std::nullopt, kind);

    EXPECT_TRUE(ij->PreservesLeftOrder());
    EXPECT_TRUE(ij->IsOrderedBy({c1_expr}, {true}, {true}));
    EXPECT_FALSE(ij->IsOrderedBy({c1_expr}, {false}, {false}));
    EXPECT_FALSE(ij->IsOrderedBy({d1_expr}, {true}, {true}));
    EXPECT_EQ(ij->OrderCollation(), sorted_left->OrderCollation());
    EXPECT_EQ(ij->OrderCollationAt(0), sorted_left->OrderCollationAt(0));
  }

  // Null-safe keys fall back to HashJoin and must not claim left ordering.
  auto ns_ij = std::make_shared<ProductPlan>(
      sorted_left, std::vector<ColumnName>{ColumnName("Sc1", "c1")}, *tbl2,
      tbl2->GetIndex(0), std::vector<ColumnName>{ColumnName("Sc2", "d1")},
      *ts2);
  ns_ij->SetJoinNotes({true}, Expression());
  EXPECT_FALSE(ns_ij->PreservesLeftOrder());
  EXPECT_FALSE(ns_ij->IsOrderedBy({c1_expr}, {true}, {true}));

  // HashJoin and CrossJoin never claim left ordering.
  auto hj = std::make_shared<ProductPlan>(
      sorted_left, std::vector<ColumnName>{ColumnName("Sc1", "c1")},
      std::make_shared<FullScanPlan>(*tbl2, *ts2),
      std::vector<ColumnName>{ColumnName("Sc2", "d1")});
  EXPECT_FALSE(hj->PreservesLeftOrder());
  EXPECT_FALSE(hj->IsOrderedBy({c1_expr}, {true}, {true}));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(PlanTest, SetOperationPlanMultiColumnHllOverlapAndDifference) {
  const auto mix = [](uint64_t x) {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27U)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31U);
  };
  const auto make_hll = [&](uint64_t begin, uint64_t end) {
    auto hll = std::make_shared<stats::HllSketch>();
    for (uint64_t i = begin; i <= end; ++i) {
      hll->AddHash(mix(i));
    }
    return hll;
  };
  const Schema sc(
      "t", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  Table tbl(sc, 1);
  const auto make_col = [](size_t nn, size_t nulls, size_t ndv,
                           std::shared_ptr<const stats::HllSketch> hll) {
    return ColumnStats::FromRawParts(ValueType::kInt64, nn, nulls, ndv, {}, {},
                                     {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true,
                                     false, ndv, std::move(hll));
  };
  const auto make_plan = [&](size_t rows, ColumnStats c0, ColumnStats c1) {
    TableStatistics st(sc);
    st.Assign(rows, {std::move(c0), std::move(c1)}, 0, true);
    return std::make_shared<FullScanPlan>(tbl, st);
  };

  // Sparse 2-column plans: 1..50, 26..75 (50% overlap), 51..100 (disjoint),
  // 1..100 (superset), and duplicate rows with same 50 distinct keys.
  const auto h1 = make_hll(1, 50);
  const auto h2 = make_hll(26, 75);
  const auto h3 = make_hll(51, 100);
  const auto h_wide = make_hll(1, 100);
  const Plan p1 =
      make_plan(50, make_col(50, 0, 50, h1), make_col(50, 0, 50, h1));
  const Plan p2 =
      make_plan(50, make_col(50, 0, 50, h2), make_col(50, 0, 50, h2));
  const Plan p3 =
      make_plan(50, make_col(50, 0, 50, h3), make_col(50, 0, 50, h3));
  const Plan p_col1_disj =
      make_plan(50, make_col(50, 0, 50, h1), make_col(50, 0, 50, h3));
  const Plan p_wide = make_plan(100, make_col(100, 0, 100, h_wide),
                                make_col(100, 0, 100, h_wide));
  // Attach an exact FD k1 -> k2 so BranchDistinctRows reports 50 distinct
  // tuples (not independent 200 / 100), exercising duplicate/bag semantics.
  const auto make_dup_plan = [&](size_t rows,
                                 std::shared_ptr<const stats::HllSketch> hll) {
    TableStatistics st(sc);
    st.Assign(rows, {make_col(rows, 0, 50, hll), make_col(rows, 0, 50, hll)}, 0,
              true);
    st.SetFunctionalDepsForTesting({stats::FunctionalDependencyStat{
        .determinant_cols = {0},
        .dependent_col = 1,
        .degree = 1.0,
        .support_rows = static_cast<uint32_t>(rows),
        .exact_full_scan = true,
    }});
    return std::make_shared<FullScanPlan>(tbl, st);
  };
  const Plan p1_dup4 = make_dup_plan(200, h1);
  const Plan p2_dup2 = make_dup_plan(100, h2);
  const Plan p1_dup2 = make_dup_plan(100, h1);
  // Without joint correlation stats, independent NDVs (50 * 50) saturate at
  // row count (200 / 100).
  const Plan p1_indep_dup4 =
      make_plan(200, make_col(200, 0, 50, h1), make_col(200, 0, 50, h1));
  const Plan p2_indep_dup2 =
      make_plan(100, make_col(100, 0, 50, h2), make_col(100, 0, 50, h2));
  const Plan p_empty =
      make_plan(0, make_col(0, 0, 0, nullptr), make_col(0, 0, 0, nullptr));

  // UNION / UNION ALL / INTERSECT / EXCEPT / EXCEPT ALL on sparse 2-column.
  // Without an exact single-column FD, multi-column UNION/EXCEPT decays from
  // the marginal upper bound min_i(frac_i) to the independence product scaled
  // by rhs_distinct / prod(rhs_col_ndv), avoiding false collapse on disjoint
  // tuples sharing per-column domains (e.g. (n, n) vs (n, n%100+1)).
  EXPECT_EQ(SetOperationPlan({p1, p2}, SetOperationKind::kUnion).EmitRowCount(),
            100U);
  EXPECT_EQ(SetOperationPlan({p1, p3}, SetOperationKind::kUnion).EmitRowCount(),
            100U);
  EXPECT_EQ(SetOperationPlan({p1, p1}, SetOperationKind::kUnion).EmitRowCount(),
            99U);
  EXPECT_EQ(SetOperationPlan({p1, p_col1_disj}, SetOperationKind::kUnion)
                .EmitRowCount(),
            100U);
  EXPECT_EQ(
      SetOperationPlan({p1, p_wide}, SetOperationKind::kUnion).EmitRowCount(),
      149U);
  EXPECT_EQ(
      SetOperationPlan({p_wide, p1}, SetOperationKind::kUnion).EmitRowCount(),
      149U);
  EXPECT_EQ(SetOperationPlan({p1_dup4, p2_dup2}, SetOperationKind::kUnion)
                .EmitRowCount(),
            75U);
  EXPECT_EQ(
      SetOperationPlan({p1_indep_dup4, p2_indep_dup2}, SetOperationKind::kUnion)
          .EmitRowCount(),
      298U);
  EXPECT_EQ(
      SetOperationPlan({p1, p2, p3}, SetOperationKind::kUnion).EmitRowCount(),
      150U);
  EXPECT_EQ(
      SetOperationPlan({p1, p1, p1}, SetOperationKind::kUnion).EmitRowCount(),
      147U);
  EXPECT_EQ(SetOperationPlan({p_empty, p1, p2}, SetOperationKind::kUnion)
                .EmitRowCount(),
            100U);
  EXPECT_EQ(SetOperationPlan({p1_dup4, p2_dup2}, SetOperationKind::kUnionAll)
                .EmitRowCount(),
            300U);

  // Shared marginal domains with no FD (modeling (n, n) vs (n, n%100+1)) yield
  // ~1% joint overlap instead of collapsing EXCEPT 100 -> 0 or UNION 200 ->
  // 100.
  const Plan p_dom_100 = make_plan(100, make_col(100, 0, 100, h_wide),
                                   make_col(100, 0, 100, h_wide));
  EXPECT_EQ(SetOperationPlan({p_dom_100, p_dom_100}, SetOperationKind::kExcept)
                .EmitRowCount(),
            99U);
  EXPECT_EQ(SetOperationPlan({p_dom_100, p_dom_100}, SetOperationKind::kUnion)
                .EmitRowCount(),
            199U);

  EXPECT_EQ(
      SetOperationPlan({p1, p2}, SetOperationKind::kIntersect).EmitRowCount(),
      25U);
  EXPECT_EQ(SetOperationPlan({p1, p_col1_disj}, SetOperationKind::kIntersect)
                .EmitRowCount(),
            0U);
  EXPECT_EQ(
      SetOperationPlan({p1_dup4, p2_dup2}, SetOperationKind::kIntersectAll)
          .EmitRowCount(),
      50U);

  EXPECT_EQ(
      SetOperationPlan({p1, p2}, SetOperationKind::kExcept).EmitRowCount(),
      50U);
  EXPECT_EQ(
      SetOperationPlan({p1, p3}, SetOperationKind::kExcept).EmitRowCount(),
      50U);
  EXPECT_EQ(
      SetOperationPlan({p1, p1}, SetOperationKind::kExcept).EmitRowCount(),
      49U);
  EXPECT_EQ(SetOperationPlan({p1, p_col1_disj}, SetOperationKind::kExcept)
                .EmitRowCount(),
            50U);
  // Without an FD, {1..50} \ ({26..75} u {51..100}) stays near 50 and
  // {1..50} \ ({26..75} u {1..25}) does not collapse to 0.
  const auto h_lo = make_hll(1, 25);
  const Plan p_lo =
      make_plan(25, make_col(25, 0, 25, h_lo), make_col(25, 0, 25, h_lo));
  EXPECT_EQ(
      SetOperationPlan({p1, p2, p3}, SetOperationKind::kExcept).EmitRowCount(),
      50U);
  EXPECT_EQ(SetOperationPlan({p1, p2, p_lo}, SetOperationKind::kExcept)
                .EmitRowCount(),
            49U);
  EXPECT_EQ(
      SetOperationPlan({p_empty, p1}, SetOperationKind::kExcept).EmitRowCount(),
      0U);
  EXPECT_EQ(
      SetOperationPlan({p1, p_empty}, SetOperationKind::kExcept).EmitRowCount(),
      50U);

  // EXCEPT vs EXCEPT ALL bag semantics with internal duplicates.
  EXPECT_EQ(SetOperationPlan({p1_dup4, p2_dup2}, SetOperationKind::kExcept)
                .EmitRowCount(),
            25U);
  EXPECT_EQ(SetOperationPlan({p1_dup4, p2_dup2}, SetOperationKind::kExceptAll)
                .EmitRowCount(),
            150U);
  EXPECT_EQ(SetOperationPlan({p1_dup4, p1_dup2}, SetOperationKind::kExceptAll)
                .EmitRowCount(),
            100U);
  EXPECT_EQ(SetOperationPlan({p1_dup2, p1_dup4}, SetOperationKind::kExceptAll)
                .EmitRowCount(),
            0U);

  // NULL handling: both all-NULL, one all-NULL vs non-NULL disjoint, and
  // one all-NULL vs mixed NULL/non-NULL conservative fallback.
  const Plan p_null_col1 =
      make_plan(50, make_col(50, 0, 50, h1), make_col(0, 50, 0, nullptr));
  const Plan p_null_col1_ov =
      make_plan(50, make_col(50, 0, 50, h2), make_col(0, 50, 0, nullptr));
  const Plan p_mixed_col1 =
      make_plan(50, make_col(50, 0, 50, h1), make_col(40, 10, 40, h1));
  EXPECT_EQ(
      SetOperationPlan({p_null_col1, p_null_col1_ov}, SetOperationKind::kUnion)
          .EmitRowCount(),
      75U);
  EXPECT_EQ(
      SetOperationPlan({p_null_col1, p_null_col1_ov}, SetOperationKind::kExcept)
          .EmitRowCount(),
      25U);
  EXPECT_EQ(SetOperationPlan({p_null_col1, p1}, SetOperationKind::kUnion)
                .EmitRowCount(),
            100U);
  EXPECT_EQ(SetOperationPlan({p_null_col1, p1}, SetOperationKind::kExcept)
                .EmitRowCount(),
            50U);
  EXPECT_EQ(
      SetOperationPlan({p_null_col1, p_mixed_col1}, SetOperationKind::kUnion)
          .EmitRowCount(),
      100U);
  EXPECT_EQ(
      SetOperationPlan({p_null_col1, p_mixed_col1}, SetOperationKind::kExcept)
          .EmitRowCount(),
      50U);

  // Missing HLL on one column stays conservative (0% overlap / 0% removal).
  const Plan p_no_hll =
      make_plan(50, make_col(50, 0, 50, h1), make_col(50, 0, 50, nullptr));
  EXPECT_EQ(
      SetOperationPlan({p1, p_no_hll}, SetOperationKind::kUnion).EmitRowCount(),
      100U);
  EXPECT_EQ(SetOperationPlan({p1, p_no_hll}, SetOperationKind::kExcept)
                .EmitRowCount(),
            50U);
  EXPECT_EQ(SetOperationPlan({p1, p_no_hll}, SetOperationKind::kExceptAll)
                .EmitRowCount(),
            50U);

  // Dense 2-column sketches: disjoint avoids spurious removal; without an FD,
  // 50% marginal overlap and identical domains stay conservative; with an exact
  // single-column FD, 50% overlap tracks ~1.5x UNION / ~0.5x EXCEPT and
  // identical stays near 10k / non-zero.
  const auto d1 = make_hll(100001, 110000);
  const auto d2 = make_hll(105001, 115000);
  const auto d3 = make_hll(200001, 210000);
  const Plan pd1 = make_plan(10000, make_col(10000, 0, 10000, d1),
                             make_col(10000, 0, 10000, d1));
  const Plan pd2 = make_plan(10000, make_col(10000, 0, 10000, d2),
                             make_col(10000, 0, 10000, d2));
  const Plan pd3 = make_plan(10000, make_col(10000, 0, 10000, d3),
                             make_col(10000, 0, 10000, d3));
  const auto make_dense_fd_plan =
      [&](std::shared_ptr<const stats::HllSketch> hll) {
        TableStatistics st(sc);
        st.Assign(
            10000,
            {make_col(10000, 0, 10000, hll), make_col(10000, 0, 10000, hll)}, 0,
            true);
        st.SetFunctionalDepsForTesting({stats::FunctionalDependencyStat{
            .determinant_cols = {0},
            .dependent_col = 1,
            .degree = 1.0,
            .support_rows = 10000U,
            .exact_full_scan = true,
        }});
        return std::make_shared<FullScanPlan>(tbl, st);
      };
  const Plan pd1_fd = make_dense_fd_plan(d1);
  const Plan pd2_fd = make_dense_fd_plan(d2);
  EXPECT_EQ(
      SetOperationPlan({pd1, pd3}, SetOperationKind::kUnion).EmitRowCount(),
      20000U);
  EXPECT_EQ(
      SetOperationPlan({pd1, pd3}, SetOperationKind::kExcept).EmitRowCount(),
      10000U);
  EXPECT_GE(
      SetOperationPlan({pd1, pd2}, SetOperationKind::kUnion).EmitRowCount(),
      19900U);
  EXPECT_GE(
      SetOperationPlan({pd1, pd2}, SetOperationKind::kExcept).EmitRowCount(),
      9900U);
  EXPECT_GE(
      SetOperationPlan({pd1, pd1}, SetOperationKind::kUnion).EmitRowCount(),
      19990U);
  EXPECT_GE(
      SetOperationPlan({pd1, pd1}, SetOperationKind::kExcept).EmitRowCount(),
      9990U);
  const size_t du_ov =
      SetOperationPlan({pd1_fd, pd2_fd}, SetOperationKind::kUnion)
          .EmitRowCount();
  const size_t de_ov =
      SetOperationPlan({pd1_fd, pd2_fd}, SetOperationKind::kExcept)
          .EmitRowCount();
  EXPECT_GT(du_ov, 13000U);
  EXPECT_LT(du_ov, 17000U);
  EXPECT_GT(de_ov, 3000U);
  EXPECT_LT(de_ov, 7000U);
  const size_t du_same =
      SetOperationPlan({pd1_fd, pd1_fd}, SetOperationKind::kUnion)
          .EmitRowCount();
  const size_t de_same =
      SetOperationPlan({pd1_fd, pd1_fd}, SetOperationKind::kExcept)
          .EmitRowCount();
  EXPECT_GE(du_same, 10000U);
  EXPECT_LT(du_same, 11000U);
  EXPECT_GT(de_same, 0U);
  EXPECT_LT(de_same, 1000U);
  // Small vs huge dense sketch stays conservative (within 3*SE noise).
  EXPECT_EQ(
      SetOperationPlan({p1, pd1}, SetOperationKind::kUnion).EmitRowCount(),
      10050U);
  EXPECT_EQ(
      SetOperationPlan({p1, pd1}, SetOperationKind::kExcept).EmitRowCount(),
      50U);
}

TEST_F(PlanTest, LiveRowsWiringForRemainingPlansAndFilteredEstimate) {
  Column vec_col("emb", ValueType::kBytes);
  vec_col.SetVectorDimension(2);
  std::string vec_payload;
  ASSERT_SUCCESS(
      EncodeVectorPayload(std::vector<float>{1.0F, 0.0F}, &vec_payload));
  const Value q_vec = Value::VectorFromPayload(vec_payload);
  const Schema sc("LiveTbl", {Column("k", ValueType::kInt64),
                              Column("v", ValueType::kInt64), vec_col});
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rs_->CreateTable(ctx, sc));
    ASSERT_SUCCESS(rs_->CreateIndex(
        ctx, "LiveTbl", IndexSchema("idx_k", {0}, {}, IndexMode::kUnique)));
    for (int64_t i = 1; i <= 100; ++i) {
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 10), q_vec}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSERT_SUCCESS(rs_->RefreshStatistics(ctx, "LiveTbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("LiveTbl"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, base_st,
                        ctx.GetStats("LiveTbl"));
  ASSERT_EQ(tbl->IndexCount(), 1U);
  const Index& idx = tbl->GetIndex(0);

  TableStatistics grown = *base_st;
  grown.SetModificationCount(400);
  grown.SetDeletedModificationCount(0);
  ASSERT_EQ(grown.Rows(), 100U);
  ASSERT_EQ(grown.LiveRows(), 500U);

  TableStatistics shrunk = *base_st;
  shrunk.SetModificationCount(80);
  shrunk.SetDeletedModificationCount(80);
  ASSERT_EQ(shrunk.LiveRows(), 20U);

  const Schema k_sc("LiveTbl", {Column("k", ValueType::kInt64)});
  const std::vector<NamedExpression> k_items{
      NamedExpression("k", ColumnValueExp("k"))};
  SkipScanDistinctPlan ss_grown(*tbl, idx, grown, true, k_items, k_sc);
  SkipScanDistinctPlan ss_shrunk(*tbl, idx, shrunk, true, k_items, k_sc);
  EXPECT_EQ(ss_grown.AccessRowCount(), 500U);
  EXPECT_EQ(ss_shrunk.AccessRowCount(), 20U);

  const Plan left_1000 = std::make_shared<FullScanPlan>(
      *tbl, TableStatistics(sc).ScaleToRows(1000));
  ProductPlan idx_join_shrunk(left_1000, {ColumnName("k")}, *tbl, idx,
                              {ColumnName("k")}, shrunk);
  ProductPlan idx_join_grown(left_1000, {ColumnName("k")}, *tbl, idx,
                             {ColumnName("k")}, grown);
  EXPECT_LT(idx_join_shrunk.EmitRowCount(), idx_join_grown.EmitRowCount());

  Column rvec_col("remb", ValueType::kBytes);
  rvec_col.SetVectorDimension(2);
  const Schema lmj_out("lmj_out", {Column("lk", ValueType::kInt64),
                                   Column("lv", ValueType::kInt64), vec_col,
                                   Column("rv", ValueType::kInt64), rvec_col});
  LateMaterializationJoinPlan lmj_grown(left_1000, {ColumnName("k")}, *tbl, idx,
                                        {ColumnName("k")}, grown, nullptr,
                                        lmj_out, {1, 2}, true);
  LateMaterializationJoinPlan lmj_base(left_1000, {ColumnName("k")}, *tbl, idx,
                                       {ColumnName("k")}, *base_st, nullptr,
                                       lmj_out, {1, 2}, true);
  EXPECT_GT(lmj_grown.AccessRowCount(), lmj_base.AccessRowCount());
  EXPECT_GE(lmj_grown.EmitRowCount(), lmj_base.EmitRowCount());

  const Expression oor_pred =
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{100})));
  const Expression in_range_pred =
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{3})));
  const double oor_sel = grown.EstimateSelectivity(sc, oor_pred);
  ASSERT_GT(oor_sel, 0.0);
  EXPECT_DOUBLE_EQ(plan_detail::EstimateLiveFilteredRows(grown, sc, oor_pred),
                   static_cast<double>(grown.Rows()) * oor_sel);
  EXPECT_DOUBLE_EQ(
      plan_detail::EstimateLiveFilteredRows(grown, sc, in_range_pred),
      static_cast<double>(grown.LiveRows()) *
          grown.EstimateSelectivity(sc, in_range_pred));
  EXPECT_DOUBLE_EQ(
      plan_detail::EstimateLiveFilteredRows(shrunk, sc, in_range_pred),
      static_cast<double>(shrunk.LiveRows()) *
          shrunk.EstimateSelectivity(sc, in_range_pred));

  VectorSearchPlan vs_oor(*tbl, grown, "LiveTbl", "vec_idx", "emb", 2, q_vec,
                          /*top_k=*/1000, /*ef_search=*/1000, oor_pred);
  EXPECT_EQ(vs_oor.EmitRowCount(),
            static_cast<size_t>(
                std::ceil(static_cast<double>(grown.Rows()) * oor_sel)));
  EXPECT_EQ(vs_oor.AccessRowCount(), 500U);

  TableStatistics empty_grown(sc);
  empty_grown.Assign(
      0,
      {ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kBytes, 0, 0, 0, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 0.0, 0, false, true)},
      1, true);
  empty_grown.SetModificationCount(50);
  VectorSearchPlan vs_empty(*tbl, empty_grown, "LiveTbl", "vec_idx", "emb", 2,
                            q_vec, /*top_k=*/10, /*ef_search=*/16);
  EXPECT_EQ(vs_empty.EmitRowCount(), 10U);
  EXPECT_TRUE(vs_empty.GetStats().Column(0).Unmeasured());
  EXPECT_TRUE(vs_empty.GetStats().Column(1).Unmeasured());
  EXPECT_GT(vs_empty.GetStats().EstimateSelectivity(vs_empty.GetSchema(),
                                                    in_range_pred),
            0.0);

  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(PlanTest, SetOperationPlanIgnoresEmptyMeasuredStatsForLiveTables) {
  const auto make_hll = [](uint64_t begin, uint64_t end) {
    auto hll = std::make_shared<stats::HllSketch>();
    for (uint64_t i = begin; i <= end; ++i) {
      uint64_t x = i + 0x9E3779B97F4A7C15ULL;
      x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9ULL;
      x = (x ^ (x >> 27U)) * 0x94D049BB133111EBULL;
      hll->AddHash(x ^ (x >> 31U));
    }
    return hll;
  };
  const Schema sc1("t1", {Column("k", ValueType::kInt64)});
  const Schema sc2(
      "t2", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  Table t1(sc1, 1);
  Table t2(sc2, 2);

  const auto make_empty_live_st = [](const Schema& sc, size_t live_rows) {
    TableStatistics st(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {},
                                               {}, {}, {}, 0.0, 0.0, 0.0, 8.0,
                                               0, false, true));
    }
    st.Assign(0, std::move(cols), 1, true);
    st.SetModificationCount(live_rows);
    return st;
  };

  TableStatistics st1_meas(sc1);
  st1_meas.Assign(
      1000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0, 0, false, true, false,
                                 1000, make_hll(1, 1000))},
      1, true);
  const Plan p1_live =
      std::make_shared<FullScanPlan>(t1, make_empty_live_st(sc1, 1000));
  const Plan p1_meas = std::make_shared<FullScanPlan>(t1, st1_meas);

  const SetOperationPlan u1({p1_meas, p1_live}, SetOperationKind::kUnion);
  const SetOperationPlan i1({p1_meas, p1_live}, SetOperationKind::kIntersect);
  const SetOperationPlan e1({p1_live, p1_meas}, SetOperationKind::kExcept);

  EXPECT_EQ(u1.EmitRowCount(), 2000U);
  EXPECT_EQ(i1.EmitRowCount(), 1000U);
  EXPECT_EQ(e1.EmitRowCount(), 1000U);
  EXPECT_FALSE(u1.GetStats().IsMeasured());
  EXPECT_TRUE(u1.GetStats().Column(0).Unmeasured());
  EXPECT_FALSE(i1.GetStats().IsMeasured());
  EXPECT_TRUE(i1.GetStats().Column(0).Unmeasured());
  EXPECT_FALSE(e1.GetStats().IsMeasured());
  EXPECT_TRUE(e1.GetStats().Column(0).Unmeasured());

  TableStatistics st2_meas(sc2);
  const auto h2 = make_hll(1, 1000);
  st2_meas.Assign(1000,
                  {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000,
                                             {}, {}, {}, {}, 0.0, 0.0, 0.0, 8.0,
                                             0, false, true, false, 1000, h2),
                   ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000,
                                             {}, {}, {}, {}, 0.0, 0.0, 0.0, 8.0,
                                             0, false, true, false, 1000, h2)},
                  1, true);
  const Plan p2_live =
      std::make_shared<FullScanPlan>(t2, make_empty_live_st(sc2, 1000));
  const Plan p2_meas = std::make_shared<FullScanPlan>(t2, st2_meas);

  const SetOperationPlan u2({p2_meas, p2_live}, SetOperationKind::kUnion);
  const SetOperationPlan i2({p2_meas, p2_live}, SetOperationKind::kIntersect);
  const SetOperationPlan e2({p2_live, p2_meas}, SetOperationKind::kExcept);

  EXPECT_EQ(u2.EmitRowCount(), 2000U);
  EXPECT_EQ(i2.EmitRowCount(), 1000U);
  EXPECT_EQ(e2.EmitRowCount(), 1000U);
  EXPECT_FALSE(u2.GetStats().IsMeasured());
  EXPECT_TRUE(u2.GetStats().Column(0).Unmeasured());
  EXPECT_TRUE(u2.GetStats().Column(1).Unmeasured());

  // Truly empty measured table (live_rows == 0, stats->Rows() == 0) keeps
  // measured empty-sketch semantics.
  const Plan p1_empty =
      std::make_shared<FullScanPlan>(t1, make_empty_live_st(sc1, 0));
  const SetOperationPlan i1_empty({p1_meas, p1_empty},
                                  SetOperationKind::kIntersect);
  EXPECT_EQ(i1_empty.EmitRowCount(), 0U);
  EXPECT_TRUE(i1_empty.GetStats().IsMeasured());
}

TEST_F(PlanTest, SetOperationPlanPreservesLhsNullRowsWhenRhsHasNoNulls) {
  const auto make_hll = [](uint64_t begin, uint64_t end) {
    auto hll = std::make_shared<stats::HllSketch>();
    for (uint64_t i = begin; i <= end; ++i) {
      uint64_t x = i + 0x9E3779B97F4A7C15ULL;
      x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9ULL;
      x = (x ^ (x >> 27U)) * 0x94D049BB133111EBULL;
      hll->AddHash(x ^ (x >> 31U));
    }
    return hll;
  };
  const Schema sc(
      "t", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  Table tbl(sc, 1);
  const auto make_col = [](size_t nn, size_t nulls, size_t ndv,
                           std::shared_ptr<const stats::HllSketch> hll) {
    return ColumnStats::FromRawParts(ValueType::kInt64, nn, nulls, ndv, {}, {},
                                     {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true,
                                     false, ndv, std::move(hll));
  };
  const auto make_plan = [&](size_t rows, ColumnStats c0, ColumnStats c1,
                             bool with_fd = false) {
    TableStatistics st(sc);
    st.Assign(rows, {std::move(c0), std::move(c1)}, 0, true);
    if (with_fd) {
      st.SetFunctionalDepsForTesting({stats::FunctionalDependencyStat{
          .determinant_cols = {0},
          .dependent_col = 1,
          .degree = 1.0,
          .support_rows = static_cast<uint32_t>(rows),
          .exact_full_scan = true,
      }});
    }
    return std::make_shared<FullScanPlan>(tbl, st);
  };

  const auto h100 = make_hll(1, 100);
  const auto h99 = make_hll(1, 99);
  const auto h1 = make_hll(1, 1);
  const Plan rhs_const =
      make_plan(100, make_col(100, 0, 100, h100), make_col(100, 0, 1, h1));
  const Plan rhs_diag =
      make_plan(100, make_col(100, 0, 100, h100), make_col(100, 0, 100, h100));

  // 1 non-null (1, 1) + 99 (id, NULL) vs 100 (id, 1): at most 1 row matches.
  const Plan lhs_99_null =
      make_plan(100, make_col(100, 0, 100, h100), make_col(1, 99, 1, h1));
  const Plan lhs_99_null_fd =
      make_plan(100, make_col(100, 0, 100, h100), make_col(1, 99, 1, h1), true);
  EXPECT_EQ(
      SetOperationPlan({lhs_99_null, rhs_const}, SetOperationKind::kExcept)
          .EmitRowCount(),
      99U);
  EXPECT_EQ(
      SetOperationPlan({lhs_99_null, rhs_const}, SetOperationKind::kExceptAll)
          .EmitRowCount(),
      99U);
  EXPECT_EQ(
      SetOperationPlan({lhs_99_null_fd, rhs_const}, SetOperationKind::kExcept)
          .EmitRowCount(),
      99U);

  // 50 (id, 1) + 50 (id, NULL) vs 100 (id, 1): 50 rows remain (UNION 150).
  const Plan lhs_50_null =
      make_plan(100, make_col(100, 0, 100, h100), make_col(50, 50, 1, h1));
  EXPECT_EQ(
      SetOperationPlan({lhs_50_null, rhs_const}, SetOperationKind::kExcept)
          .EmitRowCount(),
      50U);
  EXPECT_EQ(SetOperationPlan({rhs_const, lhs_50_null}, SetOperationKind::kUnion)
                .EmitRowCount(),
            150U);

  // 99 all-NULL rows in col 1 vs non-NULL RHS: 0% overlap.
  const Plan lhs_all_null =
      make_plan(99, make_col(99, 0, 99, h99), make_col(0, 99, 0, nullptr));
  EXPECT_EQ(
      SetOperationPlan({lhs_all_null, rhs_const}, SetOperationKind::kExcept)
          .EmitRowCount(),
      99U);

  // 99 (id, 1) + 1 (id, NULL) with d0 == 1 must keep the LHS NULL equivalence
  // class in the denominator rather than collapsing EXCEPT to 0.
  const Plan lhs_1_null_const =
      make_plan(100, make_col(100, 0, 100, h100), make_col(99, 1, 1, h1), true);
  EXPECT_EQ(
      SetOperationPlan({lhs_1_null_const, rhs_const}, SetOperationKind::kExcept)
          .EmitRowCount(),
      50U);

  // 99 distinct non-null + 1 NULL vs 100 non-null: 1 row remains.
  const Plan lhs_1_null_diag = make_plan(100, make_col(100, 0, 100, h100),
                                         make_col(99, 1, 99, h99), true);
  EXPECT_EQ(
      SetOperationPlan({lhs_1_null_diag, rhs_diag}, SetOperationKind::kExcept)
          .EmitRowCount(),
      1U);
}

}  // namespace tinylamb
