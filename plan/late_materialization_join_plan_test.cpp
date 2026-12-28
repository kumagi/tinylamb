/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/late_materialization_join_plan.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <ranges>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "index/index_schema.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/optimizer.hpp"
#include "plan/output_statistics.hpp"
#include "plan/query_data.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/values_plan.hpp"
#include "table/table.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Schema LeftSchema() {
  return Schema("LMPLeft", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)});
}

Schema RightSchema() {
  return Schema("LMPRight",
                {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
                 Column("b", ValueType::kInt64), Column("c", ValueType::kInt64),
                 Column("d", ValueType::kInt64), Column("e", ValueType::kInt64),
                 Column("f", ValueType::kInt64)});
}

std::vector<Row> Drain(
    Executor executor) {  // NOLINT(performance-unnecessary-value-param)
  std::vector<Row> rows;
  Row row;
  while (executor->Next(&row, nullptr)) {
    rows.push_back(std::move(row));
  }
  return rows;
}

class LateMaterializationPlanTest : public ::testing::Test {
 public:
  void SetUp() override {
    database_ =
        Database::Create("late_materialization_plan_test-" + RandomString())
            .MoveValue();
    TransactionContext setup = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, left,
                          database_->CreateTable(setup, LeftSchema()));
    ASSIGN_OR_ASSERT_FAIL(Table, right,
                          database_->CreateTable(setup, RightSchema()));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(
          left.Insert(setup.txn_, Row({Value(i % 10), Value(1000 + i)}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 4; ++i) {
      ASSERT_SUCCESS(right
                         .Insert(setup.txn_, Row({Value(i + 1), Value(10 + i),
                                                  Value(20 + i), Value(30 + i),
                                                  Value(40 + i), Value(50 + i),
                                                  Value(60 + i)}))
                         .GetStatus());
    }
    // Add non-matching wide payload rows so selective index probing + heap
    // re-reads genuinely beat full-scanning LMPRight for HashJoin.
    for (int64_t k = 100; k < 300; ++k) {
      ASSERT_SUCCESS(
          right
              .Insert(setup.txn_, Row({Value(k), Value(k), Value(2), Value(3),
                                       Value(4), Value(5), Value(6)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(database_->CreateIndex(
        setup, "LMPRight",
        IndexSchema("lmp_right_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(setup.txn_.PreCommit());
    TransactionContext statistics = database_->BeginContext();
    ASSERT_SUCCESS(database_->RefreshStatistics(statistics, "LMPLeft"));
    ASSERT_SUCCESS(database_->RefreshStatistics(statistics, "LMPRight"));
    ASSERT_SUCCESS(statistics.txn_.PreCommit());
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    left_table_ = context_->GetTable("LMPLeft").MoveValue();
    right_table_ = context_->GetTable("LMPRight").MoveValue();
    left_stats_ = context_->GetStats("LMPLeft").MoveValue();
    right_stats_ = context_->GetStats("LMPRight").MoveValue();
  }

  void TearDown() override {
    if (context_ != nullptr && !context_->IsFinished()) {
      EXPECT_EQ(tinylamb::Status::kSuccess, context_->txn_.PreCommit());
    }
    database_->DeleteAll();
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::shared_ptr<Table> left_table_;
  std::shared_ptr<Table> right_table_;
  std::shared_ptr<TableStatistics> left_stats_;
  std::shared_ptr<TableStatistics> right_stats_;
};

TEST_F(LateMaterializationPlanTest, JoinDefaultsUseLiveChildCounts) {
  TableStatistics lst = *left_stats_;
  lst.SetModificationCount(35);
  lst.SetDeletedModificationCount(35);
  TableStatistics rst = *right_stats_;
  rst.SetModificationCount(20);
  const Plan left = std::make_shared<FullScanPlan>(*left_table_, lst);
  const Plan right = std::make_shared<FullScanPlan>(*right_table_, rst);
  const ColumnName lk("LMPLeft", "k");
  const ColumnName rk("LMPRight", "k");
  const Expression less = BinaryExpressionExp(
      ColumnValueExp(lk), BinaryOperation::kLessThan, ColumnValueExp(rk));
  const Expression lv = ColumnValueExp(ColumnName("LMPLeft", "v"));
  const Expression ra = ColumnValueExp(ColumnName("LMPRight", "a"));
  const Expression greater =
      BinaryExpressionExp(lv, BinaryOperation::kGreaterThan, ra);

  const LateMaterializationJoinPlan lookup(
      left, {lk}, *right_table_, right_table_->GetIndex(0), {rk}, rst, nullptr);
  const LateMaterializationJoinPlan rowid(
      left, *right_table_, Schema(), {},
      LateMaterializationRowIdBinding{.page_column = 0, .slot_column = 1});
  const BandJoinPlan band(left, {lk}, right, {rk}, JoinKind::kInner,
                          BinaryOperation::kLessThan, less);
  const BandJoinPlan ie(
      left, {lk}, right, {rk}, JoinKind::kInner, BinaryOperation::kLessThan, lv,
      ra, BinaryOperation::kGreaterThan,
      BinaryExpressionExp(less, BinaryOperation::kAnd, greater));

  ASSERT_EQ(left->EmitRowCount(), 5U);
  ASSERT_EQ(right->EmitRowCount(), 224U);
  EXPECT_EQ(rowid.EmitRowCount(), 5U);
  EXPECT_EQ(lookup.EmitRowCount(), 5U * 224U);
  EXPECT_EQ(band.EmitRowCount(), 5U * 224U);
  EXPECT_EQ(ie.EmitRowCount(), 5U * 224U);
}

TEST_F(LateMaterializationPlanTest, OuterPaddingUsesLiveEmptiness) {
  const TableStatistics left = left_stats_->ScaleCardinality(0);
  TableStatistics right = *right_stats_;
  right.SetModificationCount(10);
  TableStatistics inserted = left;
  inserted.SetModificationCount(20);

  const auto empty_join =
      plan_detail::JoinedStats(left, LeftSchema(), right, RightSchema(),
                               JoinKind::kRightOuter, right.LiveRows());
  const auto inserted_join =
      plan_detail::JoinedStats(right, RightSchema(), inserted, LeftSchema(),
                               JoinKind::kLeftOuter, right.LiveRows());

  EXPECT_EQ(empty_join.Column(0).NullCount(), right.LiveRows());
  EXPECT_EQ(inserted_join.Column(RightSchema().ColumnCount()).NullCount(), 0U);
}

TEST_F(LateMaterializationPlanTest, RulePublishesLogicalPlanForWideSmallBuild) {
  QueryData query(
      {"LMPLeft", "LMPRight"},
      BinaryExpressionExp(ColumnValueExp(ColumnName("LMPLeft", "k")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("LMPRight", "k"))),
      {NamedExpression("left_k", ColumnValueExp(ColumnName("LMPLeft", "k"))),
       NamedExpression("right_a",
                       ColumnValueExp(ColumnName("LMPRight", "a")))});
  ASSERT_SUCCESS(query.Rewrite(*context_));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, *context_));
  std::ostringstream dump;
  dump << *plan;
  EXPECT_NE(dump.str().find("LMPLeft"), std::string::npos) << dump.str();
  EXPECT_NE(dump.str().find("LMPRight"), std::string::npos) << dump.str();
  // Matching rows alone is not enough: the fallback branch below asserts the
  // rule's absence, so this branch must assert its presence with the same
  // operator name or a rule that never fires would pass both halves.
  EXPECT_NE(dump.str().find("LateMaterializationJoin"), std::string::npos)
      << dump.str();
  Executor executor = plan->EmitExecutor(*context_);
  const std::vector<Row> rows = Drain(executor);
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
  std::vector<std::pair<int64_t, int64_t>> actual;
  actual.reserve(rows.size());
  for (const Row& row : rows) {
    actual.emplace_back(row[0].value.int_value, row[1].value.int_value);
  }
  std::vector<std::pair<int64_t, int64_t>> expected;
  expected.reserve(size_t{40} * 4);
  for (int64_t i = 0; i < 40; ++i) {
    for (int64_t key = 1; key <= 4; ++key) {
      if (i % 10 == key) {
        expected.emplace_back(i % 10, 9 + key);
      }
    }
  }
  std::ranges::sort(actual);
  std::ranges::sort(expected);
  EXPECT_EQ(actual, expected);

  OptimizerOptions fallback_options = OptimizerOptions::Default();
  fallback_options.disabled_implementation_rules = {
      "late_materialization_join"};
  ASSIGN_OR_ASSERT_FAIL(
      Plan, fallback_plan,
      Optimizer::Optimize(query, *context_, fallback_options));
  std::ostringstream fallback_dump;
  fallback_dump << *fallback_plan;
  EXPECT_EQ(fallback_dump.str().find("LateMaterializationJoin"),
            std::string::npos)
      << fallback_dump.str();
  EXPECT_EQ(Drain(fallback_plan->EmitExecutor(*context_)).size(), 16U);
}

TEST_F(LateMaterializationPlanTest,
       PlanCarriesIdentityPayloadAndOrderContract) {
  Plan left = std::make_shared<FullScanPlan>(*left_table_, *left_stats_);
  const Schema output = LeftSchema() + RightSchema();
  Plan plan = std::make_shared<LateMaterializationJoinPlan>(
      left, std::vector<ColumnName>{ColumnName("LMPLeft", "k")}, *right_table_,
      right_table_->GetIndex(0),
      std::vector<ColumnName>{ColumnName("LMPRight", "k")}, *right_stats_,
      nullptr, output, std::vector<slot_t>{0, 1, 2, 3, 4, 5, 6}, false, 4U);
  const auto late =
      std::dynamic_pointer_cast<LateMaterializationJoinPlan>(plan);
  ASSERT_NE(late, nullptr);
  EXPECT_EQ(plan->GetSchema().ColumnCount(), 9U);
  EXPECT_EQ(late->Identity(), LateMaterializationIdentity::kEquiKey);
  EXPECT_EQ(late->RightProjection().size(), 7U);
  EXPECT_NE(plan->ToString().find("payload=late"), std::string::npos);
  EXPECT_FALSE(plan->ContainsParameterSlots());
}

TEST_F(LateMaterializationPlanTest, DerivedScanCannotBorrowAnotherAliasIndex) {
  cascades::Memo memo;
  const auto root = memo.Build({"LMPLeft", "derived"});
  auto logical = memo.NewJoin(memo.EnsureGroup({"LMPLeft"}),
                              memo.EnsureGroup({"derived"}));
  logical.predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("LMPLeft", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("derived", "k")));
  auto filtered = std::make_shared<SelectionPlan>(
      std::make_shared<FullScanPlan>(*right_table_, *right_stats_),
      BinaryExpressionExp(ColumnValueExp(ColumnName("LMPRight", "a")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(10))),
      *right_stats_);
  const std::vector<cascades::BestPlan> children{
      {.plan = std::make_shared<FullScanPlan>(*left_table_, *left_stats_),
       .estimated_rows = 40.0},
      {.plan = std::make_shared<RelationRenamePlan>(filtered, "derived",
                                                    "LMPRight"),
       .estimated_rows = 1.0}};
  cascades::RuleContext context;
  context.transaction = context_.get();
  context.tables = {{"LMPLeft", left_table_}, {"other_alias", right_table_}};
  context.statistics = {{"LMPLeft", left_stats_},
                        {"other_alias", right_stats_}};

  const auto input =
      children[0].plan->GetSchema() + children[1].plan->GetSchema();
  const ScopedActiveRewriteSchema active(&input);
  ASSERT_EQ(children[1].plan->ScanSource(), right_table_.get());
  auto direct = children;
  direct[1].plan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(*right_table_, *right_stats_), "derived",
      "LMPRight");
  for (const auto& rule : DefaultImplementationRules().Rules()) {
    if (rule.Name() != "late_materialization_join" &&
        rule.Name() != "index_join")
      continue;
    auto positive = context;
    positive.tables["derived"] = right_table_;
    positive.statistics["derived"] = right_stats_;
    EXPECT_FALSE(rule.Apply(memo, root, logical, direct, {}, positive).empty())
        << rule.Name();
    EXPECT_TRUE(rule.Apply(memo, root, logical, children, {}, context).empty())
        << rule.Name();
  }
}

TEST_F(LateMaterializationPlanTest, RuleRejectsRowPositionOuterAndArrayShapes) {
  const cascades::ImplementationRule* rule = nullptr;
  for (const auto& candidate : DefaultImplementationRules().Rules()) {
    if (candidate.Name() == "late_materialization_join") {
      rule = &candidate;
      break;
    }
  }
  ASSERT_NE(rule, nullptr);
  EXPECT_FALSE(rule->MayApply(cascades::LogicalOperator::kOuterJoin));
  EXPECT_FALSE(rule->MayApply(cascades::LogicalOperator::kSemiJoin));
  EXPECT_FALSE(rule->MayApply(cascades::LogicalOperator::kAntiJoin));

  Plan left = std::make_shared<FullScanPlan>(*left_table_, *left_stats_);
  Plan right = std::make_shared<FullScanPlan>(*right_table_, *right_stats_);
  cascades::Memo memo;
  const cascades::GroupId root = memo.Build({"LMPLeft", "LMPRight"});
  cascades::LogicalExpression logical = memo.Get(root).expressions.front();
  logical.predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("LMPLeft", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("LMPRight", "k")));
  const std::vector<cascades::BestPlan> children{
      cascades::BestPlan{.plan = left, .estimated_rows = 40.0},
      cascades::BestPlan{.plan = right, .estimated_rows = 4.0}};
  cascades::RuleContext context;
  context.transaction = context_.get();
  context.tables = {{"LMPLeft", left_table_}, {"LMPRight", right_table_}};
  context.statistics = {{"LMPLeft", left_stats_}, {"LMPRight", right_stats_}};
  cascades::PhysicalProperties row_position;
  row_position.require_row_position = true;
  EXPECT_TRUE(rule->Apply(memo, logical.children[1], logical, children,
                          row_position, context)
                  .empty());

  TransactionContext array_setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, array_table,
      database_->CreateTable(
          array_setup,
          Schema("ArrayRight", {Column("k", ValueType::kInt64),
                                Column("payload", ValueType::kArray)})));
  ASSERT_SUCCESS(array_table
                     .Insert(array_setup.txn_,
                             Row({Value(1), Value::Array({Value(1)}, "INT64")}))
                     .GetStatus());
  ASSERT_SUCCESS(database_->CreateIndex(
      array_setup, "ArrayRight",
      IndexSchema("array_right_k", {0}, {}, IndexMode::kNonUnique)));
  ASSERT_SUCCESS(array_setup.txn_.PreCommit());
  TransactionContext array_statistics = database_->BeginContext();
  EXPECT_EQ(tinylamb::Status::kSuccess,
            database_->RefreshStatistics(array_statistics, "ArrayRight"));
  ASSERT_SUCCESS(array_statistics.txn_.PreCommit());
  auto array_shared = array_statistics.GetTable("ArrayRight").MoveValue();
  auto array_stats = array_statistics.GetStats("ArrayRight").MoveValue();
  Plan array_left = std::make_shared<ValuesPlan>(
      Schema("ArrayLeft", {Column("k", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1)})});
  Plan array_right =
      std::make_shared<FullScanPlan>(*array_shared, *array_stats);
  cascades::Memo array_memo;
  const cascades::GroupId array_root =
      array_memo.Build({"ArrayLeft", "ArrayRight"});
  cascades::LogicalExpression array_logical =
      array_memo.Get(array_root).expressions.front();
  array_logical.predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("ArrayLeft", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("ArrayRight", "k")));
  const std::vector<cascades::BestPlan> array_children{
      cascades::BestPlan{.plan = array_left, .estimated_rows = 1.0},
      cascades::BestPlan{.plan = array_right, .estimated_rows = 1.0}};
  cascades::RuleContext array_context;
  array_context.transaction = &array_statistics;
  array_context.tables = {{"ArrayRight", array_shared}};
  array_context.statistics = {{"ArrayRight", array_stats}};
  EXPECT_TRUE(rule->Apply(array_memo, array_logical.children[1], array_logical,
                          array_children, cascades::PhysicalProperties{},
                          array_context)
                  .empty());
  ASSERT_SUCCESS(array_statistics.txn_.Abort());
}

TEST_F(LateMaterializationPlanTest,
       RowIdOrderingParametersDumpAndExecutionCoverage) {
  Schema rowid_left_schema("RowIdLeft", {Column("pg", ValueType::kInt64),
                                         Column("sl", ValueType::kInt64),
                                         Column("k", ValueType::kInt64)});
  Plan rowid_left =
      std::make_shared<ValuesPlan>(rowid_left_schema, std::vector<Row>{});
  Schema declared(
      "Out", {Column("pg", ValueType::kInt64), Column("sl", ValueType::kInt64),
              Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
              Column("b", ValueType::kInt64)});
  Expression param_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("RowIdLeft", "k")), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(0, Value(int64_t{1})));
  LateMaterializationJoinPlan rowid_plan(
      rowid_left, *right_table_, declared, {},
      LateMaterializationRowIdBinding{.page_column = 0, .slot_column = 1},
      param_pred, 3);
  Schema fallback_declared(
      "OutFallback",
      {Column("pg", ValueType::kInt64), Column("sl", ValueType::kInt64),
       Column("k", ValueType::kInt64),
       Column("missing_col", ValueType::kInt64)});
  LateMaterializationJoinPlan rowid_fallback(
      rowid_left, *right_table_, fallback_declared, {},
      LateMaterializationRowIdBinding{.page_column = 0, .slot_column = 1});

  std::ostringstream dump;
  rowid_plan.Dump(dump, 0);
  std::vector<Expression> slots;
  size_t cursor = 0;
  const bool installed =
      rowid_plan.InstallParameterSlots({Value(int64_t{7})}, &cursor, &slots);
  const std::vector<Row> empty_rows = Drain(rowid_plan.EmitExecutor(*context_));

  EXPECT_TRUE(rowid_plan.ContainsParameterSlots());
  EXPECT_TRUE(installed);
  EXPECT_EQ(slots.size(), 1U);
  EXPECT_EQ(rowid_plan.ScanSource(), nullptr);
  EXPECT_EQ(rowid_plan.EmitRowCount(), 3U);
  EXPECT_GE(rowid_plan.AccessRowCount(), 3U);
  EXPECT_EQ(rowid_plan.Identity(), LateMaterializationIdentity::kRowId);
  EXPECT_EQ(rowid_plan.RightProjection(), (std::vector<slot_t>{1, 2}));
  EXPECT_EQ(rowid_fallback.RightProjection().size(), 7U);
  EXPECT_EQ(rowid_plan.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(rowid_plan.IsOrderedBy({ColumnValueExp("k")}, {true}));
  EXPECT_FALSE(rowid_plan.IsOrderedBy({ColumnValueExp("k")}, {true}, {true}));
  EXPECT_NE(dump.str().find("LateMaterializePayload"), std::string::npos);
  EXPECT_NE(rowid_plan.ToString().find("identity=rowid"), std::string::npos);
  EXPECT_TRUE(empty_rows.empty());

  Plan left = std::make_shared<ValuesPlan>(LeftSchema(), std::vector<Row>{});
  Schema partial_out("Partial", {Column("k", ValueType::kInt64),
                                 Column("v", ValueType::kInt64),
                                 Column("a", ValueType::kInt64)});
  LateMaterializationJoinPlan derived_proj_plan(
      left, {ColumnName("LMPLeft", "k")}, *right_table_,
      right_table_->GetIndex(0), {ColumnName("LMPRight", "k")}, *right_stats_,
      nullptr, partial_out);
  std::ostringstream idx_dump;
  derived_proj_plan.Dump(idx_dump, 0);

  EXPECT_EQ(derived_proj_plan.RightProjection(), std::vector<slot_t>{1});
  EXPECT_EQ(derived_proj_plan.LeftKeys().size(), 1U);
  EXPECT_EQ(derived_proj_plan.RightKeys().size(), 1U);
  EXPECT_EQ(derived_proj_plan.GetStats().Rows(), 0U);
  EXPECT_FALSE(derived_proj_plan.IsOrderedBy(
      {ColumnValueExp(ColumnName("LMPLeft", "k"))}, {false}));
  EXPECT_FALSE(derived_proj_plan.IsOrderedBy(
      {ColumnValueExp(ColumnName("LMPLeft", "k"))}, {true}, {true}));
  EXPECT_FALSE(derived_proj_plan.IsOrderedBy(
      {ColumnValueExp(ColumnName("LMPLeft", "k")), ColumnValueExp("v")},
      {true, true}));
  EXPECT_FALSE(derived_proj_plan.IsOrderedBy(
      {ColumnValueExp(ColumnName("LMPLeft", "k")), ColumnValueExp("v")},
      {true, true}, {true, true}));
  EXPECT_NE(idx_dump.str().find("via lmp_right_k"), std::string::npos);
}

TEST_F(LateMaterializationPlanTest,
       RuleAvoidsLateMaterializationForUnanalyzedNonUniqueIndex) {
  auto setup = database_->BeginContext();
  const Schema wide_schema(
      "LMPWideUnanalyzed",
      {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("c", ValueType::kInt64),
       Column("d", ValueType::kInt64), Column("e", ValueType::kInt64),
       Column("f", ValueType::kInt64)});
  ASSERT_SUCCESS(database_->CreateTable(setup, wide_schema).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(Table, wide_table,
                        database_->GetTable(setup, "LMPWideUnanalyzed"));
  for (int64_t i = 0; i < 64; ++i) {
    ASSERT_SUCCESS(
        wide_table
            .Insert(setup.txn_, Row({Value(i % 4), Value(i), Value(i), Value(i),
                                     Value(i), Value(i), Value(i)}))
            .GetStatus());
  }
  ASSERT_SUCCESS(database_->CreateIndex(
      setup, "LMPWideUnanalyzed",
      IndexSchema("lmp_wide_unanalyzed_k", {0}, {}, IndexMode::kNonUnique)));
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  auto reader = database_->BeginContext();
  QueryData query(
      {"LMPLeft", "LMPWideUnanalyzed"},
      BinaryExpressionExp(ColumnValueExp(ColumnName("LMPLeft", "k")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("LMPWideUnanalyzed", "k"))),
      {NamedExpression("left_k", ColumnValueExp(ColumnName("LMPLeft", "k"))),
       NamedExpression("right_a",
                       ColumnValueExp(ColumnName("LMPWideUnanalyzed", "a")))});
  ASSERT_SUCCESS(query.Rewrite(reader));
  ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, reader));
  std::ostringstream dump;
  dump << *plan;

  EXPECT_EQ(dump.str().find("LateMaterializationJoin"), std::string::npos)
      << dump.str();
  ASSERT_SUCCESS(reader.txn_.PreCommit());
}

TEST_F(LateMaterializationPlanTest,
       RuleSupportsTemporalKeysAndMatchesExecution) {
  struct Case {
    const char* tag;
    ValueType type;
    std::function<Value(int64_t)> make_val;
  };
  const std::vector<Case> cases{
      {.tag = "Time", .type = ValueType::kTime, .make_val = [](int64_t k) {
         return Value::TimeFromNanos((k + 1) * 1'000'000'000LL);
       }},
      {.tag = "Ts", .type = ValueType::kTimestamp, .make_val = [](int64_t k) {
         return Value::Timestamp(TimestampValue{1'700'000'000LL + k, 0});
       }},
      {.tag = "Dt", .type = ValueType::kDatetime, .make_val = [](int64_t k) {
         return Value::Datetime(TimestampValue{1'700'000'000LL + k, 0});
       }},
  };

  for (const Case& tc : cases) {
    const std::string lname = std::string("LMPLeft") + tc.tag;
    const std::string rname = std::string("LMPRight") + tc.tag;
    {
      TransactionContext setup = database_->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(
          Table, lt,
          database_->CreateTable(
              setup, Schema(lname, {Column("k", tc.type),
                                    Column("v", ValueType::kInt64)})));
      ASSIGN_OR_ASSERT_FAIL(
          Table, rt,
          database_->CreateTable(
              setup, Schema(rname, {Column("k", tc.type),
                                    Column("a", ValueType::kInt64),
                                    Column("b", ValueType::kInt64),
                                    Column("c", ValueType::kInt64),
                                    Column("d", ValueType::kInt64),
                                    Column("e", ValueType::kInt64),
                                    Column("f", ValueType::kInt64)})));
      for (int64_t i = 0; i < 40; ++i) {
        ASSERT_SUCCESS(
            lt.Insert(setup.txn_, Row({tc.make_val(i % 10), Value(1000 + i)}))
                .GetStatus());
      }
      for (int64_t i = 0; i < 4; ++i) {
        ASSERT_SUCCESS(
            rt.Insert(setup.txn_,
                      Row({tc.make_val(i + 1), Value(10 + i), Value(20 + i),
                           Value(30 + i), Value(40 + i), Value(50 + i),
                           Value(60 + i)}))
                .GetStatus());
      }
      for (int64_t k = 100; k < 300; ++k) {
        ASSERT_SUCCESS(
            rt.Insert(setup.txn_, Row({tc.make_val(k), Value(k), Value(2),
                                       Value(3), Value(4), Value(5), Value(6)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(database_->CreateIndex(
          setup, rname,
          IndexSchema("idx_" + rname, {0}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(setup.txn_.PreCommit());
    }
    {
      TransactionContext stx = database_->BeginContext();
      ASSERT_SUCCESS(database_->RefreshStatistics(stx, lname));
      ASSERT_SUCCESS(database_->RefreshStatistics(stx, rname));
      ASSERT_SUCCESS(stx.PreCommit());
    }

    TransactionContext reader = database_->BeginContext();
    QueryData query(
        {lname, rname},
        BinaryExpressionExp(ColumnValueExp(ColumnName(lname, "k")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName(rname, "k"))),
        {NamedExpression("v", ColumnValueExp(ColumnName(lname, "v"))),
         NamedExpression("a", ColumnValueExp(ColumnName(rname, "a")))});
    ASSERT_SUCCESS(query.Rewrite(reader));
    ASSIGN_OR_ASSERT_FAIL(Plan, plan, Optimizer::Optimize(query, reader));
    std::ostringstream dump;
    dump << *plan;

    OptimizerOptions fallback_opts = OptimizerOptions::Default();
    fallback_opts.disabled_implementation_rules = {"late_materialization_join"};
    ASSIGN_OR_ASSERT_FAIL(Plan, fb_plan,
                          Optimizer::Optimize(query, reader, fallback_opts));
    auto collect = [&](const Plan& p) {
      Executor ex = p->EmitExecutor(reader);
      std::vector<std::pair<int64_t, int64_t>> out;
      for (const Row& r : Drain(ex)) {
        out.emplace_back(r[0].value.int_value, r[1].value.int_value);
      }
      EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
      std::ranges::sort(out);
      return out;
    };
    const auto lm_rows = collect(plan);
    const auto fb_rows = collect(fb_plan);

    EXPECT_NE(dump.str().find("LateMaterializationJoin"), std::string::npos)
        << tc.tag << ": " << dump.str();
    EXPECT_EQ(lm_rows.size(), 16U) << tc.tag;
    EXPECT_EQ(lm_rows, fb_rows) << tc.tag;
    ASSERT_SUCCESS(reader.txn_.PreCommit());
  }
}

}  // namespace
}  // namespace tinylamb
