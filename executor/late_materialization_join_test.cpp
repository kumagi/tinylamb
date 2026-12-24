/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/late_materialization_join.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/full_scan.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "index/index_schema.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/values_plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

class FailingSource final : public ExecutorBase {
 public:
  size_t NextBatch(DataChunk* dst, size_t /*max_rows*/) override {
    dst->Reset();
    return 0;
  }
  void Dump(std::ostream& output, int /*indent*/) const override {
    output << "FailingSource";
  }
  [[nodiscard]] Status GetStatus() const override {
    return StatusError(StatusCode::kRuntimeError, "late source failure");
  }
};

class ErrorExpression final : public ExpressionBase {
 public:
  [[nodiscard]] TypeTag NodeKind() const override { return TypeTag::kInvalid; }
  [[nodiscard]] Value Evaluate(const Row& /*row*/,
                               const Schema& /*schema*/) const override {
    return {};
  }
  [[nodiscard]] StatusOr<Value> TryEvaluate(
      const Row& /*row*/, const Schema& /*schema*/) const override {
    return StatusError(StatusCode::kInvalidArgument, "late residual failure");
  }
  [[nodiscard]] std::string ToString() const override { return "ERROR()"; }
  void Dump(std::ostream& /*output*/) const override {}
};

std::vector<Row> Drain(ExecutorBase* executor,
                       std::vector<RowPosition>* positions = nullptr) {
  std::vector<Row> rows;
  Row row;
  RowPosition position;
  while (executor->Next(&row, &position)) {
    rows.push_back(row);
    if (positions != nullptr) {
      positions->push_back(position);
    }
    row = Row();
  }
  return rows;
}

Schema LeftSchema() {
  return Schema("LMLeft", {Column("k", ValueType::kInt64),
                           Column("tag", ValueType::kInt64)});
}

Schema RightSchema(const std::string& name = "LMRight") {
  return Schema(
      name, {Column("k", ValueType::kInt64), Column("p1", ValueType::kInt64),
             Column("p2", ValueType::kInt64), Column("p3", ValueType::kInt64),
             Column("p4", ValueType::kInt64), Column("p5", ValueType::kInt64)});
}

class LateMaterializationJoinTest : public ::testing::Test {
 public:
  void SetUp() override {
    database_ =
        Database::Create("late_materialization_join_test-" + RandomString())
            .MoveValue();
    TransactionContext setup = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, left,
                          database_->CreateTable(setup, LeftSchema()));
    ASSIGN_OR_ASSERT_FAIL(Table, right,
                          database_->CreateTable(setup, RightSchema()));
    for (const Row& row :
         {Row({Value(1), Value(10)}), Row({Value(1), Value(11)}),
          Row({Value(), Value(12)}), Row({Value(2), Value(20)})}) {
      ASSERT_SUCCESS(left.Insert(setup.txn_, row).GetStatus());
    }
    for (const Row& row : {Row({Value(1), Value(100), Value(101), Value(102),
                                Value(103), Value(104)}),
                           Row({Value(1), Value(110), Value(111), Value(112),
                                Value(113), Value(114)}),
                           Row({Value(2), Value(200), Value(201), Value(202),
                                Value(203), Value(204)}),
                           Row({Value(), Value(900), Value(901), Value(902),
                                Value(903), Value(904)})}) {
      ASSERT_SUCCESS(right.Insert(setup.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(database_->CreateIndex(
        setup, "LMRight",
        IndexSchema("lm_right_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(
        Table, unique_table,
        database_->CreateTable(setup, RightSchema("LMRightUnique")));
    ASSERT_SUCCESS(
        unique_table
            .Insert(setup.txn_, Row({Value(1), Value(301), Value(302),
                                     Value(303), Value(304), Value(305)}))
            .GetStatus());
    ASSERT_SUCCESS(
        unique_table
            .Insert(setup.txn_, Row({Value(2), Value(401), Value(402),
                                     Value(403), Value(404), Value(405)}))
            .GetStatus());
    ASSERT_SUCCESS(database_->CreateIndex(
        setup, "LMRightUnique",
        IndexSchema("lm_right_unique_k", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(
        Table, empty_table,
        database_->CreateTable(setup, RightSchema("LMEmpty")));
    ASSERT_SUCCESS(database_->CreateIndex(
        setup, "LMEmpty",
        IndexSchema("lm_empty_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(setup.txn_.PreCommit());

    TransactionContext statistics_context = database_->BeginContext();
    ASSERT_SUCCESS(database_->RefreshStatistics(statistics_context, "LMLeft"));
    ASSERT_SUCCESS(database_->RefreshStatistics(statistics_context, "LMRight"));
    ASSERT_SUCCESS(
        database_->RefreshStatistics(statistics_context, "LMRightUnique"));
    ASSERT_SUCCESS(database_->RefreshStatistics(statistics_context, "LMEmpty"));
    ASSERT_SUCCESS(statistics_context.txn_.PreCommit());

    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    left_table_ = context_->GetTable("LMLeft").MoveValue();
    right_table_ = context_->GetTable("LMRight").MoveValue();
    unique_table_ = context_->GetTable("LMRightUnique").MoveValue();
    empty_table_ = context_->GetTable("LMEmpty").MoveValue();
    left_statistics_ = context_->GetStats("LMLeft").MoveValue();
    right_statistics_ = context_->GetStats("LMRight").MoveValue();
  }

  void TearDown() override {
    if (context_ != nullptr && !context_->IsFinished()) {
      EXPECT_SUCCESS(context_->txn_.PreCommit());
    }
    database_->DeleteAll();
  }

  Executor LeftScan() {
    return std::make_shared<FullScan>(context_->txn_, *left_table_);
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::shared_ptr<Table> left_table_;
  std::shared_ptr<Table> right_table_;
  std::shared_ptr<Table> unique_table_;
  std::shared_ptr<Table> empty_table_;
  std::shared_ptr<TableStatistics> left_statistics_;
  std::shared_ptr<TableStatistics> right_statistics_;
};

TEST(LateMaterializationJoinTypeTest, OnlySignedIntegerLikeKeysAreSupported) {
  EXPECT_TRUE(LateMaterializationJoin::SupportsKeyType(ValueType::kInt64));
  EXPECT_TRUE(LateMaterializationJoin::SupportsKeyType(ValueType::kDate));
  EXPECT_TRUE(LateMaterializationJoin::SupportsKeyType(ValueType::kTime));
  EXPECT_TRUE(LateMaterializationJoin::SupportsKeyType(ValueType::kTimestamp));
  EXPECT_TRUE(LateMaterializationJoin::SupportsKeyType(ValueType::kDatetime));
  EXPECT_FALSE(LateMaterializationJoin::SupportsKeyType(ValueType::kInterval));
  EXPECT_FALSE(LateMaterializationJoin::SupportsKeyType(ValueType::kDouble));
  EXPECT_FALSE(LateMaterializationJoin::SupportsKeyType(ValueType::kVarChar));
  EXPECT_FALSE(LateMaterializationJoin::SupportsKeyType(ValueType::kArray));
}

TEST_F(LateMaterializationJoinTest, EquiIdentityDefersPayloadAndPreservesRows) {
  const Schema output = LeftSchema() + RightSchema();
  LateMaterializationJoin join(context_->txn_, LeftScan(), {0}, *right_table_,
                               right_table_->GetIndex(0), {0}, output, nullptr,
                               false, {0, 1, 2, 3, 4, 5});
  std::vector<RowPosition> positions;
  const std::vector<Row> rows = Drain(&join, &positions);

  EXPECT_EQ(join.GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[0], (Row({Value(1), Value(10), Value(1), Value(100),
                           Value(101), Value(102), Value(103), Value(104)})));
  EXPECT_EQ(rows[1], (Row({Value(1), Value(10), Value(1), Value(110),
                           Value(111), Value(112), Value(113), Value(114)})));
  EXPECT_EQ(rows[2], (Row({Value(1), Value(11), Value(1), Value(100),
                           Value(101), Value(102), Value(103), Value(104)})));
  EXPECT_EQ(rows[3], (Row({Value(1), Value(11), Value(1), Value(110),
                           Value(111), Value(112), Value(113), Value(114)})));
  EXPECT_EQ(rows[4], (Row({Value(2), Value(20), Value(2), Value(200),
                           Value(201), Value(202), Value(203), Value(204)})));
  ASSERT_EQ(positions.size(), rows.size());
  std::vector<RowPosition> left_positions;
  Iterator left_iterator = left_table_->BeginFullScan(context_->txn_);
  while (left_iterator.IsValid()) {
    left_positions.push_back(left_iterator.Position());
    ++left_iterator;
  }
  ASSERT_EQ(left_positions.size(), 4U);
  const std::vector<RowPosition> expected_positions{
      left_positions[0], left_positions[0], left_positions[1],
      left_positions[1], left_positions[3]};
  EXPECT_EQ(positions, expected_positions);
  EXPECT_EQ(join.CandidateCount(), 5U);
  EXPECT_EQ(join.PayloadFetchCount(), 5U);
  std::stringstream dump;
  join.Dump(dump, 0);
  EXPECT_NE(dump.str().find("LateMaterializationJoin"), std::string::npos);
  EXPECT_NE(dump.str().find("identity=equi-key"), std::string::npos);
  EXPECT_NE(dump.str().find("LateMaterializePayload"), std::string::npos);
}

TEST_F(LateMaterializationJoinTest, UnsupportedRuntimeKeyTypeIsRejected) {
  const Schema output = LeftSchema() + RightSchema();
  LateMaterializationJoin unsupported(
      context_->txn_, std::make_shared<ConstantExecutor>(Row({Value(1.0)})),
      {0}, *right_table_, right_table_->GetIndex(0), {0}, output, nullptr,
      false, {0, 1, 2, 3, 4, 5});
  Row row;
  RowPosition position;
  EXPECT_FALSE(unsupported.Next(&row, &position));
  EXPECT_EQ(unsupported.GetStatus(), Status::kInvalidArgument);
}

TEST_F(LateMaterializationJoinTest, UniqueWinnerAndEmptyRightKeepContracts) {
  const Schema output = LeftSchema() + RightSchema();
  LateMaterializationJoin unique_join(context_->txn_, LeftScan(), {0},
                                      *unique_table_,
                                      unique_table_->GetIndex(0), {0}, output,
                                      nullptr, true, {0, 1, 2, 3, 4, 5});
  const std::vector<Row> unique_rows = Drain(&unique_join);
  EXPECT_EQ(unique_join.GetStatus(), Status::kSuccess);
  ASSERT_EQ(unique_rows.size(), 3U);
  EXPECT_EQ(unique_rows[0][3], Value(301));
  EXPECT_EQ(unique_rows[1][3], Value(301));
  EXPECT_EQ(unique_rows[2][3], Value(401));

  LateMaterializationJoin empty_join(
      context_->txn_, LeftScan(), {0}, *empty_table_, empty_table_->GetIndex(0),
      {0}, output, nullptr, false, {0, 1, 2, 3, 4, 5});
  EXPECT_TRUE(Drain(&empty_join).empty());
  EXPECT_EQ(empty_join.GetStatus(), Status::kSuccess);
}

TEST_F(LateMaterializationJoinTest,
       BatchPathMatchesRowPathAndChildErrorIsSticky) {
  const Schema output = LeftSchema() + RightSchema();
  const auto make = [&] {
    return std::make_shared<LateMaterializationJoin>(
        context_->txn_, LeftScan(), std::vector<slot_t>{0}, *right_table_,
        right_table_->GetIndex(0), std::vector<slot_t>{0}, output, nullptr,
        false, std::vector<slot_t>{0, 1, 2, 3, 4, 5});
  };
  auto row_join = make();
  const std::vector<Row> row_rows = Drain(row_join.get());
  auto batch_join = make();
  DataChunk chunk(output);
  std::vector<Row> batch_rows;
  while (true) {
    const size_t count = batch_join->NextBatch(&chunk, 2);
    for (size_t i = 0; i < count; ++i) {
      batch_rows.push_back(chunk.RowAt(i));
    }
    if (count < 2) {
      break;
    }
  }
  EXPECT_EQ(batch_join->GetStatus(), Status::kSuccess);
  EXPECT_EQ(batch_rows, row_rows);

  LateMaterializationJoin child_error(
      context_->txn_, std::make_shared<FailingSource>(), {0}, *right_table_,
      right_table_->GetIndex(0), {0}, output);
  Row row;
  RowPosition position;
  EXPECT_FALSE(child_error.Next(&row, &position));
  EXPECT_EQ(child_error.GetStatus(), Status::kRuntimeError);
}

TEST_F(LateMaterializationJoinTest,
       ResidualRunsAfterPayloadAndErrorsAreSticky) {
  const Schema output = LeftSchema() + RightSchema();
  const Expression residual = BinaryExpressionExp(
      ConstantValueExp(Value(105)), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("LMRight", "p1")));
  LateMaterializationJoin filtered(
      context_->txn_, LeftScan(), {0}, *right_table_, right_table_->GetIndex(0),
      {0}, output, residual, false, {0, 1, 2, 3, 4, 5});
  const std::vector<Row> rows = Drain(&filtered);
  EXPECT_EQ(filtered.GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][3], Value(110));
  EXPECT_EQ(rows[1][3], Value(110));
  EXPECT_EQ(rows[2][3], Value(200));

  const Expression failing = BinaryExpressionExp(
      residual, BinaryOperation::kAnd, std::make_shared<ErrorExpression>());
  LateMaterializationJoin predicate_error(
      context_->txn_, LeftScan(), {0}, *right_table_, right_table_->GetIndex(0),
      {0}, output, failing, false, {0, 1, 2, 3, 4, 5});
  Row row;
  RowPosition position;
  EXPECT_FALSE(predicate_error.Next(&row, &position));
  EXPECT_EQ(predicate_error.GetStatus(), Status::kInvalidArgument);
}

TEST_F(LateMaterializationJoinTest, RowIdIdentityFetchesThePayloadLater) {
  std::vector<Row> identity_rows;
  Iterator iterator = right_table_->BeginFullScan(context_->txn_);
  while (iterator.IsValid()) {
    const RowPosition position = iterator.Position();
    identity_rows.push_back(
        Row({Value(static_cast<int64_t>(position.page_id)),
             Value(static_cast<int64_t>(position.slot)), Value(0)}));
    ++iterator;
  }
  ASSERT_FALSE(identity_rows.empty());
  const Schema left_identity("ids", {Column("page", ValueType::kInt64),
                                     Column("slot", ValueType::kInt64),
                                     Column("unused", ValueType::kInt64)});
  const Schema output = left_identity + RightSchema();
  LateMaterializationJoin join(
      context_->txn_, std::make_shared<ConstantExecutor>(identity_rows),
      *right_table_, output,
      LateMaterializationRowIdBinding{.page_column = 0, .slot_column = 1},
      {0, 1, 2, 3, 4, 5});
  std::vector<RowPosition> positions;
  const std::vector<Row> rows = Drain(&join, &positions);
  EXPECT_EQ(join.GetStatus(), Status::kSuccess);
  ASSERT_EQ(positions.size(), rows.size());
  for (const RowPosition& position : positions) {
    EXPECT_FALSE(position.IsValid());
  }
  ASSERT_EQ(rows.size(), identity_rows.size());
  EXPECT_EQ(join.Identity(), LateMaterializationIdentity::kRowId);
  EXPECT_EQ(join.PayloadFetchCount(), identity_rows.size());
  EXPECT_EQ(rows.front()[4], Value(100));

  Plan identity_plan =
      std::make_shared<ValuesPlan>(left_identity, identity_rows);
  Plan late_plan = std::make_shared<LateMaterializationJoinPlan>(
      identity_plan, *right_table_, output,
      std::vector<slot_t>{0, 1, 2, 3, 4, 5},
      LateMaterializationRowIdBinding{.page_column = 0, .slot_column = 1});
  Executor factory_executor = late_plan->EmitExecutor(*context_);
  ASSERT_NE(dynamic_cast<PipelineExecutor*>(factory_executor.get()), nullptr);
  std::ostringstream pipeline;
  factory_executor->Dump(pipeline, 0);
  EXPECT_NE(pipeline.str().find("op=latematerializationjoin"),
            std::string::npos)
      << pipeline.str();
  EXPECT_EQ(Drain(factory_executor.get()).size(), identity_rows.size());
  EXPECT_EQ(factory_executor->GetStatus(), Status::kSuccess);
}

TEST_F(LateMaterializationJoinTest, StaleIndexFallsBackToPredicateJoin) {
  RowPosition deleted_position;
  Iterator iterator = right_table_->BeginFullScan(context_->txn_);
  while (iterator.IsValid()) {
    if (!(*iterator)[0].IsNull() && (*iterator)[0].value.int_value == 2) {
      deleted_position = iterator.Position();
      break;
    }
    ++iterator;
  }
  ASSERT_TRUE(deleted_position.IsValid());
  ASSERT_SUCCESS(right_table_->Delete(context_->txn_, deleted_position));

  Plan left = std::make_shared<FullScanPlan>(*left_table_, *left_statistics_);
  const Schema right_subset("", {right_table_->GetSchema().GetColumn(0),
                                 right_table_->GetSchema().GetColumn(1)});
  const Schema output = left->GetSchema() + right_subset;
  Plan plan = std::make_shared<LateMaterializationJoinPlan>(
      left, std::vector<ColumnName>{ColumnName("LMLeft", "k")}, *right_table_,
      right_table_->GetIndex(0),
      std::vector<ColumnName>{ColumnName("LMRight", "k")}, *right_statistics_,
      BinaryExpressionExp(ColumnValueExp(ColumnName("LMLeft", "k")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("LMRight", "k"))),
      output, std::vector<slot_t>{0, 1}, false, 4U);
  Executor executor = plan->EmitExecutor(*context_);
  EXPECT_EQ(std::dynamic_pointer_cast<LateMaterializationJoin>(executor),
            nullptr);
  std::ostringstream dump;
  executor->Dump(dump, 0);
  EXPECT_NE(dump.str().find("HashJoin"), std::string::npos) << dump.str();
  const std::vector<Row> rows = Drain(executor.get());
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows.front(), (Row({Value(1), Value(10), Value(1), Value(100)})));
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
}

TEST_F(LateMaterializationJoinTest, FactoryEmitsLateMaterializationJoin) {
  Plan left = std::make_shared<FullScanPlan>(*left_table_, *left_statistics_);
  const Schema output = left->GetSchema() + RightSchema();
  Plan plan = std::make_shared<LateMaterializationJoinPlan>(
      left, std::vector<ColumnName>{ColumnName("LMLeft", "k")}, *right_table_,
      right_table_->GetIndex(0),
      std::vector<ColumnName>{ColumnName("LMRight", "k")}, *right_statistics_,
      nullptr, output, std::vector<slot_t>{0, 1, 2, 3, 4, 5}, false, 5U);
  Executor executor = plan->EmitExecutor(*context_);
  ASSERT_NE(dynamic_cast<PipelineExecutor*>(executor.get()), nullptr);
  std::ostringstream pipeline;
  executor->Dump(pipeline, 0);
  EXPECT_NE(pipeline.str().find("op=latematerializationjoin"),
            std::string::npos)
      << pipeline.str();
  EXPECT_EQ(Drain(executor.get()).size(), 5U);
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
}

TEST(LateMaterializationJoinTypeTest, NativeTemporalEquiKeysJoin) {
  const std::string db_name = "lmj_nt_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const struct Case {
    const char* name;
    ValueType type;
    Value k0;
    Value k1;
    Value miss;
  } cases[] = {
      {"tm", ValueType::kTime, Value::TimeFromNanos(kTimeMinNanos),
       Value::TimeFromNanos(kTimeMaxNanos), Value::TimeFromNanos(12345)},
      {"ts", ValueType::kTimestamp, Value::Timestamp({-1, 999'999'999, 0}),
       Value::Timestamp({0, 0, 0}), Value::Timestamp({-1, 0, 0})},
      {"dt", ValueType::kDatetime, Value::Datetime({-1, 0, 0}),
       Value::Datetime({-1, 999'999'999, 0}), Value::Datetime({1, 0, 0})},
  };

  for (const Case& c : cases) {
    const std::string lname = std::string("L_") + c.name;
    const std::string rname = std::string("R_") + c.name;
    const Schema lsc(lname,
                     {Column("k", c.type), Column("lv", ValueType::kInt64)});
    const Schema rsc(rname,
                     {Column("k", c.type), Column("rv", ValueType::kInt64)});
    {
      TransactionContext setup = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, lt, db->CreateTable(setup, lsc));
      ASSIGN_OR_ASSERT_FAIL(Table, rt, db->CreateTable(setup, rsc));
      ASSERT_SUCCESS(
          lt.Insert(setup.txn_, Row({c.k0, Value(int64_t{1})})).GetStatus());
      ASSERT_SUCCESS(
          lt.Insert(setup.txn_, Row({c.miss, Value(int64_t{2})})).GetStatus());
      ASSERT_SUCCESS(
          lt.Insert(setup.txn_, Row({Value(), Value(int64_t{3})})).GetStatus());
      ASSERT_SUCCESS(
          lt.Insert(setup.txn_, Row({c.k1, Value(int64_t{4})})).GetStatus());
      ASSERT_SUCCESS(
          rt.Insert(setup.txn_, Row({c.k0, Value(int64_t{10})})).GetStatus());
      ASSERT_SUCCESS(
          rt.Insert(setup.txn_, Row({c.k1, Value(int64_t{40})})).GetStatus());
      ASSERT_SUCCESS(db->CreateIndex(setup, rname,
                                     IndexSchema(std::string("idx_") + c.name,
                                                 {0}, {}, IndexMode::kUnique)));
      ASSERT_SUCCESS(setup.txn_.PreCommit());
    }

    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, lt, db->GetTable(ctx, lname));
    ASSIGN_OR_ASSERT_FAIL(Table, rt, db->GetTable(ctx, rname));
    LateMaterializationJoin join(ctx.txn_,
                                 std::make_shared<FullScan>(ctx.txn_, lt), {0},
                                 rt, rt.GetIndex(0), {0}, lsc + rsc, nullptr,
                                 /*unique_winner=*/true, {0, 1});
    const std::vector<Row> rows = Drain(&join);

    EXPECT_EQ(join.GetStatus(), Status::kSuccess) << c.name;
    ASSERT_EQ(rows.size(), 2U) << c.name;
    EXPECT_EQ(rows[0],
              (Row({c.k0, Value(int64_t{1}), c.k0, Value(int64_t{10})})));
    EXPECT_EQ(rows[1],
              (Row({c.k1, Value(int64_t{4}), c.k1, Value(int64_t{40})})));
  }
}

TEST_F(LateMaterializationJoinTest,
       ScanOnlyWriteIntentDoesNotLeakPostSnapshotCommittedInsert) {
  TransactionContext t0 = database_->BeginContext();
  TransactionContext t1 = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t1_right, database_->GetTable(t1, "LMRight"));
  const RowPosition t1_pos =
      t1_right
          .Insert(t1.txn_, Row({Value(2), Value(999), Value(998), Value(997),
                                Value(996), Value(995)}))
          .MoveValue();
  ASSERT_SUCCESS(t1.PreCommit());

  ASSERT_TRUE(t0.txn_.TryAddWriteSet(t1_pos));
  ASSIGN_OR_ASSERT_FAIL(Table, t0_left, database_->GetTable(t0, "LMLeft"));
  ASSIGN_OR_ASSERT_FAIL(Table, t0_right, database_->GetTable(t0, "LMRight"));
  const Schema out_sc = LeftSchema() + RightSchema();
  LateMaterializationJoin join(
      t0.txn_, std::make_shared<FullScan>(t0.txn_, t0_left), {0}, t0_right,
      t0_right.GetIndex(0), {0}, out_sc);
  const std::vector<Row> rows = Drain(&join);

  EXPECT_EQ(join.GetStatus(), Status::kSuccess);
  for (const Row& r : rows) {
    EXPECT_NE(r[3], Value(999));
  }
  ASSERT_EQ(rows.size(), 5U);
  ASSERT_SUCCESS(t0.Abort());
}

TEST_F(LateMaterializationJoinTest,
       OwnedReadGuardReleasedAroundPayloadReadAndRestored) {
  TransactionContext t0 = database_->BeginContext();
  TransactionContext writer = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t0_left, database_->GetTable(t0, "LMLeft"));
  ASSIGN_OR_ASSERT_FAIL(Table, t0_right, database_->GetTable(t0, "LMRight"));
  const page_id_t root = t0_right.GetIndex(0).Root();
  RowPosition target_pos;
  {
    Iterator it = t0_right.BeginFullScan(t0.txn_);
    ASSERT_TRUE(it.IsValid());
    target_pos = it.Position();
  }
  std::atomic<bool> l2_held{false};
  std::atomic<bool> reader_entering{false};
  bool writer_acquired_l3 = false;
  Status join_status = Status::kSuccess;
  size_t row_count = 0;

  std::thread writer_thread([&] {
    auto page_or =
        writer.txn_.GetPageManager()->GetPage(target_pos.page_id, false);
    ASSERT_TRUE(page_or.HasValue());
    l2_held.store(true, std::memory_order_release);
    while (!reader_entering.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    {
      auto wg = writer.txn_.AcquireIndexWriteGuard(root);
      writer_acquired_l3 = wg.owns_lock();
    }
    page_or.Value().PageUnlock();
  });

  std::thread reader_thread([&] {
    while (!l2_held.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    auto guard = t0.txn_.AcquireIndexReadGuard(root);
    ASSERT_TRUE(guard.IsSoleOwner());
    const Schema out_sc = LeftSchema() + RightSchema();
    LateMaterializationJoin join(
        t0.txn_, std::make_shared<FullScan>(t0.txn_, t0_left), {0}, t0_right,
        t0_right.GetIndex(0), {0}, out_sc, /*residual=*/nullptr,
        /*unique_winner=*/false, /*right_projection=*/{}, std::move(guard));
    reader_entering.store(true, std::memory_order_release);
    const std::vector<Row> rows = Drain(&join);
    join_status = join.GetStatus();
    row_count = rows.size();
  });

  reader_thread.join();
  writer_thread.join();

  EXPECT_TRUE(writer_acquired_l3);
  EXPECT_EQ(join_status, Status::kSuccess);
  ASSERT_EQ(row_count, 5U);
  ASSERT_SUCCESS(writer.Abort());
  ASSERT_SUCCESS(t0.Abort());
}

TEST_F(LateMaterializationJoinTest, RejectsStaleIndexKeysWithConflict) {
  TransactionContext reader = database_->BeginContext();
  TransactionContext writer = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, r_left, database_->GetTable(reader, "LMLeft"));
  ASSIGN_OR_ASSERT_FAIL(Table, r_right, database_->GetTable(reader, "LMRight"));
  const page_id_t root = r_right.GetIndex(0).Root();
  writer.txn_.MarkIndexKeysChanged(root);
  ASSERT_TRUE(reader.txn_.IndexKeysMayBeStale(root));

  {
    LateMaterializationJoin join(
        reader.txn_, std::make_shared<FullScan>(reader.txn_, r_left), {0},
        r_right, r_right.GetIndex(0), {0}, LeftSchema() + RightSchema());

    EXPECT_TRUE(Drain(&join).empty());
    EXPECT_EQ(join.GetStatus(), Status::kConflicts);
  }
  ASSERT_SUCCESS(writer.Abort());
  ASSERT_SUCCESS(reader.Abort());
}

TEST_F(LateMaterializationJoinTest,
       RejectsNestedSharedIndexReadGuardWithConflict) {
  TransactionContext reader = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, r_left, database_->GetTable(reader, "LMLeft"));
  ASSIGN_OR_ASSERT_FAIL(Table, r_right, database_->GetTable(reader, "LMRight"));
  const page_id_t root = r_right.GetIndex(0).Root();
  auto outer_guard = reader.txn_.AcquireIndexReadGuard(root);
  ASSERT_TRUE(outer_guard.IsSoleOwner());

  {
    LateMaterializationJoin join(
        reader.txn_, std::make_shared<FullScan>(reader.txn_, r_left), {0},
        r_right, r_right.GetIndex(0), {0}, LeftSchema() + RightSchema());

    EXPECT_TRUE(Drain(&join).empty());
    EXPECT_EQ(join.GetStatus(), Status::kConflicts);
  }
  outer_guard = TransactionManager::IndexReadGuard{};
  ASSERT_SUCCESS(reader.Abort());
}

}  // namespace
}  // namespace tinylamb
