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

#include "common/platform/process.hpp"
#include "common/test_util.hpp"
#include "executor/executor_test.hpp"

namespace tinylamb {

// An empty right side makes every probe miss: the cursor must report a clean
// exhaustion, not a failure.
TEST_F(ExecutorTest, LookupJoinEmptyRightSideExhaustsCleanly) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, right_table,
      rs_->CreateTable(ctx, Schema{"EmptyTarget",
                                   {Column("a", ValueType::kInt64),
                                    Column("b", ValueType::kInt64)}}));
  ASSERT_EQ(rs_->CreateIndex(
                ctx, "EmptyTarget",
                IndexSchema("EmptyAB", {0, 1}, {}, IndexMode::kNonUnique)),
            Status::kSuccess);
  const auto reloaded_status = ctx.GetTable("EmptyTarget");
  ASSERT_EQ(reloaded_status.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& reloaded = reloaded_status.Value();

  LookupJoin join(
      ctx.txn_,
      RangeProbeInput({Row({Value(1), Value(2)}), Row({Value(3), Value(4)})}),
      {0, 1}, *reloaded, reloaded->GetIndex(0), {0, 1}, 1,
      BinaryOperation::kLessThan);
  EXPECT_TRUE(Drain(join).empty());

  // An empty left side never probes at all.
  LookupJoin empty_left(ctx.txn_, RangeProbeInput({}), {0, 1}, *reloaded,
                        reloaded->GetIndex(0), {0, 1}, 1,
                        BinaryOperation::kLessThan);
  EXPECT_TRUE(Drain(empty_left).empty());
}

// The residual predicate carries what the probe cannot decide. Driven here
// through the plan/factory pair: an equality on a NON-key column of a composite
// index leaves the seek on the leading key only, and the extra equality must
// still filter the probe's over-fetch. The old executor sought with the join's
// own key order here, landing between unrelated stored keys and silently
// dropping every match.
TEST_F(ExecutorTest, LookupJoinRechecksEqualityOnANonKeyColumn) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, left_table,
      rs_->CreateTable(ctx, Schema{"ProbeSide",
                                   {Column("x", ValueType::kInt64),
                                    Column("y", ValueType::kInt64)}}));
  ASSERT_SUCCESS(
      left_table.Insert(ctx.txn_, Row({Value(1), Value(5)})).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(
      Table, right_table,
      rs_->CreateTable(ctx, Schema{"CompositeSide",
                                   {Column("a", ValueType::kInt64),
                                    Column("b", ValueType::kInt64),
                                    Column("c", ValueType::kInt64)}}));
  for (const auto& row : {Row({Value(1), Value(10), Value(5)}),
                          Row({Value(1), Value(20), Value(5)}),
                          Row({Value(1), Value(30), Value(6)}),
                          Row({Value(2), Value(40), Value(5)})}) {
    ASSERT_SUCCESS(right_table.Insert(ctx.txn_, row).GetStatus());
  }
  ASSERT_EQ(rs_->CreateIndex(
                ctx, "CompositeSide",
                IndexSchema("CompositeAB", {0, 1}, {}, IndexMode::kNonUnique)),
            Status::kSuccess);
  const auto right = ctx.GetTable("CompositeSide");
  const auto right_stats = ctx.GetStats("CompositeSide");
  ASSERT_TRUE(right.HasValue());
  ASSERT_TRUE(right_stats.HasValue());
  // NOTE: FullScanPlan keeps its statistics by reference, so the scan's stats
  // must outlive the plan -- bind them to a named local, not a temporary.
  const TableStatistics left_stats(left_table.GetSchema());
  Plan plan(new ProductPlan(
      std::make_shared<FullScanPlan>(left_table, left_stats),
      {ColumnName("ProbeSide", "x"), ColumnName("ProbeSide", "y")},
      *right.Value(), right.Value()->GetIndex(0),
      {ColumnName("CompositeSide", "a"), ColumnName("CompositeSide", "c")},
      *right_stats.Value()));
  // The probe derives the (a) prefix in the index's own key order; `c` is not
  // an index key column, so `x = c` is not part of the seek. The join emits
  // the probe's over-fetch and the residual predicate above it decides.
  auto& product = dynamic_cast<ProductPlan&>(*plan);
  const std::optional<LookupSeek>& probe = product.Lookup();
  ASSERT_TRUE(probe.has_value());
  ASSERT_EQ(SeekOf(probe).right_columns.size(), 1U);
  EXPECT_EQ(SeekOf(probe).right_columns[0], ColumnName("CompositeSide", "a"));
  EXPECT_EQ(SeekOf(probe).left_columns[0], ColumnName("ProbeSide", "x"));
  ASSERT_EQ(SeekOf(probe).range_position, std::nullopt);
  // Without the residual the probe over-fetches every row under the (a)
  // prefix: 1, 2 and 3 rows of the composite side.
  {
    Executor raw = plan->EmitExecutor(ctx);
    const std::vector<Row> over_fetched = Drain(*raw);
    ASSERT_EQ(over_fetched.size(), 3U);
  }

  const Expression residual = BinaryExpressionExp(
      ColumnValueExp(ColumnName("ProbeSide", "y")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("CompositeSide", "c")));
  Plan filtered = std::make_shared<SelectionPlan>(
      plan, residual, TableStatistics(right.Value()->GetSchema()));
  Executor executor = filtered->EmitExecutor(ctx);
  std::ostringstream dump;
  executor->Dump(dump, 0);
  EXPECT_NE(dump.str().find("LookupJoin"), std::string::npos) << dump.str();
  const std::vector<Row> rows = Drain(*executor);
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Row({Value(1), Value(5), Value(1), Value(10), Value(5)}));
  EXPECT_EQ(rows[1], Row({Value(1), Value(5), Value(1), Value(20), Value(5)}));
}

// The range allowlist is INT64/DATE only. A FLOAT64 range column stays a
// residual predicate, so the probe must still return the right rows through the
// wider equality-prefix scan.
TEST_F(ExecutorTest, LookupJoinRejectsNonAllowlistedRangeTypes) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, probe_table,
      rs_->CreateTable(ctx, Schema{"FloatProbe",
                                   {Column("a", ValueType::kInt64),
                                    Column("f", ValueType::kDouble)}}));
  ASSERT_SUCCESS(
      probe_table.Insert(ctx.txn_, Row({Value(1), Value(1.5)})).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(
      Table, right_table,
      rs_->CreateTable(ctx, Schema{"FloatTarget",
                                   {Column("a", ValueType::kInt64),
                                    Column("f", ValueType::kDouble),
                                    Column("v", ValueType::kInt64)}}));
  for (const auto& row : {Row({Value(1), Value(1.5), Value(10)}),
                          Row({Value(1), Value(9.5), Value(90)}),
                          Row({Value(1), Value(2.5), Value(20)})}) {
    ASSERT_SUCCESS(right_table.Insert(ctx.txn_, row).GetStatus());
  }
  ASSERT_EQ(rs_->CreateIndex(
                ctx, "FloatTarget",
                IndexSchema("FloatAV", {0, 2}, {}, IndexMode::kNonUnique)),
            Status::kSuccess);
  const auto right = ctx.GetTable("FloatTarget");
  const auto right_stats = ctx.GetStats("FloatTarget");
  ASSERT_TRUE(right.HasValue());
  ASSERT_TRUE(right_stats.HasValue());
  // NOTE: FullScanPlan keeps its statistics by reference, so the scan's stats
  // must outlive the plan -- bind them to a named local, not a temporary.
  const TableStatistics left_stats(probe_table.GetSchema());
  Plan left_plan = std::make_shared<FullScanPlan>(probe_table, left_stats);
  auto product = std::make_shared<ProductPlan>(
      left_plan,
      std::vector<ColumnName>{ColumnName("FloatProbe", "a"),
                              ColumnName("FloatProbe", "f")},
      *right.Value(), right.Value()->GetIndex(0),
      std::vector<ColumnName>{ColumnName("FloatTarget", "a"),
                              ColumnName("FloatTarget", "f")},
      *right_stats.Value());
  EXPECT_FALSE(product->SetLookupRange(1, ColumnName("FloatProbe", "f"),
                                       ColumnName("FloatTarget", "f"),
                                       BinaryOperation::kLessThan));
  ASSERT_TRUE(product->Lookup().has_value());
  EXPECT_EQ(SeekOf(product->Lookup()).range_position, std::nullopt);
  EXPECT_EQ(SeekOf(product->Lookup()).right_columns.size(), 1U);
  // A mismatched operand type is rejected as well: the per-row re-check could
  // not decide a cross-typed comparison.
  EXPECT_FALSE(product->SetLookupRange(1, ColumnName("FloatProbe", "a"),
                                       ColumnName("FloatTarget", "f"),
                                       BinaryOperation::kLessThan));
  // The range column is not the first unpinned index key column, so a bound
  // there cannot narrow the seek at all.
  EXPECT_FALSE(product->SetLookupRange(2, ColumnName("FloatProbe", "f"),
                                       ColumnName("FloatTarget", "f"),
                                       BinaryOperation::kLessThan));
}

TEST_F(ExecutorTest, LookupJoinLeftSemiAndAntiWithResidualsAndNulls) {
  TransactionContext ctx = rs_->BeginContext();
  const Schema lsc(
      "LjL", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "LjR", {Column("k", ValueType::kInt64), Column("w", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, ltbl, rs_->CreateTable(ctx, lsc));
  ASSIGN_OR_ASSERT_FAIL(Table, rtbl, rs_->CreateTable(ctx, rsc));
  for (const Row& r : {Row({Value(), Value(int64_t{10})}),
                       Row({Value(int64_t{1}), Value(int64_t{5})}),
                       Row({Value(int64_t{2}), Value(int64_t{10})}),
                       Row({Value(int64_t{3}), Value(int64_t{20})}),
                       Row({Value(int64_t{4}), Value(int64_t{30})})}) {
    ASSERT_SUCCESS(ltbl.Insert(ctx.txn_, r).GetStatus());
  }
  for (const Row& r : {Row({Value(int64_t{1}), Value(int64_t{20})}),
                       Row({Value(int64_t{2}), Value(int64_t{5})}),
                       Row({Value(int64_t{2}), Value(int64_t{15})}),
                       Row({Value(int64_t{4}), Value(int64_t{10})})}) {
    ASSERT_SUCCESS(rtbl.Insert(ctx.txn_, r).GetStatus());
  }
  ASSERT_SUCCESS(rs_->CreateIndex(
      ctx, "LjR", IndexSchema("LjRK", {0}, {}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, r_ptr, ctx.GetTable("LjR"));
  const Expression res = BinaryExpressionExp(
      ColumnValueExp(ColumnName("LjL", "v")), BinaryOperation::kGreaterThan,
      ColumnValueExp(ColumnName("LjR", "w")));
  const Schema combined = lsc + rsc;

  auto run = [&](JoinKind kind, Expression pred) {
    LookupJoin lj(ctx.txn_, std::make_shared<FullScan>(ctx.txn_, ltbl), {0},
                  *r_ptr, r_ptr->GetIndex(0), {0}, std::nullopt,
                  BinaryOperation::kLessThan, std::nullopt, std::nullopt, {},
                  kind, std::move(pred), combined);
    std::ostringstream dump;
    lj.Dump(dump, 0);
    const std::vector<Row> rows = Drain(lj);
    EXPECT_EQ(lj.GetStatus(), Status::kSuccess);
    return std::pair{rows, dump.str()};
  };

  {
    const auto [rows, dump] = run(JoinKind::kLeftOuter, res);
    EXPECT_NE(dump.find("kind=LEFT"), std::string::npos);
    ASSERT_EQ(rows.size(), 5U);
    EXPECT_TRUE(rows[0][2].IsNull());
    EXPECT_EQ(rows[1][0], Value(int64_t{1}));
    EXPECT_TRUE(rows[1][2].IsNull());
    EXPECT_EQ(rows[2], Row({Value(int64_t{2}), Value(int64_t{10}),
                            Value(int64_t{2}), Value(int64_t{5})}));
    EXPECT_EQ(rows[3][0], Value(int64_t{3}));
    EXPECT_TRUE(rows[3][2].IsNull());
    EXPECT_EQ(rows[4], Row({Value(int64_t{4}), Value(int64_t{30}),
                            Value(int64_t{4}), Value(int64_t{10})}));
  }
  {
    const auto [rows, dump] = run(JoinKind::kSemi, res);
    EXPECT_NE(dump.find("kind=SEMI"), std::string::npos);
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{2}), Value(int64_t{10})}));
    EXPECT_EQ(rows[1], Row({Value(int64_t{4}), Value(int64_t{30})}));
  }
  {
    const auto [rows, dump] = run(JoinKind::kAnti, res);
    EXPECT_NE(dump.find("kind=ANTI"), std::string::npos);
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[0][1], Value(int64_t{10}));
    EXPECT_EQ(rows[1][0], Value(int64_t{1}));
    EXPECT_EQ(rows[2][0], Value(int64_t{3}));
  }
  // Residual evaluation error fails closed instead of treating as unmatched.
  {
    const Expression div0 = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                            BinaryOperation::kDivide,
                            ConstantValueExp(Value(int64_t{0}))),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})));
    LookupJoin lj(ctx.txn_, std::make_shared<FullScan>(ctx.txn_, ltbl), {0},
                  *r_ptr, r_ptr->GetIndex(0), {0}, std::nullopt,
                  BinaryOperation::kLessThan, std::nullopt, std::nullopt, {},
                  JoinKind::kLeftOuter, div0, combined);
    DataChunk chunk;
    while (lj.NextBatch(&chunk) > 0) {
    }
    EXPECT_NE(lj.GetStatus(), Status::kSuccess);
  }
}

TEST_F(ExecutorTest, Insert) {
  // Arrange
  TransactionContext ctx = rs_->BeginContext();
  const StatusOr<std::shared_ptr<Table>> tbl_status = ctx.GetTable(kTableName);
  ASSERT_EQ(tbl_status.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_status.Value();
  Schema src_schema{
      "SrcTable",
      {Column("key2", ValueType::kInt64), Column("name2", ValueType::kVarChar),
       Column("score2", ValueType::kDouble)}};
  rs_->CreateTable(ctx, src_schema);
  const StatusOr<std::shared_ptr<Table>> right_tbl_status =
      ctx.GetTable("SrcTable");
  ASSERT_EQ(right_tbl_status.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& right_tbl = right_tbl_status.Value();
  BulkInsert(ctx.txn_, *right_tbl,
             {{Row({Value(9), Value("troop"), Value(1.2)})},
              {Row({Value(7), Value("arise"), Value(3.9)})},
              {Row({Value(1), Value("probe"), Value(4.9)})},
              {Row({Value(3), Value("ought"), Value(12.4)})},
              {Row({Value(3), Value("extra"), Value(99.9)})},
              {Row({Value(232), Value("out"), Value(40.9)})},
              {Row({Value(0), Value("arise"), Value(9.2)})}});
  auto insert = std::make_shared<Insert>(
      ctx.txn_, &*tbl, std::make_shared<FullScan>(ctx.txn_, *right_tbl));
  LOG(INFO) << *insert;
  Row result;

  // Act 1 -- iterate Insert executor to produce rows from SrcTable into
  // SampleTable
  ASSERT_TRUE(insert->Next(&result, nullptr));
  ASSERT_EQ(result[1], Value(7));
  ASSERT_FALSE(insert->Next(&result, nullptr));

  // Assert 1 -- Insert executor produced the expected row and then exhausted
  // (implicit above)

  // Arrange 2 -- prepare verification FullScan over the populated SampleTable
  std::unordered_set rows({Row({Value(0), Value("hello"), Value(1.2)}),
                           Row({Value(3), Value("piyo"), Value(12.2)}),
                           Row({Value(1), Value("world"), Value(4.9)}),
                           Row({Value(2), Value("arise"), Value(4.14)}),
                           Row({Value(9), Value("troop"), Value(1.2)}),
                           Row({Value(7), Value("arise"), Value(3.9)}),
                           Row({Value(1), Value("probe"), Value(4.9)}),
                           Row({Value(3), Value("ought"), Value(12.4)}),
                           Row({Value(3), Value("extra"), Value(99.9)}),
                           Row({Value(232), Value("out"), Value(40.9)}),
                           Row({Value(0), Value("arise"), Value(9.2)})});

  // Act 2 -- iterate FullScan to verify all 11 rows are present in SampleTable
  FullScan fs(ctx.txn_, *tbl);
  while (!rows.empty()) {
    Row got;
    RowPosition pos;
    ASSERT_TRUE(fs.Next(&got, &pos));
    ASSERT_NE(rows.find(got), rows.end());
    rows.erase(got);
  }

  // Assert 2 -- FullScan consumed all expected rows and cursor exhausted
  ASSERT_TRUE(rows.empty());
}

TEST_F(ExecutorTest, Update) {
  // Arrange
  TransactionContext ctx = rs_->BeginContext();
  const StatusOr<std::shared_ptr<Table>> tbl_status = ctx.GetTable(kTableName);
  ASSERT_EQ(tbl_status.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_status.Value();
  Schema src_schema{
      "SrcTable",
      {Column("key2", ValueType::kInt64), Column("name2", ValueType::kVarChar),
       Column("score2", ValueType::kDouble)}};
  rs_->CreateTable(ctx, src_schema);
  const StatusOr<std::shared_ptr<Table>> right_tbl_status =
      ctx.GetTable("SrcTable");
  ASSERT_EQ(right_tbl_status.GetStatus(), Status::kSuccess);

  std::vector<NamedExpression> update_rule = {
      NamedExpression("key", ColumnValueExp("key")),
      NamedExpression("name", ConstantValueExp(Value("****"))),
      NamedExpression("score",
                      BinaryExpressionExp(ColumnValueExp("score"),
                                          BinaryOperation::kMultiply,
                                          ConstantValueExp(Value(2.0))))};
  auto update = std::make_shared<Update>(
      ctx.txn_, &*tbl,
      std::make_shared<Projection>(update_rule, tbl->GetSchema(),
                                   std::make_shared<FullScan>(ctx.txn_, *tbl)));
  LOG(INFO) << *update;
  Row result;

  // Act 1 -- iterate Update executor to apply updates to SampleTable rows
  ASSERT_TRUE(update->Next(&result, nullptr));
  ASSERT_EQ(result[1], Value(4));
  ASSERT_FALSE(update->Next(&result, nullptr));

  // Assert 1 -- Update executor produced the expected updated row and exhausted
  // (implicit above)

  // Arrange 2 -- prepare verification FullScan over the updated SampleTable
  std::unordered_set<Row> rows({{Row({Value(0), Value("****"), Value(2.4)})},
                                {Row({Value(3), Value("****"), Value(24.4)})},
                                {Row({Value(1), Value("****"), Value(9.8)})},
                                {Row({Value(2), Value("****"), Value(8.28)})}});

  // Act 2 -- iterate FullScan to verify all 4 updated rows are present
  FullScan fs(ctx.txn_, *tbl);
  while (!rows.empty()) {
    Row got;
    RowPosition pos;
    ASSERT_TRUE(fs.Next(&got, &pos));
    ASSERT_NE(rows.find(got), rows.end());
    rows.erase(got);
  }

  // Assert 2 -- FullScan consumed all expected updated rows and cursor
  // exhausted
  ASSERT_TRUE(rows.empty());
}

TEST_F(ExecutorTest, UpdatePreservesConstraintFailureStatusAndMessage) {
  auto ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable(kTableName));
  // Deliberately provide an incomplete replacement image at valid positions.
  auto source = std::make_shared<Projection>(
      std::vector<NamedExpression>{
          NamedExpression("key", ColumnValueExp("key"))},
      table->GetSchema(), std::make_shared<FullScan>(ctx.txn_, *table));
  Update update(ctx.txn_, table.get(), std::move(source));
  Row result;
  EXPECT_FALSE(update.Next(&result, nullptr));
  EXPECT_EQ(update.GetStatus(), Status::kInvalidArgument);
  EXPECT_NE(update.GetStatus().GetMessage().find("update failed on table"),
            std::string::npos);
  EXPECT_NE(update.GetStatus().GetMessage().find(
                "row column count does not match table schema"),
            std::string::npos);
  size_t count = 0;
  for (auto scan = table->BeginFullScan(ctx.txn_); scan.IsValid(); ++scan) {
    EXPECT_EQ((*scan).values_.size(), 3);
    ++count;
  }
  EXPECT_EQ(count, 4);
}

// The worker-side row filter must decide rows inside the decode workers and
// hand chunks out exactly as a serial Selection over the same conjuncts
// would: survivors only, once each, no rows lost across morsel boundaries.
// Rows whose worker program raises are parked for the contextual re-check on
// the consumer thread, and the first such error surfaces as the scan's
// sticky status: a raising row must not be silently dropped.
// ===== DistinctExecutor =====
// ===== DeleteExecutor =====
TEST_F(ExecutorTest, DeleteRemovesAllRows) {
  TransactionContext ctx = rs_->BeginContext();
  const StatusOr<std::shared_ptr<Table>> tbl_status = ctx.GetTable(kTableName);
  ASSERT_EQ(tbl_status.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_status.Value();
  auto deleter = std::make_shared<DeleteExecutor>(
      ctx.txn_, *tbl, std::make_shared<FullScan>(ctx.txn_, *tbl));
  LOG(INFO) << *deleter;
  Row result;
  RowPosition rp;
  ASSERT_TRUE(deleter->Next(&result, &rp));
  EXPECT_EQ(result, Row({Value("Delete Rows"), Value(4)}));
  ASSERT_FALSE(deleter->Next(&result, &rp));
  Row got;
  FullScan fs(ctx.txn_, *tbl);
  ASSERT_FALSE(fs.Next(&got, nullptr));
  std::stringstream ss;
  deleter->Dump(ss, 0);
  EXPECT_NE(ss.str().find("Delete"), std::string::npos);
}

TEST_F(ExecutorTest, DeleteEmptySourceCountsZero) {
  TransactionContext ctx = rs_->BeginContext();
  const StatusOr<std::shared_ptr<Table>> tbl_status = ctx.GetTable(kTableName);
  ASSERT_EQ(tbl_status.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_status.Value();
  auto deleter = std::make_shared<DeleteExecutor>(
      ctx.txn_, *tbl, std::make_shared<ConstantExecutor>(std::vector<Row>{}));
  Row result;
  ASSERT_TRUE(deleter->Next(&result, nullptr));
  EXPECT_EQ(result, Row({Value("Delete Rows"), Value(0)}));
  ASSERT_FALSE(deleter->Next(&result, nullptr));
}

// ===== ConstantExecutor =====
TEST_F(ExecutorTest, ConstantExecutorNextBatchSplitsRows) {
  std::vector<Row> rows{Row({Value(1)}), Row({Value(2)}), Row({Value(3)})};
  ConstantExecutor ce(std::move(rows));
  DataChunk chunk;
  EXPECT_EQ(ce.NextBatch(&chunk, 2), 2U);
  EXPECT_EQ(chunk.RowAt(0), Row({Value(1)}));
  EXPECT_EQ(ce.NextBatch(&chunk, 2), 1U);
  EXPECT_EQ(ce.NextBatch(&chunk, 2), 0U);
  ConstantExecutor single(Row({Value(9)}));
  Row got;
  ASSERT_TRUE(single.Next(&got, nullptr));
  EXPECT_EQ(got, Row({Value(9)}));
  ASSERT_FALSE(single.Next(&got, nullptr));
  std::stringstream ss;
  ce.Dump(ss, 0);
  EXPECT_NE(ss.str().find("ConstantExecutor"), std::string::npos);
}

// ===== ZoneMap =====
TEST_F(ExecutorTest, ZoneMapTracksStats) {
  ZoneMap map;
  EXPECT_FALSE(map.Initialized());
  EXPECT_EQ(map.NullCount(), 0U);
  EXPECT_EQ(map.ValueCount(), 0U);
  EXPECT_FALSE(map.Minimum().has_value());
  EXPECT_FALSE(map.Maximum().has_value());
  map.Add(Value(10));
  map.Add(Value(3));
  map.Add(Value(7));
  map.Add(Value());
  EXPECT_TRUE(map.Initialized());
  EXPECT_EQ(map.NullCount(), 1U);
  EXPECT_EQ(map.ValueCount(), 3U);
  const std::optional<Value> minimum = map.Minimum();
  const std::optional<Value> maximum = map.Maximum();
  if (!minimum || !maximum) {
    GTEST_FAIL() << "failed";
    return;
  }
  EXPECT_EQ(*minimum, Value(3));
  EXPECT_EQ(*maximum, Value(10));
  map.Reset();
  EXPECT_FALSE(map.Initialized());
  EXPECT_EQ(map.NullCount(), 0U);
  EXPECT_EQ(map.ValueCount(), 0U);
  EXPECT_FALSE(map.Minimum().has_value());
  EXPECT_FALSE(map.Maximum().has_value());
}

TEST_F(ExecutorTest, ZoneMapMayMatchComparisons) {
  ZoneMap map;
  map.Add(Value(5));
  map.Add(Value(10));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kEquals, Value(5)));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kEquals, Value(7)));
  EXPECT_FALSE(map.MayMatch(BinaryOperation::kEquals, Value(4)));
  EXPECT_FALSE(map.MayMatch(BinaryOperation::kEquals, Value(11)));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kNotEquals, Value(5)));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kNotEquals, Value(4)));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kLessThan, Value(11)));
  EXPECT_FALSE(map.MayMatch(BinaryOperation::kLessThan, Value(5)));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kLessThanEquals, Value(5)));
  EXPECT_FALSE(map.MayMatch(BinaryOperation::kLessThanEquals, Value(4)));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kGreaterThan, Value(4)));
  EXPECT_FALSE(map.MayMatch(BinaryOperation::kGreaterThan, Value(10)));
  EXPECT_TRUE(map.MayMatch(BinaryOperation::kGreaterThanEquals, Value(10)));
  EXPECT_FALSE(map.MayMatch(BinaryOperation::kGreaterThanEquals, Value(11)));
}

TEST_F(ExecutorTest, ZoneMapMayMatchDegenerateCases) {
  ZoneMap single;
  single.Add(Value(7));
  EXPECT_FALSE(single.MayMatch(BinaryOperation::kNotEquals, Value(7)));
  EXPECT_TRUE(single.MayMatch(BinaryOperation::kNotEquals, Value(6)));
  EXPECT_TRUE(single.MayMatch(BinaryOperation::kAdd, Value(1)));
  EXPECT_FALSE(single.MayMatch(BinaryOperation::kEquals, Value()));
  ZoneMap empty;
  // An uninitialized zone map proves nothing: the producer may not have
  // maintained it, so MayMatch must stay conservative (§6.8).
  EXPECT_FALSE(empty.Initialized());
  EXPECT_TRUE(empty.MayMatch(BinaryOperation::kEquals, Value(1)));
  ZoneMap null_only;
  null_only.AddNull();
  // An initialized zone holding only NULLs can never satisfy a comparison.
  EXPECT_TRUE(null_only.Initialized());
  EXPECT_FALSE(null_only.MayMatch(BinaryOperation::kEquals, Value(1)));
  ZoneMap doubles;
  doubles.Add(Value(1.0));
  // Type-mismatched constants must be conservative: the comparison may match
  // after implicit conversion, so pruning is not allowed.
  EXPECT_TRUE(doubles.MayMatch(BinaryOperation::kEquals, Value(1)));
  EXPECT_TRUE(doubles.MayMatch(BinaryOperation::kLessThan, Value(2)));
}

// ===== Selection edge cases =====
TEST_F(ExecutorTest, SelectionConstantOnLeftIsFlipped) {
  TransactionContext ctx = rs_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable(kTableName));
  auto collect_keys = [&](const Expression& exp) {
    Selection sel(exp, tbl->GetSchema(),
                  std::make_shared<FullScan>(ctx.txn_, *tbl));
    std::vector<int64_t> keys;
    Row got;
    while (sel.Next(&got, nullptr)) {
      keys.push_back(got[0].value.int_value);
    }
    std::ranges::sort(keys);
    return keys;
  };
  EXPECT_EQ(collect_keys(BinaryExpressionExp(ConstantValueExp(Value(2)),
                                             BinaryOperation::kLessThan,
                                             ColumnValueExp("key"))),
            std::vector<int64_t>({3}));
  EXPECT_EQ(collect_keys(BinaryExpressionExp(ConstantValueExp(Value(2)),
                                             BinaryOperation::kLessThanEquals,
                                             ColumnValueExp("key"))),
            std::vector<int64_t>({2, 3}));
  EXPECT_EQ(collect_keys(BinaryExpressionExp(ConstantValueExp(Value(3)),
                                             BinaryOperation::kGreaterThan,
                                             ColumnValueExp("key"))),
            std::vector<int64_t>({0, 1, 2}));
  EXPECT_EQ(collect_keys(BinaryExpressionExp(
                ConstantValueExp(Value(3)), BinaryOperation::kGreaterThanEquals,
                ColumnValueExp("key"))),
            std::vector<int64_t>({0, 1, 2, 3}));
  EXPECT_EQ(collect_keys(BinaryExpressionExp(ConstantValueExp(Value(3)),
                                             BinaryOperation::kEquals,
                                             ColumnValueExp("key"))),
            std::vector<int64_t>({3}));
  EXPECT_EQ(collect_keys(BinaryExpressionExp(ConstantValueExp(Value(3)),
                                             BinaryOperation::kNotEquals,
                                             ColumnValueExp("key"))),
            std::vector<int64_t>({0, 1, 2}));
}

TEST_F(ExecutorTest, SelectionSupportsOrPredicate) {
  TransactionContext ctx = rs_->BeginContext();
  const StatusOr<std::shared_ptr<Table>> tbl_status = ctx.GetTable(kTableName);
  ASSERT_EQ(tbl_status.GetStatus(), Status::kSuccess);
  const std::shared_ptr<Table>& tbl = tbl_status.Value();
  Expression key_is_0 =
      BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(0)));
  Expression key_is_3 =
      BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(3)));
  Selection sel(BinaryExpressionExp(key_is_0, BinaryOperation::kOr, key_is_3),
                tbl->GetSchema(), std::make_shared<FullScan>(ctx.txn_, *tbl));
  Row got;
  std::unordered_set<Value> keys;
  while (sel.Next(&got, nullptr)) {
    keys.insert(got[0]);
  }
  EXPECT_EQ(keys, std::unordered_set<Value>({Value(0), Value(3)}));
}

// ===== ParallelScan =====
}  // namespace tinylamb
