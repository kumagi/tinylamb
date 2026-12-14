/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/batch_nested_loop_join.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/grouped_numeric_hash.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/executor_base.hpp"
#include "executor/merge_join.hpp"
#include "executor/parallel_merge_join.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "gtest/gtest.h"
#include "page/row_position.hpp"
#include "query/statement.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

namespace {

TEST(MergeJoinExtraTest, RightMaterializationChecksStatementDeadline) {
  auto left = std::make_shared<ConstantExecutor>(std::vector<Row>{});
  auto right = std::make_shared<ConstantExecutor>(Row({Value(1)}));
  MergeJoin join(left, {0}, right, {0});
  const Transaction::ScopedThreadStatementDeadline expired(-1);
  ASSERT_EQ(Transaction::CheckThreadStatementTimeout(),
            StatusCode::kQueryCanceled);
  DataChunk batch;
  EXPECT_EQ(join.NextBatch(&batch), 0U);
  EXPECT_EQ(join.GetStatus(), StatusCode::kQueryCanceled);
}

TEST(BatchNestedLoopJoinExtraTest,
     MaterializeReportsPredicateErrorImmediately) {
  const Schema left_schema("l", {Column("a", ValueType::kInt64)});
  const Schema right_schema("r", {Column("b", ValueType::kInt64)});
  auto left = std::make_shared<ConstantExecutor>(Row({Value(1)}));
  auto right = std::make_shared<ConstantExecutor>(
      std::vector<Row>{Row({Value(1)}), Row({Value(0)})});
  const auto predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "a")), BinaryOperation::kDivide,
      ColumnValueExp(ColumnName("r", "b")));
  BatchNestedLoopJoin join(left, left_schema, right, right_schema, predicate);

  join.MaterializePipeline();
  EXPECT_NE(join.GetStatus(), Status::kSuccess);
  EXPECT_NE(join.GetStatus().GetMessage().find("division by zero"),
            std::string::npos);
  EXPECT_EQ(join.MaterializedRowCount(), 0U);
  DataChunk batch;
  EXPECT_EQ(join.NextBatch(&batch), 0U);
}

// Left-outer NULL padding must use the FULL right row width: padding only
// the key columns mixes two widths in one output and trips the downstream
// "data chunk row width mismatch" check.
TEST(ParallelMergeJoinExtraTest, LeftOuterPadsFullRightWidth) {
  const Schema left_schema(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto left = std::make_shared<ConstantExecutor>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                       Row({Value(int64_t{2}), Value(int64_t{20})})});
  auto right = std::make_shared<ConstantExecutor>(std::vector<Row>{
      Row({Value(int64_t{1}), Value(int64_t{100}), Value("x")}),
      Row({Value(int64_t{3}), Value(int64_t{300}), Value("z")})});

  ParallelMergeJoin join(left, {0}, right, {0}, 2, JoinKind::kLeftOuter,
                         Expression(), Schema());
  Row row;
  RowPosition pos;
  std::vector<Row> rows;
  while (join.Next(&row, &pos)) {
    ASSERT_EQ(row.values_.size(), 5U);
    rows.push_back(row);
  }
  ASSERT_EQ(rows.size(), 2U);
  // key 1 matched: left(1,10) + right(1,100,"x")
  EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{10}),
                          Value(int64_t{1}), Value(int64_t{100}), Value("x")}));
  // key 2 unmatched: left(2,20) + three NULLs (full right width)
  EXPECT_EQ(rows[1], Row({Value(int64_t{2}), Value(int64_t{20}), Value(),
                          Value(), Value()}));
}

// The residual predicate must filter matched pairs instead of being ignored.
TEST(ParallelMergeJoinExtraTest, ResidualFiltersMatchedPairs) {
  auto left = std::make_shared<ConstantExecutor>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                       Row({Value(int64_t{1}), Value(int64_t{140})}),
                       Row({Value(int64_t{2}), Value(int64_t{20})})});
  auto right = std::make_shared<ConstantExecutor>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{100})}),
                       Row({Value(int64_t{2}), Value(int64_t{200})})});

  // residual: l.v < r.a
  ParallelMergeJoin join(
      left, {0}, right, {0}, 2, JoinKind::kInner,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kLessThan,
                          ColumnValueExp("a")),
      Schema("residual",
             {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
              Column("k", ValueType::kInt64), Column("a", ValueType::kInt64)}));
  Row row;
  RowPosition pos;
  std::vector<Row> rows;
  while (join.Next(&row, &pos)) {
    ASSERT_EQ(row.values_.size(), 4U);
    rows.push_back(row);
  }
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{10}),
                          Value(int64_t{1}), Value(int64_t{100})}));
  EXPECT_EQ(rows[1], Row({Value(int64_t{2}), Value(int64_t{20}),
                          Value(int64_t{2}), Value(int64_t{200})}));
}

TEST(ParallelMergeJoinExtraTest, DuplicateKeysAtDifferentOffsets) {
  for (const size_t workers : {size_t{1}, size_t{4}}) {
    SCOPED_TRACE(workers);
    std::vector<Row> left_rows;
    std::vector<Row> right_rows;
    std::vector<Row> expected;
    for (int64_t key = 0; key < 25; ++key) {
      for (int64_t duplicate = 0; duplicate < 3; ++duplicate) {
        left_rows.emplace_back(Row({Value(key), Value(100 + duplicate)}));
      }
      for (int64_t duplicate = 0; duplicate < 2; ++duplicate) {
        right_rows.emplace_back(Row({Value(200 + duplicate), Value(key)}));
      }
      for (int64_t left_duplicate = 0; left_duplicate < 3; ++left_duplicate) {
        for (int64_t right_duplicate = 0; right_duplicate < 2;
             ++right_duplicate) {
          expected.emplace_back(
              Row({Value(key), Value(100 + left_duplicate),
                   Value(200 + right_duplicate), Value(key)}));
        }
      }
    }
    ParallelMergeJoin join(std::make_shared<ConstantExecutor>(left_rows), {0},
                           std::make_shared<ConstantExecutor>(right_rows), {1},
                           workers);
    std::vector<Row> actual;
    Row row;
    while (join.Next(&row, nullptr)) {
      actual.push_back(row);
    }
    EXPECT_EQ(join.GetStatus(), Status::kSuccess);
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(join.Partitions().size(), workers);
  }
}

// A repeated spill must append the new generation, not promote it to the head:
// ForEachRow() reads `spill -> extra_spills -> spill_tail_` from oldest to
// newest. Promoting the head reverses the row order on the second spill.
TEST(RelationSpillOrderExtraTest, RepeatedSpillKeepsGenerationOrder) {
  auto spill_of = [](int64_t value) {
    auto file = std::make_shared<SpillFile>();
    EXPECT_EQ(file->Append(Row({Value(value)})), Status::kSuccess);
    EXPECT_EQ(file->FinishWriting(), Status::kSuccess);
    return file;
  };
  relational_detail::Relation relation;
  relation.spill = spill_of(1);                  // oldest generation
  relation.extra_spills.push_back(spill_of(2));  // next generation
  relation.rows.push_back(
      Row({Value(int64_t{3})}));  // new in-memory generation

  relation.EnsureSpill();
  relation.AddRow(Row({Value(4)}));  // active spill tail
  relation.rows.push_back(Row({Value(5)}));
  relation.EnsureSpill();

  std::vector<int64_t> actual;
  EXPECT_EQ(relation.ForEachRow([&](const Row& row) {
    actual.push_back(row[0].value.int_value);
    return Status::kSuccess;
  }),
            Status::kSuccess);
  EXPECT_EQ(actual, std::vector<int64_t>({1, 2, 3, 4, 5}));
}

TEST(RelationSpillOrderExtraTest, SpilledShardFollowsDestinationPrefix) {
  relational_detail::Relation result;
  result.AddRow(Row({Value(1)}));
  relational_detail::Relation shard;
  shard.AddRow(Row({Value(2)}));
  shard.EnsureSpill();
  shard.AddRow(Row({Value(3)}));
  // Model the in-memory suffix coexisting with the shard's earlier files.
  shard.rows.push_back(Row({Value(4)}));

  ASSERT_EQ(result.AdoptSpilledShard(std::move(shard)), Status::kSuccess);
  result.AddRow(Row({Value(5)}));
  std::vector<int64_t> actual;
  const auto visit = [&](const Row& row) {
    actual.push_back(row[0].AsInt64());
  };
  const auto& view = result;
  EXPECT_EQ(view.ForEachRowBounded(4, visit), Status::kSuccess);
  EXPECT_EQ(actual, (std::vector<int64_t>{1, 2, 3, 4}));
  actual.clear();
  EXPECT_EQ(result.ForEachRow(visit), Status::kSuccess);
  EXPECT_EQ(actual, (std::vector<int64_t>{1, 2, 3, 4, 5}));

  std::vector<Row> rows;
  std::vector<std::shared_ptr<SpillFile>> files;
  ASSERT_EQ(result.TakeRowAndSpillBacking(&rows, &files), Status::kSuccess);
  EXPECT_TRUE(rows.empty());
  actual.clear();
  for (const auto& file : files) {
    EXPECT_EQ(file->ForEachRow(visit), Status::kSuccess);
  }
  EXPECT_EQ(actual, (std::vector<int64_t>{1, 2, 3, 4, 5}));
}

TEST(RelationSpillOrderExtraTest, SpillFailureLatchesWithoutRetryStorm) {
  const std::filesystem::path blocker =
      std::filesystem::temp_directory_path() /
      ("relation_spill_blocker_" + RandomString(12));
  {
    std::ofstream out(blocker);
    ASSERT_TRUE(out.good());
  }
  const ScopeExit cleanup([&]() {
    std::error_code ec;
    std::filesystem::remove(blocker, ec);
  });
  const std::string bad_temp = (blocker / "nested").string();
  const ScopedEnvVar temp_override("TINYLAMB_TEMP", bad_temp.c_str());

  const size_t saved_limit = QueryMemoryBudget::Global().Limit();
  const ScopeExit restore_budget([saved_limit]() {
    QueryMemoryBudget::Global().ResetForTest(saved_limit);
  });
  QueryMemoryBudget::Global().ResetForTest(size_t{4096});

  relational_detail::ExecutionRuntime runtime;
  relational_detail::Relation rel(&runtime);
  const std::string payload(256, 'a');

  constexpr size_t kInsertRows = 2000;
  for (size_t i = 0; i < kInsertRows; ++i) {
    rel.AddRow(
        Row({Value(static_cast<int64_t>(i)), Value(std::string(payload))}));
  }
  rel.EnsureSpill();

  EXPECT_NE(rel.GetStatus(), Status::kSuccess);
  EXPECT_EQ(runtime.relation_spills, 1U);
  EXPECT_LT(rel.TotalRows(), kInsertRows);
  EXPECT_EQ(rel.ForEachRow([](const Row&) {}), rel.GetStatus());
}

TEST(GroupedNumericHashExtraTest, RejectedBeginDisablesMatchesAndPush) {
  relational_detail::GroupedNumericHash hash({0}, /*track_matches=*/false);
  Column ci_col("k", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema ci_schema("t", {ci_col});

  auto sink = hash.Sink();
  auto began = sink.begin(ci_schema, 4, 1);

  ASSERT_TRUE(began.HasValue());
  EXPECT_FALSE(began.Value());
  EXPECT_FALSE(hash.Supported());
  size_t hits = 0;
  const std::vector<Value> probe = {Value("a")};
  const std::vector<size_t> keys = {0};
  hash.Matches(probe, keys, [&](auto) { ++hits; });
  EXPECT_EQ(hits, 0U);
  EXPECT_NE(sink.push(0, 0, probe), Status::kSuccess);
}

TEST(AggregateAccumulatorExtraTest,
     ApproxCountDistinctAndQuantilesStayBounded) {
  const AggregateExpression distinct_expr(AggregationType::kApproxCountDistinct,
                                          ColumnValueExp("v"), false);
  const AggregateExpression quantiles_expr(AggregationType::kApproxQuantiles,
                                           ColumnValueExp("v"), false);

  relational_detail::AggregateAccumulator small_distinct(&distinct_expr);
  for (int64_t i = 0; i < 50; ++i) {
    ASSERT_EQ(small_distinct.Add(Value(i)), Status::kSuccess);
    ASSERT_EQ(small_distinct.Add(Value(i)), Status::kSuccess);
  }
  ASSERT_EQ(small_distinct.Add(Value()), Status::kSuccess);
  const StatusOr<Value> small_res = small_distinct.TryFinish();

  ASSERT_TRUE(small_res.HasValue());
  EXPECT_EQ(small_res.Value(), Value(int64_t{50}));

  relational_detail::AggregateAccumulator large_distinct_a(&distinct_expr);
  relational_detail::AggregateAccumulator large_distinct_b(&distinct_expr);
  relational_detail::AggregateAccumulator large_quantiles_a(&quantiles_expr);
  relational_detail::AggregateAccumulator large_quantiles_b(&quantiles_expr);
  constexpr int64_t kHalf = 25000;
  for (int64_t i = 0; i < kHalf; ++i) {
    ASSERT_EQ(large_distinct_a.Add(Value(i)), Status::kSuccess);
    ASSERT_EQ(large_distinct_b.Add(Value(i + kHalf)), Status::kSuccess);
    relational_detail::AggregateInput qa;
    qa.value = Value(i);
    qa.trailing_values = {Value(int64_t{10})};
    ASSERT_EQ(large_quantiles_a.Add(std::move(qa)), Status::kSuccess);
    relational_detail::AggregateInput qb;
    qb.value = Value(i + kHalf);
    qb.trailing_values = {Value(int64_t{10})};
    ASSERT_EQ(large_quantiles_b.Add(std::move(qb)), Status::kSuccess);
  }
  ASSERT_EQ(large_distinct_a.Merge(large_distinct_b), Status::kSuccess);
  ASSERT_EQ(large_quantiles_a.Merge(large_quantiles_b), Status::kSuccess);
  const size_t hll_bytes =
      large_distinct_a.ApproxDistinctRetainedBytesForTest();
  const size_t kll_items =
      large_quantiles_a.ApproxQuantilesRetainedItemsForTest();
  const StatusOr<Value> distinct_res = large_distinct_a.TryFinish();
  const StatusOr<Value> quantiles_res = large_quantiles_a.TryFinish();

  EXPECT_GT(hll_bytes, 0U);
  EXPECT_LE(hll_bytes, size_t{32768});
  ASSERT_TRUE(distinct_res.HasValue());
  EXPECT_NEAR(static_cast<double>(distinct_res.Value().AsInt64()), 50000.0,
              2500.0);

  EXPECT_GT(kll_items, 0U);
  EXPECT_LE(kll_items, size_t{4096});
  ASSERT_TRUE(quantiles_res.HasValue());
  ASSERT_TRUE(quantiles_res.Value().IsArray());
  const std::vector<Value>& qs = quantiles_res.Value().ArrayElements();
  ASSERT_EQ(qs.size(), 11U);
  EXPECT_EQ(qs.front(), Value(int64_t{0}));
  EXPECT_EQ(qs.back(), Value(int64_t{49999}));
  for (size_t i = 1; i < qs.size(); ++i) {
    EXPECT_LE(qs[i - 1].AsInt64(), qs[i].AsInt64());
  }
  EXPECT_NEAR(static_cast<double>(qs[5].AsInt64()), 25000.0, 1500.0);
}

TEST(AggregateAccumulatorExtraTest,
     CompactLayoutEmptyColdStateMoveAndDistinctValues) {
  static_assert(sizeof(relational_detail::AggregateAccumulator) <= 192);
  static_assert(std::is_nothrow_move_constructible_v<
                relational_detail::AggregateAccumulator>);
  static_assert(std::is_nothrow_move_assignable_v<
                relational_detail::AggregateAccumulator>);
  const std::vector<AggregationType> null_on_empty = {
      AggregationType::kArrayAgg,       AggregationType::kStringAgg,
      AggregationType::kBitAnd,         AggregationType::kArrayConcatAgg,
      AggregationType::kElementwiseSum, AggregationType::kMode,
      AggregationType::kVarPop,         AggregationType::kCovarSamp,
      AggregationType::kRegrSlope,      AggregationType::kApproxQuantiles,
      AggregationType::kApproxTopCount, AggregationType::kApproxTopSum,
      AggregationType::kHllInit,        AggregationType::kPercentileCont,
      AggregationType::kPercentileDisc, AggregationType::kAnyValue,
  };
  const std::vector<AggregationType> zero_on_empty = {
      AggregationType::kHllMerge,
      AggregationType::kApproxCountDistinct,
      AggregationType::kRegrCount,
  };
  const AggregateExpression distinct_str_expr(AggregationType::kCount,
                                              ColumnValueExp("s"), true);
  const AggregateExpression bit_or_expr(AggregationType::kBitOr,
                                        ColumnValueExp("x"), false);
  const AggregateExpression any_expr(AggregationType::kAnyValue,
                                     ColumnValueExp("x"), false);
  relational_detail::AggregateAccumulator distinct_a(&distinct_str_expr);
  relational_detail::AggregateAccumulator distinct_b(&distinct_str_expr);
  relational_detail::AggregateAccumulator bit_acc(&bit_or_expr);
  relational_detail::AggregateAccumulator any_acc(&any_expr);

  std::vector<StatusOr<Value>> null_results;
  for (const AggregationType kind : null_on_empty) {
    const AggregateExpression expr(kind, ColumnValueExp("x"), false);
    relational_detail::AggregateAccumulator acc(&expr);
    null_results.push_back(acc.TryFinish());
  }
  std::vector<StatusOr<Value>> zero_results;
  for (const AggregationType kind : zero_on_empty) {
    const AggregateExpression expr(kind, ColumnValueExp("x"), false);
    relational_detail::AggregateAccumulator acc(&expr);
    zero_results.push_back(acc.TryFinish());
  }
  std::string empty_bit_state;
  std::string empty_any_state;
  const AggregateExpression empty_bit_expr(AggregationType::kBitAnd,
                                           ColumnValueExp("x"), false);
  relational_detail::AggregateAccumulator empty_bit(&empty_bit_expr);
  const Status bit_ser = empty_bit.SerializePartialState(&empty_bit_state);
  const Status any_ser = any_acc.SerializePartialState(&empty_any_state);
  const size_t initial_distinct_bytes = distinct_a.DistinctRetainedBytes();
  for (int i = 0; i < 6; ++i) {
    ASSERT_EQ(distinct_a.Add(Value("k" + std::to_string(i))), Status::kSuccess);
    ASSERT_EQ(distinct_a.Add(Value("k" + std::to_string(i))), Status::kSuccess);
  }
  ASSERT_EQ(distinct_b.Add(Value("k5")), Status::kSuccess);
  ASSERT_EQ(distinct_b.Add(Value("k6")), Status::kSuccess);
  const size_t promoted_distinct_bytes = distinct_a.DistinctRetainedBytes();
  relational_detail::AggregateAccumulator moved_distinct(std::move(distinct_a));
  ASSERT_EQ(moved_distinct.Merge(distinct_b), Status::kSuccess);
  const StatusOr<Value> distinct_res = moved_distinct.TryFinish();
  ASSERT_EQ(bit_acc.Add(Value(int64_t{3})), Status::kSuccess);
  ASSERT_EQ(bit_acc.Add(Value(int64_t{4})), Status::kSuccess);
  relational_detail::AggregateAccumulator moved_bit(std::move(bit_acc));
  const StatusOr<Value> bit_res = moved_bit.TryFinish();
  ASSERT_EQ(any_acc.Add(Value(int64_t{42})), Status::kSuccess);
  const bool any_done = any_acc.IsDone();
  const StatusOr<Value> any_res = any_acc.TryFinish();

  for (const StatusOr<Value>& res : null_results) {
    ASSERT_TRUE(res.HasValue());
    EXPECT_TRUE(res.Value().IsNull());
  }
  for (const StatusOr<Value>& res : zero_results) {
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(res.Value(), Value(int64_t{0}));
  }
  EXPECT_EQ(bit_ser, Status::kSuccess);
  EXPECT_EQ(any_ser, Status::kSuccess);
  EXPECT_EQ(initial_distinct_bytes, 0U);
  EXPECT_GT(promoted_distinct_bytes, 0U);
  EXPECT_EQ(moved_distinct.DistinctValueCount(), 7U);
  ASSERT_TRUE(distinct_res.HasValue());
  EXPECT_EQ(distinct_res.Value(), Value(int64_t{7}));
  ASSERT_TRUE(bit_res.HasValue());
  EXPECT_EQ(bit_res.Value(), Value(int64_t{7}));
  EXPECT_TRUE(any_done);
  ASSERT_TRUE(any_res.HasValue());
  EXPECT_EQ(any_res.Value(), Value(int64_t{42}));
}

TEST(StageATopNDeferralTest, ExactRowsAndTopNStatsWithDivision) {
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("stage_a_topn_div_" + RandomString(12)));
  const Schema input_schema(
      "t", {Column("k", ValueType::kVarChar), Column("a", ValueType::kDouble),
            Column("b", ValueType::kDouble)});
  const auto make_key = [](size_t i) {
    std::string digits = std::to_string(i);
    return "k" + std::string(5 - digits.size(), '0') + digits;
  };
  const auto make_stmt = [](size_t limit, size_t offset = 0) {
    return SelectStatement(
        {NamedExpression("k"),
         NamedExpression("ratio", BinaryExpressionExp(ColumnValueExp("a"),
                                                      BinaryOperation::kDivide,
                                                      ColumnValueExp("b")))},
        {"t"}, Expression{},
        {SelectStatement::OrderByTerm{.expression = ColumnValueExp("k"),
                                      .ascending = true}},
        limit, offset);
  };
  const auto make_input = [&](size_t count) {
    relational_detail::Relation rel;
    rel.schema = input_schema;
    for (size_t i = count; i > 0; --i) {
      const size_t idx = i - 1;
      if (idx == 2) {
        rel.AddRow(Row({Value(make_key(idx)), Value(), Value(0.0)}));
      } else {
        rel.AddRow(Row({Value(make_key(idx)),
                        Value(static_cast<double>(idx * 2)), Value(2.0)}));
      }
    }
    return rel;
  };

  constexpr size_t kLargeRows = 5000;
  relational_detail::ExecutionRuntime large_rt;
  auto large_ctx = db->BeginReadOnlyContext();
  large_ctx.set_execution_runtime(&large_rt);
  StatusOr<relational_detail::Relation> large_res =
      relational_detail::FinishQuery(large_ctx, make_stmt(5),
                                     make_input(kLargeRows), nullptr, {});
  relational_detail::ExecutionRuntime offset_rt;
  auto offset_ctx = db->BeginReadOnlyContext();
  offset_ctx.set_execution_runtime(&offset_rt);
  StatusOr<relational_detail::Relation> offset_res =
      relational_detail::FinishQuery(offset_ctx, make_stmt(3, 2),
                                     make_input(10), nullptr, {});
  relational_detail::ExecutionRuntime zero_rt;
  auto zero_ctx = db->BeginReadOnlyContext();
  zero_ctx.set_execution_runtime(&zero_rt);
  StatusOr<relational_detail::Relation> zero_res =
      relational_detail::FinishQuery(zero_ctx, make_stmt(0), make_input(10),
                                     nullptr, {});
  auto empty_ctx = db->BeginReadOnlyContext();
  StatusOr<relational_detail::Relation> empty_res =
      relational_detail::FinishQuery(empty_ctx, make_stmt(5), make_input(0),
                                     nullptr, {});

  ASSERT_EQ(large_res.GetStatus(), Status::kSuccess);
  ASSERT_EQ(large_res.Value().EnsureRowsMaterialized(), Status::kSuccess);
  ASSERT_EQ(large_res.Value().rows.size(), 5U);
  EXPECT_EQ(large_res.Value().rows[0], Row({Value("k00000"), Value(0.0)}));
  EXPECT_EQ(large_res.Value().rows[1], Row({Value("k00001"), Value(1.0)}));
  EXPECT_EQ(large_res.Value().rows[2], Row({Value("k00002"), Value()}));
  EXPECT_EQ(large_res.Value().rows[3], Row({Value("k00003"), Value(3.0)}));
  EXPECT_EQ(large_res.Value().rows[4], Row({Value("k00004"), Value(4.0)}));
  EXPECT_EQ(large_rt.topn_finish_uses, 1U);
  EXPECT_EQ(large_rt.topn_finish_capacity, 5U);
  EXPECT_EQ(large_rt.topn_finish_input_rows, kLargeRows);
  ASSERT_EQ(offset_res.GetStatus(), Status::kSuccess);
  ASSERT_EQ(offset_res.Value().EnsureRowsMaterialized(), Status::kSuccess);
  ASSERT_EQ(offset_res.Value().rows.size(), 3U);
  EXPECT_EQ(offset_res.Value().rows[0], Row({Value("k00002"), Value()}));
  EXPECT_EQ(offset_res.Value().rows[1], Row({Value("k00003"), Value(3.0)}));
  EXPECT_EQ(offset_res.Value().rows[2], Row({Value("k00004"), Value(4.0)}));
  EXPECT_EQ(offset_rt.topn_finish_uses, 1U);
  EXPECT_EQ(offset_rt.topn_finish_capacity, 5U);
  ASSERT_EQ(zero_res.GetStatus(), Status::kSuccess);
  ASSERT_EQ(zero_res.Value().EnsureRowsMaterialized(), Status::kSuccess);
  EXPECT_TRUE(zero_res.Value().rows.empty());
  EXPECT_EQ(zero_rt.topn_finish_uses, 1U);
  EXPECT_EQ(zero_rt.topn_finish_capacity, 0U);
  ASSERT_EQ(empty_res.GetStatus(), Status::kSuccess);
  ASSERT_EQ(empty_res.Value().EnsureRowsMaterialized(), Status::kSuccess);
  EXPECT_TRUE(empty_res.Value().rows.empty());
}

TEST(StageATopNDeferralTest, DiscardedAndWinningDivisionByZeroStillError) {
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("stage_a_topn_div_err_" + RandomString(12)));
  const Schema input_schema(
      "t", {Column("k", ValueType::kVarChar), Column("a", ValueType::kDouble),
            Column("b", ValueType::kDouble)});
  const auto make_key = [](size_t i) {
    std::string digits = std::to_string(i);
    return "k" + std::string(5 - digits.size(), '0') + digits;
  };
  const auto make_stmt = [](size_t limit, size_t offset = 0,
                            bool with_ties = false) {
    SelectStatement stmt(
        {NamedExpression("k"),
         NamedExpression("ratio", BinaryExpressionExp(ColumnValueExp("a"),
                                                      BinaryOperation::kDivide,
                                                      ColumnValueExp("b")))},
        {"t"}, Expression{},
        {SelectStatement::OrderByTerm{.expression = ColumnValueExp("k"),
                                      .ascending = true}},
        limit, offset);
    if (with_ties) {
      stmt.SetWithTies(true);
    }
    return stmt;
  };
  const auto make_input = [&](size_t count, size_t zero_idx) {
    relational_detail::Relation rel;
    rel.schema = input_schema;
    for (size_t i = count; i > 0; --i) {
      const size_t idx = i - 1;
      rel.AddRow(Row({Value(make_key(idx)), Value(10.0),
                      Value(idx == zero_idx ? 0.0 : 2.0)}));
    }
    return rel;
  };
  const auto expect_div_zero =
      [](const StatusOr<relational_detail::Relation>& res) {
        EXPECT_EQ(res.GetStatus(), StatusCode::kIsInfinity);
        EXPECT_NE(res.GetStatus().GetMessage().find("division by zero"),
                  std::string::npos);
      };

  auto serial_ctx = db->BeginReadOnlyContext();
  const StatusOr<relational_detail::Relation> serial_discarded =
      relational_detail::FinishQuery(serial_ctx, make_stmt(1),
                                     make_input(10, 9), nullptr, {});
  auto parallel_ctx = db->BeginReadOnlyContext();
  const StatusOr<relational_detail::Relation> parallel_discarded =
      relational_detail::FinishQuery(parallel_ctx, make_stmt(1),
                                     make_input(5000, 4999), nullptr, {});
  auto limit0_ctx = db->BeginReadOnlyContext();
  const StatusOr<relational_detail::Relation> limit0_discarded =
      relational_detail::FinishQuery(limit0_ctx, make_stmt(0),
                                     make_input(10, 5), nullptr, {});
  auto winner_ctx = db->BeginReadOnlyContext();
  const StatusOr<relational_detail::Relation> winner_zero =
      relational_detail::FinishQuery(winner_ctx, make_stmt(1),
                                     make_input(10, 0), nullptr, {});
  auto offset_ctx = db->BeginReadOnlyContext();
  const StatusOr<relational_detail::Relation> offset_zero =
      relational_detail::FinishQuery(offset_ctx, make_stmt(3, 2),
                                     make_input(10, 1), nullptr, {});
  auto ties_ctx = db->BeginReadOnlyContext();
  const StatusOr<relational_detail::Relation> ties_discarded =
      relational_detail::FinishQuery(ties_ctx, make_stmt(1, 0, true),
                                     make_input(10, 9), nullptr, {});

  expect_div_zero(serial_discarded);
  expect_div_zero(parallel_discarded);
  expect_div_zero(limit0_discarded);
  expect_div_zero(winner_zero);
  expect_div_zero(offset_zero);
  expect_div_zero(ties_discarded);
}

}  // namespace

}  // namespace tinylamb
