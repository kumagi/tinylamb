/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/constant_executor.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/executor_base.hpp"
#include "executor/parallel_aggregation.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/query_memory.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

class ParallelTableScanTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(BuildRecords());
    auto compactor = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compactor, "records"));
    ASSERT_SUCCESS(compactor.PreCommit());
  }

  void BuildRecords() {
    auto database = Database::Create("parallel-table-scan-" + RandomString());
    ASSERT_TRUE(database.HasValue()) << database.GetStatus();
    database_ = database.MoveValue();
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema_);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    const Value padding(std::string(1200, 'p'));
    for (int64_t id = 0; id < kRows; ++id) {
      const int64_t key = id % 8;
      const Value label =
          key == 7 ? Value() : Value(key == 1 ? "a海b" : "x雪y");
      const Value score =
          id % 11 == 0 ? Value() : Value(static_cast<double>(id % 12) * 0.5);
      const Value category = id % 13 == 0 ? Value() : Value(id % 16);
      ASSERT_SUCCESS(table.Value()
                         .Insert(writer.txn_, Row({Value(id), Value(key), label,
                                                   padding, score, category}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }

  void TearDown() override {
    if (database_) {
      database_->DeleteAll();
    }
  }

  static constexpr int64_t kRows = 5000;
  const Schema schema_{
      "records",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("label", ValueType::kVarChar),
       Column("padding", ValueType::kVarChar),
       Column("score", ValueType::kDouble),
       Column("category", ValueType::kInt64)}};
  std::unique_ptr<Database> database_;
};

// This binary covers ParallelAggregationExecutor directly: one independent
// per-worker state plus a deterministic merge.  The merge contract that matters
// is that DISTINCT sets are merged by VALUE, so duplicates spanning morsels
// stay correct for every team size -- exactly the path a per-shard "count of
// partial counts" shortcut would break.
class NumberSource final : public ExecutorBase {
 public:
  explicit NumberSource(size_t rows) : rows_(rows) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset();
    while (idx_ < rows_ && destination->Size() < max_rows) {
      destination->Append(
          Row(std::vector<Value>{Value(static_cast<int64_t>(idx_ % 7)),
                                 Value(static_cast<double>(idx_ % 64))}));
      ++idx_;
    }
    return destination->Size();
  }
  void Dump(std::ostream& o, int /*indent*/) const override { o << "numbers"; }

 private:
  size_t rows_;
  size_t idx_{0};
};

std::vector<NamedExpression> Aggregates() {
  const Expression k = ColumnValueExp("k");
  const Expression v = ColumnValueExp("v");
  return {
      {"total", AggregateExpressionExp(AggregationType::kCount, nullptr)},
      {"sum_k", AggregateExpressionExp(AggregationType::kSum, k)},
      {"ndv_k", AggregateExpressionExp(AggregationType::kCount, k,
                                       /*distinct=*/true)},
      {"sum_distinct_v", AggregateExpressionExp(AggregationType::kSum, v,
                                                /*distinct=*/true)},
  };
}

// 2048 rows over k in {0..6} and v in {0.0..63.0}: every DISTINCT set
// spans all 2048 rows, so any team size must still deduplicate globally.
TEST(ParallelExecCoverageTest, DistinctAndSumMergesAreTeamSizeInvariant) {
  Schema schema("nums", {Column("k", ValueType::kInt64),
                         Column("v", ValueType::kDouble)});
  constexpr size_t kRows = 2048;
  // sum over i%7 for 2048 rows: 2048 = 292*7 + 4 remaining rows
  int64_t expected_sum_k = 0;
  for (size_t i = 0; i < kRows; ++i) {
    expected_sum_k += static_cast<int64_t>(i % 7);
  }
  double expected_sum_distinct_v = 0.0;
  for (size_t d = 0; d < 64; ++d) {
    expected_sum_distinct_v += static_cast<double>(d);
  }

  QueryMemoryCharge unrelated_reservation(static_cast<size_t>(1024 * 1024));
  const size_t expected_charge = QueryMemoryBudget::Global().Used();
  for (const size_t workers : {size_t{1}, size_t{4}, size_t{16}}) {
    ParallelAggregationExecutor executor(std::make_shared<NumberSource>(kRows),
                                         schema, Aggregates(), workers);
    Row out;
    ASSERT_TRUE(executor.Next(&out, nullptr)) << "workers=" << workers;
    ASSERT_EQ(out.values_.size(), 4U);
    EXPECT_EQ(out.values_[0], Value(static_cast<int64_t>(kRows)))
        << "workers=" << workers;
    EXPECT_EQ(out.values_[1], Value(expected_sum_k)) << "workers=" << workers;
    EXPECT_EQ(out.values_[2], Value(int64_t{7})) << "workers=" << workers;
    EXPECT_DOUBLE_EQ(out.values_[3].value.double_value, expected_sum_distinct_v)
        << "workers=" << workers;
    EXPECT_FALSE(executor.Next(&out, nullptr));
    EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
    EXPECT_EQ(QueryMemoryBudget::Global().Used(), expected_charge)
        << "workers=" << workers;
  }
}

TEST_F(ParallelTableScanTest, ScalarFoldPreservesNullableAveragesAndExtrema) {
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const auto id = ColumnValueExp("id");
  const auto category = ColumnValueExp("category");
  const auto score = ColumnValueExp("score");
  const auto squared =
      BinaryExpressionExp(score, BinaryOperation::kMultiply, score);
  const std::vector<NamedExpression> aggregates{
      {"rows", AggregateExpressionExp(AggregationType::kCount, nullptr)},
      {"nonnull", AggregateExpressionExp(AggregationType::kCount, category)},
      {"avg_id", AggregateExpressionExp(AggregationType::kAvg, id)},
      {"avg_category", AggregateExpressionExp(AggregationType::kAvg, category)},
      {"avg_score", AggregateExpressionExp(AggregationType::kAvg, score)},
      {"avg_squared", AggregateExpressionExp(AggregationType::kAvg, squared)},
      {"min_squared", AggregateExpressionExp(AggregationType::kMin, squared)},
      {"max_squared", AggregateExpressionExp(AggregationType::kMax, squared)}};

  for (const int64_t start : {int64_t{0}, int64_t{123}, kRows}) {
    SCOPED_TRACE(start);
    const std::vector<IntegerPeekCompare> peeks =
        start == 0 ? std::vector<IntegerPeekCompare>{}
                   : std::vector<IntegerPeekCompare>{
                         {.column = 0,
                          .op = BinaryOperation::kGreaterThanEquals,
                          .constant = start}};
    auto scan = std::make_shared<ParallelScan>(reader.txn_, table, 4, 8,
                                               std::nullopt, peeks);
    ParallelAggregationExecutor executor(scan, schema_, aggregates, 4);
    int64_t category_count = 0;
    int64_t score_count = 0;
    double category_total = 0;
    double score_total = 0;
    double squared_total = 0;
    for (int64_t i = start; i < kRows; ++i) {
      if (i % 13 != 0) {
        category_total += static_cast<double>(i % 16);
        ++category_count;
      }
      if (i % 11 != 0) {
        const double value = static_cast<double>(i % 12) * 0.5;
        score_total += value;
        squared_total += value * value;
        ++score_count;
      }
    }
    Row result;
    Row extra;

    const bool emitted = executor.Next(&result, nullptr);
    const bool emitted_more = executor.Next(&extra, nullptr);

    ASSERT_TRUE(emitted);
    EXPECT_FALSE(emitted_more);
    EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(scan->WasTypedFolded());
    ASSERT_EQ(result.Count(), aggregates.size());
    EXPECT_EQ(result[0], Value(kRows - start));
    EXPECT_EQ(result[1], Value(category_count));
    if (start == kRows) {
      for (size_t i = 2; i < result.Count(); ++i) {
        EXPECT_TRUE(result[i].IsNull()) << i;
      }
      continue;
    }
    EXPECT_DOUBLE_EQ(result[2].AsDouble(),
                     static_cast<double>(start + kRows - 1) / 2);
    EXPECT_DOUBLE_EQ(result[3].AsDouble(),
                     category_total / static_cast<double>(category_count));
    EXPECT_DOUBLE_EQ(result[4].AsDouble(),
                     score_total / static_cast<double>(score_count));
    EXPECT_DOUBLE_EQ(result[5].AsDouble(),
                     squared_total / static_cast<double>(score_count));
    EXPECT_EQ(result[6], Value(0.0));
    EXPECT_EQ(result[7], Value(30.25));
  }
}

TEST_F(ParallelTableScanTest, ScalarFoldComparisonsMatchRowEvaluator) {
  using Op = BinaryOperation;
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const std::array comparison_ops{Op::kEquals,      Op::kNotEquals,
                                  Op::kLessThan,    Op::kLessThanEquals,
                                  Op::kGreaterThan, Op::kGreaterThanEquals};
  struct Domain {
    const char* name{};
    std::array<Value, 3> targets;
  };
  const std::array domains{
      Domain{.name = "k", .targets = {Value(-1), Value(3), Value(8)}},
      Domain{.name = "score", .targets = {Value(-1.0), Value(2.5), Value(6.0)}},
      Domain{.name = "label",
             .targets = {Value("a"), Value("a海b"), Value("z")}},
  };
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (int64_t id = 0; id < kRows; ++id) {
    const int64_t key = id % 8;
    const Value label = key == 7 ? Value() : Value(key == 1 ? "a海b" : "x雪y");
    const Value score =
        id % 11 == 0 ? Value() : Value(static_cast<double>(id % 12) * 0.5);
    rows.push_back(
        Row({Value(id), Value(key), label, Value(), score, Value()}));
  }
  const ScopedEnvVar disable_kleene("TINYLAMB_DISABLE_BLOCK_KLEENE", "1");

  for (const auto& [name, targets] : domains) {
    for (const auto op : comparison_ops) {
      for (const Value& target : targets) {
        const auto predicate = BinaryExpressionExp(ColumnValueExp(name), op,
                                                   ConstantValueExp(target));
        SCOPED_TRACE(predicate->ToString());
        auto compiled =
            relational_detail::CompileScanFilter({predicate}, schema_);
        ASSERT_EQ(compiled.simple.size(), 1U);
        auto programs =
            relational_detail::CompileWorkerFilter(compiled, schema_);
        ParallelScan scan(reader.txn_, table, 4);
        scan.SetRowFilter({predicate}, std::move(compiled),
                          std::move(programs));
        std::vector<std::vector<int64_t>> matches(4);
        std::vector<int64_t> expected;
        for (const Row& row : rows) {
          ASSIGN_OR_ASSERT_FAIL(Value, verdict,
                                predicate->TryEvaluate(row, schema_));
          if (verdict.Truthy()) {
            expected.push_back(row[0].AsInt64());
          }
        }

        auto folded = scan.TryFoldLSTableBlocks(
            4, [&](size_t worker, const LSTablePageBlock& block,
                   const uint32_t* selected, size_t count) {
              for (size_t i = 0; i < count; ++i) {
                const size_t row = selected == nullptr ? i : selected[i];
                matches[worker].push_back(block.columns[0].IntAt(row));
              }
              return Status::kSuccess;
            });

        ASSERT_TRUE(folded.HasValue()) << folded.GetStatus();
        ASSERT_TRUE(folded.Value());
        std::vector<int64_t> actual;
        for (const auto& shard : matches) {
          actual.insert(actual.end(), shard.begin(), shard.end());
        }
        std::ranges::sort(actual);
        EXPECT_EQ(actual, expected);
      }
    }
  }
}

TEST_F(ParallelTableScanTest, ScalarFoldLatchesConsumerFailures) {
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const Status failure = StatusError(StatusCode::kInvalidArgument,
                                     "test scalar fold rejected its input");
  ParallelScan scan(reader.txn_, table, 4);
  DataChunk batch;

  const auto folded = scan.TryFoldLSTableBlocks(
      4, [&](size_t, const LSTablePageBlock&, const uint32_t*, size_t) {
        return Status(failure);
      });
  const size_t rows_after_failure = scan.NextBatch(&batch);

  EXPECT_FALSE(folded.HasValue());
  EXPECT_EQ(folded.GetStatus(), failure);
  EXPECT_EQ(scan.GetStatus(), failure);
  EXPECT_EQ(rows_after_failure, 0U);
}

TEST(ParallelExecCoverageTest, DoubleSumDetectsOverflowAndKeepsRealInfinity) {
  const Schema schema("numbers", {Column("v", ValueType::kDouble)});
  const auto aggregates = [] {
    return std::vector<NamedExpression>{
        {"sum",
         AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))}};
  };
  for (size_t workers : {1, 4}) {
    const double maximum = std::numeric_limits<double>::max();
    ParallelAggregationExecutor overflowing(
        std::make_shared<ConstantExecutor>(
            std::vector<Row>{Row({Value(maximum)}), Row({Value(maximum)})}),
        schema, aggregates(), workers);
    Row out;
    EXPECT_FALSE(overflowing.Next(&out, nullptr));
    EXPECT_EQ(overflowing.GetStatus().GetCode(), StatusCode::kIsInfinity);

    const double infinity = std::numeric_limits<double>::infinity();
    ParallelAggregationExecutor already_infinite(
        std::make_shared<ConstantExecutor>(
            std::vector<Row>{Row({Value(infinity)}), Row({Value(1.0)})}),
        schema, aggregates(), workers);
    ASSERT_TRUE(already_infinite.Next(&out, nullptr));
    ASSERT_EQ(out.Count(), 1U);
    EXPECT_EQ(out[0], Value(infinity));
  }
}

TEST(ParallelExecCoverageTest, DoubleSumContinuesAfterIntegerBatch) {
  class MixedBatchSource final : public ExecutorBase {
   public:
    size_t NextBatch(DataChunk* output, size_t max_rows) override {
      output->Reset();
      if (max_rows == 0 || offset_ == values_.size()) {
        return 0;
      }
      const Value& value = values_[offset_++];
      output->Append(Row({value}));
      return 1;
    }
    void Dump(std::ostream& /*o*/, int /*indent*/) const override {}

   private:
    const std::vector<Value> values_{Value(5), Value(0.5), Value(2)};
    size_t offset_{0};
  };

  const Schema schema("numbers", {Column("v", ValueType::kDouble)});
  const Expression v = ColumnValueExp("v");
  const Expression doubled = BinaryExpressionExp(v, BinaryOperation::kAdd, v);
  ParallelAggregationExecutor executor(
      std::make_shared<MixedBatchSource>(), schema,
      {{"sum", AggregateExpressionExp(AggregationType::kSum, v)},
       {"sum_twice", AggregateExpressionExp(AggregationType::kSum, doubled)}},
      1);
  Row out;
  ASSERT_TRUE(executor.Next(&out, nullptr));
  EXPECT_EQ(out, Row({Value(7.5), Value(15.0)}));
  EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
}

TEST(ParallelExecCoverageTest, EmptyInputStillEmitsOneRow) {
  Schema schema("nums", {Column("k", ValueType::kInt64),
                         Column("v", ValueType::kDouble)});
  ParallelAggregationExecutor executor(std::make_shared<NumberSource>(0),
                                       schema, Aggregates(), 4);
  Row out;
  ASSERT_TRUE(executor.Next(&out, nullptr));
  ASSERT_EQ(out.values_.size(), 4U);
  EXPECT_EQ(out.values_[0], Value(int64_t{0}));
  EXPECT_FALSE(executor.Next(&out, nullptr));
}

// A child that throws a value which is not a std::exception: without a
// catch-all inside the worker lambda this escapes the jthread and calls
// std::terminate, aborting the whole process instead of surfacing a Status.
class NonStdThrowingSource final : public ExecutorBase {
 public:
  size_t NextBatch(DataChunk* /*destination*/, size_t /*max_rows*/) override {
    throw 12345;  // deliberately not derived from std::exception
  }
  void Dump(std::ostream& o, int /*indent*/) const override { o << "throwing"; }
};

TEST(ParallelExecCoverageTest, NonStdChildExceptionBecomesStatus) {
  const Schema schema("nums", {Column("v", ValueType::kInt64)});
  const auto aggregates = [] {
    return std::vector<NamedExpression>{
        {"total", AggregateExpressionExp(AggregationType::kCount, nullptr)}};
  };
  ParallelAggregationExecutor executor(std::make_shared<NonStdThrowingSource>(),
                                       schema, aggregates(), 4);
  Row out;
  EXPECT_FALSE(executor.Next(&out, nullptr));
  EXPECT_EQ(executor.GetStatus().GetCode(), StatusCode::kRuntimeError);
}

TEST(ParallelExecCoverageTest,
     NestedRunParallelTasksAggregationDoesNotDeadlock) {
  const Schema schema("nums", {Column("k", ValueType::kInt64),
                               Column("v", ValueType::kDouble)});
  std::array<Row, 2> results;
  std::array<Status, 2> statuses{Status::kSuccess, Status::kSuccess};

  RunParallelTasks(2, [&](size_t w) {
    ParallelAggregationExecutor executor(
        std::make_shared<NumberSource>(1000 + static_cast<int64_t>(w * 100)),
        schema, Aggregates(), 4);
    Row out;
    if (executor.Next(&out, nullptr)) {
      results[w] = std::move(out);
    }
    statuses[w] = executor.GetStatus();
  });

  EXPECT_EQ(statuses[0], Status::kSuccess);
  EXPECT_EQ(statuses[1], Status::kSuccess);
  ASSERT_EQ(results[0].values_.size(), 4U);
  ASSERT_EQ(results[1].values_.size(), 4U);
  EXPECT_EQ(results[0].values_[0], Value(int64_t{1000}));
  EXPECT_EQ(results[1].values_[0], Value(int64_t{1100}));
}

TEST_F(ParallelTableScanTest, SkewedTrailingFilterDynamicMorselFoldExact) {
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const auto predicate = BinaryExpressionExp(
      ColumnValueExp("id"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{4500})));
  auto compiled = relational_detail::CompileScanFilter({predicate}, schema_);
  auto programs = relational_detail::CompileWorkerFilter(compiled, schema_);
  ParallelScan scan(reader.txn_, table, 4);
  scan.SetRowFilter({predicate}, std::move(compiled), std::move(programs));
  std::vector<std::vector<int64_t>> matched(4);

  auto folded = scan.TryFoldLSTableBlocks(
      4, [&](size_t worker, const LSTablePageBlock& block,
             const uint32_t* selected, size_t count) {
        for (size_t i = 0; i < count; ++i) {
          const size_t row = selected == nullptr ? i : selected[i];
          matched[worker].push_back(block.columns[0].IntAt(row));
        }
        return Status::kSuccess;
      });

  ASSERT_TRUE(folded.HasValue()) << folded.GetStatus();
  ASSERT_TRUE(folded.Value());
  std::vector<int64_t> all;
  for (const auto& shard : matched) {
    all.insert(all.end(), shard.begin(), shard.end());
  }
  std::ranges::sort(all);
  ASSERT_EQ(all.size(), 500U);
  EXPECT_EQ(all.front(), 4500);
  EXPECT_EQ(all.back(), 4999);
}

}  // namespace
}  // namespace tinylamb
