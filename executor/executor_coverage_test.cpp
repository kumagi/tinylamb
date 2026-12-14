/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Coverage tests for executor paths the regression suites miss:
//   - TopNExecutor: the with-ties sort path (boundary ties, NULLS FIRST/LAST,
//     NaN ordering, descending keys, overflow-capacity guard, key evaluation
//     failures), the limit == 0 fast path, and Dump.
//   - IncrementalSortExecutor: the materialize/pipeline lifecycle
//     (MaterializePipeline, IsMaterialized, replay after rewind) over empty
//     and non-empty children.

#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/aggregation.hpp"
#include "executor/apply.hpp"
#include "executor/constant_executor.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/foreign_key.hpp"
#include "executor/hash_join.hpp"
#include "executor/hash_join_mode.hpp"
#include "executor/incremental_sort.hpp"
#include "executor/join_kind.hpp"
#include "executor/limit.hpp"
#include "executor/parallel_aggregation.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/relational.hpp"
#include "executor/selection.hpp"
#include "executor/selection_vector.hpp"
#include "executor/simd_comparison.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/topn.hpp"
#include "executor/values.hpp"
#include "executor/zone_map.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "expression/unary_expression.hpp"
#include "index/index_schema.hpp"
#include "page/row_position.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/zigzag_join_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/statement.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

namespace {

class BoolSource final : public ExecutorBase {
 public:
  explicit BoolSource(size_t n) : n_(n) {}
  size_t NextBatch(DataChunk* dst, size_t max_rows) override {
    dst->Reset();
    size_t emitted = 0;
    while (offset_ < n_ && emitted < max_rows) {
      dst->Append(Row({Value(static_cast<int64_t>(offset_ % 2))}));
      ++offset_;
      ++emitted;
    }
    return emitted;
  }
  void Dump(std::ostream& o, int /*indent*/) const override {
    o << "BoolSource";
  }

 private:
  size_t n_;
  size_t offset_{0};
};

// A bare column predicate compiles to a single kLoadColumn instruction. The
// JIT promotion gate used to read instructions[1] unconditionally, which was
// an out-of-bounds vector read once the threshold fired.
TEST(ExecutorCoverageTest, BareColumnPredicateJITGateDoesNotReadPastBytecode) {
  const Schema schema("t", {Column("flag", ValueType::kInt64)});
  Selection sel(ColumnValueExp("flag"), schema, std::make_shared<BoolSource>(4),
                /*jit_threshold_rows=*/1);
  DataChunk batch;
  // BoolSource emits 0,1,0,1; a bare flag predicate keeps only the truthy
  // rows. Checking just the row count/status would let a bad JIT promotion
  // that passes every row (or drops every row) slip through.
  ASSERT_EQ(sel.NextBatch(&batch, 4), 2U);
  EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
  ASSERT_EQ(batch.Size(), 2U);
  EXPECT_EQ(batch.RowAt(0), Row({Value(int64_t{1})}));
  EXPECT_EQ(batch.RowAt(1), Row({Value(int64_t{1})}));
}

std::vector<Value> ReadAll(ExecutorBase* exec) {
  std::vector<Value> out;
  Row row;
  while (exec->Next(&row, nullptr)) {
    out.push_back(row[0]);
    row = Row();
  }
  return out;
}

}  // namespace

TEST(ExecutorCoverageTest, ValuesPreserveMixedDomainsAcrossBatchBoundaries) {
  const std::vector<Row> expected{
      Row({Value(-2), Value("text")}),
      Row({Value(-1).WithUnsigned(), Value("1-0 0 0:0:0").WithInterval()}),
      Row({Value(), Value()}),
      Row({Value(-3), Value("text")}),
  };
  for (const size_t batch_size : {1U, 2U, 4U}) {
    ValuesExecutor source(expected);
    DataChunk chunk;
    size_t next = 0;
    while (source.NextBatch(&chunk, batch_size) != 0) {
      for (size_t i = 0; i < chunk.Size(); ++i) {
        ASSERT_LT(next, expected.size());
        const Row row = chunk.RowAt(i);
        EXPECT_EQ(row, expected[next]);
        EXPECT_EQ(row[0].IsUnsigned(), expected[next][0].IsUnsigned());
        EXPECT_EQ(row[1].IsInterval(), expected[next][1].IsInterval());
        ++next;
      }
    }
    EXPECT_EQ(next, expected.size());
    EXPECT_EQ(source.GetStatus(), Status::kSuccess);
  }
}

// ---------------------------------------------------------------------------
// TopNExecutor
// ---------------------------------------------------------------------------

TEST(ExecutorCoverageTest, LimitZeroFastPathReturnsNothing) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  auto src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(int64_t{1})}),
      Row({Value(int64_t{2})}),
  });
  TopNExecutor topn(
      src, schema,
      {TopNExecutor::Key{.expression = ColumnValueExp("x"), .ascending = true}},
      /*limit=*/0, /*offset=*/0);
  EXPECT_TRUE(ReadAll(&topn).empty());
}

TEST(ExecutorCoverageTest, BatchedHeapKeepsStableNullOrderPayloadAndPositions) {
  class Source final : public ExecutorBase {
   public:
    std::vector<Row> rows;
    size_t offset{0};
    size_t batches{0};
    size_t NextBatch(DataChunk* chunk, size_t limit) override {
      ++batches;
      chunk->Reset();
      while (offset < rows.size() && chunk->Size() < limit) {
        chunk->Append(rows[offset],
                      RowPosition(7, static_cast<slot_t>(offset)));
        ++offset;
      }
      return chunk->Size();
    }
    void Dump(std::ostream& /*o*/, int /*indent*/) const override {}
  };
  auto source = std::make_shared<Source>();
  for (int i = 0; i < 3000; ++i) {
    source->rows.push_back(Row({i % 13 == 0 ? Value() : Value(i % 7), Value(i),
                                Value(std::string(64, 'x'))}));
  }
  auto expected = source->rows;
  std::stable_sort(expected.begin(), expected.end(),
                   [](const Row& a, const Row& b) {
                     if (a[0].IsNull() != b[0].IsNull()) {
                       return !a[0].IsNull();
                     }
                     return !a[0].IsNull() && a[0] > b[0];
                   });
  Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("id", ValueType::kInt64),
            Column("payload", ValueType::kVarChar)});
  TopNExecutor top(source, schema,
                   {{.expression = ColumnValueExp("x"),
                     .ascending = false,
                     .nulls_first = false}},
                   25, 17);
  Row row;
  RowPosition position;
  size_t count = 0;
  while (top.Next(&row, &position)) {
    ASSERT_LT(count, 25U);
    EXPECT_EQ(row, expected[count + 17]);
    EXPECT_EQ(position,
              RowPosition(7, static_cast<slot_t>(
                                 expected[count + 17][1].value.int_value)));
    ++count;
  }
  EXPECT_EQ(count, 25U);
  EXPECT_GE(source->batches, 3U);
  EXPECT_EQ(top.GetStatus(), Status::kSuccess);
}

TEST(ExecutorCoverageTest, WithTiesExtendsBoundaryTies) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  // Boundary at LIMIT 3 is x = 30, which appears three times: all ties must
  // be emitted even though the heap would stop at three rows.
  auto src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(int64_t{10})}),
      Row({Value(int64_t{30})}),
      Row({Value(int64_t{20})}),
      Row({Value(int64_t{30})}),
      Row({Value(int64_t{30})}),
      Row({Value(int64_t{40})}),
  });
  TopNExecutor topn(
      src, schema,
      {TopNExecutor::Key{.expression = ColumnValueExp("x"), .ascending = true}},
      /*limit=*/3, /*offset=*/0, /*with_ties=*/true);
  const auto rows = ReadAll(&topn);
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[0], Value(int64_t{10}));
  EXPECT_EQ(rows[4], Value(int64_t{30}));
}

TEST(ExecutorCoverageTest, WithTiesHonorsOffsetAndOverflowCapacity) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  auto src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(int64_t{1})}),
      Row({Value(int64_t{2})}),
      Row({Value(int64_t{2})}),
  });
  TopNExecutor topn(
      src, schema,
      {TopNExecutor::Key{.expression = ColumnValueExp("x"), .ascending = true}},
      /*limit=*/1, /*offset=*/1, /*with_ties=*/true);
  const auto rows = ReadAll(&topn);
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Value(int64_t{2}));
  EXPECT_EQ(rows[1], Value(int64_t{2}));

  // offset + limit overflows size_t: capacity saturates and nothing is
  // emitted because every row is filtered by the offset.
  TopNExecutor saturated(
      src, schema,
      {TopNExecutor::Key{.expression = ColumnValueExp("x"), .ascending = true}},
      /*limit=*/1,
      /*offset=*/std::numeric_limits<size_t>::max(),
      /*with_ties=*/false);
  EXPECT_TRUE(ReadAll(&saturated).empty());
}

TEST(ExecutorCoverageTest, WithTiesNullOrderingBothDirections) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  auto make_src = []() {
    return std::make_shared<ValuesExecutor>(std::vector<Row>{
        Row({Value()}),
        Row({Value(int64_t{5})}),
        Row({Value(int64_t{5})}),
        Row({Value(int64_t{7})}),
        Row({Value()}),
    });
  };
  // NULLS FIRST: the two NULL rows sort before 5; LIMIT 4 puts the boundary
  // on the first 5 and the WITH TIES extension carries the second one.
  TopNExecutor nulls_first(make_src(), schema,
                           {TopNExecutor::Key{.expression = ColumnValueExp("x"),
                                              .ascending = true,
                                              .nulls_first = true}},
                           /*limit=*/4, /*offset=*/0, /*with_ties=*/true);
  const auto rows = ReadAll(&nulls_first);
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_TRUE(rows[0].IsNull());
  EXPECT_TRUE(rows[1].IsNull());
  EXPECT_EQ(rows[2], Value(int64_t{5}));
  EXPECT_EQ(rows[3], Value(int64_t{5}));

  // NULLS LAST, descending: 7, then the 5-tie pair, NULLs dropped by limit.
  TopNExecutor nulls_last(make_src(), schema,
                          {TopNExecutor::Key{.expression = ColumnValueExp("x"),
                                             .ascending = false,
                                             .nulls_first = false}},
                          /*limit=*/2, /*offset=*/0, /*with_ties=*/true);
  const auto desc = ReadAll(&nulls_last);
  ASSERT_EQ(desc.size(), 3U);
  EXPECT_EQ(desc[0], Value(int64_t{7}));
  EXPECT_EQ(desc[1], Value(int64_t{5}));
  EXPECT_EQ(desc[2], Value(int64_t{5}));
}

TEST(ExecutorCoverageTest, WithTiesNaNAndDescendingDoubleKeys) {
  const Schema schema("t", {Column("x", ValueType::kDouble)});
  const double nan = std::numeric_limits<double>::quiet_NaN();
  auto make_src = [nan]() {
    return std::make_shared<ValuesExecutor>(std::vector<Row>{
        Row({Value(1.0)}),
        Row({Value(nan)}),
        Row({Value(2.0)}),
        Row({Value(2.0)}),
    });
  };
  // Ascending keeps NaN just above NULL (CompareForOrderBy: NULL < NaN <
  // everything). LIMIT 3 puts the boundary on the first 2.0 and the
  // extension carries the duplicate.
  TopNExecutor asc(
      make_src(), schema,
      {TopNExecutor::Key{.expression = ColumnValueExp("x"), .ascending = true}},
      /*limit=*/3, /*offset=*/0, /*with_ties=*/true);
  const auto rows = ReadAll(&asc);
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_TRUE(std::isnan(rows[0].value.double_value));
  EXPECT_EQ(rows[1], Value(1.0));
  EXPECT_EQ(rows[2], Value(2.0));
  EXPECT_EQ(rows[3], Value(2.0));

  // Descending is the exact reverse: [2.0, 2.0, 1.0, NaN]. LIMIT 1 puts the
  // boundary on the first 2.0 and the extension carries its tie.
  TopNExecutor desc(make_src(), schema,
                    {TopNExecutor::Key{.expression = ColumnValueExp("x"),
                                       .ascending = false}},
                    /*limit=*/1, /*offset=*/0, /*with_ties=*/true);
  const auto desc_rows = ReadAll(&desc);
  ASSERT_EQ(desc_rows.size(), 2U);
  EXPECT_EQ(desc_rows[0], Value(2.0));
  EXPECT_EQ(desc_rows[1], Value(2.0));
}

TEST(ExecutorCoverageTest, KeyEvaluationFailurePropagates) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  auto src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(int64_t{1})}),
      Row({Value(int64_t{2})}),
  });
  // The key column does not exist in the schema: TryEvaluate fails on the
  // first candidate in both the with-ties and heap paths.
  TopNExecutor ties(src, schema,
                    {TopNExecutor::Key{.expression = ColumnValueExp("nope"),
                                       .ascending = true}},
                    /*limit=*/1, /*offset=*/0, /*with_ties=*/true);
  EXPECT_TRUE(ReadAll(&ties).empty());
  EXPECT_NE(ties.GetStatus(), Status::kSuccess);

  auto src2 = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(int64_t{1})}),
      Row({Value(int64_t{2})}),
  });
  TopNExecutor heap(src2, schema,
                    {TopNExecutor::Key{.expression = ColumnValueExp("nope"),
                                       .ascending = true}},
                    /*limit=*/1, /*offset=*/0);
  EXPECT_TRUE(ReadAll(&heap).empty());
  EXPECT_NE(heap.GetStatus(), Status::kSuccess);
}

TEST(ExecutorCoverageTest, DumpRendersConfiguration) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  auto src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(int64_t{1})}),
  });
  TopNExecutor topn(src, schema,
                    {TopNExecutor::Key{.expression = ColumnValueExp("x"),
                                       .ascending = false}},
                    /*limit=*/4, /*offset=*/2, /*with_ties=*/true);
  std::ostringstream oss;
  topn.Dump(oss, 0);
  const std::string dumped = oss.str();
  EXPECT_NE(dumped.find("TopN"), std::string::npos);
  EXPECT_NE(dumped.find("limit=4"), std::string::npos);
  EXPECT_NE(dumped.find("offset=2"), std::string::npos);
  EXPECT_NE(dumped.find("with ties"), std::string::npos);
}

}  // namespace tinylamb

namespace tinylamb {
TEST(IncrementalSortCoverageTest, LimitConsumesOnlyFirstPeerGroupAndLookahead) {
  class Source final : public ExecutorBase {
   public:
    size_t consumed{0};
    size_t NextBatch(DataChunk* chunk, size_t max_rows) override {
      chunk->Reset();
      while (consumed < 10000 && chunk->Size() < max_rows) {
        const auto group = static_cast<int64_t>(99 - (consumed / 100));
        const auto suffix = static_cast<int64_t>(99 - (consumed % 100));
        chunk->Append(Row{Value(group), Value(suffix)},
                      RowPosition(1, static_cast<slot_t>(consumed)));
        ++consumed;
      }
      return chunk->Size();
    }
    void Dump(std::ostream& out, int /*indent*/) const override {
      out << "CountingSource";
    }
  };
  const Schema schema("t", {Column("group", ValueType::kInt64),
                            Column("suffix", ValueType::kInt64)});
  auto source = std::make_shared<Source>();
  auto sort = std::make_shared<IncrementalSortExecutor>(
      source, schema,
      std::vector<SortExecutor::Key>{{ColumnValueExp("group"), false}},
      std::vector<SortExecutor::Key>{{ColumnValueExp("suffix"), true}});
  LimitExecutor limit(sort, 100, 0);
  DataChunk chunk;
  ASSERT_EQ(limit.NextBatch(&chunk, 100), 100);
  for (size_t i = 0; i < 100; ++i) {
    EXPECT_EQ(chunk.RowAt(i), Row({Value(99), Value(static_cast<int64_t>(i))}));
    EXPECT_EQ(chunk.PositionAt(i), RowPosition(1, static_cast<slot_t>(99 - i)));
  }
  EXPECT_EQ(source->consumed, 101);
  EXPECT_EQ(limit.NextBatch(&chunk, 100), 0);
  EXPECT_EQ(source->consumed, 101);
  EXPECT_EQ(limit.GetStatus(), Status::kSuccess);
}
TEST(IncrementalSortCoverageTest, SingletonPeersKeepPositionsAndLookahead) {
  class Source final : public ExecutorBase {
   public:
    size_t consumed{0};
    size_t NextBatch(DataChunk* chunk, size_t max_rows) override {
      chunk->Reset();
      while (consumed < 1000 && chunk->Size() < max_rows) {
        chunk->Append(Row({Value(static_cast<int64_t>(consumed)), Value()}),
                      RowPosition(7, static_cast<slot_t>(consumed)));
        ++consumed;
      }
      return chunk->Size();
    }
    void Dump(std::ostream& out, int /*indent*/) const override {
      out << "Singletons";
    }
  };
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto source = std::make_shared<Source>();
  auto sort = std::make_shared<IncrementalSortExecutor>(
      source, schema,
      std::vector<SortExecutor::Key>{{ColumnValueExp("g"), true}},
      std::vector<SortExecutor::Key>{{ColumnValueExp("v"), false}});
  LimitExecutor limit(sort, 10, 0);
  Row row;
  RowPosition position;
  for (int64_t i = 0; i < 10; ++i) {
    ASSERT_TRUE(limit.Next(&row, &position));
    EXPECT_EQ(row, Row({Value(i), Value()}));
    EXPECT_EQ(position, RowPosition(7, static_cast<slot_t>(i)));
  }
  EXPECT_FALSE(limit.Next(&row, &position));
  EXPECT_EQ(source->consumed, 11U);
  EXPECT_EQ(limit.GetStatus(), Status::kSuccess);
  std::ostringstream dump;
  sort->Dump(dump, 0);
  EXPECT_NE(dump.str().find("singleton_runs=10"), std::string::npos);
}

TEST(IncrementalSortCoverageTest, SingletonDoesNotElideSuffixErrors) {
  const Schema schema("t", {Column("g", ValueType::kInt64)});
  auto source =
      std::make_shared<ValuesExecutor>(std::vector<Row>{Row({Value(1)})});
  IncrementalSortExecutor sort(source, schema, {{ColumnValueExp("g"), true}},
                               {{ColumnValueExp("missing"), true}});
  Row row;
  EXPECT_FALSE(sort.Next(&row, nullptr));
  EXPECT_NE(sort.GetStatus(), Status::kSuccess);
}

TEST(IncrementalSortCoverageTest, SpilledNullPeerAndExplicitMaterialization) {
  struct RestoreBudget {  // NOLINT(cppcoreguidelines-special-member-functions)
    size_t limit = QueryMemoryBudget::Global().Limit();
    ~RestoreBudget() { QueryMemoryBudget::Global().ResetForTest(limit); }
  } restore;
  QueryMemoryBudget::Global().ResetForTest(16384);
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> input;
  for (int64_t i = 2000; i >= 0; --i) {
    input.push_back(Row({Value(), Value(i)}));
  }
  input.push_back(Row({Value(1), Value(4)}));
  auto source = std::make_shared<ValuesExecutor>(std::move(input));
  IncrementalSortExecutor sort(
      source, schema,
      {SortExecutor::Key{.expression = ColumnValueExp("g"), .ascending = true}},
      {SortExecutor::Key{.expression = ColumnValueExp("v"),
                         .ascending = true}});
  Row row;
  ASSERT_TRUE(sort.Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(), Value(0)}));
  sort.MaterializePipeline();
  EXPECT_TRUE(sort.IsMaterialized());
  // Next() prefetches one batch (T4494), so up to kDefaultVectorSize rows
  // are already streamed past the store before the explicit materialization.
  EXPECT_GE(sort.MaterializedRowCount(), 2001U - 1024U);
  EXPECT_LE(sort.MaterializedRowCount(), 2001U);
  for (int64_t i = 1; i <= 2000; ++i) {
    ASSERT_TRUE(sort.Next(&row, nullptr));
    EXPECT_EQ(row, Row({Value(), Value(i)}));
  }
  ASSERT_TRUE(sort.Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(1), Value(4)}));
  EXPECT_FALSE(sort.Next(&row, nullptr));
  EXPECT_EQ(sort.GetStatus(), Status::kSuccess);
}

TEST(LimitCoverageTest, BoundedDemandCrossesProjectionAndFilterWithOffset) {
  class CountingSource final : public ExecutorBase {
   public:
    size_t consumed{0};
    size_t NextBatch(DataChunk* chunk, size_t max_rows) override {
      chunk->Reset();
      while (consumed < 10000 && chunk->Size() < max_rows) {
        chunk->Append(Row({Value(static_cast<int64_t>(consumed)),
                           Value(static_cast<int64_t>(consumed % 100))}),
                      RowPosition(1, static_cast<slot_t>(consumed)));
        ++consumed;
      }
      return chunk->Size();
    }
    void Dump(std::ostream& out, int /*indent*/) const override {
      out << "CountingSource";
    }
  };
  auto source = std::make_shared<CountingSource>();
  const Schema schema("t", {Column("id", ValueType::kInt64),
                            Column("bucket", ValueType::kInt64)});
  auto filtered = std::make_shared<Selection>(
      BinaryExpressionExp(ColumnValueExp("bucket"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(7))),
      schema, source);
  auto projected = std::make_shared<Projection>(
      std::vector<NamedExpression>{NamedExpression("id")}, schema, filtered);
  LimitExecutor limit(projected, 3, 2);
  Row row;
  RowPosition position;
  ASSERT_TRUE(limit.Next(&row, &position));
  EXPECT_EQ(row, Row({Value(207)}));
  EXPECT_EQ(position, RowPosition(1, 207));
  DataChunk batch;
  // Mixing row-at-a-time Next() with batch pulls must go through
  // NextBatchDraining() so rows buffered by Next() are served first (T4494).
  ASSERT_EQ(limit.NextBatchDraining(&batch, 1), 1U);
  EXPECT_EQ(batch.RowAt(0), Row({Value(307)}));
  ASSERT_TRUE(limit.Next(&row, &position));
  EXPECT_EQ(row, Row({Value(407)}));
  EXPECT_EQ(position, RowPosition(1, 407));
  EXPECT_FALSE(limit.Next(&row, &position));
  EXPECT_EQ(source->consumed, 408U);
  EXPECT_EQ(limit.GetStatus(), Status::kSuccess);
}

TEST(ExecutorBaseCoverageTest,
     NextBatchDrainingResetsDestinationBetweenSmallPulls) {
  class SeqSource final : public ExecutorBase {
   public:
    size_t NextBatch(DataChunk* chunk, size_t max_rows) override {
      chunk->Reset();
      while (next_ < 16 && chunk->Size() < max_rows) {
        chunk->Append(Row({Value(static_cast<int64_t>(next_))}));
        ++next_;
      }
      return chunk->Size();
    }
    void Dump(std::ostream& out, int /*indent*/) const override {
      out << "SeqSource";
    }

   private:
    size_t next_ = 0;
  };

  SeqSource source;
  Row row;
  for (int64_t i = 0; i < 4; ++i) {
    ASSERT_TRUE(source.Next(&row, nullptr));
    EXPECT_EQ(row, Row({Value(i)}));
  }
  DataChunk chunk;
  for (int64_t i = 4; i < 8; ++i) {
    ASSERT_EQ(source.NextBatchDraining(&chunk, 1), 1U);
    ASSERT_EQ(chunk.Size(), 1U);
    EXPECT_EQ(chunk.RowAt(0), Row({Value(i)}));
  }
  // Once the Next() buffer is drained, small draining pulls must fall through
  // to NextBatch() and keep returning the *next* row (not a stale prefix from
  // the destination that Reset() failed to clear).
  for (int64_t i = 8; i < 16; ++i) {
    ASSERT_EQ(source.NextBatchDraining(&chunk, 1), 1U);
    ASSERT_EQ(chunk.Size(), 1U);
    EXPECT_EQ(chunk.RowAt(0), Row({Value(i)}));
  }
  // Exhaustion is reported as a short/zero batch with a healthy status.
  EXPECT_EQ(source.NextBatchDraining(&chunk, 1), 0U);
  EXPECT_EQ(source.GetStatus(), Status::kSuccess);
}

TEST(ExecutorBaseCoverageTest, DrainingKeepsBufferedColumnTypesForNullRows) {
  const Row first({Value(-1).WithUnsigned(), Value("text")});
  const Row nulls({Value(), Value()});
  ValuesExecutor source({first, nulls, first});
  Row row;
  ASSERT_TRUE(source.Next(&row));
  DataChunk batch;
  EXPECT_EQ(source.NextBatchDraining(&batch, 0), 0U);
  EXPECT_TRUE(batch.Empty());
  ASSERT_EQ(source.NextBatchDraining(&batch, 1), 1U);
  ASSERT_EQ(batch.ColumnCount(), 2U);
  EXPECT_EQ(batch.ColumnAt(0).Type(), ValueType::kInt64);
  EXPECT_TRUE(batch.ColumnAt(0).IsUnsigned());
  EXPECT_EQ(batch.ColumnAt(1).Type(), ValueType::kVarChar);
  EXPECT_EQ(batch.RowAt(0), nulls);
  ASSERT_EQ(source.NextBatchDraining(&batch, 1), 1U);
  EXPECT_EQ(batch.RowAt(0), first);
  EXPECT_TRUE(batch.RowAt(0)[0].IsUnsigned());
}

TEST(ExecutorCoverageTest, SimdComparisonAndValidityBitmapCoverAllOps) {
  constexpr size_t kCount = 70;
  std::vector<int64_t> iv_a(kCount);
  std::vector<int64_t> iv_b(kCount);
  std::vector<double> dv_a(kCount);
  std::vector<double> dv_b(kCount);
  std::vector<std::string> sv_storage(kCount);
  std::vector<std::string_view> sv_a(kCount);
  for (size_t i = 0; i < kCount; ++i) {
    iv_a[i] = static_cast<int64_t>(i % 10);
    iv_b[i] = static_cast<int64_t>((i + 3) % 10);
    dv_a[i] = static_cast<double>(i % 10) * 0.5;
    dv_b[i] = static_cast<double>((i + 3) % 10) * 0.5;
    sv_storage[i] = "k" + std::to_string(i % 10);
    sv_a[i] = sv_storage[i];
  }

  ValidityBitmap mask;
  const std::vector<BinaryOperation> ops{
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals};
  for (const BinaryOperation op : ops) {
    SimdComparisonKernel::CompareInt64(iv_a.data(), kCount, op, 4, &mask);
    EXPECT_EQ(mask.Size(), kCount);
    SimdComparisonKernel::CompareDouble(dv_a.data(), kCount, op, 2.0, &mask);
    EXPECT_EQ(mask.Size(), kCount);
    SimdComparisonKernel::CompareString(sv_a.data(), kCount, op, "k4", &mask);
    EXPECT_EQ(mask.Size(), kCount);
    SimdComparisonKernel::CompareInt64Vectors(iv_a.data(), iv_b.data(), kCount,
                                              op, &mask);
    EXPECT_EQ(mask.Size(), kCount);
    SimdComparisonKernel::CompareDoubleVectors(dv_a.data(), dv_b.data(), kCount,
                                               op, &mask);
    EXPECT_EQ(mask.Size(), kCount);
  }
  SimdComparisonKernel::CompareInt64(nullptr, 0, BinaryOperation::kEquals, 0,
                                     &mask);
  EXPECT_TRUE(mask.Empty());

  ValidityBitmap a(kCount, false);
  ValidityBitmap b(kCount, false);
  for (size_t i = 0; i < kCount; ++i) {
    if (i % 2 == 0) {
      a.SetBit(i);
    }
    if (i % 3 == 0) {
      b.SetBit(i);
    }
  }
  const ValidityBitmap both = a.BitwiseAnd(b);
  const ValidityBitmap either = a.BitwiseOr(b);
  const ValidityBitmap inv = ~a;
  ValidityBitmap mut = a;
  mut &= b;
  mut |= a;
  EXPECT_EQ(inv.CountValid(), kCount - a.CountValid());
  EXPECT_FALSE(both.AllValid());
  EXPECT_FALSE(either.NoneValid());
  std::vector<ValidityBitmap::RowRange> ranges;
  mut.ToContiguousRanges(&ranges, 10);
  EXPECT_FALSE(ranges.empty());
  SelectionVector sel;
  either.ToSelectionVector(&sel);
  EXPECT_EQ(sel.Size(), either.CountValid());
}

TEST(ExecutorCoverageTest, ApplyExecutorStaticInnerKindsDumpAndPredFailure) {
  const std::string prefix = "apply_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  TransactionContext ctx = db->BeginReadOnlyContext();
  const Schema outer_schema("o", {Column("oid", ValueType::kInt64)});
  const Schema inner_schema("i", {Column("iid", ValueType::kInt64)});
  const Schema out_inner("out", {Column("oid", ValueType::kInt64),
                                 Column("iid", ValueType::kInt64)});

  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kSemi,
                              JoinKind::kAnti, JoinKind::kLeftOuter}) {
    Executor outer = std::make_shared<ValuesExecutor>(std::vector<Row>{
        Row({Value(int64_t{1})}),
        Row({Value(int64_t{2})}),
    });
    Executor inner = std::make_shared<ValuesExecutor>(std::vector<Row>{
        Row({Value(int64_t{1})}),
        Row({Value(int64_t{3})}),
    });
    Expression pred = BinaryExpressionExp(
        ColumnValueExp("oid"), BinaryOperation::kEquals, ColumnValueExp("iid"));
    ApplyExecutor apply(ctx, outer_schema, std::move(outer), nullptr, "i",
                        std::move(inner), pred, kind,
                        (kind == JoinKind::kSemi || kind == JoinKind::kAnti)
                            ? outer_schema
                            : out_inner,
                        inner_schema);
    std::ostringstream os;
    apply.Dump(os, 0);
    EXPECT_NE(os.str().find("ApplyExecutor"), std::string::npos);

    DataChunk batch;
    EXPECT_EQ(apply.NextBatch(&batch, 0), 0U);
    EXPECT_EQ(apply.NextBatch(&batch, 16),
              kind == JoinKind::kLeftOuter ? 2U : 1U);
    EXPECT_EQ(apply.GetStatus(), Status::kSuccess);
  }

  Executor outer_err = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{1})})});
  Executor inner_err = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{0})})});
  Expression div_zero = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("oid"), BinaryOperation::kDivide,
                          ColumnValueExp("iid")),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  ApplyExecutor bad_apply(ctx, outer_schema, std::move(outer_err), nullptr, "i",
                          std::move(inner_err), div_zero, JoinKind::kInner,
                          out_inner, inner_schema);
  DataChunk bad_batch;
  EXPECT_EQ(bad_apply.NextBatch(&bad_batch, 16), 0U);
  EXPECT_NE(bad_apply.GetStatus(), Status::kSuccess);

  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST(ExecutorCoverageTest, ParallelAggBitwiseStatsAndTlcsDistinctFold) {
  const std::string prefix = "pagg_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("p_agg_tbl", {Column("id", ValueType::kInt64),
                                    Column("d", ValueType::kDouble),
                                    Column("g", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(
        db->CreateIndex(ctx, "p_agg_tbl", IndexSchema("idx_pagg_id", {0})));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "p_agg_tbl"));
    for (int64_t i = 0; i < 8250; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(static_cast<double>(i % 97) * 0.5),
                          Value(i % 13)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "p_agg_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();
  db = Database::Create(prefix).MoveValue();

  ScopedEnvVar legacy_env("TINYLAMB_EXEC_ENGINE", "legacy");
  SqlEngine engine(*db);
  for (const char* sql : {
           "SELECT COUNT(DISTINCT id) FROM p_agg_tbl;",
           "SELECT COUNT(*), COUNT(id), SUM(id), MIN(id), MAX(id), AVG(d), "
           "VAR_POP(d), VAR_SAMP(d), STDDEV_POP(d), STDDEV_SAMP(d), "
           "COVAR_POP(d, CAST(id AS FLOAT64)), "
           "COVAR_SAMP(d, CAST(id AS FLOAT64)), "
           "CORR(d, CAST(id AS FLOAT64)), "
           "BIT_AND(id), BIT_OR(id), BIT_XOR(id), "
           "LOGICAL_AND(id >= 0), LOGICAL_OR(id = 42) FROM p_agg_tbl;",
           "SELECT COUNT(*), MIN(id), MAX(id), BIT_AND(id), BIT_OR(id), "
           "BIT_XOR(id) FROM p_agg_tbl WHERE id < 0;",
           "SELECT BIT_AND(CAST(id AS UINT64)), BIT_OR(CAST(id AS UINT64)), "
           "BIT_XOR(CAST(id AS UINT64)), MIN(CAST(id AS UINT64)), "
           "MAX(CAST(id AS UINT64)), SUM(CAST(id AS UINT64)) FROM p_agg_tbl;",
           "SELECT g, COUNT(*), MIN(id), MAX(id), BIT_AND(id), BIT_OR(id), "
           "BIT_XOR(id) FROM p_agg_tbl GROUP BY g;",
       }) {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
    EXPECT_FALSE(rows.empty());
    ASSERT_SUCCESS(ro.Abort());
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, DirectAggregationAndParallelAggPaths) {
  auto unsigned_col = [](std::string_view name) {
    Column c(name, ValueType::kInt64);
    c.SetUnsigned(true);
    return c;
  };
  const Schema schema("agg_in",
                      {Column("i", ValueType::kInt64),
                       Column("d", ValueType::kDouble), unsigned_col("u")});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int64_t k = 0; k < 64; ++k) {
    rows.emplace_back(std::vector<Value>{
        Value(k),
        k == 0 ? Value()
               : (k == 1 ? Value(std::numeric_limits<double>::quiet_NaN())
                         : Value(static_cast<double>(k) * 0.5)),
        Value(k + 100).WithUnsigned()});
  }

  {
    Executor child = std::make_shared<ValuesExecutor>(rows);
    std::vector<NamedExpression> aggs;
    aggs.emplace_back(
        "cnt_star",
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")));
    aggs.emplace_back("c_sum_u",
                      AggregateExpressionExp(
                          AggregationType::kSum,
                          ConstantValueExp(Value(int64_t{3}).WithUnsigned())));
    aggs.emplace_back("c_avg_u",
                      AggregateExpressionExp(
                          AggregationType::kAvg,
                          ConstantValueExp(Value(int64_t{4}).WithUnsigned())));
    aggs.emplace_back("c_band_u",
                      AggregateExpressionExp(
                          AggregationType::kBitAnd,
                          ConstantValueExp(Value(int64_t{7}).WithUnsigned())));
    aggs.emplace_back("c_bor_u",
                      AggregateExpressionExp(
                          AggregationType::kBitOr,
                          ConstantValueExp(Value(int64_t{2}).WithUnsigned())));
    aggs.emplace_back("c_bxor_u",
                      AggregateExpressionExp(
                          AggregationType::kBitXor,
                          ConstantValueExp(Value(int64_t{5}).WithUnsigned())));
    aggs.emplace_back("c_min_u",
                      AggregateExpressionExp(
                          AggregationType::kMin,
                          ConstantValueExp(Value(int64_t{9}).WithUnsigned())));
    aggs.emplace_back("c_max_u",
                      AggregateExpressionExp(
                          AggregationType::kMax,
                          ConstantValueExp(Value(int64_t{9}).WithUnsigned())));
    aggs.emplace_back(
        "c_sum_i", AggregateExpressionExp(AggregationType::kSum,
                                          ConstantValueExp(Value(int64_t{2}))));
    aggs.emplace_back(
        "c_avg_i", AggregateExpressionExp(AggregationType::kAvg,
                                          ConstantValueExp(Value(int64_t{2}))));
    aggs.emplace_back("c_sum_d",
                      AggregateExpressionExp(AggregationType::kSum,
                                             ConstantValueExp(Value(1.5))));
    aggs.emplace_back("c_avg_d",
                      AggregateExpressionExp(AggregationType::kAvg,
                                             ConstantValueExp(Value(1.5))));
    aggs.emplace_back(
        "c_land", AggregateExpressionExp(AggregationType::kLogicalAnd,
                                         ConstantValueExp(Value(int64_t{1}))));
    aggs.emplace_back(
        "c_lor", AggregateExpressionExp(AggregationType::kLogicalOr,
                                        ConstantValueExp(Value(int64_t{0}))));
    aggs.emplace_back(
        "col_band",
        AggregateExpressionExp(AggregationType::kBitAnd, ColumnValueExp("i")));
    aggs.emplace_back("col_bor", AggregateExpressionExp(AggregationType::kBitOr,
                                                        ColumnValueExp("i")));
    aggs.emplace_back(
        "col_bxor",
        AggregateExpressionExp(AggregationType::kBitXor, ColumnValueExp("i")));
    aggs.emplace_back(
        "col_band_u",
        AggregateExpressionExp(AggregationType::kBitAnd, ColumnValueExp("u")));

    AggregationExecutor exec(std::move(child), schema, std::move(aggs));
    std::ostringstream os;
    exec.Dump(os, 0);
    EXPECT_FALSE(os.str().empty());

    DataChunk out;
    EXPECT_EQ(exec.NextBatch(&out, 16), 1U);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.ColumnAt(0).ValueAt(0), Value(int64_t{64}));
    EXPECT_EQ(out.ColumnAt(1).ValueAt(0), Value(int64_t{192}).WithUnsigned());
    EXPECT_DOUBLE_EQ(out.ColumnAt(2).ValueAt(0).value.double_value, 4.0);
    EXPECT_EQ(out.ColumnAt(3).ValueAt(0), Value(int64_t{7}).WithUnsigned());
    EXPECT_EQ(out.ColumnAt(5).ValueAt(0), Value(int64_t{0}).WithUnsigned());
    EXPECT_EQ(exec.NextBatch(&out, 16), 0U);
  }

  {
    std::vector<Row> large_rows;
    large_rows.reserve(64);
    for (int64_t k = 0; k < 64; ++k) {
      large_rows.emplace_back(
          std::vector<Value>{Value(k), Value(1.0), Value(k).WithUnsigned()});
    }
    Executor child = std::make_shared<ValuesExecutor>(large_rows);
    std::vector<NamedExpression> aggs;
    aggs.emplace_back("s", AggregateExpressionExp(AggregationType::kSum,
                                                  ColumnValueExp("i")));
    AggregationExecutor jit_exec(std::move(child), schema, std::move(aggs), 1);
    DataChunk out;
    EXPECT_EQ(jit_exec.NextBatch(&out, 16), 1U);
    EXPECT_EQ(jit_exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.ColumnAt(0).ValueAt(0), Value(int64_t{63 * 64 / 2}));
    if (JitInt64Kernels::CompileSum().has_value()) {
      EXPECT_GE(jit_exec.JitBatches(), 1U);
    }
  }

  {
    Executor child = std::make_shared<ValuesExecutor>(std::vector<Row>{
        Row({Value(int64_t{1}), Value(2.0), Value(int64_t{0}).WithUnsigned()}),
        Row({Value(int64_t{1}), Value(3.0), Value(int64_t{0}).WithUnsigned()}),
    });
    std::vector<NamedExpression> aggs;
    aggs.emplace_back(
        "ov",
        AggregateExpressionExp(
            AggregationType::kSum,
            ConstantValueExp(Value(static_cast<int64_t>(
                                       std::numeric_limits<uint64_t>::max()))
                                 .WithUnsigned())));
    AggregationExecutor ov_exec(std::move(child), schema, std::move(aggs));
    DataChunk out;
    EXPECT_EQ(ov_exec.NextBatch(&out, 16), 0U);
    EXPECT_EQ(ov_exec.GetStatus().GetCode(), StatusCode::kIsInfinity);
  }

  {
    Executor child = std::make_shared<ValuesExecutor>(std::vector<Row>{
        Row({Value(int64_t{1}), Value(2.0), Value(int64_t{0}).WithUnsigned()}),
        Row({Value(int64_t{1}), Value(3.0), Value(int64_t{0}).WithUnsigned()}),
    });
    std::vector<NamedExpression> aggs;
    aggs.emplace_back(
        "ov_i",
        AggregateExpressionExp(
            AggregationType::kSum,
            ConstantValueExp(Value(std::numeric_limits<int64_t>::max()))));
    AggregationExecutor ov_exec(std::move(child), schema, std::move(aggs));
    DataChunk out;
    EXPECT_EQ(ov_exec.NextBatch(&out, 16), 0U);
    EXPECT_EQ(ov_exec.GetStatus().GetCode(), StatusCode::kIsInfinity);
  }

  {
    Executor child = std::make_shared<ValuesExecutor>(rows);
    std::vector<NamedExpression> aggs;
    aggs.emplace_back(
        "cnt_star",
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")));
    aggs.emplace_back("min_d", AggregateExpressionExp(AggregationType::kMin,
                                                      ColumnValueExp("d")));
    aggs.emplace_back("max_d", AggregateExpressionExp(AggregationType::kMax,
                                                      ColumnValueExp("d")));
    aggs.emplace_back("avg_d", AggregateExpressionExp(AggregationType::kAvg,
                                                      ColumnValueExp("d")));
    aggs.emplace_back("varp_d", AggregateExpressionExp(AggregationType::kVarPop,
                                                       ColumnValueExp("d")));
    aggs.emplace_back(
        "vars_d",
        AggregateExpressionExp(AggregationType::kVarSamp, ColumnValueExp("d")));
    aggs.emplace_back("stdp_d",
                      AggregateExpressionExp(AggregationType::kStddevPop,
                                             ColumnValueExp("i")));
    aggs.emplace_back("stds_d",
                      AggregateExpressionExp(AggregationType::kStddevSamp,
                                             ColumnValueExp("i")));
    aggs.emplace_back("sum_dist",
                      AggregateExpressionExp(AggregationType::kVarPop,
                                             ColumnValueExp("i"), true));

    auto make_two_arg = [&](AggregationType t, const char* name,
                            bool distinct = false) {
      Expression e = AggregateExpressionExp(t, ColumnValueExp("d"), distinct);
      const_cast<AggregateExpression&>(e->AsAggregateExpression())
          .SetTrailingArgs({ColumnValueExp("i")});
      aggs.emplace_back(name, std::move(e));
    };
    make_two_arg(AggregationType::kCovarPop, "covp");
    make_two_arg(AggregationType::kCovarSamp, "covs");
    make_two_arg(AggregationType::kCorr, "corr_v");
    make_two_arg(AggregationType::kRegrCount, "rc");
    make_two_arg(AggregationType::kRegrSlope, "rs");
    make_two_arg(AggregationType::kRegrIntercept, "ri");
    make_two_arg(AggregationType::kRegrR2, "rr2");
    make_two_arg(AggregationType::kRegrAvgX, "rax");
    make_two_arg(AggregationType::kRegrAvgY, "ray");
    make_two_arg(AggregationType::kRegrSxx, "rsxx");
    make_two_arg(AggregationType::kRegrSyy, "rsyy");
    make_two_arg(AggregationType::kRegrSxy, "rsxy");

    ParallelAggregationExecutor pagg(std::move(child), schema, std::move(aggs),
                                     4);
    std::ostringstream os;
    pagg.Dump(os, 0);
    EXPECT_NE(os.str().find("ParallelAggregation"), std::string::npos);

    DataChunk out;
    EXPECT_EQ(pagg.NextBatch(&out, 16), 1U);
    EXPECT_EQ(pagg.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.ColumnAt(0).ValueAt(0), Value(int64_t{64}));
    EXPECT_TRUE(std::isnan(out.ColumnAt(1).ValueAt(0).value.double_value));
    EXPECT_TRUE(std::isnan(out.ColumnAt(2).ValueAt(0).value.double_value));
  }
}

TEST(ExecutorCoverageTest, CompactedIndexOnlyFoldAndParallelBlockAgg) {
  auto unsigned_col = [](std::string_view name) {
    Column c(name, ValueType::kInt64);
    c.SetUnsigned(true);
    return c;
  };
  const std::string prefix = "lstable_agg_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema(
      "p_agg_tbl",
      {Column("id", ValueType::kInt64), Column("d", ValueType::kDouble),
       unsigned_col("u"), Column("dt", ValueType::kDate)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(
        db->CreateIndex(ctx, "p_agg_tbl", IndexSchema("idx_pagg_id", {0})));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "p_agg_tbl"));
    for (int64_t i = 0; i < 8250; ++i) {
      Value d_val =
          (i % 500 == 0)
              ? Value()
              : (i == 777 ? Value(std::numeric_limits<double>::quiet_NaN())
                          : Value(static_cast<double>(i % 97) * 0.5));
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row({Value(i), d_val, Value(i + 10).WithUnsigned(),
                                  Value::DateFromDays(19000 + (i % 30))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "p_agg_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();
  db = Database::Create(prefix).MoveValue();

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "p_agg_tbl"));
    TableStatistics ts(tbl.GetSchema());
    ASSERT_SUCCESS(ts.Update(ro.txn_, tbl));
    auto idx_only = std::make_shared<IndexOnlyScanPlan>(
        tbl, tbl.GetIndex(0), ts, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{});

    {
      std::vector<NamedExpression> aggs;
      aggs.emplace_back("cd",
                        AggregateExpressionExp(AggregationType::kCount,
                                               ColumnValueExp("id"), true));
      auto plan = std::make_shared<AggregationPlan>(idx_only, std::move(aggs),
                                                    AggregationStrategy::kHash);
      Executor exec = plan->EmitExecutor(ro);
      DataChunk out;
      EXPECT_EQ(exec->NextBatch(&out, 16), 1U);
      EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
      EXPECT_EQ(out.ColumnAt(0).ValueAt(0), Value(int64_t{8250}));
    }

    {
      std::vector<NamedExpression> aggs;
      aggs.emplace_back("cs", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("*")));
      aggs.emplace_back("ci", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("id")));
      aggs.emplace_back("si", AggregateExpressionExp(AggregationType::kSum,
                                                     ColumnValueExp("id")));
      aggs.emplace_back("mni", AggregateExpressionExp(AggregationType::kMin,
                                                      ColumnValueExp("id")));
      aggs.emplace_back("mxi", AggregateExpressionExp(AggregationType::kMax,
                                                      ColumnValueExp("id")));
      auto plan = std::make_shared<AggregationPlan>(idx_only, std::move(aggs),
                                                    AggregationStrategy::kHash);
      Executor exec = plan->EmitExecutor(ro);
      DataChunk out;
      EXPECT_EQ(exec->NextBatch(&out, 16), 1U);
      EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
      EXPECT_EQ(out.ColumnAt(0).ValueAt(0), Value(int64_t{8250}));
      EXPECT_EQ(out.ColumnAt(3).ValueAt(0), Value(int64_t{0}));
      EXPECT_EQ(out.ColumnAt(4).ValueAt(0), Value(int64_t{8249}));
    }

    {
      auto pscan = std::make_shared<ParallelScan>(ro.txn_, tbl, 4, 2);
      std::vector<NamedExpression> aggs;
      aggs.emplace_back("cs", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("*")));
      aggs.emplace_back("ci", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("id")));
      aggs.emplace_back("si", AggregateExpressionExp(AggregationType::kSum,
                                                     ColumnValueExp("id")));
      aggs.emplace_back("ai", AggregateExpressionExp(AggregationType::kAvg,
                                                     ColumnValueExp("id")));
      aggs.emplace_back("mni", AggregateExpressionExp(AggregationType::kMin,
                                                      ColumnValueExp("id")));
      aggs.emplace_back("mxi", AggregateExpressionExp(AggregationType::kMax,
                                                      ColumnValueExp("id")));
      aggs.emplace_back("mnu", AggregateExpressionExp(AggregationType::kMin,
                                                      ColumnValueExp("u")));
      aggs.emplace_back("mxu", AggregateExpressionExp(AggregationType::kMax,
                                                      ColumnValueExp("u")));
      aggs.emplace_back("cd", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("d")));
      aggs.emplace_back("sd", AggregateExpressionExp(AggregationType::kSum,
                                                     ColumnValueExp("d")));
      aggs.emplace_back("ad", AggregateExpressionExp(AggregationType::kAvg,
                                                     ColumnValueExp("d")));
      aggs.emplace_back("mnd", AggregateExpressionExp(AggregationType::kMin,
                                                      ColumnValueExp("d")));
      aggs.emplace_back("mxd", AggregateExpressionExp(AggregationType::kMax,
                                                      ColumnValueExp("d")));
      aggs.emplace_back(
          "sprod",
          AggregateExpressionExp(AggregationType::kSum,
                                 BinaryExpressionExp(ColumnValueExp("d"),
                                                     BinaryOperation::kMultiply,
                                                     ColumnValueExp("d"))));
      aggs.emplace_back("cdist_dt",
                        AggregateExpressionExp(AggregationType::kCount,
                                               ColumnValueExp("dt"), true));
      ParallelAggregationExecutor pagg(std::move(pscan), tbl.GetSchema(),
                                       std::move(aggs), 4);
      DataChunk out;
      EXPECT_EQ(pagg.NextBatch(&out, 16), 1U);
      EXPECT_EQ(pagg.GetStatus(), Status::kSuccess);
      EXPECT_EQ(out.ColumnAt(0).ValueAt(0), Value(int64_t{8250}));
      EXPECT_EQ(out.ColumnAt(14).ValueAt(0), Value(int64_t{30}));
    }

    ASSERT_SUCCESS(ro.Abort());
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, ZoneMapAndBlockKleeneAndTrigramBloomFilters) {
  ZoneMap zm_i;
  EXPECT_FALSE(zm_i.Initialized());
  EXPECT_TRUE(zm_i.MayMatch(BinaryOperation::kEquals, Value(int64_t{1})));
  zm_i.AddNull();
  EXPECT_TRUE(zm_i.Initialized());
  EXPECT_EQ(zm_i.NullCount(), 1U);
  EXPECT_FALSE(zm_i.MayMatch(BinaryOperation::kEquals, Value(int64_t{1})));
  zm_i.AddInt(10);
  zm_i.AddIntRange(5, 20, 3);
  EXPECT_EQ(zm_i.ValueCount(), 4U);
  EXPECT_TRUE(zm_i.MayMatch(BinaryOperation::kEquals, Value(int64_t{12})));
  EXPECT_FALSE(zm_i.MayMatch(BinaryOperation::kLessThan, Value(int64_t{5})));
  EXPECT_FALSE(
      zm_i.MayMatch(BinaryOperation::kGreaterThan, Value(int64_t{20})));
  EXPECT_TRUE(zm_i.MayMatch(BinaryOperation::kNotEquals, Value(int64_t{5})));
  EXPECT_TRUE(
      zm_i.MayMatch(BinaryOperation::kLessThanEquals, Value(int64_t{5})));
  EXPECT_TRUE(
      zm_i.MayMatch(BinaryOperation::kGreaterThanEquals, Value(int64_t{20})));
  zm_i.Reset();
  EXPECT_FALSE(zm_i.Initialized());

  ZoneMap zm_dt;
  zm_dt.AddDate(100);
  zm_dt.AddDateRange(90, 110, 2);
  EXPECT_TRUE(
      zm_dt.MayMatch(BinaryOperation::kEquals, Value::DateFromDays(95)));
  EXPECT_FALSE(
      zm_dt.MayMatch(BinaryOperation::kEquals, Value::DateFromDays(200)));

  ZoneMap zm_d;
  zm_d.AddDouble(1.0);
  zm_d.AddDoubleRange(0.5, 2.5, true, false, 2);
  zm_d.Add(Value(std::numeric_limits<double>::quiet_NaN()));
  EXPECT_TRUE(zm_d.MayMatch(BinaryOperation::kNotEquals, Value(1.0)));

  ZoneMap zm_s;
  zm_s.AddString("apple");
  zm_s.AddStringRange("apricot", "cherry", 2);
  zm_s.AddOpaque();
  zm_s.AddNulls(2);
  EXPECT_TRUE(
      zm_s.MayMatch(BinaryOperation::kEquals, Value(std::string("banana"))));

  ZoneMap zm_mixed;
  zm_mixed.AddInt(1);
  zm_mixed.AddDouble(2.0);
  EXPECT_TRUE(zm_mixed.MayMatch(BinaryOperation::kEquals, Value(int64_t{99})));

  ZoneMap zm_rev;
  zm_rev.AddDoubleRange(5.0, 1.0, true, false, 1);
  EXPECT_TRUE(zm_rev.MayMatch(BinaryOperation::kEquals, Value(3.0)));
  ZoneMap zm_rev_s;
  zm_rev_s.AddStringRange("z", "a", 1);
  EXPECT_TRUE(
      zm_rev_s.MayMatch(BinaryOperation::kEquals, Value(std::string("m"))));
  zm_s.Merge(zm_d);

  Schema sch(
      "zm_t",
      {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
       Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate)});
  LSTablePageBlock blk;
  blk.row_count = 4;
  blk.columns.resize(4);
  blk.columns[0].type = ValueType::kInt64;
  blk.columns[0].has_min_max = true;
  blk.columns[0].has_null = true;
  blk.columns[0].min_int = 10;
  blk.columns[0].max_int = 20;

  blk.columns[1].type = ValueType::kDouble;
  blk.columns[1].has_double_min_max = true;
  blk.columns[1].min_double = 1.5;
  blk.columns[1].max_double = 3.5;

  blk.columns[2].type = ValueType::kVarChar;
  blk.columns[2].has_null = true;

  blk.columns[3].type = ValueType::kDate;
  blk.columns[3].has_min_max = true;
  blk.columns[3].min_int = 100;
  blk.columns[3].max_int = 100;

  Expression i_gt_25 =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{25})));
  EXPECT_TRUE(BlockKleeneCanSkip(EvaluateBlockKleene(i_gt_25, sch, blk)));

  Expression d_gt_0 =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0.5)));
  EXPECT_TRUE(BlockKleeneAllPass(EvaluateBlockKleene(d_gt_0, sch, blk)));

  Expression d_is_null =
      UnaryExpressionExp(ColumnValueExp("d"), UnaryOperation::kIsNull);
  EXPECT_EQ(EvaluateBlockKleene(d_is_null, sch, blk), kKleeneF);
  Expression i_is_notnull =
      UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kIsNotNull);
  EXPECT_EQ(EvaluateBlockKleene(i_is_notnull, sch, blk), kKleeneTF);

  Expression bool_ops = BinaryExpressionExp(
      UnaryExpressionExp(
          UnaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp("i"),
                                  BinaryOperation::kLessThan,
                                  ConstantValueExp(Value(int64_t{5}))),
              UnaryOperation::kNot),
          UnaryOperation::kIsTrue),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          UnaryExpressionExp(ConstantValueExp(Value(int64_t{0})),
                             UnaryOperation::kIsFalse),
          BinaryOperation::kOr,
          InExpressionExp(ColumnValueExp("i"),
                          {ConstantValueExp(Value(int64_t{1})),
                           ConstantValueExp(Value(int64_t{99}))})));
  EXPECT_NE(EvaluateBlockKleene(bool_ops, sch, blk), kKleeneNone);

  Expression abs_pred = BinaryExpressionExp(
      FunctionCallExp(
          "ABS",
          {BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kSubtract,
                               ConstantValueExp(Value(int64_t{100})))}),
      BinaryOperation::kLessThanEquals, ConstantValueExp(Value(int64_t{5})));
  EXPECT_TRUE(BlockKleeneCanSkip(EvaluateBlockKleene(abs_pred, sch, blk)));

  Expression nan_cmp = BinaryExpressionExp(
      ColumnValueExp("d"), BinaryOperation::kNotEquals,
      ConstantValueExp(Value(std::numeric_limits<double>::quiet_NaN())));
  EXPECT_EQ(EvaluateBlockKleene(nan_cmp, sch, blk), kKleeneT);

  TrigramBlockSummary tri;
  tri.AddString("ab");
  tri.AddString("abcdefg");
  tri.AddString("a_b");
  EXPECT_FALSE(CanSkipLikeBlockByTrigrams("%bcd%", tri));
  EXPECT_TRUE(CanSkipLikeBlockByTrigrams("%xyz%", tri));
  EXPECT_FALSE(CanSkipLikeBlockByTrigrams("a\\_b%", tri, '\\'));

  BlockBloomSignature b1;
  b1.Init(4, 0x1234ULL);
  b1.AddInt64(42);
  b1.AddNull();
  BlockBloomSignature b2;
  b2.Init(4, 0x1234ULL);
  b2.AddInt64(999);
  b2.AddNull();
  EXPECT_FALSE(CanSkipBlockByBloomIntersection(b1, b2, true));
  b2.AddInt64(42);
  EXPECT_FALSE(CanSkipBlockByBloomIntersection(b1, b2, false));
}

TEST(ExecutorCoverageTest, RelationalFastPathsAndTlcsCoverage) {
  const std::string prefix = "rel_fp_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("region", {Column("r_regionkey", ValueType::kInt64),
                                     Column("r_name", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("part", {Column("p_partkey", ValueType::kInt64),
                                        Column("p_type", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("nation", {Column("n_nationkey", ValueType::kInt64),
                                     Column("n_name", ValueType::kVarChar),
                                     Column("n_regionkey", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("supplier",
                                    {Column("s_suppkey", ValueType::kInt64),
                                     Column("s_name", ValueType::kVarChar),
                                     Column("s_nationkey", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("customer", {Column("c_custkey", ValueType::kInt64),
                                  Column("c_mktsegment", ValueType::kVarChar),
                                  Column("c_nationkey", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("orders", {Column("o_orderkey", ValueType::kInt64),
                                Column("o_custkey", ValueType::kInt64),
                                Column("o_orderstatus", ValueType::kVarChar),
                                Column("o_orderdate", ValueType::kDate),
                                Column("o_orderpriority", ValueType::kVarChar),
                                Column("o_shippriority", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("lineitem", {Column("l_orderkey", ValueType::kInt64),
                                  Column("l_partkey", ValueType::kInt64),
                                  Column("l_suppkey", ValueType::kInt64),
                                  Column("l_extendedprice", ValueType::kDouble),
                                  Column("l_discount", ValueType::kDouble),
                                  Column("l_quantity", ValueType::kInt64),
                                  Column("l_shipdate", ValueType::kDate),
                                  Column("l_commitdate", ValueType::kDate),
                                  Column("l_receiptdate", ValueType::kDate)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("p_dim", {Column("d_pk", ValueType::kInt64),
                                         Column("d_id", ValueType::kVarChar),
                                         Column("d_cat", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("p_date", {Column("dd_sk", ValueType::kInt64),
                                          Column("dd_yr", ValueType::kInt64),
                                          Column("dd_dt", ValueType::kDate)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("p_f1", {Column("f1_dim", ValueType::kInt64),
                                        Column("f1_dt", ValueType::kInt64),
                                        Column("f1_a", ValueType::kDouble),
                                        Column("f1_b", ValueType::kDouble)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("p_f2", {Column("f2_dim", ValueType::kInt64),
                                        Column("f2_dt", ValueType::kInt64),
                                        Column("f2_a", ValueType::kDouble),
                                        Column("f2_b", ValueType::kDouble)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("p_f3", {Column("f3_dim", ValueType::kInt64),
                                        Column("f3_dt", ValueType::kInt64),
                                        Column("f3_a", ValueType::kDouble),
                                        Column("f3_b", ValueType::kDouble)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("catalog_sales",
                               {Column("cs_sold_date_sk", ValueType::kInt64),
                                Column("cs_ship_date_sk", ValueType::kInt64),
                                Column("cs_item_sk", ValueType::kInt64),
                                Column("cs_bill_cdemo_sk", ValueType::kInt64),
                                Column("cs_bill_hdemo_sk", ValueType::kInt64),
                                Column("cs_promo_sk", ValueType::kInt64),
                                Column("cs_order_number", ValueType::kInt64),
                                Column("cs_quantity", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("inventory",
                          {Column("inv_item_sk", ValueType::kInt64),
                           Column("inv_warehouse_sk", ValueType::kInt64),
                           Column("inv_date_sk", ValueType::kInt64),
                           Column("inv_quantity_on_hand", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("warehouse",
                          {Column("w_warehouse_sk", ValueType::kInt64),
                           Column("w_warehouse_name", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("item", {Column("i_item_sk", ValueType::kInt64),
                                   Column("i_item_desc", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("customer_demographics",
                          {Column("cd_demo_sk", ValueType::kInt64),
                           Column("cd_marital_status", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("household_demographics",
                          {Column("hd_demo_sk", ValueType::kInt64),
                           Column("hd_buy_potential", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("date_dim", {Column("d_date_sk", ValueType::kInt64),
                                       Column("d_date", ValueType::kDate),
                                       Column("d_week_seq", ValueType::kInt64),
                                       Column("d_year", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("promotion",
                                    {Column("p_promo_sk", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("catalog_returns",
                               {Column("cr_item_sk", ValueType::kInt64),
                                Column("cr_order_number", ValueType::kInt64)}))
            .GetStatus());

    ASSIGN_OR_ASSERT_FAIL(Table, region, db->GetTable(ctx, "region"));
    for (int64_t k = 0; k < 2; ++k) {
      std::string nm = k == 0 ? "AMERICA" : "ASIA";
      ASSERT_TRUE(region.Insert(ctx.txn_, Row({Value(k), Value(std::move(nm))}))
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, part, db->GetTable(ctx, "part"));
    for (int64_t k = 0; k < 10; ++k) {
      std::string tp =
          (k % 2 == 0) ? "ECONOMY ANODIZED STEEL" : "STANDARD BRASS";
      ASSERT_TRUE(part.Insert(ctx.txn_, Row({Value(k), Value(std::move(tp))}))
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, nation, db->GetTable(ctx, "nation"));
    for (int64_t k = 0; k < 3; ++k) {
      std::string nm = k == 0 ? "JAPAN" : (k == 1 ? "BRAZIL" : "PERU");
      ASSERT_TRUE(nation
                      .Insert(ctx.txn_, Row({Value(k), Value(std::move(nm)),
                                             Value(k == 1 ? 0 : 1)}))
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, supplier, db->GetTable(ctx, "supplier"));
    for (int64_t k = 0; k < 20; ++k) {
      std::string nm = "Supp#" + std::to_string(k);
      ASSERT_TRUE(supplier
                      .Insert(ctx.txn_, Row({Value(k), Value(std::move(nm)),
                                             Value(k % 3)}))
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, customer, db->GetTable(ctx, "customer"));
    for (int64_t k = 0; k < 30; ++k) {
      std::string seg = (k % 2 == 0) ? "BUILDING" : "MACHINERY";
      ASSERT_TRUE(customer
                      .Insert(ctx.txn_, Row({Value(k), Value(std::move(seg)),
                                             Value(k % 3)}))
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, orders, db->GetTable(ctx, "orders"));
    for (int64_t k = 0; k < 200; ++k) {
      std::string st = (k % 2 == 0) ? "F" : "O";
      std::string pr = "P" + std::to_string(k % 5);
      ASSERT_TRUE(
          orders
              .Insert(ctx.txn_,
                      Row({Value(k), Value(k % 30), Value(std::move(st)),
                           Value::DateFromDays(9131 + (k % 400)),
                           Value(std::move(pr)), Value(k % 3)}))
              .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, lineitem, db->GetTable(ctx, "lineitem"));
    for (int64_t k = 0; k < 600; ++k) {
      const int64_t ok = k % 200;
      const int64_t sk = ((k / 200) + ok) % 20;
      const int64_t cd = 9140 + (k % 50);
      const int64_t rd = (k % 3 == 0) ? (cd + 5) : cd;
      ASSERT_TRUE(
          lineitem
              .Insert(ctx.txn_,
                      Row({Value(ok), Value(k % 10), Value(sk),
                           Value(100.0 + static_cast<double>(k % 40)),
                           Value(0.05 * static_cast<double>(k % 3)),
                           Value(1 + (k % 10)),
                           Value::DateFromDays(9145 + (k % 50)),
                           Value::DateFromDays(cd), Value::DateFromDays(rd)}))
              .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, pdim, db->GetTable(ctx, "p_dim"));
    for (int64_t k = 0; k < 280; ++k) {
      std::string did = "DIM_" + std::to_string(k);
      std::string dcat = "CAT_" + std::to_string(k % 15);
      ASSERT_TRUE(pdim.Insert(ctx.txn_, Row({Value(k), Value(std::move(did)),
                                             Value(std::move(dcat))}))
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, pdate, db->GetTable(ctx, "p_date"));
    for (int64_t k = 0; k < 10; ++k) {
      ASSERT_TRUE(pdate
                      .Insert(ctx.txn_, Row({Value(k), Value(2001 + (k % 2)),
                                             Value::DateFromDays(11323 + k)}))
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, pf1, db->GetTable(ctx, "p_f1"));
    ASSIGN_OR_ASSERT_FAIL(Table, pf2, db->GetTable(ctx, "p_f2"));
    ASSIGN_OR_ASSERT_FAIL(Table, pf3, db->GetTable(ctx, "p_f3"));
    for (int64_t k = 0; k < 280; ++k) {
      ASSERT_TRUE(pf1.Insert(ctx.txn_,
                             Row({Value(k), Value(0), Value(10.0), Value(2.0)}))
                      .HasValue());
      ASSERT_TRUE(pf1.Insert(ctx.txn_,
                             Row({Value(k), Value(1), Value(11.0), Value(1.0)}))
                      .HasValue());
      ASSERT_TRUE(pf2.Insert(ctx.txn_,
                             Row({Value(k), Value(0), Value(10.0), Value(0.0)}))
                      .HasValue());
      ASSERT_TRUE(pf2.Insert(ctx.txn_,
                             Row({Value(k), Value(1), Value(25.0), Value(5.0)}))
                      .HasValue());
      ASSERT_TRUE(pf3.Insert(ctx.txn_,
                             Row({Value(k), Value(0), Value(12.0), Value(3.0)}))
                      .HasValue());
      ASSERT_TRUE(pf3.Insert(ctx.txn_,
                             Row({Value(k), Value(1), Value(18.0), Value(2.0)}))
                      .HasValue());
    }

    ASSIGN_OR_ASSERT_FAIL(Table, wh, db->GetTable(ctx, "warehouse"));
    for (int64_t k = 0; k < 3; ++k) {
      std::string wn = "WH_" + std::to_string(k);
      ASSERT_TRUE(wh.Insert(ctx.txn_, Row({Value(k), Value(std::move(wn))}))
                      .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, itm, db->GetTable(ctx, "item"));
    for (int64_t k = 0; k < 10; ++k) {
      std::string id = "ITEM_" + std::to_string(k);
      ASSERT_TRUE(itm.Insert(ctx.txn_, Row({Value(k), Value(std::move(id))}))
                      .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, cd,
                          db->GetTable(ctx, "customer_demographics"));
    for (int64_t k = 0; k < 4; ++k) {
      std::string ms = (k % 2 == 0) ? "D" : "S";
      ASSERT_TRUE(cd.Insert(ctx.txn_, Row({Value(k), Value(std::move(ms))}))
                      .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, hd,
                          db->GetTable(ctx, "household_demographics"));
    for (int64_t k = 0; k < 4; ++k) {
      std::string bp = (k % 2 == 0) ? ">10000" : "<=10000";
      ASSERT_TRUE(hd.Insert(ctx.txn_, Row({Value(k), Value(std::move(bp))}))
                      .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, dd, db->GetTable(ctx, "date_dim"));
    for (int64_t k = 0; k < 20; ++k) {
      ASSERT_TRUE(
          dd.Insert(ctx.txn_, Row({Value(k), Value::DateFromDays(10592 + k),
                                   Value(k / 3), Value(1999)}))
              .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, prm, db->GetTable(ctx, "promotion"));
    for (int64_t k = 0; k < 5; ++k) {
      ASSERT_TRUE(prm.Insert(ctx.txn_, Row({Value(k)})).HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, cr, db->GetTable(ctx, "catalog_returns"));
    for (int64_t k = 0; k < 20; ++k) {
      ASSERT_TRUE(
          cr.Insert(ctx.txn_, Row({Value(k % 10), Value(k * 2)})).HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, inv, db->GetTable(ctx, "inventory"));
    for (int64_t k = 0; k < 120; ++k) {
      ASSERT_TRUE(inv.Insert(ctx.txn_, Row({Value(k % 10), Value(k % 3),
                                            Value(k % 12), Value(1 + (k % 3))}))
                      .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, cs, db->GetTable(ctx, "catalog_sales"));
    for (int64_t k = 0; k < 120; ++k) {
      const int64_t sold = k % 12;
      const int64_t ship = sold + 6 + (k % 2);
      ASSERT_TRUE(
          cs.Insert(ctx.txn_, Row({Value(sold), Value(ship), Value(k % 10),
                                   Value(k % 4), Value(k % 4), Value(k % 6),
                                   Value(k), Value(4 + (k % 10))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  for (const char* tbl_name : {"region",
                               "part",
                               "nation",
                               "supplier",
                               "customer",
                               "orders",
                               "lineitem",
                               "p_dim",
                               "p_date",
                               "p_f1",
                               "p_f2",
                               "p_f3",
                               "warehouse",
                               "item",
                               "customer_demographics",
                               "household_demographics",
                               "date_dim",
                               "promotion",
                               "catalog_returns",
                               "inventory",
                               "catalog_sales"}) {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, tbl_name));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();

  const std::vector<std::string> queries = {
      "SELECT o_orderpriority, COUNT(*) AS order_count "
      "FROM orders "
      "WHERE o_orderdate >= DATE '1995-01-10' AND o_orderdate < DATE "
      "'1995-06-10' "
      "  AND EXISTS (SELECT * FROM lineitem "
      "              WHERE l_orderkey = o_orderkey AND l_commitdate < "
      "l_receiptdate) "
      "GROUP BY o_orderpriority ORDER BY o_orderpriority;",

      "SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue, "
      "       o_orderdate, o_shippriority "
      "FROM customer, orders, lineitem "
      "WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey "
      "  AND l_orderkey = o_orderkey AND o_orderdate < DATE '1995-06-15' "
      "  AND l_shipdate > DATE '1995-01-20' "
      "GROUP BY l_orderkey, o_orderdate, o_shippriority "
      "ORDER BY revenue DESC, o_orderdate LIMIT 10;",

      "SELECT s_name, COUNT(*) AS numwait "
      "FROM supplier, lineitem l1, orders, nation, "
      "     (SELECT l_orderkey AS dk1 FROM lineitem GROUP BY l_orderkey "
      "      HAVING COUNT(DISTINCT l_suppkey) > 1) d1, "
      "     (SELECT l_orderkey AS dk2 FROM lineitem "
      "      WHERE l_receiptdate > l_commitdate GROUP BY l_orderkey "
      "      HAVING COUNT(DISTINCT l_suppkey) = 1) d2 "
      "WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey "
      "  AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate "
      "  AND s_nationkey = n_nationkey AND n_name = 'JAPAN' "
      "  AND d1.dk1 = o_orderkey AND d2.dk2 = o_orderkey "
      "GROUP BY s_name ORDER BY numwait DESC, s_name;",

      "WITH ch1 AS ("
      "  SELECT d_id AS did, d_cat AS dcat, dd_yr AS yr, 's' AS tag, "
      "         SUM(f1_a + f1_b) AS yt "
      "  FROM p_dim, p_f1, p_date "
      "  WHERE d_pk = f1_dim AND f1_dt = dd_sk AND dd_yr IN (2001, 2002) "
      "  GROUP BY d_id, d_cat, dd_yr"
      "), ch2 AS ("
      "  SELECT d_id AS did, d_cat AS dcat, dd_yr AS yr, 'w' AS tag, "
      "         SUM(f2_a * 2.0 - f2_b) AS yt "
      "  FROM p_dim, p_f2, p_date "
      "  WHERE d_pk = f2_dim AND f2_dt = dd_sk AND (dd_yr = 2001 OR dd_yr = "
      "2002) "
      "  GROUP BY d_id, d_cat, dd_yr"
      "), ch3 AS ("
      "  SELECT d_id AS did, d_cat AS dcat, dd_yr AS yr, 'c' AS tag, "
      "         SUM(f3_a + f3_b) AS yt "
      "  FROM p_dim, p_f3, p_date "
      "  WHERE d_pk = f3_dim AND f3_dt = dd_sk AND dd_yr >= 2001 AND dd_yr <= "
      "2002 "
      "  GROUP BY d_id, d_cat, dd_yr"
      ") "
      "SELECT b1.did, b1.dcat "
      "FROM ch1 a1, ch1 a2, ch2 b1, ch2 b2, ch3 c1, ch3 c2 "
      "WHERE a1.did = a2.did AND a2.did = b1.did AND b1.did = b2.did "
      "  AND b2.did = c1.did AND c1.did = c2.did "
      "  AND a1.yr = 2001 AND a2.yr = 2002 AND b1.yr = 2001 AND b2.yr = 2002 "
      "  AND c1.yr = 2001 AND c2.yr = 2002 "
      "  AND a1.tag = 's' AND b1.tag = 'w' AND c1.tag = 'c' "
      "  AND a1.yt > 0 AND b1.yt > 0 AND c1.yt > 0 "
      "  AND CASE WHEN b1.yt > 0 THEN b2.yt / b1.yt ELSE 0.0 END > "
      "      CASE WHEN a1.yt > 0 THEN a2.yt / a1.yt ELSE 0.0 END "
      "ORDER BY b1.did, b1.dcat LIMIT 10;",

      "SELECT * FROM "
      "  (SELECT AVG(l_extendedprice) b1a, COUNT(l_extendedprice) b1c, "
      "          COUNT(DISTINCT l_extendedprice) b1d "
      "   FROM lineitem WHERE l_quantity >= 1 AND l_quantity <= 5 "
      "     AND (l_extendedprice >= 10.0 OR l_discount <= 0.1)) t1, "
      "  (SELECT SUM(l_extendedprice) b2s, COUNT(l_quantity) b2c "
      "   FROM lineitem WHERE l_quantity >= 6 AND l_quantity <= 10 "
      "     AND (l_extendedprice >= 20.0 OR l_discount >= 0.0)) t2;",

      "SELECT COUNT(*) FROM ("
      "  SELECT d_id, d_cat, dd_yr FROM p_dim, p_f1, p_date "
      "  WHERE d_pk = f1_dim AND f1_dt = dd_sk AND dd_yr = 2001 "
      "  INTERSECT DISTINCT "
      "  SELECT d_id, d_cat, dd_yr FROM p_dim, p_f2, p_date "
      "  WHERE d_pk = f2_dim AND f2_dt = dd_sk AND dd_yr = 2001"
      ") AS sub;",

      "SELECT COUNT(*) FROM ("
      "  SELECT DISTINCT d_id, d_cat, dd_dt FROM p_dim, p_f1, p_date "
      "  WHERE d_pk = f1_dim AND f1_dt = dd_sk AND dd_yr = 2001 "
      "  INTERSECT DISTINCT "
      "  SELECT DISTINCT d_id, d_cat, dd_dt FROM p_dim, p_f2, p_date "
      "  WHERE d_pk = f2_dim AND f2_dt = dd_sk AND dd_yr = 2001"
      ") AS sub_d;",

      "SELECT COUNT(*) FROM ("
      "  SELECT DISTINCT d_id, d_cat, dd_dt FROM p_dim, p_f1, p_date "
      "  WHERE d_pk = f1_dim AND f1_dt = dd_sk AND dd_yr = 2001 "
      "  EXCEPT DISTINCT "
      "  SELECT DISTINCT d_id, d_cat, dd_dt FROM p_dim, p_f2, p_date "
      "  WHERE d_pk = f2_dim AND f2_dt = dd_sk AND dd_yr = 2001"
      ") AS sub_ex;",

      "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, "
      "       SUM(CASE WHEN n2.n_name = 'BRAZIL' "
      "                THEN l_extendedprice * (1.0 - l_discount) ELSE 0.0 END) "
      "/ "
      "       SUM(l_extendedprice * (1.0 - l_discount)) AS mkt_share "
      "FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, "
      "     region "
      "WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey "
      "  AND l_orderkey = o_orderkey AND o_custkey = c_custkey "
      "  AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey "
      "  AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey "
      "  AND o_orderdate >= DATE '1995-01-01' "
      "  AND o_orderdate <= DATE '1996-12-31' "
      "  AND p_type = 'ECONOMY ANODIZED STEEL' "
      "GROUP BY EXTRACT(YEAR FROM o_orderdate) ORDER BY o_year;",

      "SELECT l_orderkey, l_shipdate FROM lineitem "
      "WHERE l_suppkey >= 2 AND l_suppkey < 15 "
      "ORDER BY l_orderkey LIMIT 5;",

      "SELECT o_orderkey, o_orderpriority FROM orders "
      "WHERE o_orderpriority LIKE '%P%' AND o_custkey >= 0 "
      "ORDER BY o_orderpriority DESC LIMIT 5;",

      "SELECT COUNT(*) FROM ("
      "  SELECT d_id, d_cat, s1.f1_dt FROM p_dim, "
      "         (SELECT f1_dim, f1_dt FROM p_f1) s1 "
      "  WHERE d_pk = s1.f1_dim "
      "  EXCEPT DISTINCT "
      "  SELECT d_id, d_cat, s2.f2_dt FROM p_dim, "
      "         (SELECT f2_dim, f2_dt FROM p_f2) s2 "
      "  WHERE d_pk = s2.f2_dim"
      ") AS sub_q;",

      "SELECT d_cat, sc.f1_a "
      "FROM (SELECT f1_dim, AVG(f1_a) AS ave "
      "      FROM (SELECT f1_dim, f1_a FROM p_f1) AS sa "
      "      GROUP BY f1_dim) AS sb, "
      "     (SELECT f1_dim, f1_a FROM p_f1) AS sc, p_dim "
      "WHERE sb.f1_dim = sc.f1_dim AND sc.f1_a <= 1.5 * sb.ave "
      "  AND p_dim.d_pk = sc.f1_dim "
      "ORDER BY d_cat, sc.f1_a LIMIT 10;",

      "SELECT i_item_desc, w_warehouse_name, d1.d_week_seq, "
      "       SUM(CASE WHEN p_promo_sk IS NULL THEN 1 ELSE 0 END) no_promo, "
      "       SUM(CASE WHEN p_promo_sk IS NOT NULL THEN 1 ELSE 0 END) promo, "
      "       COUNT(*) total_cnt "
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
      "  AND inv_quantity_on_hand < cs_quantity "
      "  AND d3.d_date > d1.d_date + INTERVAL 5 DAY "
      "  AND hd_buy_potential = '>10000' "
      "  AND d1.d_year = 1999 "
      "  AND cd_marital_status = 'D' "
      "GROUP BY i_item_desc, w_warehouse_name, d1.d_week_seq "
      "ORDER BY total_cnt DESC, i_item_desc, w_warehouse_name, d1.d_week_seq "
      "LIMIT 20;",
  };

  for (bool zero_resident : {false, true}) {
    std::unique_ptr<ScopedEnvVar> tlcs_env;
    if (zero_resident) {
      tlcs_env =
          std::make_unique<ScopedEnvVar>("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
    }
    db = Database::Create(prefix).MoveValue();
    auto run_direct_rel = [&](const std::string& sql) {
      GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
      ASSERT_TRUE(parsed.ok) << sql << "\n" << parsed.error;
      ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<GoogleSqlAstNode>, ast,
                            GoogleSqlAstParser::Parse(parsed.ast));
      ASSIGN_OR_ASSERT_FAIL(
          std::unique_ptr<Statement>, stmt_u,
          GoogleSqlAstVisitor::Visit(*ast, parsed.source_sql));
      const auto* sel = dynamic_cast<const SelectStatement*>(stmt_u.get());
      ASSERT_NE(sel, nullptr);
      std::shared_ptr<Statement> owner(std::move(stmt_u));
      std::shared_ptr<const SelectStatement> stmt_sp(owner, sel);
      TransactionContext ro = db->BeginReadOnlyContext();
      RelationalExecutor rex(ro, stmt_sp);
      DataChunk chunk;
      while (rex.NextBatch(&chunk, 1024) > 0) {
      }
      ASSERT_SUCCESS(rex.GetStatus()) << sql;
      ASSERT_SUCCESS(ro.Abort());
    };
    for (const std::string& sql : queries) {
      run_direct_rel(sql);
    }
    if (zero_resident) {
      db->DeleteAll();
    } else {
      db->EmulateCrash();
      db.reset();
    }
  }
}

TEST(ExecutorCoverageTest, DmlConflictFkAndSelfRefCoverage) {
  const std::string prefix = "dml_fk_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  SqlEngine engine(*db);

  auto run_ok = [&](std::string_view sql) {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ctx, sql));
    (void)res.AffectedRows();
    ASSERT_SUCCESS(res.GetStatus()) << sql;
    ASSERT_SUCCESS(ctx.PreCommit());
  };
  auto run_err = [&](std::string_view sql) {
    TransactionContext ctx = db->BeginContext();
    StatusOr<QueryResult> res = engine.Execute(ctx, sql);
    bool failed = !res.HasValue();
    if (!failed) {
      QueryResult qr = res.MoveValue();
      (void)qr.AffectedRows();
      failed = !qr.GetStatus().ok();
    }
    EXPECT_TRUE(failed) << sql;
    ASSERT_SUCCESS(ctx.Abort());
  };

  run_ok("CREATE TABLE parent (k INT64 PRIMARY KEY, v INT64);");
  run_ok(
      "CREATE TABLE child (cid INT64 PRIMARY KEY, "
      "pid INT64 REFERENCES parent(k));");
  run_ok(
      "CREATE TABLE self_fk (id INT64 PRIMARY KEY, "
      "pid INT64 REFERENCES self_fk(id));");
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("comp_pk", {Column("a", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("b", ValueType::kVarChar,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("c", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  run_ok("CREATE TABLE no_pk (x INT64, y INT64);");

  run_ok("INSERT INTO parent VALUES (1, 10), (2, 20), (3, 30);");
  run_ok("INSERT INTO child VALUES (100, 1), (101, 2);");

  run_ok("INSERT OR REPLACE INTO parent VALUES (1, 11), (4, 40);");
  run_ok("INSERT OR UPDATE INTO parent VALUES (2, 22), (5, 50);");
  run_ok("INSERT OR IGNORE INTO parent VALUES (2, 99), (6, 60);");
  run_err("INSERT INTO parent VALUES (1, 12);");
  run_err("INSERT INTO child VALUES (102, 999);");

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, res,
        engine.Execute(ctx, "DELETE FROM child WHERE cid = 100;"));
    (void)res.AffectedRows();
    ASSERT_SUCCESS(res.GetStatus());
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, rep,
        engine.Execute(
            ctx, "INSERT OR REPLACE INTO parent VALUES (1, 19), (7, 70);"));
    (void)rep.AffectedRows();
    ASSERT_SUCCESS(rep.GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  run_ok("INSERT INTO self_fk VALUES (1, NULL), (2, 1), (3, 2);");
  run_ok("UPDATE self_fk SET pid = 1 WHERE id = 3;");
  run_ok("INSERT OR REPLACE INTO self_fk VALUES (3, 1);");
  run_err("INSERT INTO self_fk VALUES (4, 999);");
  run_err("UPDATE self_fk SET pid = 999 WHERE id = 2;");

  run_ok(
      "INSERT OR IGNORE INTO comp_pk VALUES (1, '\\x01prefix', 10), "
      "(2, 'alpha', 20), (2, 'alpha', 21);");
  run_ok(
      "INSERT OR REPLACE INTO comp_pk VALUES (1, '\\x01prefix', 99), "
      "(3, 'beta', 30);");
  run_ok(
      "INSERT OR UPDATE INTO comp_pk (a, b, c) VALUES (10, 'z', 5), "
      "(2, 'alpha', 22);");
  run_ok(
      "INSERT OR UPDATE INTO comp_pk (a, b, c) VALUES (9, 'dup', 1), "
      "(9, 'dup', 2);");
  run_err("INSERT INTO comp_pk VALUES (9, 'dup', 3);");
  run_err("INSERT OR IGNORE INTO no_pk VALUES (1, 2);");

  run_ok("INSERT OR UPDATE INTO parent (k, v) VALUES (1, 1);");
  run_ok("UPDATE parent SET v = v + 1 WHERE k IN (1, 2, 4, 5, 6);");
  run_err("UPDATE parent SET k = 99 WHERE k = 2;");

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, OperatorAndPipelineLoweringGapCoverage) {
  for (const JoinKind kind :
       {JoinKind::kInner, JoinKind::kSemi, JoinKind::kAnti,
        JoinKind::kNullAwareAnti, JoinKind::kLeftOuter, JoinKind::kRightOuter,
        JoinKind::kFullOuter, JoinKind::kMark, JoinKind::kSingle}) {
    EXPECT_FALSE(JoinKindName(kind).empty());
  }

  const std::string prefix = "op_pipe_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema comp_schema(
      "comp_t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
                 Column("d", ValueType::kDouble)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, comp_schema).GetStatus());
    ASSERT_SUCCESS(
        db->CreateIndex(ctx, "comp_t", IndexSchema("idx_ab", {0, 1})));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "comp_t", IndexSchema("idx_b", {1}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "comp_t"));
    for (int64_t k = 0; k < 8250; ++k) {
      Value bval = (k == 0 || k == 1) ? Value() : Value(k);
      Value dval =
          (k % 15 == 0) ? Value() : Value(static_cast<double>(k % 7) * 0.5);
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(k / 4), bval, dval})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "comp_t"));
    for (bool asc : {true, false}) {
      Expression filter = BinaryExpressionExp(
          ColumnValueExp("a"), BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(Value(int64_t{1})));
      SkipScanDistinct ssd(ro.txn_, tbl, tbl.GetIndex(0), std::vector<Value>{},
                           std::vector<Value>{}, asc, filter, comp_schema, 1);
      std::ostringstream os;
      ssd.Dump(os, 0);
      ssd.Explain(os, 0);
      EXPECT_FALSE(os.str().empty());
      DataChunk chunk;
      size_t total = 0;
      EXPECT_EQ(ssd.NextBatch(&chunk, 0), 0U);
      while (ssd.NextBatch(&chunk, 8) > 0) {
        total += chunk.Size();
      }
      EXPECT_EQ(ssd.GetStatus(), Status::kSuccess);
      EXPECT_GT(total, 0U);
    }
    {
      SkipScanDistinct uniq_null_ssd(ro.txn_, tbl, tbl.GetIndex(1), Value(),
                                     Value(), true, Expression{}, comp_schema,
                                     0);
      DataChunk chunk;
      size_t total = 0;
      while (uniq_null_ssd.NextBatch(&chunk, 32) > 0) {
        total += chunk.Size();
      }
      EXPECT_EQ(uniq_null_ssd.GetStatus(), Status::kSuccess);
      EXPECT_GE(total, 118U);
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "comp_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  SqlEngine engine(*db);
  for (const char* op : {"=", "!=", "<", "<=", ">", ">="}) {
    TransactionContext ro = db->BeginReadOnlyContext();
    std::string sql =
        std::string("SELECT COUNT(*) FROM comp_t WHERE d ") + op + " 1.5;";
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
    EXPECT_EQ(rows.size(), 1U);
    ASSERT_SUCCESS(ro.Abort());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, ins,
        engine.Execute(ctx, "INSERT INTO comp_t VALUES (99, 99999, 1.5);"));
    (void)ins.AffectedRows();
    ASSERT_SUCCESS(ins.GetStatus());
    for (const char* join_sql : {
             "SELECT t1.a, t2.b FROM comp_t t1 JOIN comp_t t2 ON t1.b = t2.b "
             "WHERE t1.a < 5;",
             "SELECT t1.a, t2.b FROM comp_t t1 LEFT JOIN comp_t t2 "
             "ON t1.b = t2.b AND t2.d > 0.5 WHERE t1.a < 5;",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ctx, join_sql));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
      (void)rows;
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, RelationalFastPathsPart2Coverage) {
  const std::string prefix = "rel_fast2_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("part", {Column("p_partkey", ValueType::kInt64),
                                        Column("p_type", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("nation", {Column("n_nationkey", ValueType::kInt64),
                                     Column("n_name", ValueType::kVarChar),
                                     Column("n_regionkey", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("region", {Column("r_regionkey", ValueType::kInt64),
                                     Column("r_name", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("supplier",
                                    {Column("s_suppkey", ValueType::kInt64),
                                     Column("s_name", ValueType::kVarChar),
                                     Column("s_nationkey", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("customer", {Column("c_custkey", ValueType::kInt64),
                                  Column("c_mktsegment", ValueType::kVarChar),
                                  Column("c_nationkey", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("orders", {Column("o_orderkey", ValueType::kInt64),
                                Column("o_custkey", ValueType::kInt64),
                                Column("o_orderstatus", ValueType::kVarChar),
                                Column("o_orderdate", ValueType::kDate),
                                Column("o_orderpriority", ValueType::kVarChar),
                                Column("o_shippriority", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("lineitem", {Column("l_orderkey", ValueType::kInt64),
                                  Column("l_partkey", ValueType::kInt64),
                                  Column("l_suppkey", ValueType::kInt64),
                                  Column("l_extendedprice", ValueType::kDouble),
                                  Column("l_discount", ValueType::kDouble),
                                  Column("l_quantity", ValueType::kInt64),
                                  Column("l_shipdate", ValueType::kDate),
                                  Column("l_commitdate", ValueType::kDate),
                                  Column("l_receiptdate", ValueType::kDate)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("p_dim", {Column("d_pk", ValueType::kInt64),
                                         Column("d_id", ValueType::kVarChar),
                                         Column("d_cat", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("p_f1", {Column("f1_dim", ValueType::kInt64),
                                        Column("f1_dt", ValueType::kInt64),
                                        Column("f1_a", ValueType::kDouble),
                                        Column("f1_b", ValueType::kDouble)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("p_f2", {Column("f2_dim", ValueType::kInt64),
                                        Column("f2_dt", ValueType::kInt64),
                                        Column("f2_a", ValueType::kDouble),
                                        Column("f2_b", ValueType::kDouble)}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, region, db->GetTable(ctx, "region"));
    ASSERT_TRUE(
        region.Insert(ctx.txn_, Row({Value(0), Value("AMERICA")})).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, part, db->GetTable(ctx, "part"));
    for (int64_t k = 0; k < 10; ++k) {
      ASSERT_TRUE(
          part.Insert(ctx.txn_,
                      Row({Value(k), Value(k % 2 == 0 ? "ECONOMY ANODIZED STEEL"
                                                      : "STANDARD BRASS")}))
              .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, nation, db->GetTable(ctx, "nation"));
    ASSERT_TRUE(
        nation.Insert(ctx.txn_, Row({Value(0), Value("JAPAN"), Value(0)}))
            .HasValue());
    ASSERT_TRUE(
        nation.Insert(ctx.txn_, Row({Value(1), Value("BRAZIL"), Value(0)}))
            .HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, supplier, db->GetTable(ctx, "supplier"));
    for (int64_t k = 0; k < 20; ++k) {
      ASSERT_TRUE(supplier
                      .Insert(ctx.txn_,
                              Row({Value(k), Value("Supp#" + std::to_string(k)),
                                   Value(k % 2)}))
                      .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, customer, db->GetTable(ctx, "customer"));
    for (int64_t k = 0; k < 20; ++k) {
      ASSERT_TRUE(customer
                      .Insert(ctx.txn_,
                              Row({Value(k), Value("BUILDING"), Value(k % 2)}))
                      .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, orders, db->GetTable(ctx, "orders"));
    for (int64_t k = 0; k < 120; ++k) {
      ASSERT_TRUE(
          orders
              .Insert(
                  ctx.txn_,
                  Row({Value(k), Value(k % 20), Value(k % 2 == 0 ? "F" : "O"),
                       Value::DateFromDays(9131 + (k % 400)),
                       Value("P" + std::to_string(k % 5)), Value(k % 3)}))
              .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, lineitem, db->GetTable(ctx, "lineitem"));
    for (int64_t k = 0; k < 360; ++k) {
      const int64_t ok = k % 120;
      const int64_t sk = ((k / 120) + ok) % 20;
      const int64_t cd = 9140 + (k % 50);
      const int64_t rd = (k < 120 && (ok % 3 == 0)) ? (cd + 5) : cd;
      ASSERT_TRUE(
          lineitem
              .Insert(ctx.txn_,
                      Row({Value(ok), Value(k % 10), Value(sk),
                           Value(100.0 + static_cast<double>(k % 30)),
                           Value(0.05 * static_cast<double>(k % 3)),
                           Value(1 + (k % 10)),
                           Value::DateFromDays(9145 + (k % 50)),
                           Value::DateFromDays(cd), Value::DateFromDays(rd)}))
              .HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, pdim, db->GetTable(ctx, "p_dim"));
    ASSIGN_OR_ASSERT_FAIL(Table, pf1, db->GetTable(ctx, "p_f1"));
    ASSIGN_OR_ASSERT_FAIL(Table, pf2, db->GetTable(ctx, "p_f2"));
    for (int64_t k = 0; k < 60; ++k) {
      ASSERT_TRUE(pdim.Insert(ctx.txn_,
                              Row({Value(k), Value("DIM_" + std::to_string(k)),
                                   Value("CAT_" + std::to_string(k % 6))}))
                      .HasValue());
      ASSERT_TRUE(pf1.Insert(ctx.txn_, Row({Value(k), Value(k % 5),
                                            Value(10.0 + k), Value(2.0)}))
                      .HasValue());
      if (k % 2 == 0) {
        ASSERT_TRUE(pf2.Insert(ctx.txn_, Row({Value(k), Value(k % 5),
                                              Value(20.0), Value(5.0)}))
                        .HasValue());
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Intentionally leave tables uncompacted first to test non-TLCS paths, then
  // run against a fresh RelationalExecutor.
  const std::vector<std::string> queries = {
      // TryPushGroupedCteJoins: LEFT JOIN & FULL OUTER JOIN & scalar agg.
      "WITH c1 AS (SELECT f1_dim AS k, SUM(f1_a) AS s1 FROM p_f1 GROUP BY "
      "f1_dim), "
      "c2 AS (SELECT f2_dim AS k, SUM(f2_a) AS s2 FROM p_f2 GROUP BY f2_dim) "
      "SELECT c1.k, c1.s1, COALESCE(c2.s2, 0.0) AS s2 "
      "FROM c1 LEFT JOIN c2 ON c1.k = c2.k "
      "WHERE c1.s1 > 0.0 AND (c2.s2 IS NULL OR c2.s2 > 5.0) "
      "ORDER BY c1.k DESC LIMIT 10;",

      "WITH c1 AS (SELECT f1_dim AS k, SUM(f1_a) AS s1 FROM p_f1 GROUP BY "
      "f1_dim), "
      "c2 AS (SELECT f2_dim AS k, SUM(f2_a) AS s2 FROM p_f2 GROUP BY f2_dim) "
      "SELECT COALESCE(c1.k, c2.k) AS kk, COALESCE(c1.s1, 0.0) + "
      "COALESCE(c2.s2, 0.0) "
      "FROM c1 FULL OUTER JOIN c2 ON c1.k = c2.k ORDER BY kk LIMIT 10;",

      "WITH c1 AS (SELECT f1_dim AS k, SUM(f1_a) AS s1 FROM p_f1 GROUP BY "
      "f1_dim), "
      "c2 AS (SELECT f2_dim AS k, SUM(f2_a) AS s2 FROM p_f2 GROUP BY f2_dim) "
      "SELECT COUNT(*), SUM(c1.s1), "
      "       SUM(CASE WHEN c2.s2 IS NOT NULL THEN 1 ELSE 0 END) "
      "FROM c1 LEFT JOIN c2 ON c1.k = c2.k;",

      // TryRestrictGroupedCteByPeerEquijoinDomain.
      "WITH g AS (SELECT f1_dim AS k, SUM(f1_a) AS s1 FROM p_f1 GROUP BY "
      "f1_dim) "
      "SELECT g.k, p_dim.d_cat, g.s1 FROM g JOIN p_dim ON g.k = p_dim.d_pk "
      "WHERE p_dim.d_pk < 10 ORDER BY g.k;",

      // TryExecuteMultiBucketScalarCrossJoin (3 numeric scalar buckets).
      "SELECT * FROM "
      "  (SELECT AVG(l_extendedprice) b1a, COUNT(l_extendedprice) b1c, "
      "COUNT(*) b1n "
      "   FROM lineitem WHERE l_quantity >= 1 AND l_quantity <= 3 "
      "     AND (l_extendedprice >= 100.0 OR l_discount <= 0.05)) t1, "
      "  (SELECT SUM(l_extendedprice) b2s, COUNT(l_quantity) b2c "
      "   FROM lineitem WHERE l_quantity >= 4 AND l_quantity <= 6 "
      "     AND (l_extendedprice >= 105.0 OR l_discount >= 0.05)) t2, "
      "  (SELECT AVG(l_discount) b3a, COUNT(l_quantity) b3c "
      "   FROM lineitem WHERE l_quantity >= 7 AND l_quantity <= 10 "
      "     AND (l_extendedprice >= 110.0 OR l_discount <= 0.1)) t3;",

      // TryExecuteDistinctWitnessPairCount variants (MIN/MAX HAVING + ASC).
      "SELECT s_name, COUNT(*) AS numwait "
      "FROM supplier, lineitem l1, orders, nation, "
      "     (SELECT l_orderkey AS dk1 FROM lineitem GROUP BY l_orderkey "
      "      HAVING MIN(l_suppkey) < MAX(l_suppkey)) d1, "
      "     (SELECT l_orderkey AS dk2 FROM lineitem "
      "      WHERE l_commitdate < l_receiptdate GROUP BY l_orderkey "
      "      HAVING MIN(l_suppkey) = MAX(l_suppkey)) d2 "
      "WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey "
      "  AND o_orderstatus = 'F' AND l1.l_commitdate < l1.l_receiptdate "
      "  AND s_nationkey = n_nationkey AND n_name = 'JAPAN' "
      "  AND d1.dk1 = o_orderkey AND d2.dk2 = o_orderkey "
      "GROUP BY s_name ORDER BY s_name ASC LIMIT 5;",

      // TryExecuteRetireWitnessExists with EXISTS (SELECT 1 ...) & DESC.
      "SELECT o_orderpriority, COUNT(*) AS order_count "
      "FROM orders "
      "WHERE o_orderdate >= DATE '1995-01-10' AND o_orderdate <= DATE "
      "'1995-06-10' "
      "  AND EXISTS (SELECT 1 FROM lineitem "
      "              WHERE l_orderkey = o_orderkey AND l_commitdate < "
      "l_receiptdate) "
      "GROUP BY o_orderpriority ORDER BY o_orderpriority DESC;",

      // TryExecuteMarketShareYearRoutes (uncompacted path).
      "SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, "
      "       SUM(CASE WHEN n2.n_name = 'BRAZIL' "
      "                THEN l_extendedprice * (1.0 - l_discount) ELSE 0.0 END) "
      "/ "
      "       SUM(l_extendedprice * (1.0 - l_discount)) AS mkt_share "
      "FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, "
      "region "
      "WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey "
      "  AND l_orderkey = o_orderkey AND o_custkey = c_custkey "
      "  AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey "
      "  AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey "
      "  AND o_orderdate >= DATE '1995-01-01' AND o_orderdate <= DATE "
      "'1996-12-31' "
      "  AND p_type = 'ECONOMY ANODIZED STEEL' "
      "GROUP BY EXTRACT(YEAR FROM o_orderdate) ORDER BY o_year;",

      // TryRestrictGroupedCteByPeerEquijoinDomain (two CTEs INNER JOIN).
      "WITH c1 AS (SELECT f1_dim AS k, SUM(f1_a) AS s1 FROM p_f1 GROUP BY "
      "f1_dim), "
      "c2 AS (SELECT f2_dim AS k, SUM(f2_a) AS s2 FROM p_f2 WHERE f2_a > 0.0 "
      "GROUP BY f2_dim) "
      "SELECT c1.k, c1.s1, c2.s2 FROM c1 INNER JOIN c2 ON c1.k = c2.k "
      "ORDER BY c1.k;",

      // TryExecutePartitionBandedOrderByLimit.
      "SELECT k, SUM(bv) OVER (PARTITION BY k) AS sv FROM ("
      "  SELECT COALESCE(a.k, b.k) AS k, b.v AS bv "
      "  FROM (SELECT f1_dim AS k, f1_a AS v FROM p_f1) a "
      "  FULL OUTER JOIN (SELECT f2_dim AS k, f2_a AS v FROM p_f2) b "
      "  ON a.k = b.k"
      ") sub ORDER BY k ASC LIMIT 10;",

      // TryExecuteRollupPartitionPrefixTopK (3-branch ROLLUP UNION ALL + RANK).
      "SELECT d_cat, d_pk, s, rk FROM ("
      "  SELECT d_cat, d_pk, s, "
      "         RANK() OVER (PARTITION BY d_cat ORDER BY s DESC) AS rk "
      "  FROM ("
      "    SELECT d_cat, CAST(d_pk AS INT64) AS d_pk, SUM(f1_a) AS s "
      "    FROM p_dim, p_f1 WHERE d_pk = f1_dim GROUP BY d_cat, d_pk "
      "    UNION ALL "
      "    SELECT d_cat, CAST(NULL AS INT64) AS d_pk, SUM(f1_a) AS s "
      "    FROM p_dim, p_f1 WHERE d_pk = f1_dim GROUP BY d_cat "
      "    UNION ALL "
      "    SELECT CAST(NULL AS STRING) AS d_cat, CAST(NULL AS INT64) AS d_pk, "
      "           SUM(f1_a) AS s "
      "    FROM p_dim, p_f1 WHERE d_pk = f1_dim"
      "  ) dw1"
      ") dw2 WHERE rk <= 3 ORDER BY d_cat LIMIT 10;",

      // InferStaticExprType branches via unreferenced subqueries in UNION.
      "SELECT COUNT(*) FROM ("
      "  SELECT u, ddiff, dadd, dv, md, eq, isn FROM ("
      "    SELECT -l_orderkey AS neg, CAST(l_partkey AS UINT64) AS u, "
      "           l_receiptdate - l_commitdate AS ddiff, "
      "           l_commitdate + 1 AS dadd, "
      "           l_orderkey / 2 AS dv, MOD(l_orderkey, 2) AS md, "
      "           (l_orderkey = 1) AS eq, (l_orderkey IS NULL) AS isn "
      "    FROM lineitem WHERE l_orderkey < 5"
      "  ) sub WHERE neg < 0 "
      "  UNION ALL "
      "  SELECT u, ddiff, dadd, dv, md, eq, isn FROM ("
      "    SELECT CAST(0 AS UINT64) AS u, 0 AS ddiff, DATE '1995-01-01' AS "
      "dadd, "
      "           0.0 AS dv, 0 AS md, 1 AS eq, 0 AS isn"
      "  ) empty_u WHERE 1 = 0"
      ") combined;",
  };

  for (const std::string& sql : queries) {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(parsed.ok) << sql << "\n" << parsed.error;
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<GoogleSqlAstNode>, ast,
                          GoogleSqlAstParser::Parse(parsed.ast));
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Statement>, stmt_u,
                          GoogleSqlAstVisitor::Visit(*ast, parsed.source_sql));
    const auto* sel = dynamic_cast<const SelectStatement*>(stmt_u.get());
    ASSERT_NE(sel, nullptr);
    std::shared_ptr<Statement> owner(std::move(stmt_u));
    std::shared_ptr<const SelectStatement> stmt_sp(owner, sel);
    TransactionContext ro = db->BeginReadOnlyContext();
    RelationalExecutor rex(ro, stmt_sp);
    DataChunk chunk;
    while (rex.NextBatch(&chunk, 1024) > 0) {
    }
    ASSERT_SUCCESS(rex.GetStatus()) << sql;
    ASSERT_SUCCESS(ro.Abort());
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, DirectLegacyAndFkSpillCoverage) {
  // 1. AggregationExecutor::NextGeneric with accumulator + typed mixed modes.
  {
    const Schema in_schema(
        "in",
        {Column("id", ValueType::kInt64), Column("s", ValueType::kVarChar),
         Column("d", ValueType::kDouble), Column("u", ValueType::kInt64)});
    std::vector<Row> rows{
        Row({Value(int64_t{1}), Value("a"), Value(1.5),
             Value(int64_t{3}).WithUnsigned()}),
        Row({Value(int64_t{2}), Value("b"),
             Value(std::numeric_limits<double>::quiet_NaN()),
             Value(int64_t{4}).WithUnsigned()}),
        Row({Value(int64_t{3}), Value("c"), Value(2.5),
             Value(int64_t{5}).WithUnsigned()}),
    };
    auto str_agg = std::make_shared<AggregateExpression>(
        AggregationType::kStringAgg, ColumnValueExp("s"), false);
    str_agg->SetSecondaryArg(ConstantValueExp(Value(",")));
    str_agg->SetInnerOrderBy(
        {WindowOrderTerm{.expression = ColumnValueExp("id"),
                         .ascending = true,
                         .nulls_first = std::nullopt}});
    str_agg->SetWhereFilter(BinaryExpressionExp(
        ColumnValueExp("id"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{1}))));

    auto arr_agg = std::make_shared<AggregateExpression>(
        AggregationType::kArrayAgg, ColumnValueExp("id"), false);
    auto hav_agg = std::make_shared<AggregateExpression>(
        AggregationType::kMin, ColumnValueExp("s"), false);
    hav_agg->SetHaving(AggregateHavingModifier::kMax, ColumnValueExp("id"));

    auto sum_u = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("u"), false);
    auto avg_filt = std::make_shared<AggregateExpression>(
        AggregationType::kAvg, ColumnValueExp("id"), false);
    avg_filt->SetWhereFilter(
        BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{100}))));
    auto min_d = std::make_shared<AggregateExpression>(
        AggregationType::kMin, ColumnValueExp("d"), false);
    auto max_d = std::make_shared<AggregateExpression>(
        AggregationType::kMax, ColumnValueExp("d"), false);
    auto bit_a = std::make_shared<AggregateExpression>(
        AggregationType::kBitAnd, ColumnValueExp("u"), false);
    auto bit_o = std::make_shared<AggregateExpression>(
        AggregationType::kBitOr, ColumnValueExp("u"), false);
    auto bit_x = std::make_shared<AggregateExpression>(
        AggregationType::kBitXor, ColumnValueExp("u"), false);
    auto log_a = std::make_shared<AggregateExpression>(
        AggregationType::kLogicalAnd, ColumnValueExp("id"), false);
    auto log_o = std::make_shared<AggregateExpression>(
        AggregationType::kLogicalOr, ColumnValueExp("id"), false);

    AggregationExecutor agg(
        std::make_shared<ValuesExecutor>(rows), in_schema,
        {NamedExpression("sa", str_agg), NamedExpression("aa", arr_agg),
         NamedExpression("ha", hav_agg), NamedExpression("su", sum_u),
         NamedExpression("af", avg_filt), NamedExpression("mn", min_d),
         NamedExpression("mx", max_d), NamedExpression("ba", bit_a),
         NamedExpression("bo", bit_o), NamedExpression("bx", bit_x),
         NamedExpression("la", log_a), NamedExpression("lo", log_o)},
        /*jit_threshold_rows=*/100000);
    DataChunk chunk;
    EXPECT_EQ(agg.NextBatch(&chunk, 10), 1U);
    ASSERT_SUCCESS(agg.GetStatus());
    const Row out = chunk.RowAt(0);
    EXPECT_EQ(out[0].value.varchar_value, "a,b,c");
    EXPECT_EQ(out[2].value.varchar_value, "c");
    EXPECT_TRUE(out[4].IsNull());
    EXPECT_TRUE(std::isnan(out[5].value.double_value));
    EXPECT_TRUE(std::isnan(out[6].value.double_value));
  }

  // 2. TopNExecutor WITH TIES (direct column key + computed key + offset > 0).
  {
    const Schema top_schema("t", {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kVarChar)});
    std::vector<Row> rows;
    rows.reserve(20);
    for (int64_t i = 0; i < 20; ++i) {
      rows.push_back(Row({Value(i / 4), Value("v" + std::to_string(i))}));
    }
    TopNExecutor topn_expr(
        std::make_shared<ValuesExecutor>(rows), top_schema,
        {TopNExecutor::Key{.expression = BinaryExpressionExp(
                               ColumnValueExp("k"), BinaryOperation::kAdd,
                               ConstantValueExp(Value(1))),
                           .ascending = true,
                           .nulls_first = std::nullopt,
                           .collation = Collation::kNone}},
        /*limit=*/3, /*offset=*/1, /*with_ties=*/true);
    std::ostringstream os;
    topn_expr.Dump(os, 0);
    EXPECT_NE(os.str().find("TopN"), std::string::npos);
    DataChunk chunk;
    size_t total = 0;
    while (topn_expr.NextBatch(&chunk, 10) > 0) {
      total += chunk.Size();
    }
    ASSERT_SUCCESS(topn_expr.GetStatus());
    EXPECT_EQ(total, 3U);
  }

  // 3. HashJoin::EmitSemiAnti (TupleAnti, 3-col 3VL fallback, NaN, spilled).
  {
    std::vector<Row> left_2{
        Row({Value(int64_t{1}), Value("a")}),
        Row({Value(int64_t{2}), Value("b")}),
        Row({Value(), Value("c")}),
    };
    std::vector<Row> right_2{
        Row({Value(int64_t{1}), Value("a")}),
        Row({Value(int64_t{9}), Value()}),
    };
    for (JoinKind jk :
         {JoinKind::kSemi, JoinKind::kAnti, JoinKind::kNullAwareAnti}) {
      HashJoin hj(std::make_shared<ValuesExecutor>(left_2), {0, 1},
                  std::make_shared<ValuesExecutor>(right_2), {0, 1},
                  HashJoinMode::kInMemory, jk, 1, 2, 2);
      DataChunk ch;
      while (hj.NextBatch(&ch, 16) > 0) {
      }
      ASSERT_SUCCESS(hj.GetStatus());
    }

    // Spilled right & left paths in EmitSemiAnti + 3-column 3VL fallback.
    std::vector<Row> big_left;
    std::vector<Row> big_right;
    for (int64_t i = 0; i < 60; ++i) {
      big_left.push_back(Row({Value(i), Value("s" + std::to_string(i)),
                              Value(static_cast<double>(i) * 1.0)}));
      big_right.push_back(
          Row({Value(i * 2), Value("s" + std::to_string(i * 2)),
               Value(i == 5 ? std::numeric_limits<double>::quiet_NaN()
                            : static_cast<double>(i) * 2.0)}));
    }
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(4096);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    {
      HashJoin hj_spill_1(std::make_shared<ValuesExecutor>(big_left), {0},
                          std::make_shared<ValuesExecutor>(big_right), {0},
                          HashJoinMode::kHybrid, JoinKind::kNullAwareAnti, 1, 3,
                          3, 4);
      DataChunk ch;
      while (hj_spill_1.NextBatch(&ch, 16) > 0) {
      }
      ASSERT_SUCCESS(hj_spill_1.GetStatus());

      HashJoin hj_spill_3(std::make_shared<ValuesExecutor>(big_left), {0, 1, 2},
                          std::make_shared<ValuesExecutor>(big_right),
                          {0, 1, 2}, HashJoinMode::kHybrid,
                          JoinKind::kNullAwareAnti, 1, 3, 3, 4);
      while (hj_spill_3.NextBatch(&ch, 16) > 0) {
      }
      ASSERT_SUCCESS(hj_spill_3.GetStatus());
    }
    ProcessMemoryBudget::Global().ResetTestKnobs();
  }

  // 4. ForeignKeyCounts spill + delta rebuild + lookup coverage.
  {
    ForeignKeyCounts::SetBudgetBytesForTest(4096);
    ForeignKeyCounts fk;
    for (int i = 0; i < 300; ++i) {
      std::string s(64, 'a');
      s += std::to_string(i);
      ASSERT_SUCCESS(fk.IncrementKey(Value(std::string(s))));
    }
    EXPECT_TRUE(fk.Spilled());
    for (int i = 0; i < 40; ++i) {
      std::string s(64, 'a');
      s += std::to_string(i);
      ASSERT_SUCCESS(fk.IncrementKey(Value(std::string(s))));
      ASSERT_SUCCESS(fk.DecrementKey(Value(std::string(s))));
    }
    std::string probe_s(64, 'a');
    probe_s += "10";
    ASSIGN_OR_ASSERT_FAIL(bool, found,
                          fk.Contains(Value(std::string(probe_s))));
    EXPECT_TRUE(found);
    ASSIGN_OR_ASSERT_FAIL(bool, missing, fk.Contains(Value("not_there")));
    EXPECT_FALSE(missing);
    ForeignKeyCounts::SetBudgetBytesForTest(0);
  }
}

TEST(ExecutorCoverageTest, ColumnarTopKParallelScanAndPipelineMixCoverage) {
  const std::string prefix = "col_topk_mix_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  SqlEngine engine(*db);

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("big_t", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("d", ValueType::kDouble),
                                    Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("idx_t", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("a", ValueType::kInt64),
                                    Column("b", ValueType::kInt64),
                                    Column("c", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "idx_t", IndexSchema("idx_a", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "idx_t", IndexSchema("idx_b", {2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, big_t, db->GetTable(ctx, "big_t"));
    for (int64_t i = 0; i < 8500; ++i) {
      Value sv =
          (i % 500 == 0)
              ? Value()
              : Value("k" + std::to_string(i % 20) + "_" + std::to_string(i));
      Value dv = (i % 700 == 0)
                     ? Value()
                     : Value(static_cast<double>((i * 13) % 1000) / 10.0);
      ASSERT_TRUE(big_t.Insert(ctx.txn_, Row({Value(i), dv, sv})).HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, idx_t, db->GetTable(ctx, "idx_t"));
    for (int64_t i = 0; i < 300; ++i) {
      ASSERT_TRUE(
          idx_t
              .Insert(ctx.txn_, Row({Value(i), Value(i % 10), Value(i % 6),
                                     Value("c" + std::to_string(i % 5))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "big_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 1. Direct ParallelScan over compacted big_t with compiled row filters.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, big_t, db->GetTable(ro, "big_t"));
    for (const Expression& pred : {
             BinaryExpressionExp(ColumnValueExp("d"),
                                 BinaryOperation::kGreaterThan,
                                 ConstantValueExp(Value(50.0))),
             BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                                 ConstantValueExp(Value("k1%"))),
             BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kNotLike,
                                 ConstantValueExp(Value("k1%"))),
             BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kEquals,
                                 ConstantValueExp(Value("k0_0"))),
         }) {
      ParallelScan pscan(ro.txn_, big_t, 2);
      auto conjuncts = SplitConjuncts(pred);
      auto filter =
          relational_detail::CompileScanFilter(conjuncts, big_t.GetSchema());
      auto prog =
          relational_detail::CompileWorkerFilter(filter, big_t.GetSchema());
      pscan.SetRowFilter(std::move(conjuncts), std::move(filter),
                         std::move(prog));
      int64_t cnt = 0;
      ASSIGN_OR_ASSERT_FAIL(bool, folded,
                            pscan.TryFoldLSTableBlocks(
                                2,
                                [&](size_t, const LSTablePageBlock&,
                                    const uint32_t*, size_t n) -> Status {
                                  cnt += static_cast<int64_t>(n);
                                  return Status::kSuccess;
                                },
                                nullptr));
      EXPECT_TRUE(folded);
      EXPECT_GE(cnt, 0);
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  // 2. Columnar Top-K cutoffs (VarChar + Double + NULLS LAST/FIRST + OFFSET).
  const std::vector<std::string> pipeline_sqls = {
      "SELECT s FROM big_t WHERE s != '' ORDER BY s ASC LIMIT 5;",
      "SELECT s FROM big_t WHERE s LIKE 'k1%' ORDER BY s DESC LIMIT 5;",
      "SELECT * FROM big_t WHERE s LIKE '%1%' ORDER BY id ASC LIMIT 5;",
      "SELECT id, s FROM big_t WHERE id != 1 AND s != 'none' ORDER BY s ASC "
      "LIMIT 5;",
      "SELECT d FROM big_t ORDER BY d ASC NULLS LAST LIMIT 5;",
      "SELECT d FROM big_t ORDER BY d DESC NULLS FIRST LIMIT 5 OFFSET 3;",
      "SELECT id, d FROM big_t ORDER BY d ASC LIMIT 5;",
      // Multi-index bitmap / covering scan paths.
      "SELECT a, b FROM idx_t WHERE a = 2 AND b = 2 ORDER BY a;",
      "SELECT DISTINCT a FROM idx_t ORDER BY a LIMIT 5;",
      // Window functions + recursive CTE.
      "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL "
      "SELECT n + 1 FROM r WHERE n < 6) SELECT * FROM r;",
      "SELECT a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY id), "
      "       SUM(b) OVER (PARTITION BY a ORDER BY id ROWS BETWEEN 1 PRECEDING "
      "AND 1 FOLLOWING) "
      "FROM idx_t WHERE a < 4 ORDER BY a, id LIMIT 10;",
  };
  for (const std::string& sql : pipeline_sqls) {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
    EXPECT_FALSE(rows.empty()) << sql;
    ASSERT_SUCCESS(ro.Abort());
  }

  for (const char* expr_sql : {
           "ABS(id - 5), CEIL(d + 0.1), FLOOR(d + 0.9), ROUND(d, 1), TRUNC(d, "
           "0), SQRT(ABS(d) + 1.0), CBRT(ABS(d) + 1.0), POWER(2.0, 3.0), "
           "EXP(1.0), LN(2.0), LOG(8.0, 2.0), LOG10(100.0), SIGN(id - 2)",
           "SIN(0.5), COS(0.5), TAN(0.5), ASIN(0.5), ACOS(0.5), ATAN(0.5), "
           "ATAN2(1.0, 2.0), SINH(0.5), COSH(0.5), TANH(0.5), DEGREES(1.0), "
           "RADIANS(180.0)",
           "IS_INF(d), IS_NAN(d), IEEE_DIVIDE(d, 2.0), SAFE_DIVIDE(id, 0), "
           "GREATEST(id, 2), LEAST(id, 2), MOD(id, 3), DIV(id + 5, 2)",
           "LENGTH(c), CHAR_LENGTH(c), BYTE_LENGTH(c), UPPER(c), LOWER(c), "
           "TRIM(CONCAT(' ', c, ' ')), LTRIM(CONCAT(' ', c)), "
           "RTRIM(CONCAT(c, ' ')), LPAD(c, 6, '0'), RPAD(c, 6, '0')",
           "REPEAT(c, 2), REVERSE(c), REPLACE(c, 'c', 'x'), SUBSTR(c, 1, 2), "
           "INSTR(c, '1'), STRPOS(c, '1'), LEFT(c, 1), RIGHT(c, 1), "
           "STARTS_WITH(c, 'c'), ENDS_WITH(c, '0'), CONTAINS_SUBSTR(c, 'c'), "
           "SPLIT(CONCAT(c, ',z'), ',')",
           "REGEXP_CONTAINS(c, 'c[0-9]'), REGEXP_EXTRACT(c, '(c)'), "
           "REGEXP_REPLACE(c, 'c', 'd'), SOUNDEX(c), ASCII(c), CHR(65)",
           "DATE_ADD(DATE '2020-01-15', INTERVAL 3 DAY), "
           "DATE_SUB(DATE '2020-01-15', INTERVAL 3 DAY), "
           "DATE_DIFF(DATE '2020-01-20', DATE '2020-01-15', DAY), "
           "DATE_TRUNC(DATE '2020-01-15', MONTH), LAST_DAY(DATE '2020-01-15'), "
           "FORMAT_DATE('%Y-%m-%d', DATE '2020-01-15'), "
           "PARSE_DATE('%Y-%m-%d', '2020-01-15'), "
           "UNIX_DATE(DATE '2020-01-15'), DATE_FROM_UNIX_DATE(18276)",
           "ARRAY_LENGTH(GENERATE_ARRAY(1, 5)), "
           "ARRAY_TO_STRING(ARRAY_REVERSE([1, 2, 3]), ','), COALESCE(NULL, c), "
           "IF(id > 0, 'y', 'n'), IFNULL(NULL, 7), NULLIF(id, 999), "
           "TYPEOF(id), TO_JSON_STRING(c)",
       }) {
    const std::string sql =
        std::string("SELECT ") + expr_sql +
        " FROM (SELECT id, CAST(id AS FLOAT64) + 0.5 AS d, c FROM idx_t "
        "WHERE id < 2) t;";
    TransactionContext ro = db->BeginReadOnlyContext();
    StatusOr<QueryResult> res_or = engine.Execute(ro, sql);
    if (res_or.HasValue()) {
      QueryResult res = res_or.MoveValue();
      (void)res.Collect();
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  // 3. Prepare for bitmap/index scan + legacy fallback exercise.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(
        Executor, prep,
        engine.Prepare(ro, "SELECT a, b FROM idx_t WHERE a = 2 AND b = 2;"));
    DataChunk ch;
    size_t n = 0;
    while (prep->NextBatch(&ch, 64) > 0) {
      n += ch.Size();
    }
    ASSERT_SUCCESS(prep->GetStatus());
    EXPECT_GT(n, 0U);
    ASSERT_SUCCESS(ro.Abort());
  }

  {
    ScopedEnvVar legacy_env("TINYLAMB_EXEC_ENGINE", "legacy");
    for (const char* sql : {
             "SELECT a, COUNT(*) FROM idx_t GROUP BY a ORDER BY a DESC LIMIT 3 "
             "WITH TIES;",
             "SELECT DISTINCT a FROM idx_t WHERE b IN (1, 2) ORDER BY a;",
             "SELECT COUNT(*) FROM idx_t WHERE a NOT IN (SELECT b FROM idx_t "
             "WHERE b = 99);",
             "SELECT a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY id) FROM "
             "idx_t WHERE a < 3;",
         }) {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
      EXPECT_FALSE(rows.empty()) << sql;
      ASSERT_SUCCESS(ro.Abort());
    }
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, LargeStatsFastPathsAndParallelScanCoverage) {
  auto db_or = Database::Create("exec_cov_stats_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  SqlEngine engine(*db);

  {
    TransactionContext setup = db->BeginContext();
    for (const char* ddl : {
             "CREATE TABLE ls_dim (d_pk INT64 PRIMARY KEY, d_cat STRING, "
             "d_tag STRING, d_num INT64);",
             "CREATE TABLE ls_fact (id INT64 PRIMARY KEY, fk INT64, "
             "fk2 INT64, f1 INT64, f2 INT64, f4 INT64, f8 INT64, val DOUBLE);",
             "CREATE TABLE ls_fact2 (id INT64 PRIMARY KEY, fk INT64, "
             "v STRING);",
             "CREATE TABLE ls_raw (f1 INT64 NOT NULL, f2 INT64 NOT NULL, "
             "f4 INT64 NOT NULL, f8 INT64 NOT NULL);",
         }) {
      auto res = engine.Execute(setup, ddl);
      ASSERT_EQ(res.GetStatus(), Status::kSuccess) << ddl << engine.LastError();
      (void)res.Value().AffectedRows();
    }

    std::string dim_sql = "INSERT INTO ls_dim VALUES ";
    for (int i = 0; i < 30; ++i) {
      if (i > 0) {
        dim_sql += ", ";
      }
      dim_sql += "(" + std::to_string(i) + ", 'CAT_" + std::to_string(i % 6) +
                 "', 'TAG_" + std::to_string(i % 3) + "', " +
                 std::to_string(i * 10) + ")";
    }
    dim_sql += ";";

    std::string fact_sql = "INSERT INTO ls_fact VALUES ";
    std::string fact2_sql = "INSERT INTO ls_fact2 VALUES ";
    for (int i = 0; i < 120; ++i) {
      if (i > 0) {
        fact_sql += ", ";
        fact2_sql += ", ";
      }
      int64_t f8v = (i == 0) ? -10
                             : (i == 119 ? (int64_t{1} << 45)
                                         : static_cast<int64_t>(i) * 100);
      fact_sql += "(" + std::to_string(i) + ", " + std::to_string(i % 15) +
                  ", " + std::to_string((i % 10) + 10) + ", " +
                  std::to_string(i % 20) + ", " +
                  std::to_string((i % 20) * 200) + ", " +
                  std::to_string((i % 20) * 10000) + ", " +
                  std::to_string(f8v) + ", " + std::to_string(10.0 + i) + ")";
      fact2_sql += "(" + std::to_string(i) + ", " + std::to_string(i % 15) +
                   ", 'CAT_" + std::to_string(i % 4) + "')";
    }
    fact_sql += ";";
    fact2_sql += ";";
    for (const std::string& q : {dim_sql, fact_sql, fact2_sql}) {
      auto res = engine.Execute(setup, q);
      ASSERT_EQ(res.GetStatus(), Status::kSuccess) << engine.LastError();
      (void)res.Value().AffectedRows();
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  // Insert 200 rows into uncompacted ls_raw and exercise ParallelScan
  // TryFoldLSTableBlocks FOR-1/2/4 and 8-byte int_cells filters.
  {
    TransactionContext rctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, raw_tbl, db->GetTable(rctx, "ls_raw"));
    for (int64_t i = 0; i < 200; ++i) {
      const int64_t f8v =
          (i == 0) ? -10 : (i == 199 ? (int64_t{1} << 45) : i * 100);
      ASSERT_TRUE(
          raw_tbl
              .Insert(rctx.txn_, Row({Value(i % 20), Value((i % 20) * 200),
                                      Value((i % 20) * 10000), Value(f8v)}))
              .HasValue());
    }
    ASSERT_SUCCESS(rctx.PreCommit());

    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, raw_ro, db->GetTable(ro, "ls_raw"));
    const Schema& rs = raw_ro.GetSchema();
    const std::vector<Expression> preds = {
        BinaryExpressionExp(ColumnValueExp("f1"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{5}))),
        BinaryExpressionExp(ColumnValueExp("f1"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{999}))),
        BinaryExpressionExp(ColumnValueExp("f2"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{600}))),
        BinaryExpressionExp(ColumnValueExp("f2"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{999999}))),
        BinaryExpressionExp(ColumnValueExp("f4"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{50000}))),
        BinaryExpressionExp(ColumnValueExp("f4"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{9999999}))),
        BinaryExpressionExp(ColumnValueExp("f8"), BinaryOperation::kNotEquals,
                            ConstantValueExp(Value(int64_t{5}))),
        BinaryExpressionExp(ColumnValueExp("f8"), BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{500}))),
        BinaryExpressionExp(ColumnValueExp("f8"),
                            BinaryOperation::kLessThanEquals,
                            ConstantValueExp(Value(int64_t{500}))),
        BinaryExpressionExp(ColumnValueExp("f8"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{500}))),
        BinaryExpressionExp(ColumnValueExp("f8"),
                            BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(int64_t{500}))),
    };
    for (const Expression& p : preds) {
      ParallelScan pscan(ro.txn_, raw_ro);
      pscan.SetRowFilter({p}, relational_detail::CompileScanFilter({p}, rs),
                         {});
      std::atomic<size_t> matched{0};
      auto fold_or = pscan.TryFoldLSTableBlocks(
          1,
          [&](size_t /*w*/, const LSTablePageBlock& /*blk*/,
              const uint32_t* rows_idx, size_t n) -> Status {
            (void)rows_idx;
            matched.fetch_add(n, std::memory_order_relaxed);
            return Status::kSuccess;
          });
      ASSERT_EQ(fold_or.GetStatus(), Status::kSuccess);
      EXPECT_TRUE(fold_or.Value());
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  // Compact TLCS so FOR 1/2/4-byte & 8-byte int_cells filters in
  // parallel_scan.cpp execute, and refresh stats.
  {
    TransactionContext cctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "ls_dim"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "ls_fact"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "ls_fact2"));
    ASSERT_SUCCESS(cctx.PreCommit());
  }

  // Refresh statistics first so row_count_ > 0, then scale ls_fact/ls_fact2 to
  // 6M rows so large-table fast paths fire cleanly.
  {
    TransactionContext sctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(sctx, "ls_dim"));
    ASSERT_SUCCESS(db->RefreshStatistics(sctx, "ls_fact"));
    ASSERT_SUCCESS(db->RefreshStatistics(sctx, "ls_fact2"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, ts_f,
                          db->GetStatistics(sctx, "ls_fact"));
    TableStatistics ts_f_big = ts_f.ScaleToRows(6000000);
    ASSERT_EQ(ts_f_big.Rows(), 6000000U);
    ASSERT_SUCCESS(db->UpdateStatistics(sctx, "ls_fact", ts_f_big));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, ts_f2,
                          db->GetStatistics(sctx, "ls_fact2"));
    TableStatistics ts_f2_big = ts_f2.ScaleToRows(6000000);
    ASSERT_EQ(ts_f2_big.Rows(), 6000000U);
    ASSERT_SUCCESS(db->UpdateStatistics(sctx, "ls_fact2", ts_f2_big));
    ASSERT_SUCCESS(sctx.PreCommit());
  }

  const std::vector<std::string> queries = {
      // ParallelScan single FOR1/FOR2/FOR4 & 8-byte int_cells filters.
      "SELECT COUNT(*) FROM ls_fact WHERE f1 = 5;",
      "SELECT COUNT(*) FROM ls_fact WHERE f1 = 999;",
      "SELECT COUNT(*) FROM ls_fact WHERE f2 = 600;",
      "SELECT COUNT(*) FROM ls_fact WHERE f2 = 999999;",
      "SELECT COUNT(*) FROM ls_fact WHERE f4 = 50000;",
      "SELECT COUNT(*) FROM ls_fact WHERE f4 = 9999999;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 != 5;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 < 500;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 <= 500;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 > 500;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 >= 500;",

      // INTERSECT Dim-Key Semifilter (relational.cpp:2251-2581).
      "SELECT d.d_num, d.d_pk FROM ls_dim d JOIN ls_fact f ON d.d_pk = f.fk "
      "WHERE f.val < 40.0 "
      "INTERSECT DISTINCT "
      "SELECT d.d_num, d.d_pk FROM ls_dim d JOIN ls_fact f ON d.d_pk = f.fk2 "
      "WHERE f.val < 200.0;",

      // RollupPartitionPrefixTopK (3-branch ROLLUP UNION ALL + NULLS FIRST &
      // DESC
      // LIMIT 3).
      "SELECT cat, tag, s, rk FROM ("
      "  SELECT cat, tag, s, "
      "         RANK() OVER (PARTITION BY cat ORDER BY s DESC) AS rk "
      "  FROM ("
      "    SELECT d.d_cat AS cat, d.d_tag AS tag, SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk "
      "    GROUP BY d.d_cat, d.d_tag "
      "    UNION ALL "
      "    SELECT d.d_cat AS cat, CAST(NULL AS STRING) AS tag, SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk GROUP BY d.d_cat "
      "    UNION ALL "
      "    SELECT CAST(NULL AS STRING) AS cat, CAST(NULL AS STRING) AS tag, "
      "           SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk"
      "  ) dw1"
      ") dw2 ORDER BY cat NULLS FIRST LIMIT 3;",

      "SELECT cat, tag, s, rk FROM ("
      "  SELECT cat, tag, s, "
      "         RANK() OVER (PARTITION BY cat ORDER BY s DESC) AS rk "
      "  FROM ("
      "    SELECT d.d_cat AS cat, d.d_tag AS tag, SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk "
      "    GROUP BY d.d_cat, d.d_tag "
      "    UNION ALL "
      "    SELECT d.d_cat AS cat, CAST(NULL AS STRING) AS tag, SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk GROUP BY d.d_cat "
      "    UNION ALL "
      "    SELECT CAST(NULL AS STRING) AS cat, CAST(NULL AS STRING) AS tag, "
      "           SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk"
      "  ) dw1"
      ") dw2 ORDER BY cat DESC NULLS LAST LIMIT 3;",

      // UnionAllOrderLimitBand over >= 100k grouped branches.
      "SELECT COALESCE(a.k, b.k) AS k, SUM(b.c) OVER (PARTITION BY "
      "COALESCE(a.k, b.k)) AS s FROM "
      "(SELECT fk AS k, COUNT(*) AS c FROM ls_fact GROUP BY fk) a "
      "FULL OUTER JOIN "
      "(SELECT fk AS k, COUNT(*) AS c FROM ls_fact2 GROUP BY fk) b "
      "ON a.k = b.k ORDER BY k LIMIT 3;",

      // Multi-column non-dispatch MultiBucketScalarCrossJoin
      // (use_dispatch=false).
      "SELECT * FROM "
      "  (SELECT AVG(val) a1, COUNT(*) c1 FROM ls_fact "
      "   WHERE f1 >= 1 AND f1 <= 10 AND (f2 >= 0 OR f4 >= 0)) b1, "
      "  (SELECT SUM(val) s2, COUNT(f1) c2 FROM ls_fact "
      "   WHERE f2 >= 0 AND f2 <= 1000 AND (f1 >= 0 OR f4 >= 0)) b2;",

      // VarChar Peer Equijoin Domain Restriction.
      "WITH g AS (SELECT v AS k, COUNT(*) AS c FROM ls_fact2 GROUP BY v) "
      "SELECT g.k, d.d_tag, g.c FROM g JOIN ls_dim d ON g.k = d.d_cat "
      "WHERE d.d_tag = 'TAG_0' ORDER BY g.k;",
  };

  {
    engine.SetForceRelationalFallback(true);
    for (const std::string& sql : queries) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res = engine.Execute(ro, sql);
      ASSERT_EQ(res.GetStatus(), Status::kSuccess) << sql << engine.LastError();
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Value().Collect());
      (void)rows;
      ASSERT_SUCCESS(ro.Abort());
    }
    engine.SetForceRelationalFallback(false);
  }

  // Legacy HashJoin JoinKind::kMark under spill (with NULL probe & NULL
  // build keys).
  {
    ScopedEnvVar legacy_env("TINYLAMB_EXEC_ENGINE", "legacy");
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(8192);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    TransactionContext ro = db->BeginReadOnlyContext();
    auto res = engine.Execute(
        ro,
        "SELECT x.k, x.k IN (SELECT CASE WHEN id = 0 THEN NULL ELSE fk END "
        "FROM ls_fact2) AS m "
        "FROM (SELECT CASE WHEN id = 0 THEN NULL ELSE MOD(id, 20) END AS k "
        "FROM ls_fact) x;");
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << engine.LastError();
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Value().Collect());
    EXPECT_EQ(rows.size(), 120U);
    ASSERT_SUCCESS(ro.Abort());
    ProcessMemoryBudget::Global().ResetTestKnobs();
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, DirectExecutorsAndPipelineLoweringCoverage) {
  auto db_or = Database::Create("exec_cov_pl_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  const Schema ls(
      "pl_l", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("v", ValueType::kVarChar)});
  const Schema rs(
      "pl_r", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("r", ValueType::kInt64)});

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, ls).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(ctx, rs).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_l", IndexSchema("idx_lk", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_l",
        IndexSchema("idx_lv", {2}, {0, 1}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_l", IndexSchema("idx_lid", {0}, {1, 2}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_r", IndexSchema("idx_rk", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_r", IndexSchema("idx_rid", {0}, {1, 2}, IndexMode::kUnique)));

    ASSIGN_OR_ASSERT_FAIL(Table, tl, db->GetTable(ctx, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, db->GetTable(ctx, "pl_r"));
    for (int64_t i = 0; i < 12; ++i) {
      ASSERT_TRUE(tl.Insert(ctx.txn_, Row({Value(i), Value(i % 4),
                                           Value("v" + std::to_string(i % 3))}))
                      .HasValue());
      ASSERT_TRUE(
          tr.Insert(ctx.txn_, Row({Value(i), Value(i % 5), Value(i * 10)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto run_plan = [&](TransactionContext& txn, const Plan& p,
                      const PipelineLoweringOptions& opts = {}) -> size_t {
    auto exec_or = PipelineLowering::LowerToExecutor(p, txn, opts);
    EXPECT_EQ(exec_or.GetStatus(), Status::kSuccess) << p->ToString();
    if (!exec_or.HasValue()) {
      return 0;
    }
    Executor ex = exec_or.MoveValue();
    std::ostringstream oss;
    ex->Dump(oss, 0);
    ex->Explain(oss, 0);
    DataChunk dc;
    size_t rows = 0;
    while (ex->NextBatch(&dc, 64) > 0) {
      rows += dc.Size();
    }
    EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
    return rows;
  };

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tl, db->GetTable(ro, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, db->GetTable(ro, "pl_r"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, tsl, db->GetStatistics(ro, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, tsr, db->GetStatistics(ro, "pl_r"));

    auto fsl = std::make_shared<FullScanPlan>(tl, tsl);
    auto fsr = std::make_shared<FullScanPlan>(tr, tsr);

    // IncrementalSortPlan + SetOperationPlan (empty & ordered children).
    auto sort_k = std::make_shared<SortPlan>(
        fsl, std::vector<SortKey>{SortKey{.expression = ColumnValueExp("k"),
                                          .ascending = true,
                                          .nulls_first = std::nullopt,
                                          .collation = Collation::kNone}});
    auto inc_sort = std::make_shared<IncrementalSortPlan>(
        sort_k,
        std::vector<SortKey>{SortKey{.expression = ColumnValueExp("k"),
                                     .ascending = true,
                                     .nulls_first = std::nullopt,
                                     .collation = Collation::kNone}},
        std::vector<SortKey>{SortKey{.expression = ColumnValueExp("id"),
                                     .ascending = false,
                                     .nulls_first = std::nullopt,
                                     .collation = Collation::kNone}});
    EXPECT_EQ(run_plan(ro, inc_sort), 12U);

    auto empty_setop = std::make_shared<SetOperationPlan>(
        std::vector<Plan>{}, SetOperationKind::kUnionAll);
    EXPECT_EQ(run_plan(ro, empty_setop), 0U);

    auto ord_l = std::make_shared<IndexScanPlan>(
        tl, tl.GetIndex(0), tsl, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("k")});
    auto ord_l2 = std::make_shared<IndexScanPlan>(
        tl, tl.GetIndex(0), tsl, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("k")});
    auto ordered_union = std::make_shared<SetOperationPlan>(
        std::vector<Plan>{ord_l, ord_l2}, SetOperationKind::kUnionAll,
        std::vector<SortKey>{SortKey{.expression = ColumnValueExp("k"),
                                     .ascending = true,
                                     .nulls_first = std::nullopt,
                                     .collation = Collation::kNone}});
    EXPECT_EQ(run_plan(ro, ordered_union), 24U);

    // MultiIndexCoveringScanPlan & BitmapScanPlan (AND / OR).
    std::vector<BitmapIndexRange> m_ranges{
        BitmapIndexRange{.index = &tl.GetIndex(1),
                         .begin_key = {Value("v0")},
                         .end_key = {Value("v2")}},
        BitmapIndexRange{.index = &tl.GetIndex(2),
                         .begin_key = {Value(int64_t{0})},
                         .end_key = {Value(int64_t{10})}},
    };
    auto mcov = std::make_shared<MultiIndexCoveringScanPlan>(
        tl, tsl, m_ranges, Expression{}, 12, 12);
    EXPECT_GT(run_plan(ro, mcov), 0U);

    for (BitmapCombine comb : {BitmapCombine::kAnd, BitmapCombine::kOr}) {
      auto bscan = std::make_shared<BitmapScanPlan>(tl, tsl, m_ranges, comb,
                                                    Expression{}, 12, 12);
      EXPECT_GT(run_plan(ro, bscan), 0U);
    }

    // MergeJoinPlan & BandJoinPlan & ZigZagJoinPlan &
    // LateMaterializationJoinPlan.
    auto ord_r = std::make_shared<IndexScanPlan>(
        tr, tr.GetIndex(0), tsr, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("k")});
    auto mjoin = std::make_shared<MergeJoinPlan>(
        ord_l, std::vector<ColumnName>{ColumnName("pl_l", "k")}, ord_r,
        std::vector<ColumnName>{ColumnName("pl_r", "k")}, JoinKind::kInner);
    EXPECT_GT(run_plan(ro, mjoin), 0U);

    auto bjoin = std::make_shared<BandJoinPlan>(
        ord_l, std::vector<ColumnName>{ColumnName("pl_l", "k")}, ord_r,
        std::vector<ColumnName>{ColumnName("pl_r", "k")}, JoinKind::kInner,
        BinaryOperation::kLessThanEquals,
        BinaryExpressionExp(ColumnValueExp("pl_l.k"),
                            BinaryOperation::kLessThanEquals,
                            ColumnValueExp("pl_r.k")));
    EXPECT_GT(run_plan(ro, bjoin), 0U);

    auto ord_lid = std::make_shared<IndexScanPlan>(
        tl, tl.GetIndex(2), tsl, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("id")});
    auto ord_rid = std::make_shared<IndexScanPlan>(
        tr, tr.GetIndex(1), tsr, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("id")});
    const Expression zz_pred =
        BinaryExpressionExp(ColumnValueExp("pl_l.id"), BinaryOperation::kEquals,
                            ColumnValueExp("pl_r.id"));
    auto zz = std::make_shared<ZigZagJoinPlan>(
        ord_lid, ColumnName("id"), ord_rid, ColumnName("id"),
        BinaryOperation::kEquals, zz_pred);
    EXPECT_EQ(run_plan(ro, zz), 12U);

    auto lmj = std::make_shared<LateMaterializationJoinPlan>(
        fsl, std::vector<ColumnName>{ColumnName("id")}, tr, tr.GetIndex(1),
        std::vector<ColumnName>{ColumnName("id")}, tsr, Expression{}, Schema{},
        std::vector<slot_t>{0, 1, 2});
    EXPECT_EQ(run_plan(ro, lmj), 12U);

    // ProductPlan with LookupSeek clean + ApplyPlan.
    auto lk_prod = std::make_shared<ProductPlan>(
        fsl, std::vector<ColumnName>{ColumnName("k")}, tr, tr.GetIndex(0),
        std::vector<ColumnName>{ColumnName("k")}, tsr);
    EXPECT_GT(run_plan(ro, lk_prod), 0U);

    auto apply_p = std::make_shared<ApplyPlan>(
        fsl, fsr,
        BinaryExpressionExp(ColumnValueExp("pl_l.k"), BinaryOperation::kEquals,
                            ColumnValueExp("pl_r.k")),
        JoinKind::kInner);
    EXPECT_GT(run_plan(ro, apply_p), 0U);

    // PipelineLoweringOptions (post_distinct, post_sort, post_limit,
    // post_projection, custom hook, keep_plan_explain_text).
    PipelineLoweringOptions opts;
    opts.apply_post_distinct = true;
    opts.post_distinct_key_cols = {0};
    opts.post_sort_keys = {
        OocSortSink::KeySpec{.expression = ColumnValueExp("id"),
                             .ascending = true,
                             .nulls_first = std::nullopt,
                             .collation = Collation::kNone,
                             .column_slot = std::nullopt}};
    opts.post_limit = 5;
    opts.post_offset = 1;
    opts.keep_plan_explain_text = true;
    opts.custom_plan_lowerer =
        [](const Plan& /*pl*/, TransactionContext& /*tx*/, PipelineGraph* /*g*/,
           LoweredStream* /*o*/) -> StatusOr<bool> { return false; };
    EXPECT_EQ(run_plan(ro, fsl, opts), 5U);

    PipelineLoweringOptions hook_hit;
    hook_hit.custom_plan_lowerer =
        [&](const Plan& pl, TransactionContext& /*tx*/, PipelineGraph* /*g*/,
            LoweredStream* o) -> StatusOr<bool> {
      o->source = std::make_shared<StreamingExecutorSource>(
          std::make_shared<ConstantExecutor>(std::vector<Row>{
              Row({Value(int64_t{1}), Value(int64_t{2}), Value("x")})}),
          "Hook");
      o->schema = pl->GetSchema();
      return true;
    };
    EXPECT_EQ(run_plan(ro, fsl, hook_hit), 1U);
    ASSERT_SUCCESS(ro.Abort());
  }

  // Dirty transaction makes index keys potentially stale -> triggers
  // PipelineLowering fallback paths for ProductPlan lookup, LMJ, ZigZag.
  {
    TransactionContext dirty = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tl, db->GetTable(dirty, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, db->GetTable(dirty, "pl_r"));
    ASSERT_TRUE(tr.Insert(dirty.txn_, Row({Value(99), Value(1), Value(990)}))
                    .HasValue());
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, tsl,
                          db->GetStatistics(dirty, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, tsr,
                          db->GetStatistics(dirty, "pl_r"));

    auto fsl = std::make_shared<FullScanPlan>(tl, tsl);
    auto ord_lid = std::make_shared<IndexScanPlan>(
        tl, tl.GetIndex(2), tsl, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("id")});
    auto ord_rid = std::make_shared<IndexScanPlan>(
        tr, tr.GetIndex(1), tsr, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("id")});
    const Expression zz_pred =
        BinaryExpressionExp(ColumnValueExp("pl_l.id"), BinaryOperation::kEquals,
                            ColumnValueExp("pl_r.id"));
    auto zz = std::make_shared<ZigZagJoinPlan>(
        ord_lid, ColumnName("id"), ord_rid, ColumnName("id"),
        BinaryOperation::kEquals, zz_pred);
    EXPECT_EQ(run_plan(dirty, zz), 12U);

    auto lmj = std::make_shared<LateMaterializationJoinPlan>(
        fsl, std::vector<ColumnName>{ColumnName("id")}, tr, tr.GetIndex(1),
        std::vector<ColumnName>{ColumnName("id")}, tsr, Expression{}, Schema{},
        std::vector<slot_t>{0, 1, 2});
    EXPECT_EQ(run_plan(dirty, lmj), 12U);

    auto lk_prod = std::make_shared<ProductPlan>(
        fsl, std::vector<ColumnName>{ColumnName("k")}, tr, tr.GetIndex(0),
        std::vector<ColumnName>{ColumnName("k")}, tsr);
    EXPECT_GT(run_plan(dirty, lk_prod), 0U);
    ASSERT_SUCCESS(dirty.Abort());
  }

  // ForeignKeyCounts two-level directory spill + RebuildWithDeltas + Lookup.
  {
    struct BudgetGuard {
      BudgetGuard() = default;
      BudgetGuard(const BudgetGuard&) = delete;
      BudgetGuard& operator=(const BudgetGuard&) = delete;
      BudgetGuard(BudgetGuard&&) = delete;
      BudgetGuard& operator=(BudgetGuard&&) = delete;
      ~BudgetGuard() { ForeignKeyCounts::SetBudgetBytesForTest(0); }
    } bg;
    ForeignKeyCounts::SetBudgetBytesForTest(4ULL << 20);
    ForeignKeyCounts fk;
    const std::string big_prefix(2500, 'f');
    for (int i = 0; i < 300; ++i) {
      ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + std::to_string(i))));
    }
    ForeignKeyCounts::SetBudgetBytesForTest(2048);
    ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + "300")));
    for (int i = 0; i <= 300; i += 20) {
      auto has_or = fk.Contains(Value(big_prefix + std::to_string(i)));
      ASSERT_EQ(has_or.GetStatus(), Status::kSuccess);
      EXPECT_TRUE(has_or.Value());
    }
    for (int i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + std::to_string(i))));
      ASSERT_SUCCESS(fk.DecrementKey(Value(big_prefix + std::to_string(i))));
    }
    ForeignKeyCounts::SetBudgetBytesForTest(4ULL << 20);
    for (int i = 301; i < 360; ++i) {
      ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + std::to_string(i))));
    }
    ForeignKeyCounts::SetBudgetBytesForTest(2048);
    ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + "360")));
    auto has_hi = fk.Contains(Value(big_prefix + "360"));
    ASSERT_EQ(has_hi.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_hi.Value());
    auto miss_or = fk.Contains(Value(big_prefix + "9999"));
    ASSERT_EQ(miss_or.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(miss_or.Value());
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, SkipScanDistinctHandlesCompositeAndMixedEntries) {
  EXPECT_TRUE(Table::CompositeNonUniqueIndexWritesEnabled());
  const std::string prefix = "ssd_comp_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema(
      "ssd_comp",
      {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("tag", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ssd_comp",
        IndexSchema("idx_a_inc", {1}, {3}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ssd_comp",
        IndexSchema("idx_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ssd_comp",
        IndexSchema("idx_b_uniq", {2}, {3}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "ssd_comp"));

    {
      struct RestoreFlag {
        bool prev;
        explicit RestoreFlag(bool p) : prev(p) {}
        RestoreFlag(const RestoreFlag&) = delete;
        RestoreFlag& operator=(const RestoreFlag&) = delete;
        ~RestoreFlag() { Table::SetCompositeNonUniqueIndexWritesForTest(prev); }
      } restore(Table::CompositeNonUniqueIndexWritesEnabled());
      Table::SetCompositeNonUniqueIndexWritesForTest(false);
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{0}), Value(int64_t{2}),
                                           Value(int64_t{10}), Value("leg")})
                      .HasValue());
    }

    for (int64_t i = 0; i < 12; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row{Value(1 + i), Value(int64_t{2}), Value(20 + i),
                                 Value("a2_" + std::to_string(i))})
                      .HasValue());
    }
    for (int64_t i = 0; i < 3; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(20 + i), Value(int64_t{1}),
                                           Value(100 + i),
                                           Value("a1_" + std::to_string(i))})
                      .HasValue());
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(30 + i), Value(int64_t{3}),
                                           Value(200 + i),
                                           Value("a3_" + std::to_string(i))})
                      .HasValue());
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(40 + i), Value(), Value(),
                                           Value("null_" + std::to_string(i))})
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto collect_col = [&](Transaction& txn, const Table& tbl, const Index& idx,
                         const std::vector<Value>& begin_key,
                         const std::vector<Value>& end_key, bool ascending,
                         size_t prefix_cols, size_t col) {
    SkipScanDistinct ssd(txn, tbl, idx, begin_key, end_key, ascending,
                         Expression{}, schema, prefix_cols);
    DataChunk chunk;
    std::vector<Value> out;
    while (ssd.NextBatch(&chunk, 4) > 0) {
      for (size_t i = 0; i < chunk.Size(); ++i) {
        out.push_back(chunk.RowAt(i)[col]);
      }
    }
    EXPECT_EQ(ssd.GetStatus(), Status::kSuccess);
    return out;
  };

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "ssd_comp"));
    const std::vector<Value> expected_a_asc = {
        Value(), Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})};
    const std::vector<Value> expected_a_desc = {
        Value(int64_t{3}), Value(int64_t{2}), Value(int64_t{1}), Value()};
    const std::vector<Value> expected_a_range_asc = {
        Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})};
    const std::vector<Value> expected_a_range_desc = {
        Value(int64_t{3}), Value(int64_t{2}), Value(int64_t{1})};

    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {}, {}, true, 0, 1),
              expected_a_asc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {}, {}, false, 0, 1),
              expected_a_desc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {Value(int64_t{1})},
                          {Value(int64_t{3})}, true, 0, 1),
              expected_a_range_asc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {Value(int64_t{1})},
                          {Value(int64_t{3})}, false, 0, 1),
              expected_a_range_desc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {Value(int64_t{2})},
                          {Value(int64_t{2})}, true, 0, 1),
              (std::vector<Value>{Value(int64_t{2})}));
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {Value(int64_t{2})},
                          {Value(int64_t{2})}, false, 0, 1),
              (std::vector<Value>{Value(int64_t{2})}));

    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(1), {}, {}, true, 1, 1),
              expected_a_asc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(1), {}, {}, false, 1, 1),
              expected_a_desc);

    const std::vector<Value> uniq_asc =
        collect_col(ro.txn_, tbl, tbl.GetIndex(2), {}, {}, true, 0, 2);
    ASSERT_EQ(uniq_asc.size(), 20U);
    EXPECT_TRUE(uniq_asc.front().IsNull());
    for (size_t i = 2; i < uniq_asc.size(); ++i) {
      EXPECT_LT(uniq_asc[i - 1].AsInt64(), uniq_asc[i].AsInt64());
    }
    const std::vector<Value> uniq_desc =
        collect_col(ro.txn_, tbl, tbl.GetIndex(2), {}, {}, false, 0, 2);
    ASSERT_EQ(uniq_desc.size(), 20U);
    EXPECT_TRUE(uniq_desc.back().IsNull());
    for (size_t i = 1; i + 1 < uniq_desc.size(); ++i) {
      EXPECT_GT(uniq_desc[i - 1].AsInt64(), uniq_desc[i].AsInt64());
    }
    const std::vector<Value> uniq_null_only = collect_col(
        ro.txn_, tbl, tbl.GetIndex(2), {Value()}, {Value()}, true, 0, 2);
    ASSERT_EQ(uniq_null_only.size(), 1U);
    EXPECT_TRUE(uniq_null_only[0].IsNull());
    ASSERT_SUCCESS(ro.Abort());
  }

  db->DeleteAll();
}

}  // namespace tinylamb
