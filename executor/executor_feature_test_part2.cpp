/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <array>
#include <atomic>
#include <chrono>
#include <limits>
#include <thread>

#include "common/serdes.hpp"
#include "common/test_util.hpp"
#include "executor/detail/relation.hpp"
#include "executor/executor_feature_test.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "table/iterator.hpp"

namespace tinylamb {
// ===========================================================================
// DataChunk / ColumnVector.
// ===========================================================================

TEST(DataChunkFeatureTest, ColumnVectorInfersTypeAfterLeadingNulls) {
  ColumnVector col;
  col.Append(Value());
  col.Append(Value());
  EXPECT_TRUE(col.IsNull(0));
  col.Append(Value(int64_t{7}));
  col.Append(Value(int64_t{9}));
  ASSERT_EQ(col.Size(), 4U);
  EXPECT_EQ(col.Type(), ValueType::kInt64);
  EXPECT_EQ(col.ValueAt(2), Value(int64_t{7}));
  EXPECT_TRUE(col.IsNull(1));

  col.Reset();
  EXPECT_EQ(col.Size(), 0U);
  col.Append(Value(int64_t{1}));
  EXPECT_EQ(col.ValueAt(0), Value(int64_t{1}));
}

TEST(DataChunkFeatureTest, ColumnVectorSupportsDateDoubleStringArray) {
  ColumnVector dates(ValueType::kDate, 2);
  dates.Append(Value::Date("2021-05-06"));
  dates.Append(Value::Date("1999-12-31"));
  EXPECT_EQ(dates.ValueAt(0), Value::Date("2021-05-06"));

  ColumnVector doubles(ValueType::kDouble, 2);
  doubles.Append(Value(1.5));
  doubles.Append(Value());
  EXPECT_EQ(doubles.ValueAt(0), Value(1.5));
  EXPECT_TRUE(doubles.IsNull(1));

  ColumnVector strings(ValueType::kVarChar, 2);
  strings.Append(Value("hello"));
  strings.Append(Value());
  EXPECT_EQ(strings.ValueAt(0), Value("hello"));

  ColumnVector arrays(ValueType::kArray, 2);
  const Value arr =
      Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64");
  arrays.Append(arr);
  arrays.Append(Value());
  EXPECT_EQ(arrays.ValueAt(0), arr);
  EXPECT_TRUE(arrays.IsNull(1));

  // AppendFrom copies storage without re-boxing through Value.
  ColumnVector copy(ValueType::kNull, 0);
  copy.AppendFrom(dates, 1);
  copy.AppendFrom(dates, 0);
  EXPECT_EQ(copy.ValueAt(0), Value::Date("1999-12-31"));
  EXPECT_EQ(copy.ValueAt(1), Value::Date("2021-05-06"));
}

TEST(DataChunkFeatureTest, UnsignedIntColumnsRoundTrip) {
  Column unsigned_col("x", ValueType::kInt64);
  unsigned_col.SetUnsigned(true);
  const Schema schema("t", {unsigned_col});
  DataChunk chunk(schema, 4);
  chunk.Append(Row({Value(uint64_t{18446744073709551615ULL}).WithUnsigned()}));
  chunk.Append(Row({Value(int64_t{5}).WithUnsigned()}));
  EXPECT_TRUE(chunk.ColumnAt(0).IsUnsigned());
  EXPECT_TRUE(chunk.ColumnAt(0).ValueAt(0).IsUnsigned());
  EXPECT_EQ(chunk.ColumnAt(0).ValueAt(0),
            Value(uint64_t{18446744073709551615ULL}).WithUnsigned());

  // Bitwise aggregates report unsigned results too.
  EXPECT_TRUE(chunk.AggregateBitAnd(0).IsUnsigned());
  EXPECT_EQ(chunk.AggregateBitAnd(0), Value(int64_t{5}).WithUnsigned());
  EXPECT_EQ(chunk.AggregateBitOr(0),
            Value(uint64_t{18446744073709551615ULL}).WithUnsigned());
  EXPECT_EQ(chunk.AggregateBitXor(0),
            Value(uint64_t{18446744073709551610ULL}).WithUnsigned());
}

TEST(DataChunkFeatureTest, AppendChunkCopiesZoneMapsAcrossTypes) {
  const Schema src_schema(
      "src", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
              Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate),
              Column("arr", ValueType::kArray)});
  DataChunk src(src_schema, 4);
  src.Append(
      Row({Value(int64_t{1}), Value(0.5), Value("a"), Value::Date("2020-01-01"),
           Value::Array({Value(int64_t{9})}, "INT64")}));
  src.Append(Row({Value(), Value(), Value(), Value(), Value()}));

  DataChunk dst;
  dst.AppendFrom(src, 0);
  dst.AppendFrom(src, 1);
  ASSERT_EQ(dst.Size(), 2U);
  EXPECT_EQ(dst.ColumnAt(0).ValueAt(0), Value(int64_t{1}));
  EXPECT_TRUE(dst.ColumnAt(1).IsNull(1));
  EXPECT_TRUE(dst.ColumnAt(4).IsNull(1));
  EXPECT_EQ(dst.PositionAt(0).page_id, src.PositionAt(0).page_id);
  EXPECT_TRUE(dst.HasLayout(src_schema));
}

TEST(DataChunkFeatureTest, AppendRowFromColumnsJoinsAcrossChunks) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  DataChunk c1(schema, 4);
  c1.Append(Row({Value(int64_t{1}), Value("x")}));
  DataChunk c2(schema, 4);
  c2.Append(Row({Value(int64_t{2}), Value("y")}));

  DataChunk out;
  const std::vector<const ColumnVector*> sources = {&c1.ColumnAt(0),
                                                    &c2.ColumnAt(1)};
  out.AppendRowFromColumns(sources, 0, RowPosition());
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0), (Row({Value(int64_t{1}), Value("y")})));
}

TEST(DataChunkFeatureTest, AppendGatherSelectsRowsAndPositions) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  DataChunk src(schema, 8);
  src.Append(Row({Value(int64_t{10})}), RowPosition(7, 1));
  src.Append(Row({Value(int64_t{20})}), RowPosition(9, 2));
  src.Append(Row({Value(int64_t{30})}));

  DataChunk dst;
  const std::vector<uint32_t> selection = {2, 0};
  dst.AppendGather(src, selection.data(), selection.size());
  ASSERT_EQ(dst.Size(), 2U);
  EXPECT_EQ(dst.RowAt(0), (Row({Value(int64_t{30})})));
  EXPECT_EQ(dst.RowAt(1), (Row({Value(int64_t{10})})));
  EXPECT_EQ(dst.PositionAt(1).page_id, 7);
  EXPECT_EQ(dst.PositionAt(1).slot, 1);
}

TEST(DataChunkFeatureTest, ResetWithSchemaReinitializesLayout) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  DataChunk chunk(schema, 4);
  chunk.Append(IRow(1));
  chunk.Reset(schema, 8);
  EXPECT_EQ(chunk.Size(), 0U);
  EXPECT_EQ(chunk.ColumnCount(), 1U);
  chunk.Append(IRow(2));
  EXPECT_EQ(chunk.RowAt(0), (Row({Value(int64_t{2})})));
  // HasLayout tolerates an inferred kNull-typed column.
  DataChunk inferred;
  inferred.Append(Row({Value(int64_t{3})}));
  EXPECT_TRUE(inferred.HasLayout(schema));
  EXPECT_FALSE(
      inferred.HasLayout(Schema("u", {Column("a", ValueType::kVarChar),
                                      Column("b", ValueType::kInt64)})));
}

TEST(DataChunkFeatureTest, BitAggregatesHandleNullWordsAndSelections) {
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  DataChunk chunk(schema, 70);
  // First word (rows 0..63): all NULL.  Second word: 0b1111, NULL, 0b0011.
  for (int64_t i = 0; i < 64; ++i) {
    chunk.Append(Row({Value()}));
  }
  chunk.Append(Row({Value(int64_t{0b1111})}));
  chunk.Append(Row({Value()}));
  chunk.Append(Row({Value(int64_t{0b0011})}));
  ASSERT_EQ(chunk.Size(), 67U);

  // The all-NULL word is skipped; the mixed word contributes non-NULLs only.
  EXPECT_EQ(chunk.AggregateBitAnd(0), Value(int64_t{0b0011}));
  EXPECT_EQ(chunk.AggregateBitOr(0), Value(int64_t{0b1111}));
  EXPECT_EQ(chunk.AggregateBitXor(0), Value(int64_t{0b1100}));
  // Every value NULL -> NULL aggregate.
  DataChunk all_null(schema, 3);
  all_null.Append(Row({Value()}));
  all_null.Append(Row({Value()}));
  EXPECT_TRUE(all_null.AggregateBitAnd(0).IsNull());
  EXPECT_TRUE(all_null.AggregateBitOr(0).IsNull());
  EXPECT_TRUE(all_null.AggregateBitXor(0).IsNull());
  EXPECT_TRUE(all_null.AggregateLogicalAnd(0).IsNull());
  EXPECT_TRUE(all_null.AggregateLogicalOr(0).IsNull());

  // Selection vector: out-of-range entries are ignored.
  SelectionVector sel(std::vector<uint32_t>{64U, 66U, 1000U});
  EXPECT_EQ(chunk.AggregateBitAnd(0, &sel), Value(int64_t{0b0011}));
  EXPECT_EQ(chunk.AggregateBitOr(0, &sel), Value(int64_t{0b1111}));
  EXPECT_EQ(chunk.AggregateBitXor(0, &sel), Value(int64_t{0b1100}));

  // Logical aggregates: both non-NULL rows (0b1111, 0b0011) are truthy, so
  // AND is TRUE and OR is TRUE.
  EXPECT_EQ(chunk.AggregateLogicalAnd(0), Value(int64_t{1}));
  EXPECT_EQ(chunk.AggregateLogicalOr(0), Value(int64_t{1}));
}

TEST(DataChunkFeatureTest, LogicalAggregatesOnNonIntColumnUseTruthyPath) {
  const Schema schema("t", {Column("d", ValueType::kDouble)});
  DataChunk chunk(schema, 3);
  chunk.Append(Row({Value(0.5)}));  // truthy
  chunk.Append(Row({Value(0.0)}));  // falsy
  chunk.Append(Row({Value()}));     // NULL
  EXPECT_EQ(chunk.AggregateLogicalAnd(0), Value(int64_t{0}));
  EXPECT_EQ(chunk.AggregateLogicalOr(0), Value(int64_t{1}));

  DataChunk all_truthy(schema, 2);
  all_truthy.Append(Row({Value(1.5)}));
  all_truthy.Append(Row({Value(2.5)}));
  EXPECT_EQ(all_truthy.AggregateLogicalAnd(0), Value(int64_t{1}));
  EXPECT_EQ(all_truthy.AggregateLogicalOr(0), Value(int64_t{1}));

  // With a selection vector over the falsy row.
  SelectionVector sel(std::vector<uint32_t>{1U});
  EXPECT_EQ(chunk.AggregateLogicalOr(0, &sel), Value(int64_t{0}));
}

// ===========================================================================
// SimdComparisonKernel: scalar/vector comparisons across all operators.
// ===========================================================================

TEST(SimdComparisonKernelTest, Int64ScalarCoversAllOperatorsAcrossWords) {
  std::vector<int64_t> data;
  data.reserve(130);
  for (size_t i = 0; i < 130; ++i) {
    data.push_back(static_cast<int64_t>(i));  // crosses the 64-row word
  }
  const int64_t target = 64;
  struct Case {
    BinaryOperation op;
    size_t expected;
  };
  const std::vector<Case> cases = {
      {BinaryOperation::kEquals, 1},
      {BinaryOperation::kNotEquals, 129},
      {BinaryOperation::kLessThan, 64},
      {BinaryOperation::kLessThanEquals, 65},
      {BinaryOperation::kGreaterThan, 65},
      {BinaryOperation::kGreaterThanEquals, 66},
  };
  for (const Case& c : cases) {
    ValidityBitmap mask;
    SimdComparisonKernel::CompareInt64(data.data(), data.size(), c.op, target,
                                       &mask);
    EXPECT_EQ(mask.CountTrue(), c.expected) << static_cast<int>(c.op);
    EXPECT_EQ(mask.Size(), data.size());
  }
  // Spot-check positions.
  ValidityBitmap mask;
  SimdComparisonKernel::CompareInt64(data.data(), data.size(),
                                     BinaryOperation::kEquals, 70, &mask);
  EXPECT_FALSE(mask.Get(69));
  EXPECT_TRUE(mask.Get(70));
  EXPECT_FALSE(mask.Get(71));

  // An unsupported op clears the mask.
  ValidityBitmap cleared;
  SimdComparisonKernel::CompareInt64(data.data(), data.size(),
                                     BinaryOperation::kAdd, 0, &cleared);
  EXPECT_EQ(cleared.CountTrue(), 0U);

  // count = 0 yields an empty mask.
  ValidityBitmap empty_mask;
  SimdComparisonKernel::CompareInt64(data.data(), 0, BinaryOperation::kEquals,
                                     0, &empty_mask);
  EXPECT_EQ(empty_mask.Size(), 0U);
}

TEST(SimdComparisonKernelTest, DoubleScalarCoversAllOperators) {
  const std::vector<double> data = {1.0, 2.5, -3.0, 2.5, 0.0, 7.0};
  struct Case {
    BinaryOperation op;
    double target;
    size_t expected;
  };
  const std::vector<Case> cases = {
      {BinaryOperation::kEquals, 2.5, 2},
      {BinaryOperation::kNotEquals, 2.5, 4},
      {BinaryOperation::kLessThan, 2.5, 3},
      {BinaryOperation::kLessThanEquals, 2.5, 5},
      {BinaryOperation::kGreaterThan, 2.5, 1},
      {BinaryOperation::kGreaterThanEquals, 2.5, 3},
  };
  for (const Case& c : cases) {
    ValidityBitmap mask;
    SimdComparisonKernel::CompareDouble(data.data(), data.size(), c.op,
                                        c.target, &mask);
    EXPECT_EQ(mask.CountTrue(), c.expected) << static_cast<int>(c.op);
  }
  ValidityBitmap cleared;
  SimdComparisonKernel::CompareDouble(
      data.data(), data.size(), BinaryOperation::kMultiply, 0.0, &cleared);
  EXPECT_EQ(cleared.CountTrue(), 0U);
}

// TryEvaluateBinary returns TRUE for `NaN != anything` (including NaN != NaN).
// The AVX2 vector body used to use the ordered predicate, so its answer
// depended on whether a NaN row landed in the vector body or the scalar tail.
TEST(SimdComparisonKernelTest, DoubleNotEqualsMatchesEngineForNaN) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  // 9 rows: the 4-wide NEON body and the scalar tail both see NaNs.
  const std::vector<double> data = {nan, 1.0, nan, 2.0, nan,
                                    3.0, nan, 1.0, nan};
  ValidityBitmap mask;
  SimdComparisonKernel::CompareDouble(data.data(), data.size(),
                                      BinaryOperation::kNotEquals, 1.0, &mask);
  EXPECT_EQ(mask.CountTrue(), 7U);  // five NaNs plus 2.0 and 3.0
  SimdComparisonKernel::CompareDouble(data.data(), data.size(),
                                      BinaryOperation::kNotEquals, nan, &mask);
  EXPECT_EQ(mask.CountTrue(), 9U);  // every row is "not equal" to NaN
  SimdComparisonKernel::CompareDouble(data.data(), data.size(),
                                      BinaryOperation::kEquals, nan, &mask);
  EXPECT_EQ(mask.CountTrue(), 0U);
}

TEST(SimdComparisonKernelTest, StringPrefixCoversAllOperators) {
  const std::vector<std::string_view> data = {
      "apple",        "banana", "cherry",
      "banana",       "date",   "bananabananabanana",
      "bananabananab"};  // NOLINT(clang-diagnostic-error)
  struct Case {
    BinaryOperation op;
    size_t expected;
  };
  const std::vector<Case> cases = {
      // The two long "banana…" strings (past the 8-byte prefix) both sort
      // after "banana", so they count as not-equal and greater.
      {BinaryOperation::kEquals, 2},
      {BinaryOperation::kNotEquals, 5},
      {BinaryOperation::kLessThan, 1},
      {BinaryOperation::kLessThanEquals, 3},
      {BinaryOperation::kGreaterThan, 4},
      {BinaryOperation::kGreaterThanEquals, 6},
  };
  for (const Case& c : cases) {
    ValidityBitmap mask;
    SimdComparisonKernel::CompareString(data.data(), data.size(), c.op,
                                        "banana", &mask);
    EXPECT_EQ(mask.CountTrue(), c.expected) << static_cast<int>(c.op);
  }
  ValidityBitmap cleared;
  SimdComparisonKernel::CompareString(
      data.data(), data.size(), BinaryOperation::kAdd, "banana", &cleared);
  EXPECT_EQ(cleared.CountTrue(), 0U);
}

TEST(SimdComparisonKernelTest, VectorComparisonsMatchPairwiseSemantics) {
  const std::vector<int64_t> lhs = {1, 5, 3, 9, 2};
  const std::vector<int64_t> rhs = {2, 5, 4, 1, 3};
  struct Case {
    BinaryOperation op;
    size_t expected;
  };
  const std::vector<Case> cases = {
      {BinaryOperation::kEquals, 1},
      {BinaryOperation::kNotEquals, 4},
      {BinaryOperation::kLessThan, 3},
      {BinaryOperation::kLessThanEquals, 4},
      {BinaryOperation::kGreaterThan, 1},
      {BinaryOperation::kGreaterThanEquals, 2},
  };
  for (const Case& c : cases) {
    ValidityBitmap mask;
    SimdComparisonKernel::CompareInt64Vectors(lhs.data(), rhs.data(),
                                              lhs.size(), c.op, &mask);
    EXPECT_EQ(mask.CountTrue(), c.expected) << static_cast<int>(c.op);
  }
  ValidityBitmap cleared;
  SimdComparisonKernel::CompareInt64Vectors(lhs.data(), rhs.data(), lhs.size(),
                                            BinaryOperation::kModulo, &cleared);
  EXPECT_EQ(cleared.CountTrue(), 0U);

  const std::vector<double> dl = {1.5, -2.0, 0.0};
  const std::vector<double> dr = {1.5, 2.0, -0.0};
  ValidityBitmap dmask;
  SimdComparisonKernel::CompareDoubleVectors(dl.data(), dr.data(), dl.size(),
                                             BinaryOperation::kEquals, &dmask);
  EXPECT_EQ(dmask.CountTrue(), 2U);  // 1.5 == 1.5 and 0.0 == -0.0
  EXPECT_TRUE(dmask.Get(0));
  EXPECT_TRUE(dmask.Get(2));

  ValidityBitmap dcleared;
  SimdComparisonKernel::CompareDoubleVectors(
      dl.data(), dr.data(), dl.size(), BinaryOperation::kDivide, &dcleared);
  EXPECT_EQ(dcleared.CountTrue(), 0U);
}

// ===========================================================================
// SkipScanDistinct over a real table + index.
// ===========================================================================

class SkipScanDistinctTest : public ::testing::Test {
 protected:
  void SetUp() override {
    database_ =
        Database::Create("executor_feature_test-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }
  void TearDown() override {
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  // Creates the table, inserts rows, backfills an index over them, commits,
  // and opens a fresh transaction for the scan.
  void SetupTable(const Schema& schema, const IndexSchema& index_schema,
                  const std::vector<Row>& rows) {
    Table tbl = database_->CreateTable(*context_, schema).MoveValue();
    for (const Row& row : rows) {
      EXPECT_TRUE(tbl.Insert(context_->txn_, row).HasValue());
    }
    EXPECT_EQ(database_->CreateIndex(*context_, schema.Name(), index_schema),
              Status::kSuccess);
    EXPECT_EQ(context_->PreCommit(), Status::kSuccess);
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
};

TEST_F(SkipScanDistinctTest, DistinctOverIndexedColumnSkipsDuplicates) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  std::vector<Row> rows;
  rows.reserve(size_t{3} * 20);
  for (int64_t round = 0; round < 3; ++round) {
    for (int64_t k = 1; k <= 20; ++k) {
      rows.push_back(Row({Value(k), Value("v" + std::to_string(k))}));
    }
  }
  SetupTable(schema, IndexSchema("t_a_idx", {0}, {}, IndexMode::kNonUnique),
             rows);
  Table table = database_->GetTable(*context_, "t").MoveValue();
  ASSERT_GE(table.IndexCount(), 1U);
  const Index& index = table.GetIndex(0);

  SkipScanDistinct scan(context_->txn_, table, index, std::vector<Value>{},
                        std::vector<Value>{}, /*ascending=*/true,
                        ConstantValueExp(Value(true)), table.GetSchema(),
                        /*prefix_cols=*/0);
  const std::vector<Row> scan_rows = Drain(&scan);
  ASSERT_EQ(scan_rows.size(), 20U);
  for (size_t i = 0; i < scan_rows.size(); ++i) {
    EXPECT_EQ(scan_rows[i][0], Value(static_cast<int64_t>(i + 1)));
  }
  EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
  std::stringstream ss;
  scan.Dump(ss, 0);
  EXPECT_NE(ss.str().find("SkipScanDistinct"), std::string::npos);

  // Descending walk yields the reversed distinct set.
  SkipScanDistinct descending(
      context_->txn_, table, index, std::vector<Value>{}, std::vector<Value>{},
      false, ConstantValueExp(Value(true)), table.GetSchema(), 0);
  const std::vector<Row> down = Drain(&descending);
  ASSERT_EQ(down.size(), 20U);
  EXPECT_EQ(down[0][0], Value(int64_t{20}));
  EXPECT_EQ(down[19][0], Value(int64_t{1}));

  // A WHERE filter drops some distinct keys.
  const Expression where = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "a")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{15})));
  SkipScanDistinct filtered(context_->txn_, table, index, std::vector<Value>{},
                            std::vector<Value>{}, true, where,
                            table.GetSchema(), 0);
  const std::vector<Row> kept = Drain(&filtered);
  ASSERT_EQ(kept.size(), 5U);
  EXPECT_EQ(kept[0][0], Value(int64_t{16}));

  // Batched consumer agreement.
  SkipScanDistinct batched(context_->txn_, table, index, std::vector<Value>{},
                           std::vector<Value>{}, true,
                           ConstantValueExp(Value(true)), table.GetSchema(), 0);
  DataChunk chunk(table.GetSchema(), 8);
  size_t total = 0;
  for (;;) {
    const size_t got = batched.NextBatch(&chunk, 6);
    if (got == 0) {
      break;
    }
    total += got;
  }
  EXPECT_EQ(total, 20U);
}

TEST_F(SkipScanDistinctTest, PrefixDistinctJumpsCompoundIndexGroups) {
  const Schema schema(
      "pt", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(size_t{5} * 4);
  for (int64_t a = 1; a <= 5; ++a) {
    for (int64_t b = 1; b <= 4; ++b) {
      rows.push_back(Row({Value(a), Value(b)}));
    }
  }
  SetupTable(schema,
             IndexSchema("pt_ab_idx", {0, 1}, {}, IndexMode::kNonUnique), rows);
  Table table = database_->GetTable(*context_, "pt").MoveValue();
  const Index& index = table.GetIndex(0);

  SkipScanDistinct ascending(context_->txn_, table, index, std::vector<Value>{},
                             std::vector<Value>{}, true,
                             ConstantValueExp(Value(true)), table.GetSchema(),
                             /*prefix_cols=*/1);
  const std::vector<Row> up = Drain(&ascending);
  ASSERT_EQ(up.size(), 5U);
  for (size_t i = 0; i < up.size(); ++i) {
    EXPECT_EQ(up[i][0], Value(static_cast<int64_t>(i + 1)));
  }

  SkipScanDistinct descending(
      context_->txn_, table, index, std::vector<Value>{}, std::vector<Value>{},
      false, ConstantValueExp(Value(true)), table.GetSchema(), 1);
  const std::vector<Row> down = Drain(&descending);
  ASSERT_EQ(down.size(), 5U);
  EXPECT_EQ(down[0][0], Value(int64_t{5}));
  EXPECT_EQ(down[4][0], Value(int64_t{1}));
}

TEST_F(SkipScanDistinctTest, UniqueIndexNullKeysDecodeAsMultiValue) {
  const Schema schema("ut", {Column("a", ValueType::kInt64)});
  std::vector<Row> rows = {IRow(1), IRow(2), Row({Value()}), Row({Value()})};
  SetupTable(schema, IndexSchema("ut_a_idx", {0}, {}, IndexMode::kUnique),
             rows);
  Table table = database_->GetTable(*context_, "ut").MoveValue();
  const Index& index = table.GetIndex(0);

  SkipScanDistinct scan(context_->txn_, table, index, std::vector<Value>{},
                        std::vector<Value>{}, true,
                        ConstantValueExp(Value(true)), table.GetSchema(), 0);
  const std::vector<Row> out = Drain(&scan);
  EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
  // DISTINCT sees keys {NULL, 1, 2}: whatever the multi-value list layout,
  // the two NULL entries collapse into one row (DISTINCT treats NULLs as
  // one value, like distinct_test's CollapsesNulls), and every non-NULL key
  // appears exactly once.
  size_t null_rows = 0;
  size_t ones = 0;
  size_t twos = 0;
  for (const Row& row : out) {
    if (row[0].IsNull()) {
      ++null_rows;
    } else if (row[0] == Value(1)) {
      ++ones;
    } else if (row[0] == Value(2)) {
      ++twos;
    }
  }
  EXPECT_EQ(ones, 1U);
  EXPECT_EQ(twos, 1U);
  EXPECT_EQ(null_rows, 1U);
}

TEST_F(SkipScanDistinctTest, InvalidRowImageClearsTheWholeBatch) {
  const Schema schema("distinct_images", {Column("k", ValueType::kInt64)});
  const auto created = database_->CreateTable(*context_, schema);
  ASSERT_TRUE(created.HasValue());
  Table table = created.Value();
  ASSERT_TRUE(table.Insert(context_->txn_, IRow(1)).HasValue());
  const auto second = table.Insert(context_->txn_, IRow(2));
  ASSERT_TRUE(second.HasValue());
  ASSERT_EQ(database_->CreateIndex(*context_, schema.Name(),
                                   IndexSchema("distinct_images_k", {0})),
            Status::kSuccess);
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  std::string header_only(sizeof(slot_t), '\0');
  SerializeSlot(header_only.data(), schema.ColumnCount());
  const Row valid = IRow(2);
  std::string original(valid.Size(), '\0');
  ASSERT_EQ(valid.Serialize(original.data()), original.size());
  ASSERT_TRUE(context_->txn_.AddWriteSet(second.Value()));
  ASSERT_EQ(context_->txn_.RegisterVersionWrite(second.Value(), original,
                                                header_only),
            Status::kSuccess);

  table = database_->GetTable(*context_, schema.Name()).MoveValue();
  SkipScanDistinct scan(context_->txn_, table, table.GetIndex(0), Value(),
                        Value(), true, Expression{}, table.GetSchema(), 0);
  DataChunk batch;
  EXPECT_EQ(scan.NextBatch(&batch, 10), 0U);
  EXPECT_TRUE(batch.Empty());
  EXPECT_EQ(scan.GetStatus(), Status::kCorrupt);
  EXPECT_EQ(scan.NextBatch(&batch, 10), 0U);
  EXPECT_EQ(scan.GetStatus(), Status::kCorrupt);
}

TEST_F(SkipScanDistinctTest,
       DeletedFirstEntryInPrefixGroupStillFindsSurvivingKeys) {
  const Schema schema("pt_del", {Column("a", ValueType::kInt64),
                                 Column("b", ValueType::kInt64)});
  Table tbl = database_->CreateTable(*context_, schema).MoveValue();
  ASSERT_EQ(database_->CreateIndex(*context_, schema.Name(),
                                   IndexSchema("pt_del_ab_idx", {0, 1}, {},
                                               IndexMode::kNonUnique)),
            Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, mutable_tbl,
                              context_->GetTable("pt_del"));
  const RowPosition pos_1_1 =
      mutable_tbl->Insert(context_->txn_, Row({Value(1), Value(1)}))
          .MoveValue();
  ASSERT_TRUE(mutable_tbl->Insert(context_->txn_, Row({Value(1), Value(2)}))
                  .HasValue());
  ASSERT_TRUE(mutable_tbl->Insert(context_->txn_, Row({Value(2), Value(1)}))
                  .HasValue());
  // Delete the first key (1, 1) so the LSM index holds a tombstone / invisible
  // entry at the start of prefix a=1 while (1, 2) remains visible.
  ASSERT_EQ(mutable_tbl->Delete(context_->txn_, pos_1_1), Status::kSuccess);
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);

  context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  Table table = database_->GetTable(*context_, "pt_del").MoveValue();
  const Index& index = table.GetIndex(0);

  SkipScanDistinct scan(context_->txn_, table, index, std::vector<Value>{},
                        std::vector<Value>{}, true,
                        ConstantValueExp(Value(true)), table.GetSchema(),
                        /*prefix_cols=*/1);
  const std::vector<Row> out = Drain(&scan);
  EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
  ASSERT_EQ(out.size(), 2U);
  EXPECT_EQ(out[0][0], Value(int64_t{1}));
  EXPECT_EQ(out[1][0], Value(int64_t{2}));
}

TEST_F(SkipScanDistinctTest,
       ScanOnlyWriteIntentDoesNotLeakPostSnapshotCommittedInsert) {
  const Schema schema("pt_mvcc_ssd", {Column("u", ValueType::kInt64),
                                      Column("c1", ValueType::kDouble)});
  {
    TransactionContext seed = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->CreateTable(seed, schema));
    ASSERT_TRUE(tbl.Insert(seed.txn_, Row({Value(int64_t{0}), Value(-1.5)}))
                    .HasValue());
    ASSERT_EQ(database_->CreateIndex(seed, "pt_mvcc_ssd",
                                     IndexSchema("pt_mvcc_ssd_c1", {1}, {},
                                                 IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSERT_EQ(seed.PreCommit(), Status::kSuccess);
  }

  TransactionContext t0 = database_->BeginContext();
  TransactionContext t1 = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t1_tbl, database_->GetTable(t1, "pt_mvcc_ssd"));
  const RowPosition t1_pos =
      t1_tbl.Insert(t1.txn_, Row({Value(int64_t{1}), Value(1.0)})).MoveValue();
  ASSERT_EQ(t1.PreCommit(), Status::kSuccess);

  // Unstaged scan-only intent on the post-snapshot slot (same state left by a
  // concurrent UPDATE/DELETE scan that reserved the slot without staging).
  ASSERT_TRUE(t0.txn_.TryAddWriteSet(t1_pos));
  ASSIGN_OR_ASSERT_FAIL(Table, t0_tbl, database_->GetTable(t0, "pt_mvcc_ssd"));
  ASSERT_FALSE(t0.txn_.IndexKeysMayBeStale(t0_tbl.GetIndex(0).Root()));
  SkipScanDistinct scan(t0.txn_, t0_tbl, t0_tbl.GetIndex(0),
                        std::vector<Value>{}, std::vector<Value>{}, true,
                        ConstantValueExp(Value(true)), t0_tbl.GetSchema(),
                        /*prefix_cols=*/0);
  const std::vector<Row> out = Drain(&scan);

  EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
  ASSERT_EQ(out.size(), 1U);
  EXPECT_EQ(out[0][0], Value(int64_t{0}));
  EXPECT_EQ(out[0][1], Value(-1.5));
  ASSERT_EQ(t0.Abort(), Status::kSuccess);
}

TEST_F(SkipScanDistinctTest, ReleasesReadGuardBeforeLatchingHeapPage) {
  for (const bool mark_stale : {false, true}) {
    const std::string tname = mark_stale ? "ssd_l2l3_stale" : "ssd_l2l3_clean";
    const Schema schema(tname, {Column("k", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
    SetupTable(schema,
               IndexSchema(tname + "_idx", {0}, {}, IndexMode::kNonUnique),
               {Row({Value(int64_t{1}), Value(int64_t{10})}),
                Row({Value(int64_t{1}), Value(int64_t{11})}),
                Row({Value(int64_t{2}), Value(int64_t{20})})});

    TransactionContext reader = database_->BeginContext();
    TransactionContext writer = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, meta_tbl, database_->GetTable(reader, tname));
    const page_id_t root = meta_tbl.GetIndex(0).Root();
    page_id_t target_pid = 0;
    {
      Iterator it = meta_tbl.BeginFullScan(reader.txn_);
      ASSERT_TRUE(it.IsValid());
      target_pid = it.Position().page_id;
    }
    std::atomic<bool> l2_held{false};
    std::atomic<bool> reader_entering{false};
    bool writer_acquired_l3 = false;
    Status scan_status = Status::kSuccess;
    size_t row_count = 0;

    std::thread writer_thread([&] {
      auto page_or = writer.txn_.GetPageManager()->GetPage(target_pid, false);
      ASSERT_TRUE(page_or.HasValue());
      l2_held.store(true, std::memory_order_release);
      while (!reader_entering.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      {
        auto wg = writer.txn_.AcquireIndexWriteGuard(root);
        writer_acquired_l3 = wg.owns_lock();
        if (mark_stale) {
          writer.txn_.MarkIndexKeysChanged(root, "stale");
        }
      }
      page_or.Value().PageUnlock();
    });
    std::thread reader_thread([&] {
      while (!l2_held.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->GetTable(reader, tname));
      SkipScanDistinct scan(reader.txn_, tbl, tbl.GetIndex(0),
                            std::vector<Value>{}, std::vector<Value>{}, true,
                            nullptr, schema);
      reader_entering.store(true, std::memory_order_release);
      row_count = Drain(&scan).size();
      scan_status = scan.GetStatus();
    });
    reader_thread.join();
    writer_thread.join();

    EXPECT_TRUE(writer_acquired_l3) << "mark_stale=" << mark_stale;
    if (mark_stale) {
      EXPECT_EQ(scan_status, Status::kConflicts);
      EXPECT_EQ(row_count, 0U);
    } else {
      EXPECT_EQ(scan_status, Status::kSuccess);
      EXPECT_EQ(row_count, 2U);
    }
    ASSERT_EQ(writer.Abort(), Status::kSuccess);
    ASSERT_EQ(reader.Abort(), Status::kSuccess);
  }
}

TEST_F(SkipScanDistinctTest, RejectsNestedSharedIndexReadGuardWithConflict) {
  const Schema schema("ssd_nested", {Column("k", ValueType::kInt64),
                                     Column("v", ValueType::kInt64)});
  SetupTable(schema,
             IndexSchema("ssd_nested_idx", {0}, {}, IndexMode::kNonUnique),
             {Row({Value(int64_t{1}), Value(int64_t{10})})});
  TransactionContext reader = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->GetTable(reader, "ssd_nested"));
  auto outer_guard = reader.txn_.AcquireIndexReadGuard(tbl.GetIndex(0).Root());
  ASSERT_TRUE(outer_guard.IsSoleOwner());

  SkipScanDistinct scan(reader.txn_, tbl, tbl.GetIndex(0), std::vector<Value>{},
                        std::vector<Value>{}, true, nullptr, schema);
  const std::vector<Row> out = Drain(&scan);

  EXPECT_TRUE(out.empty());
  EXPECT_EQ(scan.GetStatus(), Status::kConflicts);
  outer_guard = TransactionManager::IndexReadGuard{};
  ASSERT_EQ(reader.Abort(), Status::kSuccess);
}

}  // namespace tinylamb
