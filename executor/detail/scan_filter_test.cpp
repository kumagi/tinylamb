/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/scan_filter.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "executor/detail/batch_expression.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using relational_detail::BuildIntegerPeeks;
using relational_detail::CompiledScanFilter;
using relational_detail::CompileScanFilter;
using relational_detail::EvaluateConjunctsTolerant;
using relational_detail::FastLikeMatch;
using relational_detail::FlatIntSet;
using relational_detail::IsNonThrowingScanComparison;
using relational_detail::MatchPrebuiltMembership;
using relational_detail::MatchSimpleCompare;
using relational_detail::PrebuiltMembershipPredicate;
using relational_detail::SimpleComparePredicate;
using relational_detail::TryCompileSimpleCompare;
using relational_detail::TryDecideConstantConjunct;

Schema MakeTestSchema() {
  return Schema("test", {
                            Column(ColumnName("id"), ValueType::kInt64),
                            Column(ColumnName("price"), ValueType::kDouble),
                            Column(ColumnName("code"), ValueType::kVarChar),
                            Column(ColumnName("alt_id"), ValueType::kInt64),
                        });
}

TEST(FlatIntSetAuditTest, RejectsOutOfRangeDenseWrites) {
  FlatIntSet set;
  ASSERT_TRUE(set.TryReserveDense(-2, 2));
  set.Insert(-2);
  set.Insert(2);
  set.Insert(INT64_MIN);
  set.Insert(INT64_MAX);
  EXPECT_TRUE(set.DenseOverflowed());
  EXPECT_EQ(set.Size(), 2U);
  EXPECT_FALSE(set.Contains(INT64_MIN));
  EXPECT_FALSE(set.Contains(INT64_MAX));
  ASSERT_TRUE(set.TryReserveDense(INT64_MAX - 2, INT64_MAX));
  set.InsertDenseAtomic(INT64_MAX);
  set.InsertDenseAtomic(INT64_MIN);
  set.FinalizeDenseBounds();
  EXPECT_TRUE(set.DenseOverflowed());
  EXPECT_EQ(set.Size(), 1U);
  EXPECT_TRUE(set.Contains(INT64_MAX));
  EXPECT_FALSE(set.Contains(INT64_MIN));
  set.Reserve(4);
  EXPECT_FALSE(set.DenseOverflowed());
}

// A dense set keeps no hash slots: a block range wider than eight bitmap
// words must still be answered from the bitmap (it used to return false,
// which made an IN-subquery probe scan skip whole blocks).
TEST(FlatIntSetAuditTest, DenseContainsAnyInRangeSpansManyWords) {
  FlatIntSet set;
  ASSERT_TRUE(set.TryReserveDense(3, 5076));
  for (int64_t k = 3; k <= 5076; k += 3) {
    set.Insert(k);
  }
  EXPECT_TRUE(set.ContainsAnyInRange(1, 746));
  EXPECT_TRUE(set.ContainsAnyInRange(747, 897));
  EXPECT_TRUE(set.ContainsAnyInRange(-100, 10000));
  EXPECT_FALSE(set.ContainsAnyInRange(4, 5));
  EXPECT_FALSE(set.ContainsAnyInRange(5077, 9000));
  FlatIntSet sparse;
  ASSERT_TRUE(sparse.TryReserveDense(0, 4000));
  sparse.Insert(0);
  sparse.Insert(4000);
  EXPECT_FALSE(sparse.ContainsAnyInRange(1, 3999));
  EXPECT_TRUE(sparse.ContainsAnyInRange(1, 4000));
}

TEST(FlatIntSetAuditTest, BufferedDenseWritersKeepOverlapsAndPartialWords) {
  constexpr int64_t span = 300;
  for (int64_t base : {INT64_MIN, int64_t{-130}, INT64_MAX - span}) {
    FlatIntSet set;
    ASSERT_TRUE(set.TryReserveDense(base, base + span));
    {
      std::vector<std::jthread> workers;
      workers.reserve(3);
      for (int64_t worker = 0; worker < 3; ++worker) {
        workers.emplace_back([&, worker] {
          FlatIntSet::DenseWriter writer(set);
          for (int64_t n = 0; n <= span; ++n) {
            const int64_t i = worker == 1 ? span - n : n;
            if (i % 5 >= 3) {
              continue;
            }
            if (worker == 2) {
              set.InsertDenseAtomic(base + i);
            } else {
              writer.Insert(base + i);
              writer.Insert(base + i);
            }
          }
        });
      }
    }
    set.FinalizeDenseBounds();
    EXPECT_FALSE(set.DenseOverflowed());
    size_t expected = 0;
    for (int64_t i = 0; i <= span; ++i) {
      EXPECT_EQ(set.Contains(base + i), i % 5 < 3);
      expected += static_cast<size_t>(i % 5 < 3);
    }
    EXPECT_EQ(set.Size(), expected);
    {
      FlatIntSet::DenseWriter writer(set);
      writer.Insert(base == INT64_MIN ? INT64_MAX : INT64_MIN);
    }
    EXPECT_TRUE(set.DenseOverflowed());
  }
}

TEST(FlatIntSetAuditTest, SortedBufferedInsertMatchesPerKeyAtomic) {
  // T1231: the unordered runtime-filter build path now buffers the worker's
  // keys and streams them sorted through DenseWriter; that must be
  // bit-identical to per-key InsertDenseAtomic on the shuffled order.
  constexpr int64_t base = -5000;
  constexpr int64_t span = 10000;
  std::vector<int64_t> keys;
  keys.reserve(4096);
  uint64_t rng = 0x243F6A8885A308D3ULL;
  for (int i = 0; i < 4096; ++i) {
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    keys.push_back(base + static_cast<int64_t>(rng % (span + 1)));
  }
  FlatIntSet atomic_set;
  ASSERT_TRUE(atomic_set.TryReserveDense(base, base + span));
  for (const int64_t key : keys) {
    atomic_set.InsertDenseAtomic(key);
  }
  atomic_set.FinalizeDenseBounds();

  FlatIntSet sorted_set;
  ASSERT_TRUE(sorted_set.TryReserveDense(base, base + span));
  std::vector<int64_t> buf = keys;
  std::ranges::sort(buf);
  buf.erase(std::ranges::unique(buf).begin(), buf.end());
  {
    FlatIntSet::DenseWriter writer(sorted_set);
    for (const int64_t key : buf) {
      writer.Insert(key);
    }
  }
  sorted_set.FinalizeDenseBounds();
  EXPECT_FALSE(sorted_set.DenseOverflowed());
  EXPECT_EQ(sorted_set.Size(), atomic_set.Size());
  for (int64_t i = 0; i <= span; ++i) {
    ASSERT_EQ(sorted_set.Contains(base + i), atomic_set.Contains(base + i))
        << "i=" << i;
  }
}

TEST(FlatIntSetAuditTest, WideDenseMembershipKeepsHolesAndSignedEndpoints) {
  constexpr int64_t span = 60000000;
  for (const int64_t base : {INT64_MIN, int64_t{-30000000}, INT64_MAX - span}) {
    FlatIntSet set;
    ASSERT_TRUE(set.TryReserveDense(base, base + span));
    ASSERT_TRUE(set.IsDenseMode());
    {
      std::vector<std::jthread> workers;
      workers.reserve(3);
      for (int64_t w = 0; w < 3; ++w) {
        workers.emplace_back([&, w] {
          for (int64_t i = w; i <= span / 1000; i += 3) {
            set.InsertDenseAtomic(base + (i * 1000));
            set.InsertDenseAtomic(base + (i * 1000));
          }
        });
      }
    }
    set.FinalizeDenseBounds();
    EXPECT_FALSE(set.DenseOverflowed());
    EXPECT_EQ(set.Size(),
              span / 1000 + 1);  // NOLINT(readability-math-missing-parentheses)
    for (int64_t i = 0; i <= span / 1000; ++i) {
      EXPECT_TRUE(set.Contains(
          base + i * 1000));  // NOLINT(readability-math-missing-parentheses)
      if (i != span / 1000) {
        EXPECT_FALSE(
            set.Contains(base + (i * 1000) +
                         1));  // NOLINT(readability-math-missing-parentheses)
      }
    }
    if (base > INT64_MIN) {
      EXPECT_FALSE(set.Contains(base - 1));
    }
    if (base + span < INT64_MAX) {
      EXPECT_FALSE(set.Contains(base + span + 1));
    }
  }
  FlatIntSet too_wide;
  EXPECT_FALSE(too_wide.TryReserveDense(INT64_MIN, INT64_MAX));
  EXPECT_FALSE(too_wide.TryReserveDense(0, FlatIntSet::kMaxDenseSpan + 1));
}

TEST(ScanFilterTest, DateStringConstantsParseOnceWithoutChangingOtherDomains) {
  const Schema schema("", {Column("d", ValueType::kDate)});
  const Value literal("2000-06-30");
  const Value day = Value::DateFromDays(11138);
  for (const auto op :
       {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
        BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
    const auto expression =
        BinaryExpressionExp(ColumnValueExp("d"), op, ConstantValueExp(literal));
    const auto compiled = TryCompileSimpleCompare(expression, schema);
    if (!compiled.has_value()) {
      ADD_FAILURE() << "date comparison did not compile";
      return;
    }
    EXPECT_TRUE(compiled->date_string_payload);
    EXPECT_EQ(compiled->constant, literal);
    for (const Value& value :
         {Value(), day, Value::DateFromDays(11137), Value::DateFromDays(11139),
          Value("2000-06-30"), Value("2001-01-01")}) {
      const Row row({value});
      auto expected = expression->TryEvaluate(row, schema);
      if (!expected.HasValue()) {
        ADD_FAILURE() << "expected value";
        return;
      }
      EXPECT_EQ(MatchSimpleCompare(row, *compiled), expected.Value().Truthy());
    }
  }
  // An invalid date literal must not be folded into the fast path: the value
  // matchers would treat the failed parse as "no match" and silently reject
  // every row, whereas the checked evaluator reports the error.
  const auto invalid = TryCompileSimpleCompare(
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("invalid date"))),
      schema);
  EXPECT_FALSE(invalid.has_value())
      << "an invalid date literal took the scan fast path";
}

TEST(ScanFilterTest, AuditDateNumericComparisonUsesCheckedEvaluator) {
  const Schema schema(
      "", {Column("d", ValueType::kDate), Column("i", ValueType::kInt64)});
  const Row row({Value::DateFromDays(5), Value(5)});
  for (const auto op : {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
                        BinaryOperation::kLessThan}) {
    for (const auto& rhs :
         {ConstantValueExp(Value(5)), ConstantValueExp(Value(5.0)),
          ColumnValueExp("i")}) {
      for (bool reverse : {false, true}) {
        const auto expression =
            reverse ? BinaryExpressionExp(rhs, op, ColumnValueExp("d"))
                    : BinaryExpressionExp(ColumnValueExp("d"), op, rhs);
        EXPECT_FALSE(TryCompileSimpleCompare(expression, schema));
        EXPECT_FALSE(expression->TryEvaluate(row, schema).HasValue());
      }
    }
  }
}

TEST(ScanFilterTest, FastLikeMatchAsciiAndWildcards) {
  EXPECT_TRUE(FastLikeMatch("", ""));
  EXPECT_TRUE(FastLikeMatch("abc", "%"));
  EXPECT_TRUE(FastLikeMatch("", "%%%"));
  EXPECT_FALSE(FastLikeMatch("a", ""));
  EXPECT_TRUE(FastLikeMatch("PROMO_123", "PROMO%"));
  EXPECT_FALSE(FastLikeMatch("STANDARD_123", "PROMO%"));
  EXPECT_TRUE(FastLikeMatch("hello_world", "%world"));
  EXPECT_TRUE(FastLikeMatch("green_almond_ metallic", "%green%almond%"));
  EXPECT_FALSE(FastLikeMatch("almond_green", "%green%almond%"));
  EXPECT_TRUE(FastLikeMatch("a1c", "a_c"));
  EXPECT_FALSE(FastLikeMatch("ab1c", "a_c"));
  // '_' matches one whole UTF-8 character: 'é' is one character.
  EXPECT_TRUE(FastLikeMatch("a\xC3\xA9z", "a_z"));
  EXPECT_FALSE(FastLikeMatch("a\xC3\xA9\xC3\xA9z", "a_z"));
  EXPECT_TRUE(FastLikeMatch("a\xC3\xA9z", "a%z"));
  EXPECT_TRUE(FastLikeMatch("a\xC3\xA9z", "%_z"));
  // A truncated trailing multi-byte sequence still counts as one character.
  EXPECT_TRUE(FastLikeMatch("a\xC3", "a_"));
  EXPECT_TRUE(FastLikeMatch("abc%", "abc\\%"));
  EXPECT_FALSE(FastLikeMatch("abcd", "abc\\%"));
  EXPECT_TRUE(FastLikeMatch("x_a", "%\\_a"));
  EXPECT_FALSE(FastLikeMatch("xxa", "%\\_a"));
}

TEST(ScanFilterTest, TryDecideConstantConjunctFoldsCompileTimeConstants) {
  const Expression true_const = ConstantValueExp(Value(true));
  auto decided_true = TryDecideConstantConjunct(true_const);
  if (!decided_true.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_TRUE(decided_true->Truthy());

  const Expression false_math =
      BinaryExpressionExp(ConstantValueExp(Value(10)), BinaryOperation::kEquals,
                          ConstantValueExp(Value(20)));
  auto decided_false = TryDecideConstantConjunct(false_math);
  if (!decided_false.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_FALSE(decided_false->Truthy());

  // Column reference cannot be decided at compile time.
  const Expression col_pred =
      BinaryExpressionExp(ColumnValueExp(ColumnName("id")),
                          BinaryOperation::kEquals, ConstantValueExp(Value(1)));
  EXPECT_FALSE(TryDecideConstantConjunct(col_pred).has_value());
}

TEST(ScanFilterTest, ConstantArithmeticInListCompilesWithoutRowEvaluation) {
  const Schema schema = MakeTestSchema();
  const Expression predicate = InExpressionExp(
      ColumnValueExp("id"),
      {ConstantValueExp(Value(10)),
       BinaryExpressionExp(ConstantValueExp(Value(10)), BinaryOperation::kAdd,
                           ConstantValueExp(Value(1)))});
  const auto filter = CompileScanFilter({predicate}, schema);
  ASSERT_TRUE(filter.residual.empty());
  ASSERT_EQ(filter.prebuilt_membership.size(), 1U);
  const auto peeks = BuildIntegerPeeks(filter, nullptr, schema);
  ASSERT_EQ(peeks.size(), 2U);
  EXPECT_EQ(peeks[0].op, BinaryOperation::kGreaterThanEquals);
  EXPECT_EQ(peeks[0].constant, 10);
  EXPECT_EQ(peeks[1].op, BinaryOperation::kLessThanEquals);
  EXPECT_EQ(peeks[1].constant, 11);
  for (int64_t value = 8; value < 14; ++value) {
    const Row row({Value(value), Value(), Value(), Value()});
    const bool matches =
        MatchPrebuiltMembership(row, filter.prebuilt_membership[0]);
    ASSERT_TRUE(predicate->TryEvaluate(row, schema).HasValue());
    EXPECT_EQ(matches, predicate->TryEvaluate(row, schema).Value().Truthy());
  }
  // An error is left on the row evaluator, including its short-circuit rules.
  const auto raising = InExpressionExp(
      ColumnValueExp("id"),
      {BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kDivide,
                           ConstantValueExp(Value(0)))});
  EXPECT_FALSE(CompileScanFilter({raising}, schema).residual.empty());
  // A sparse list's enclosure admits holes; the real filter must reject them.
  const auto sparse = CompileScanFilter(
      {InExpressionExp(ColumnValueExp("id"), {ConstantValueExp(Value(10)),
                                              ConstantValueExp(Value(12))})},
      schema);
  EXPECT_EQ(BuildIntegerPeeks(sparse, nullptr, schema).size(), 2U);
  const Row hole({Value(11), Value(), Value(), Value()});
  for (const auto& branch : sparse.disjunctive_branches) {
    EXPECT_FALSE(MatchSimpleCompare(hole, branch.simple[0]));
  }
}

TEST(ScanFilterTest, DisjunctEnclosureCombinesBoundsAcrossColumns) {
  const auto eq = [](const char* column, int value) {
    return BinaryExpressionExp(ColumnValueExp(column), BinaryOperation::kEquals,
                               ConstantValueExp(Value(value)));
  };
  const Expression predicate = BinaryExpressionExp(
      BinaryExpressionExp(eq("id", 10), BinaryOperation::kAnd, eq("alt_id", 1)),
      BinaryOperation::kOr,
      BinaryExpressionExp(eq("id", 12), BinaryOperation::kAnd,
                          eq("alt_id", 2)));
  const auto filter = CompileScanFilter({predicate}, MakeTestSchema());
  const auto peeks = BuildIntegerPeeks(filter, nullptr, MakeTestSchema());
  ASSERT_EQ(peeks.size(), 4U);
  EXPECT_EQ(peeks[0].column, 0U);
  EXPECT_EQ(peeks[0].constant, 10);
  EXPECT_EQ(peeks[1].constant, 12);
  EXPECT_EQ(peeks[2].column, 3U);
  const auto unbounded =
      CompileScanFilter({BinaryExpressionExp(eq("id", 10), BinaryOperation::kOr,
                                             eq("alt_id", 1))},
                        MakeTestSchema());
  EXPECT_TRUE(BuildIntegerPeeks(unbounded, nullptr, MakeTestSchema()).empty());
}

TEST(ScanFilterTest, TryCompileAndMatchSimpleCompare) {
  const Schema schema = MakeTestSchema();

  // INT64 column = constant
  const Expression eq_int = BinaryExpressionExp(
      ColumnValueExp(ColumnName("id")), BinaryOperation::kEquals,
      ConstantValueExp(Value(42)));
  EXPECT_TRUE(IsNonThrowingScanComparison(eq_int, schema));
  auto compiled_int = TryCompileSimpleCompare(eq_int, schema);
  if (!compiled_int.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_EQ(compiled_int->column, 0U);
  EXPECT_TRUE(compiled_int->int_payload);
  EXPECT_EQ(compiled_int->int_constant, 42);

  EXPECT_TRUE(MatchSimpleCompare(
      Row({Value(42), Value(1.5), Value("abc"), Value(42)}), *compiled_int));
  EXPECT_FALSE(MatchSimpleCompare(
      Row({Value(41), Value(1.5), Value("abc"), Value(42)}), *compiled_int));
  EXPECT_FALSE(MatchSimpleCompare(
      Row({Value(), Value(1.5), Value("abc"), Value(42)}), *compiled_int));

  // Flipped constant < DOUBLE column (`10.0 < price` -> `price > 10.0`)
  const Expression lt_double = BinaryExpressionExp(
      ConstantValueExp(Value(10.0)), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("price")));
  auto compiled_dbl = TryCompileSimpleCompare(lt_double, schema);
  if (!compiled_dbl.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_EQ(compiled_dbl->column, 1U);
  EXPECT_EQ(compiled_dbl->op, BinaryOperation::kGreaterThan);
  EXPECT_TRUE(compiled_dbl->double_payload);
  EXPECT_TRUE(MatchSimpleCompare(
      Row({Value(1), Value(12.5), Value("x"), Value(1)}), *compiled_dbl));
  EXPECT_FALSE(MatchSimpleCompare(
      Row({Value(1), Value(9.5), Value("x"), Value(1)}), *compiled_dbl));

  // Column-vs-column compare (`id < alt_id`)
  const Expression col_vs_col = BinaryExpressionExp(
      ColumnValueExp(ColumnName("id")), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("alt_id")));
  auto compiled_col = TryCompileSimpleCompare(col_vs_col, schema);
  if (!compiled_col.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_TRUE(compiled_col->column_payload);
  EXPECT_EQ(compiled_col->column, 0U);
  EXPECT_EQ(compiled_col->right_column, 3U);
  EXPECT_TRUE(MatchSimpleCompare(
      Row({Value(5), Value(0.0), Value("x"), Value(10)}), *compiled_col));
  EXPECT_FALSE(MatchSimpleCompare(
      Row({Value(10), Value(0.0), Value("x"), Value(5)}), *compiled_col));
}

TEST(ScanFilterTest, CoalesceComparisonDropsOnlyRejectingFallbacks) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  for (const auto op :
       {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
        BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
    for (const auto& fallback : {Value(), Value(-1), Value(0), Value(1)}) {
      for (const bool reversed : {false, true}) {
        const auto coalesce = FunctionCallExp(
            "coalesce", {ColumnValueExp("x"), ConstantValueExp(fallback)});
        const auto zero = ConstantValueExp(Value(0));
        const auto expression = reversed
                                    ? BinaryExpressionExp(zero, op, coalesce)
                                    : BinaryExpressionExp(coalesce, op, zero);
        auto missing = expression->TryEvaluate(Row({Value()}), schema);
        if (!missing.HasValue()) {
          ADD_FAILURE() << "expected value";
          return;
        }
        const auto compiled = TryCompileSimpleCompare(expression, schema);
        if (!missing.Value().IsNull() && missing.Value().Truthy()) {
          EXPECT_FALSE(compiled.has_value());
          continue;
        }
        if (!compiled.has_value()) {
          ADD_FAILURE() << expression->ToString();
          return;
        }
        if (!compiled.has_value()) {
          continue;
        }
        for (const auto& value : {Value(), Value(-2), Value(0), Value(2)}) {
          const Row row({value});
          auto expected = expression->TryEvaluate(row, schema);
          if (!expected.HasValue()) {
            ADD_FAILURE() << "expected value";
            return;
          }
          EXPECT_EQ(MatchSimpleCompare(row, *compiled),
                    !expected.Value().IsNull() && expected.Value().Truthy());
        }
      }
    }
  }
  const auto a = BinaryExpressionExp(
      FunctionCallExp("ifnull",
                      {ColumnValueExp("x"), ConstantValueExp(Value(0))}),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(0)));
  EXPECT_TRUE(TryCompileSimpleCompare(a, schema));
}

TEST(ScanFilterTest, MatchPrebuiltMembershipThreeValuedAndExistence) {
  auto set = std::make_shared<FlatIntSet>();
  set->Reserve(4);
  set->Insert(10);
  set->Insert(20);

  PrebuiltMembershipPredicate in_pred{
      .column = 0,
      .negated = false,
      .domain_type = ValueType::kInt64,
      .values = set,
      .runtime_filter = nullptr,
      .contains_null = false,
      .existence = false,
      .string_values = nullptr,
      .distinct_witness_minmax = nullptr,
      .packed_pair_col2 = std::nullopt,
      .packed_pair_type2 = ValueType::kNull,
      .min_int = std::nullopt,
      .max_int = std::nullopt,
  };
  EXPECT_TRUE(MatchPrebuiltMembership(Row({Value(10)}), in_pred));
  EXPECT_FALSE(MatchPrebuiltMembership(Row({Value(30)}), in_pred));
  EXPECT_FALSE(MatchPrebuiltMembership(Row({Value()}), in_pred));

  // NOT IN without NULL in build set: clean miss returns TRUE, NULL probe
  // returns FALSE (UNKNOWN).
  PrebuiltMembershipPredicate not_in_pred = in_pred;
  not_in_pred.negated = true;
  EXPECT_FALSE(MatchPrebuiltMembership(Row({Value(10)}), not_in_pred));
  EXPECT_TRUE(MatchPrebuiltMembership(Row({Value(30)}), not_in_pred));
  EXPECT_FALSE(MatchPrebuiltMembership(Row({Value()}), not_in_pred));

  // NOT IN with NULL in build set: every miss is UNKNOWN -> FALSE.
  PrebuiltMembershipPredicate not_in_with_null = not_in_pred;
  not_in_with_null.contains_null = true;
  EXPECT_FALSE(MatchPrebuiltMembership(Row({Value(30)}), not_in_with_null));

  // NOT EXISTS (existence = true, negated = true, contains_null = false):
  // two-valued, so a NULL probe still keeps the outer row!
  PrebuiltMembershipPredicate not_exists_pred = not_in_pred;
  not_exists_pred.existence = true;
  EXPECT_TRUE(MatchPrebuiltMembership(Row({Value(30)}), not_exists_pred));
  EXPECT_TRUE(MatchPrebuiltMembership(Row({Value()}), not_exists_pred));
}

TEST(ScanFilterTest, CompoundExistsFromCtePreservesPairsAndNullSemantics) {
  using relational_detail::CteMap;
  using relational_detail::FilterCompileEnv;
  using relational_detail::Relation;
  constexpr int64_t kLow = std::numeric_limits<int32_t>::min();
  constexpr int64_t kHigh = std::numeric_limits<int32_t>::max();
  const Schema input_schema(
      "c", {Column("a", ValueType::kInt64), Column("b", ValueType::kDate),
            Column("flag", ValueType::kInt64)});
  const Schema probe_schema(
      "p", {Column("a", ValueType::kInt64), Column("b", ValueType::kDate)});
  const Value first = Value::Date("2000-01-01");
  const Value second = Value::Date("2000-01-02");
  const std::vector<Row> input{
      Row({Value(kLow), first, Value(1)}), Row({Value(kLow), first, Value(1)}),
      Row({Value(kHigh), second, Value(0)}),
      Row({Value(kHigh), Value(), Value(1)}), Row({Value(), second, Value(1)})};
  const std::vector<Row> probes{
      Row({Value(kLow), first}), Row({Value(kLow), second}),
      Row({Value(kHigh), second}), Row({Value(kHigh), Value()}),
      Row({Value(), second})};
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, database,
                        Database::Create("compound-exists-" + RandomString()));
  auto reader = database->BeginReadOnlyContext();
  relational_detail::ExecutionRuntime runtime;
  const TransactionContext::ScopedRuntimeOverride scoped_runtime(reader,
                                                                 &runtime);
  const auto col = [](const char* owner, const char* name) {
    return ColumnValueExp(ColumnName(owner, name));
  };
  const auto pairs = BinaryExpressionExp(
      BinaryExpressionExp(col("c", "a"), BinaryOperation::kEquals,
                          col("p", "a")),
      BinaryOperation::kAnd,
      BinaryExpressionExp(col("p", "b"), BinaryOperation::kEquals,
                          col("c", "b")));
  const auto flag = BinaryExpressionExp(
      col("c", "flag"), BinaryOperation::kEquals, ConstantValueExp(Value(1)));

  auto cte = std::make_shared<Relation>();
  cte->schema = input_schema;
  cte->rows = input;
  const CteMap ctes{{"c", cte}};
  const FilterCompileEnv env{
      .context = &reader, .ctes = &ctes, .input_rows = 64};
  for (const bool filtered : {false, true}) {
    auto subquery = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{{"", ConstantValueExp(Value(1))}},
        std::vector<std::string>{"c"},
        filtered ? BinaryExpressionExp(pairs, BinaryOperation::kAnd, flag)
                 : pairs);
    const std::vector<bool> exists{true, false, !filtered, false, false};
    for (const bool negated : {false, true}) {
      SCOPED_TRACE(testing::Message() << filtered << negated);
      const auto predicate =
          std::make_shared<QueryExpression>(subquery, nullptr, true, negated);

      const auto compiled = CompileScanFilter({predicate}, probe_schema, &env);

      // Subquery EXISTS predicates are lowered by PipelineLowering rather than
      // prebuilt inside CompileScanFilter, so they stay in residual.
      ASSERT_EQ(compiled.residual.size(), 1U);
      ASSERT_TRUE(compiled.prebuilt_membership.empty());

      auto pairs_set = std::make_shared<relational_detail::FlatIntSet>();
      for (const Row& r : input) {
        if (filtered && (r[2].IsNull() || r[2].value.int_value != 1)) {
          continue;
        }
        if (r[0].IsNull() || r[1].IsNull()) {
          continue;
        }
        const int64_t packed = static_cast<int64_t>(
            (static_cast<uint64_t>(static_cast<uint32_t>(r[0].value.int_value))
             << 32) |
            static_cast<uint32_t>(r[1].value.int_value));
        pairs_set->Insert(packed);
      }
      relational_detail::PrebuiltMembershipPredicate membership;
      membership.column = 0;
      membership.domain_type = ValueType::kInt64;
      membership.packed_pair_col2 = 1;
      membership.packed_pair_type2 = ValueType::kDate;
      membership.existence = true;
      membership.negated = negated;
      membership.values = pairs_set;
      for (size_t i = 0; i < probes.size(); ++i) {
        EXPECT_EQ(MatchPrebuiltMembership(probes[i], membership),
                  exists[i] != negated)
            << i;
      }
    }
  }
}

TEST(ScanFilterTest, MorselMembershipPreservesNullAndSparseKeysWithStaleStats) {
  using relational_detail::CteMap;
  using relational_detail::FilterCompileEnv;
  const Schema member_schema(
      "members",
      {Column("k", ValueType::kInt64), Column("padding", ValueType::kVarChar)});
  const Schema probe_schema("probe", {Column("key", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, database,
      Database::Create("morsel-membership-" + RandomString()));
  constexpr int64_t kRows = 5000;
  {
    auto writer = database->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table,
                          database->CreateTable(writer, member_schema));
    const Value padding(std::string(1200, 'p'));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          table
              .Insert(writer.txn_,
                      Row({i % 7 == 0 ? Value() : Value(i * 2), padding}))
              .GetStatus());
    }
    TableStatistics stats(member_schema);
    stats.Assign(65'536, {ColumnStats(ValueType::kInt64),
                          ColumnStats(ValueType::kVarChar)});
    ASSERT_SUCCESS(database->UpdateStatistics(writer, "members", stats));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto& memory = ProcessMemoryBudget::Global();
  struct RestoreColumnarLimit {
    ProcessMemoryBudget& memory;
    size_t bytes;
    RestoreColumnarLimit(ProcessMemoryBudget& mem, size_t b)
        : memory(mem), bytes(b) {}
    RestoreColumnarLimit(const RestoreColumnarLimit&) = delete;
    RestoreColumnarLimit& operator=(const RestoreColumnarLimit&) = delete;
    RestoreColumnarLimit(RestoreColumnarLimit&&) = delete;
    RestoreColumnarLimit& operator=(RestoreColumnarLimit&&) = delete;
    ~RestoreColumnarLimit() { memory.SetColumnarPoolLimitForTest(bytes); }
  } restore(memory, memory.ColumnarPoolLimit());
  memory.SetColumnarPoolLimitForTest(1);
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 4);
  auto reader = database->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        reader.GetTable("members"));
  ASSERT_GE(table->BuildScanMorsels(reader.txn_, 8).size(), 4U);
  relational_detail::ExecutionRuntime runtime;
  const TransactionContext::ScopedRuntimeOverride runtime_scope(reader,
                                                                &runtime);
  const CteMap ctes;
  const FilterCompileEnv env{
      .context = &reader, .ctes = &ctes, .input_rows = 64};
  const auto subquery = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{{"k", ColumnValueExp("k")}},
      std::vector<std::string>{"members"}, nullptr);
  const auto key = ColumnValueExp("key");
  const auto in =
      std::make_shared<QueryExpression>(subquery, key, false, false);
  const auto not_in =
      std::make_shared<QueryExpression>(subquery, key, false, true);

  const auto positive = CompileScanFilter({in}, probe_schema, &env);
  const auto negative = CompileScanFilter({not_in}, probe_schema, &env);

  // Subquery IN/NOT IN predicates are lowered by PipelineLowering rather than
  // prebuilt inside CompileScanFilter, so they stay in residual.
  ASSERT_EQ(positive.residual.size(), 1U);
  ASSERT_EQ(negative.residual.size(), 1U);
  ASSERT_TRUE(positive.prebuilt_membership.empty());
  ASSERT_TRUE(negative.prebuilt_membership.empty());

  auto values = std::make_shared<relational_detail::FlatIntSet>();
  bool contains_null = false;
  for (auto it = table->BeginFullScan(reader.txn_); it.IsValid(); ++it) {
    if ((*it)[0].IsNull()) {
      contains_null = true;
    } else {
      values->Insert((*it)[0].value.int_value);
    }
  }
  relational_detail::PrebuiltMembershipPredicate members;
  members.column = 0;
  members.domain_type = ValueType::kInt64;
  members.values = values;
  members.contains_null = contains_null;
  members.negated = false;
  relational_detail::PrebuiltMembershipPredicate neg_members = members;
  neg_members.negated = true;
  EXPECT_EQ(members.values->Size(),
            static_cast<size_t>(kRows - ((kRows + 6) / 7)));
  EXPECT_TRUE(members.contains_null);
  EXPECT_TRUE(MatchPrebuiltMembership(Row({Value(12)}), members));
  for (const Value& probe : {Value(13), Value(14), Value()}) {
    EXPECT_FALSE(MatchPrebuiltMembership(Row({probe}), members));
    EXPECT_FALSE(MatchPrebuiltMembership(Row({probe}), neg_members));
  }
}

TEST(ScanFilterTest, StringMembershipPreservesNullEmptyAndCollationSemantics) {
  auto strings = std::make_shared<relational_detail::MembershipStringSet>();
  strings->insert("ABC");
  PrebuiltMembershipPredicate pred;
  pred.column = 0;
  pred.domain_type = ValueType::kVarChar;
  pred.string_values = strings;
  EXPECT_TRUE(MatchPrebuiltMembership(Row({Value("ABC")}), pred));
  EXPECT_FALSE(MatchPrebuiltMembership(Row({Value("abc")}), pred));
  EXPECT_TRUE(
      MatchPrebuiltMembership(Row({Value("abc").WithCollation(2)}), pred));
  EXPECT_FALSE(MatchPrebuiltMembership(Row({Value()}), pred));
  pred.negated = true;
  EXPECT_TRUE(MatchPrebuiltMembership(Row({Value("missing")}), pred));
  pred.contains_null = true;
  EXPECT_FALSE(MatchPrebuiltMembership(Row({Value("missing")}), pred));
  strings->clear();
  pred.contains_null = false;
  EXPECT_TRUE(MatchPrebuiltMembership(Row({Value()}), pred));
}

TEST(ScanFilterTest, EvaluateConjunctsTolerantSuppressesSiblingErrorsOnReject) {
  const Expression pass_expr = ConstantValueExp(Value(true));
  const Expression reject_expr = ConstantValueExp(Value(false));
  const Expression error_expr = ConstantValueExp(Value(42));  // sentinel

  auto eval = [&](const Expression& e) -> StatusOr<Value> {
    if (e == error_expr) {
      return Status(StatusCode::kRuntimeError, "division by zero");
    }
    return e->TryEvaluate(Row{}, Schema{});
  };

  // Error + FALSE -> FALSE suppresses the error.
  StatusOr<bool> suppressed =
      EvaluateConjunctsTolerant({error_expr, reject_expr}, eval);
  if (!suppressed.HasValue()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_FALSE(suppressed.Value());

  // Error + NULL -> NULL rejects in WHERE and suppresses non-fatal errors
  // (docs/ir/70-pipeline-ir-v0.1.md §8.17, docs/ir/73-execution-contract.md).
  const Expression null_expr = ConstantValueExp(Value());
  StatusOr<bool> null_suppressed =
      EvaluateConjunctsTolerant({error_expr, null_expr}, eval);
  ASSERT_TRUE(null_suppressed.HasValue());
  EXPECT_FALSE(null_suppressed.Value());
  StatusOr<bool> null_first =
      EvaluateConjunctsTolerant({null_expr, error_expr}, eval);
  ASSERT_TRUE(null_first.HasValue());
  EXPECT_FALSE(null_first.Value());

  // Error + TRUE -> error surfaces.
  StatusOr<bool> surfaced =
      EvaluateConjunctsTolerant({pass_expr, error_expr}, eval);
  EXPECT_FALSE(surfaced.HasValue());
}

TEST(ScanFilterTest, RejectingSiblingCannotHideResourceOrCancellationErrors) {
  const auto first = ConstantValueExp(Value(1));
  const auto reject = ConstantValueExp(Value(0));
  for (const auto code : {StatusCode::kQueryCanceled, StatusCode::kTooBigData,
                          StatusCode::kMemoryLimitExceeded}) {
    const auto result = EvaluateConjunctsTolerant(
        {first, reject}, [&](const Expression& e) -> StatusOr<Value> {
          if (e == first) return Status(code, "aborted");
          return Value(0);
        });

    ASSERT_FALSE(result.HasValue());
    EXPECT_EQ(result.GetStatus().GetCode(), code);
  }
}

TEST(ScanFilterTest, BuildIntegerPeeksRemapsProjectedColumns) {
  const Schema full_schema = MakeTestSchema();
  const Schema projected_schema(
      "test", {Column(ColumnName("code"), ValueType::kVarChar),
               Column(ColumnName("alt_id"), ValueType::kInt64)});
  const std::vector<slot_t> projection = {2, 3};

  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("alt_id")), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(500)));
  const CompiledScanFilter filter =
      CompileScanFilter({pred}, projected_schema, nullptr);
  const auto peeks = BuildIntegerPeeks(filter, &projection, full_schema);
  ASSERT_EQ(peeks.size(), 1U);
  EXPECT_EQ(peeks[0].column, 3U);
  EXPECT_EQ(peeks[0].constant, 500);
}

TEST(ScanFilterTest, ConstantInMembershipCompilesTenElementIntAndStringLists) {
  const Schema schema = MakeTestSchema();

  // >8 constant arithmetic INT64 items: compiles to PrebuiltMembershipPredicate
  // via TryCompileConstantInMembership (and preserves NULL UNKNOWN semantics).
  std::vector<Expression> int_items;
  int_items.reserve(10);
  for (int64_t i = 0; i < 10; ++i) {
    int_items.push_back(BinaryExpressionExp(ConstantValueExp(Value(100)),
                                            BinaryOperation::kAdd,
                                            ConstantValueExp(Value(i))));
  }
  const Expression int_in =
      InExpressionExp(ColumnValueExp(ColumnName("id")), std::move(int_items));
  const CompiledScanFilter int_filter = CompileScanFilter({int_in}, schema);
  ASSERT_TRUE(int_filter.residual.empty());
  ASSERT_EQ(int_filter.prebuilt_membership.size(), 1U);
  for (int64_t v = 98; v <= 112; ++v) {
    EXPECT_EQ(
        MatchPrebuiltMembership(Row({Value(v), Value(), Value(), Value()}),
                                int_filter.prebuilt_membership[0]),
        v >= 100 && v < 110);
  }
  EXPECT_FALSE(
      MatchPrebuiltMembership(Row({Value(), Value(), Value(), Value()}),
                              int_filter.prebuilt_membership[0]));

  // >8 constant VarChar literals: compiles to PrebuiltMembershipPredicate
  // string set.
  std::vector<Expression> str_items;
  str_items.reserve(10);
  for (int i = 0; i < 10; ++i) {
    str_items.push_back(ConstantValueExp(Value("k" + std::to_string(i))));
  }
  const Expression str_in =
      InExpressionExp(ColumnValueExp(ColumnName("code")), std::move(str_items));
  const CompiledScanFilter str_filter = CompileScanFilter({str_in}, schema);
  ASSERT_TRUE(str_filter.residual.empty());
  ASSERT_EQ(str_filter.prebuilt_membership.size(), 1U);
  EXPECT_TRUE(
      MatchPrebuiltMembership(Row({Value(), Value(), Value("k7"), Value()}),
                              str_filter.prebuilt_membership[0]));
  EXPECT_FALSE(
      MatchPrebuiltMembership(Row({Value(), Value(), Value("k99"), Value()}),
                              str_filter.prebuilt_membership[0]));
  EXPECT_FALSE(
      MatchPrebuiltMembership(Row({Value(), Value(), Value(), Value()}),
                              str_filter.prebuilt_membership[0]));
}

TEST(ScanFilterTest, SingletonInUsesComparisonWithCanonicalNullSemantics) {
  for (const Value& member : {Value(42), Value(42.5), Value("Electronics")}) {
    const Schema schema("single", {Column("v", member.type)});
    for (const bool negated : {false, true}) {
      Expression predicate = InExpressionExp(ColumnValueExp(ColumnName("v")),
                                             {ConstantValueExp(member)});
      if (negated) {
        predicate = UnaryExpressionExp(predicate, UnaryOperation::kNot);
      }
      const auto filter = CompileScanFilter({predicate}, schema);
      ASSERT_TRUE(filter.residual.empty());
      ASSERT_EQ(filter.simple.size(), 1U);
      const Value other = member.type == ValueType::kVarChar  ? Value("Books")
                          : member.type == ValueType::kDouble ? Value(7.5)
                                                              : Value(7);
      for (const Value& probe : {Value(), member, other}) {
        const Row row({probe});
        auto canonical = predicate->TryEvaluate(row, schema);
        if (!canonical.HasValue()) {
          ADD_FAILURE() << "expected value";
          return;
        }
        EXPECT_EQ(MatchSimpleCompare(row, filter.simple.front()),
                  !canonical.Value().IsNull() && canonical.Value().Truthy());
      }
    }
    // A NULL member must retain UNKNOWN, including under NOT IN.
    const auto null_filter =
        CompileScanFilter({InExpressionExp(ColumnValueExp(ColumnName("v")),
                                           {ConstantValueExp(Value())})},
                          schema);
    EXPECT_TRUE(null_filter.simple.empty());
  }
}

TEST(ScanFilterTest,
     InvalidDateRuntimeConstantPropagatesInsteadOfSilentReject) {
  const Schema schema("", {Column("d", ValueType::kDate)});
  const auto expression =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("2000-01-01")));
  const auto compiled = TryCompileSimpleCompare(expression, schema);
  if (!compiled.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  if (!compiled->date_string_payload) {
    ADD_FAILURE() << "date comparison did not retain its string payload";
    return;
  }
  // A parameter rebind can replace the parsed literal with an unparsable
  // string after compilation; the failed coercion must surface as an error,
  // not a clean per-row reject.
  SimpleComparePredicate rebound =
      *compiled;  // NOLINT(bugprone-unchecked-optional-access)
  rebound.date_string_payload = false;
  rebound.constant = Value("invalid date");
  const Row row({Value::DateFromDays(11138)});
  Status error{Status::kSuccess};
  EXPECT_FALSE(MatchSimpleCompare(row, rebound, &error));
  EXPECT_FALSE(error.ok())
      << "a failed DATE coercion was folded into an ordinary reject";
}

TEST(ScanFilterTest, UnsignedTaggingLimitedToReferencedColumns) {
  Column unsigned_column(ColumnName("u"), ValueType::kInt64);
  unsigned_column.SetUnsigned(true);
  const Schema schema(
      "test", {Column(ColumnName("id"), ValueType::kInt64), unsigned_column});
  // A predicate over only the signed column must not disable the fast paths
  // because of an untouched unsigned column.
  const auto signed_filter = CompileScanFilter(
      {BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kEquals,
                           ConstantValueExp(Value(5)))},
      schema);
  EXPECT_FALSE(signed_filter.needs_unsigned_tagging);
  EXPECT_TRUE(signed_filter.unsigned_columns.empty());
  // The unsigned column itself still requires tagging.
  const auto unsigned_filter = CompileScanFilter(
      {BinaryExpressionExp(ColumnValueExp("u"), BinaryOperation::kEquals,
                           ConstantValueExp(Value(5)))},
      schema);
  EXPECT_TRUE(unsigned_filter.needs_unsigned_tagging);
  ASSERT_EQ(unsigned_filter.unsigned_columns.size(), 1U);
  EXPECT_EQ(unsigned_filter.unsigned_columns[0], 1);
}

TEST(ScanFilterTest, ManualNullBinaryChildrenStayOnResidualPath) {
  const Schema schema("test", {Column(ColumnName("id"), ValueType::kInt64)});
  // Hand-built AST nodes may carry null operands; compiling must not crash.
  const Expression broken_equals = BinaryExpressionExp(
      Expression(), BinaryOperation::kEquals, ConstantValueExp(Value(5)));
  const Expression broken_child = BinaryExpressionExp(
      ColumnValueExp("id"), BinaryOperation::kEquals, Expression());
  const CompiledScanFilter filter =
      CompileScanFilter({broken_equals, broken_child}, schema);
  EXPECT_GE(filter.residual.size(), 1U);
}

TEST(ScanFilterTest, IndependentWorkerCursorsEvaluateNullableStageResiduals) {
  using relational_detail::CompileWorkerFilter;
  using relational_detail::MatchScanFilterWorker;
  using relational_detail::WorkerScanFilterPrograms;
  using enum BinaryOperation;
  const Schema schema(
      "test", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const auto k = ColumnValueExp("k"), v = ColumnValueExp("v");
  const auto num = [](int n) { return ConstantValueExp(Value(n)); };
  const auto positive = BinaryExpressionExp(
      BinaryExpressionExp(num(8), kDivide, v), kGreaterThan, num(0));
  const auto filter = CompileScanFilter({positive}, schema);
  const auto programs = CompileWorkerFilter(filter, schema);

  ASSERT_TRUE(filter.residual_program);
  ASSERT_TRUE(filter.residual_program->UsesStage());
  ASSERT_TRUE(programs.complete);
  WorkerScanFilterPrograms::Cursor a(programs), b(programs);
  const Row missing({Value(1), Value()}), zero({Value(1), Value(0)}),
      two({Value(1), Value(2)});

  EXPECT_EQ(MatchScanFilterWorker(two, schema, filter, a), 1);
  EXPECT_EQ(MatchScanFilterWorker(missing, schema, filter, b), 0);
  EXPECT_EQ(MatchScanFilterWorker(zero, schema, filter, a), 2);
  EXPECT_EQ(MatchScanFilterWorker(two, schema, filter, b), 1);
  EXPECT_EQ(MatchScanFilterWorker(missing, schema, filter, a), 0);
  EXPECT_TRUE(a.error.ok());
  EXPECT_TRUE(b.error.ok());

  // Only nonthrowing residuals may move into a disjunctive branch.
  const auto first =
      BinaryExpressionExp(BinaryExpressionExp(k, kEquals, num(1)), kAnd,
                          UnaryExpressionExp(v, UnaryOperation::kIsNull));
  const auto disjunction =
      BinaryExpressionExp(first, kOr, BinaryExpressionExp(k, kEquals, num(2)));
  const auto branches = CompileScanFilter({disjunction}, schema);
  const auto alternatives = CompileWorkerFilter(branches, schema);

  ASSERT_TRUE(alternatives.complete);
  ASSERT_EQ(alternatives.branch_residuals.size(), 2U);
  ASSERT_TRUE(alternatives.branch_residuals[0]);
  EXPECT_TRUE(alternatives.branch_residuals[0]->UsesStage());
  WorkerScanFilterPrograms::Cursor cursor(alternatives);
  EXPECT_EQ(MatchScanFilterWorker(missing, schema, branches, cursor), 1);
  EXPECT_EQ(MatchScanFilterWorker(two, schema, branches, cursor), 0);
  EXPECT_EQ(MatchScanFilterWorker(Row({Value(2), Value(3)}), schema, branches,
                                  cursor),
            1);
}

TEST(ScanFilterTest, LikeTrailingEscapeDoesNotBypassErrorInOrDisjunction) {
  const Schema schema("test", {Column(ColumnName("s"), ValueType::kVarChar)});
  const Expression bad_like =
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                          ConstantValueExp(Value(std::string(R"(\\\\\)"))));
  const Expression always_true = BinaryExpressionExp(
      ColumnValueExp("s"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(std::string(""))));
  const Expression disj =
      BinaryExpressionExp(bad_like, BinaryOperation::kOr, always_true);
  const Row row({Value(std::string("AAAAA"))});

  const CompiledScanFilter filter = CompileScanFilter({disj}, schema);
  const relational_detail::WorkerScanFilterPrograms programs =
      relational_detail::CompileWorkerFilter(filter, schema);
  relational_detail::WorkerScanFilterPrograms::Cursor cursor(programs);

  EXPECT_FALSE(disj->TryEvaluate(row, schema).HasValue());
  if (programs.complete) {
    EXPECT_NE(
        relational_detail::MatchScanFilterWorker(row, schema, filter, cursor),
        1);
  }
}

TEST(ScanFilterTest,
     LikeTrailingEscapeInsideAndBranchDoesNotShortCircuitOnNull) {
  const Schema schema("test", {Column(ColumnName("i"), ValueType::kInt64),
                               Column(ColumnName("s"), ValueType::kVarChar)});
  const Expression branch0 = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                          ConstantValueExp(Value(std::string("abc\\")))));
  const Expression branch1 =
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(std::string("AAAAA"))));
  const Expression disj =
      BinaryExpressionExp(branch0, BinaryOperation::kOr, branch1);
  const Row row({Value(), Value(std::string(""))});

  const CompiledScanFilter filter = CompileScanFilter({disj}, schema);
  const relational_detail::WorkerScanFilterPrograms programs =
      relational_detail::CompileWorkerFilter(filter, schema);
  relational_detail::WorkerScanFilterPrograms::Cursor cursor(programs);

  EXPECT_FALSE(disj->TryEvaluate(row, schema).HasValue());
  if (programs.complete) {
    EXPECT_NE(
        relational_detail::MatchScanFilterWorker(row, schema, filter, cursor),
        1);
  }
}

TEST(ScanFilterTest, LikeEscapedUnderscoreAndCiPatternCompileToSimple) {
  const Schema schema("test", {Column(ColumnName("s"), ValueType::kVarChar)});
  const Expression escaped_like =
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                          ConstantValueExp(Value(std::string(R"(foo\_bar%)"))));
  const Expression ci_like = BinaryExpressionExp(
      ColumnValueExp("s"), BinaryOperation::kLike,
      ConstantValueExp(Value(std::string("Alpha%")).WithCollation(2)));
  const Expression ci_unescaped_underscore = BinaryExpressionExp(
      ColumnValueExp("s"), BinaryOperation::kLike,
      ConstantValueExp(Value(std::string("a_b")).WithCollation(2)));

  const CompiledScanFilter escaped_filter =
      CompileScanFilter({escaped_like}, schema);
  const CompiledScanFilter ci_filter = CompileScanFilter({ci_like}, schema);
  const CompiledScanFilter bad_ci_filter =
      CompileScanFilter({ci_unescaped_underscore}, schema);

  ASSERT_EQ(escaped_filter.simple.size(), 1U);
  EXPECT_TRUE(escaped_filter.residual.empty());
  EXPECT_TRUE(
      MatchSimpleCompare(Row({Value("foo_bar123")}), escaped_filter.simple[0]));
  EXPECT_FALSE(
      MatchSimpleCompare(Row({Value("fooXbar123")}), escaped_filter.simple[0]));
  EXPECT_TRUE(MatchSimpleCompare(Row({Value("FOO_BAR123").WithCollation(2)}),
                                 escaped_filter.simple[0]));

  ASSERT_EQ(ci_filter.simple.size(), 1U);
  EXPECT_TRUE(ci_filter.residual.empty());
  EXPECT_TRUE(
      MatchSimpleCompare(Row({Value("alpha_one")}), ci_filter.simple[0]));
  EXPECT_TRUE(
      MatchSimpleCompare(Row({Value("ALPHA_TWO")}), ci_filter.simple[0]));
  EXPECT_FALSE(
      MatchSimpleCompare(Row({Value("beta_one")}), ci_filter.simple[0]));

  // Unescaped '_' with CI collation must stay on the residual error path.
  EXPECT_TRUE(bad_ci_filter.simple.empty());
  ASSERT_EQ(bad_ci_filter.residual.size(), 1U);
}

TEST(ScanFilterTest, WideDisjunctionCrossProductCompilesUpTo128Branches) {
  const Schema schema("test", {Column(ColumnName("a"), ValueType::kInt64),
                               Column(ColumnName("b"), ValueType::kInt64)});
  auto make_or_chain = [](const char* col, int count) {
    Expression acc =
        BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{0})));
    for (int i = 1; i < count; ++i) {
      acc = BinaryExpressionExp(
          std::move(acc), BinaryOperation::kOr,
          BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{i}))));
    }
    return acc;
  };
  const Expression or_a = make_or_chain("a", 8);
  const Expression or_b = make_or_chain("b", 8);

  const CompiledScanFilter filter = CompileScanFilter({or_a, or_b}, schema);

  EXPECT_TRUE(filter.residual.empty());
  EXPECT_EQ(filter.disjunctive_branches.size(), 64U);
}

TEST(ScanFilterTest, ExactIntLiteralAgainstDoubleNormalizesConstantType) {
  const Schema schema("test", {Column(ColumnName("d"), ValueType::kDouble)});
  constexpr int64_t kExactMax = int64_t{1} << 53;
  const Expression in_range = BinaryExpressionExp(
      ColumnValueExp("d"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(kExactMax)));
  const Expression neg_range =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(-kExactMax)));
  const Expression out_of_range =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(kExactMax + 1)));

  const auto hi = TryCompileSimpleCompare(in_range, schema);
  const auto lo = TryCompileSimpleCompare(neg_range, schema);
  const auto big = TryCompileSimpleCompare(out_of_range, schema);

  ASSERT_TRUE(hi.has_value());
  EXPECT_TRUE(hi->double_payload);
  EXPECT_EQ(hi->constant.type, ValueType::kDouble);
  EXPECT_EQ(hi->double_constant, static_cast<double>(kExactMax));
  ASSERT_TRUE(lo.has_value());
  EXPECT_TRUE(lo->double_payload);
  EXPECT_EQ(lo->constant.type, ValueType::kDouble);
  EXPECT_EQ(lo->double_constant, static_cast<double>(-kExactMax));
  if (big.has_value()) {
    EXPECT_FALSE(big->double_payload);
  }
}

TEST(ScanFilterTest, CollapsesOneSidedAndOpenClosedContiguousIntervals) {
  using BO = BinaryOperation;
  const Schema schema("test", {Column(ColumnName("d"), ValueType::kDouble),
                               Column(ColumnName("i"), ValueType::kInt64),
                               Column(ColumnName("other"), ValueType::kInt64)});
  auto cmp = [](const char* col, BO op, Value v) {
    return BinaryExpressionExp(ColumnValueExp(col), op,
                               ConstantValueExp(std::move(v)));
  };
  auto band = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kAnd, std::move(b));
  };
  auto bor = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kOr, std::move(b));
  };
  auto eval_worker = [&](const CompiledScanFilter& f, const Row& r) {
    const auto progs = relational_detail::CompileWorkerFilter(f, schema);
    relational_detail::WorkerScanFilterPrograms::Cursor cur(progs);
    return MatchScanFilterWorker(r, schema, f, cur);
  };

  // (-inf, 250] U [100, 200] U [150, 300] => d <= 300.0 (with INT64 literals)
  // and [50, +inf) U [100, 200] U [150, 300] => d >= 50.0.
  const Expression upper_or =
      bor(bor(cmp("d", BO::kLessThanEquals, Value(int64_t{250})),
              band(cmp("d", BO::kGreaterThanEquals, Value(int64_t{100})),
                   cmp("d", BO::kLessThanEquals, Value(int64_t{200})))),
          band(cmp("d", BO::kGreaterThanEquals, Value(int64_t{150})),
               cmp("d", BO::kLessThanEquals, Value(int64_t{300}))));
  const Expression lower_or =
      bor(bor(cmp("d", BO::kGreaterThanEquals, Value(int64_t{50})),
              band(cmp("d", BO::kGreaterThanEquals, Value(int64_t{100})),
                   cmp("d", BO::kLessThanEquals, Value(int64_t{200})))),
          band(cmp("d", BO::kGreaterThanEquals, Value(int64_t{150})),
               cmp("d", BO::kLessThanEquals, Value(int64_t{300}))));

  const CompiledScanFilter collapsed =
      CompileScanFilter({upper_or, lower_or}, schema);

  EXPECT_TRUE(collapsed.residual.empty());
  EXPECT_TRUE(collapsed.disjunctive_branches.empty());
  ASSERT_EQ(collapsed.simple.size(), 2U);
  EXPECT_EQ(collapsed.simple[0].op, BO::kLessThanEquals);
  EXPECT_EQ(collapsed.simple[0].constant.type, ValueType::kDouble);
  EXPECT_EQ(collapsed.simple[0].double_constant, 300.0);
  EXPECT_EQ(collapsed.simple[1].op, BO::kGreaterThanEquals);
  EXPECT_EQ(collapsed.simple[1].constant.type, ValueType::kDouble);
  EXPECT_EQ(collapsed.simple[1].double_constant, 50.0);

  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const CompiledScanFilter upper_only = CompileScanFilter({upper_or}, schema);
  ASSERT_EQ(upper_only.simple.size(), 1U);
  EXPECT_TRUE(upper_only.disjunctive_branches.empty());
  for (const Value& v :
       {Value(), Value(qnan), Value(-inf), Value(-0.0), Value(0.0),
        Value(275.0), Value(300.0), Value(300.5), Value(inf)}) {
    const Row r({v, Value(int64_t{0}), Value(int64_t{0})});
    const auto ast = upper_or->TryEvaluate(r, schema);
    ASSERT_TRUE(ast.HasValue());
    const int want = (!ast.Value().IsNull() && ast.Value().Truthy()) ? 1 : 0;
    EXPECT_EQ(eval_worker(upper_only, r), want) << v;
  }

  // Touching half-open [1, 5) U [5, 10] collapses; open-open [1, 5) U (5, 10]
  // has a gap at 5 and must not collapse.
  const CompiledScanFilter touching =
      CompileScanFilter({bor(band(cmp("d", BO::kGreaterThanEquals, Value(1.0)),
                                  cmp("d", BO::kLessThan, Value(5.0))),
                             band(cmp("d", BO::kGreaterThanEquals, Value(5.0)),
                                  cmp("d", BO::kLessThanEquals, Value(10.0))))},
                        schema);
  EXPECT_TRUE(touching.disjunctive_branches.empty());
  EXPECT_EQ(touching.simple.size(), 2U);

  const CompiledScanFilter gap =
      CompileScanFilter({bor(band(cmp("d", BO::kGreaterThanEquals, Value(1.0)),
                                  cmp("d", BO::kLessThan, Value(5.0))),
                             band(cmp("d", BO::kGreaterThan, Value(5.0)),
                                  cmp("d", BO::kLessThanEquals, Value(10.0))))},
                        schema);
  EXPECT_EQ(gap.disjunctive_branches.size(), 2U);
  EXPECT_EQ(eval_worker(gap, Row({Value(5.0), Value(0), Value(0)})), 0);

  // Full-domain DOUBLE (-inf, 5] U [0, +inf) must NOT collapse to IS NOT NULL
  // because NaN fails both branches; INT64 collapses to IS NOT NULL.
  const CompiledScanFilter dbl_all =
      CompileScanFilter({bor(cmp("d", BO::kLessThanEquals, Value(5.0)),
                             cmp("d", BO::kGreaterThanEquals, Value(0.0)))},
                        schema);
  EXPECT_EQ(dbl_all.disjunctive_branches.size(), 2U);
  EXPECT_EQ(eval_worker(dbl_all, Row({Value(qnan), Value(0), Value(0)})), 0);
  EXPECT_EQ(eval_worker(dbl_all, Row({Value(-0.0), Value(0), Value(0)})), 1);

  const CompiledScanFilter int_all = CompileScanFilter(
      {bor(cmp("i", BO::kLessThanEquals, Value(int64_t{5})),
           cmp("i", BO::kGreaterThanEquals, Value(int64_t{0})))},
      schema);
  EXPECT_TRUE(int_all.disjunctive_branches.empty());
  EXPECT_TRUE(int_all.simple.empty());
  ASSERT_EQ(int_all.not_null_columns.size(), 1U);
  EXPECT_EQ(int_all.not_null_columns[0], 1U);
  EXPECT_EQ(eval_worker(int_all, Row({Value(0.0), Value(), Value(0)})), 0);
  EXPECT_EQ(eval_worker(int_all, Row({Value(0.0), Value(99), Value(0)})), 1);

  // A branch carrying IS NOT NULL on another column must not be dropped by
  // interval collapsing.
  const Expression guarded_or =
      bor(band(band(cmp("i", BO::kGreaterThanEquals, Value(int64_t{1})),
                    cmp("i", BO::kLessThanEquals, Value(int64_t{5}))),
               UnaryExpressionExp(ColumnValueExp("other"),
                                  UnaryOperation::kIsNotNull)),
          band(cmp("i", BO::kGreaterThanEquals, Value(int64_t{5})),
               cmp("i", BO::kLessThanEquals, Value(int64_t{10}))));
  const CompiledScanFilter guarded = CompileScanFilter({guarded_or}, schema);
  EXPECT_EQ(guarded.disjunctive_branches.size(), 2U);
  EXPECT_EQ(eval_worker(guarded, Row({Value(0.0), Value(3), Value()})), 0);
  EXPECT_EQ(eval_worker(guarded, Row({Value(0.0), Value(3), Value(1)})), 1);
  EXPECT_EQ(eval_worker(guarded, Row({Value(0.0), Value(7), Value()})), 1);

  // Expanding a residual IN list inside a disjunctive branch must preserve
  // branch.not_null_columns.
  const Expression in_with_nn = bor(
      band(InExpressionExp(ColumnValueExp("d"), {ConstantValueExp(Value(1.0)),
                                                 ConstantValueExp(Value(2.0))}),
           UnaryExpressionExp(ColumnValueExp("other"),
                              UnaryOperation::kIsNotNull)),
      cmp("i", BO::kEquals, Value(int64_t{42})));
  const CompiledScanFilter in_filter = CompileScanFilter({in_with_nn}, schema);
  EXPECT_EQ(eval_worker(in_filter, Row({Value(1.0), Value(0), Value()})), 0);
  EXPECT_EQ(eval_worker(in_filter, Row({Value(1.0), Value(0), Value(9)})), 1);
  EXPECT_EQ(eval_worker(in_filter, Row({Value(9.0), Value(42), Value()})), 1);
}

TEST(ScanFilterTest, NativeTemporalCompileMatchAndCrossTypeGuards) {
  using BO = BinaryOperation;
  const Schema schema("nt", {Column(ColumnName("ts"), ValueType::kTimestamp),
                             Column(ColumnName("ts2"), ValueType::kTimestamp),
                             Column(ColumnName("dt"), ValueType::kDatetime),
                             Column(ColumnName("tm"), ValueType::kTime),
                             Column(ColumnName("iv"), ValueType::kInterval),
                             Column(ColumnName("d"), ValueType::kDate)});
  const Value ts0 = Value::Timestamp({-1, 0, 0});
  const Value ts1 = Value::Timestamp({-1, 999'999'999, 0});
  const Value dt0 = Value::Datetime({-1, 0, 0});
  const Value dt1 = Value::Datetime({0, 0, 0});
  const Value tm0 = Value::TimeFromNanos(kTimeMinNanos);
  const Value tm1 = Value::TimeFromNanos(1'000'000'000LL);
  const Value tm2 = Value::TimeFromNanos(kTimeMaxNanos);
  const Value iv0 = Value::Interval({-1, 2, -3});
  auto cmp = [](const char* col, BO op, Value v) {
    return BinaryExpressionExp(ColumnValueExp(col), op,
                               ConstantValueExp(std::move(v)));
  };

  // Same-type compiles for kTimestamp, kDatetime, kTime, and col-col.
  const auto ts_pred =
      TryCompileSimpleCompare(cmp("ts", BO::kLessThan, ts1), schema);
  ASSERT_TRUE(ts_pred.has_value());
  EXPECT_TRUE(ts_pred->timestamp_payload);
  EXPECT_TRUE(
      MatchSimpleCompare(Row({ts0, ts1, dt0, tm0, iv0, Value()}), *ts_pred));
  EXPECT_FALSE(
      MatchSimpleCompare(Row({ts1, ts1, dt0, tm0, iv0, Value()}), *ts_pred));
  EXPECT_FALSE(MatchSimpleCompare(Row({Value(), ts1, dt0, tm0, iv0, Value()}),
                                  *ts_pred));

  const auto dt_pred =
      TryCompileSimpleCompare(cmp("dt", BO::kGreaterThan, dt0), schema);
  ASSERT_TRUE(dt_pred.has_value());
  EXPECT_TRUE(dt_pred->timestamp_payload);
  EXPECT_TRUE(
      MatchSimpleCompare(Row({ts0, ts1, dt1, tm0, iv0, Value()}), *dt_pred));

  const auto tm_pred =
      TryCompileSimpleCompare(cmp("tm", BO::kGreaterThanEquals, tm1), schema);
  ASSERT_TRUE(tm_pred.has_value());
  EXPECT_TRUE(tm_pred->int_payload);
  EXPECT_EQ(tm_pred->int_constant, tm1.value.int_value);
  EXPECT_FALSE(
      MatchSimpleCompare(Row({ts0, ts1, dt0, tm0, iv0, Value()}), *tm_pred));
  EXPECT_TRUE(
      MatchSimpleCompare(Row({ts0, ts1, dt0, tm2, iv0, Value()}), *tm_pred));

  const auto ts_col = TryCompileSimpleCompare(
      BinaryExpressionExp(ColumnValueExp("ts"), BO::kLessThan,
                          ColumnValueExp("ts2")),
      schema);
  ASSERT_TRUE(ts_col.has_value());
  EXPECT_TRUE(ts_col->column_payload);
  EXPECT_TRUE(
      MatchSimpleCompare(Row({ts0, ts1, dt0, tm0, iv0, Value()}), *ts_col));
  EXPECT_FALSE(
      MatchSimpleCompare(Row({ts1, ts0, dt0, tm0, iv0, Value()}), *ts_col));

  // Cross-type comparisons and native kInterval stay out of simple compare.
  for (const Expression& bad : {
           cmp("ts", BO::kEquals, Value(int64_t{0})),
           cmp("ts", BO::kEquals, Value(0.0)),
           cmp("ts", BO::kEquals, Value("abc")),
           cmp("ts", BO::kEquals, dt0),
           cmp("ts", BO::kEquals, tm0),
           cmp("ts", BO::kEquals, Value::DateFromDays(0)),
           cmp("tm", BO::kEquals, Value(int64_t{0})),
           cmp("tm", BO::kEquals, Value(0.0)),
           cmp("tm", BO::kEquals, Value("00:00:00")),
           cmp("tm", BO::kEquals, Value::DateFromDays(0)),
           cmp("d", BO::kEquals, tm0),
           cmp("iv", BO::kEquals, Value(int64_t{1})),
           cmp("iv", BO::kEquals, Value("0-0 1 0:0:0")),
           cmp("iv", BO::kEquals, iv0),
       }) {
    EXPECT_FALSE(TryCompileSimpleCompare(bad, schema).has_value())
        << bad->ToString();
  }

  // Runtime mismatched cell surfaces an error instead of a silent false.
  Status err = Status::kSuccess;
  EXPECT_FALSE(MatchSimpleCompare(
      Row({Value(int64_t{0}), ts1, dt0, tm0, iv0, Value()}), *ts_pred, &err));
  EXPECT_FALSE(err.ok());
  err = Status::kSuccess;
  EXPECT_FALSE(MatchSimpleCompare(
      Row({ts0, ts1, dt0, Value(int64_t{0}), iv0, Value()}), *tm_pred, &err));
  EXPECT_FALSE(err.ok());

  // kTime IN / NOT IN with NULL compiles to prebuilt_membership; sibling
  // native kInterval column does not disable compilation.
  const Expression tm_in = InExpressionExp(
      ColumnValueExp("tm"), {ConstantValueExp(tm0), ConstantValueExp(tm2),
                             ConstantValueExp(Value())});
  const CompiledScanFilter in_f = CompileScanFilter({tm_in}, schema);
  ASSERT_EQ(in_f.prebuilt_membership.size(), 1U);
  EXPECT_TRUE(in_f.residual.empty());
  EXPECT_TRUE(
      relational_detail::BuildIntegerPeeks(in_f, nullptr, schema).empty());
  auto eval_worker = [&](const CompiledScanFilter& f, const Row& r) {
    const auto progs = relational_detail::CompileWorkerFilter(f, schema);
    relational_detail::WorkerScanFilterPrograms::Cursor cur(progs);
    return MatchScanFilterWorker(r, schema, f, cur);
  };
  EXPECT_EQ(eval_worker(in_f, Row({ts0, ts1, dt0, tm0, iv0, Value()})), 1);
  EXPECT_EQ(eval_worker(in_f, Row({ts0, ts1, dt0, tm1, iv0, Value()})), 0);
  EXPECT_EQ(eval_worker(in_f, Row({ts0, ts1, dt0, Value(), iv0, Value()})), 0);

  const Expression tm_not_in_null =
      UnaryExpressionExp(tm_in, UnaryOperation::kNot);
  const CompiledScanFilter nin_f = CompileScanFilter({tm_not_in_null}, schema);
  ASSERT_EQ(nin_f.prebuilt_membership.size(), 1U);
  EXPECT_EQ(eval_worker(nin_f, Row({ts0, ts1, dt0, tm1, iv0, Value()})), 0);

  // kTime contiguous interval collapse (full domain -> IS NOT NULL).
  const CompiledScanFilter tm_all = CompileScanFilter(
      {BinaryExpressionExp(cmp("tm", BO::kLessThanEquals, tm1), BO::kOr,
                           cmp("tm", BO::kGreaterThanEquals, tm0))},
      schema);
  EXPECT_TRUE(tm_all.disjunctive_branches.empty());
  EXPECT_TRUE(tm_all.simple.empty());
  ASSERT_EQ(tm_all.not_null_columns.size(), 1U);
  EXPECT_EQ(tm_all.not_null_columns[0], 3U);
  EXPECT_EQ(eval_worker(tm_all, Row({ts0, ts1, dt0, Value(), iv0, Value()})),
            0);
  EXPECT_EQ(eval_worker(tm_all, Row({ts0, ts1, dt0, tm2, iv0, Value()})), 1);

  // Sibling native kInterval compiles ts compare and iv IS NOT NULL while
  // leaving iv = iv0 in residual; legacy kVarChar interval still bails out.
  const CompiledScanFilter mixed = CompileScanFilter(
      {cmp("ts", BO::kLessThan, ts1),
       UnaryExpressionExp(ColumnValueExp("iv"), UnaryOperation::kIsNotNull),
       cmp("iv", BO::kEquals, iv0)},
      schema);
  EXPECT_EQ(mixed.simple.size(), 1U);
  EXPECT_EQ(mixed.not_null_columns.size(), 1U);
  EXPECT_EQ(mixed.residual.size(), 1U);
  EXPECT_TRUE(relational_detail::IsNonThrowingScanFilter(
      cmp("ts", BO::kEquals, ts0), schema));
  EXPECT_TRUE(relational_detail::IsNonThrowingScanFilter(
      InExpressionExp(ColumnValueExp("iv"),
                      {ConstantValueExp(iv0), ConstantValueExp(Value())}),
      schema));
  EXPECT_FALSE(relational_detail::IsNonThrowingScanFilter(
      cmp("ts", BO::kEquals, Value("abc")), schema));
}

}  // namespace
}  // namespace tinylamb
