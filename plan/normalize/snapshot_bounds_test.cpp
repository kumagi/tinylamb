/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/normalize/snapshot_bounds.hpp"

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>

namespace tinylamb::normalize {
namespace {

using VT = ValueType;

constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr double kDblMax = std::numeric_limits<double>::max();
constexpr double kInf = std::numeric_limits<double>::infinity();

ValueInterval Dbl(double lo, double hi) {
  const auto iv = ValueInterval::Double(lo, hi);
  EXPECT_TRUE(iv.has_value());
  return iv.value_or(ValueInterval::Null());
}

TEST(SnapshotBoundsTest, Int64ArithmeticIsExactAndFailsClosedOnOverflow) {
  const ValueInterval a = ValueInterval::Int(-5, 10);
  const ValueInterval b = ValueInterval::Int(2, 3);

  const auto sum = IntervalAdd(a, b);
  const auto diff = IntervalSub(a, b);
  const auto prod = IntervalMul(a, b);
  const auto neg = IntervalNeg(a);

  ASSERT_TRUE(sum && diff && prod && neg);
  EXPECT_EQ(sum->type, VT::kInt64);
  EXPECT_TRUE(sum->int_lo == -3 && sum->int_hi == 13);
  EXPECT_TRUE(diff->int_lo == -8 && diff->int_hi == 8);
  EXPECT_TRUE(prod->int_lo == -15 && prod->int_hi == 30);
  EXPECT_TRUE(neg->int_lo == -10 && neg->int_hi == 5);
  EXPECT_FALSE(
      IntervalAdd(ValueInterval::Int(0, kI64Max), ValueInterval::Int(1, 1)));
  EXPECT_FALSE(
      IntervalSub(ValueInterval::Int(kI64Min, 0), ValueInterval::Int(1, 1)));
  EXPECT_FALSE(IntervalMul(ValueInterval::Int(kI64Min, kI64Min),
                           ValueInterval::Int(-1, -1)));
  EXPECT_FALSE(IntervalNeg(ValueInterval::Int(kI64Min, 0)));
  EXPECT_TRUE(IntervalNeg(ValueInterval::Int(kI64Min + 1, 0)));
}

TEST(SnapshotBoundsTest, DoubleArithmeticRoundsOutwardAndRejectsNonFinite) {
  const ValueInterval a = Dbl(1.21, 9968.71);
  const ValueInterval b = Dbl(1.0, 3999.86);

  const auto diff = IntervalSub(a, b);
  const auto half = diff ? IntervalDivConst(*diff, 2.0) : std::nullopt;
  const auto mixed = IntervalMul(a, ValueInterval::Int(-3, 3));

  ASSERT_TRUE(diff && half && mixed);
  EXPECT_EQ(diff->type, VT::kDouble);
  EXPECT_LT(diff->dbl_lo, 1.21 - 3999.86);
  EXPECT_GT(diff->dbl_hi, 9968.71 - 1.0);
  EXPECT_LT(half->dbl_lo, (1.21 - 3999.86) / 2.0);
  EXPECT_GT(half->dbl_hi, (9968.71 - 1.0) / 2.0);
  EXPECT_EQ(mixed->type, VT::kDouble);
  EXPECT_LT(mixed->dbl_lo, -3.0 * 9968.71);
  EXPECT_FALSE(ValueInterval::Double(0.0, kInf));
  EXPECT_FALSE(ValueInterval::Double(std::nan(""), 1.0));
  EXPECT_FALSE(ValueInterval::Double(0.0, kDblMax));
  EXPECT_FALSE(IntervalMul(Dbl(0.0, 1e300), Dbl(0.0, 1e300)));
  EXPECT_FALSE(IntervalDivConst(Dbl(0.0, 1e300), 1e-300));
  EXPECT_FALSE(IntervalDivConst(Dbl(0.0, 1.0), 0.0));
  EXPECT_FALSE(IntervalDivConst(Dbl(0.0, 1.0), kInf));
}

TEST(SnapshotBoundsTest, NullPropagatesAndHullRequiresOneType) {
  const ValueInterval null = ValueInterval::Null();
  const ValueInterval i = ValueInterval::Int(1, 2);

  const auto add = IntervalAdd(null, i);
  const auto hull = IntervalHull(null, ValueInterval::Int(5, 9));
  const auto hull2 = hull ? IntervalHull(*hull, i) : std::nullopt;

  ASSERT_TRUE(add && hull2);
  EXPECT_EQ(add->type, VT::kNull);
  EXPECT_TRUE(hull2->int_lo == 1 && hull2->int_hi == 9);
  EXPECT_FALSE(IntervalHull(i, Dbl(0.0, 1.0)));
}

TEST(SnapshotBoundsTest, SumBoundsInt64AndDoubleTotals) {
  const uint64_t rows = 28'800'000;

  const bool money = SumCannotOverflow(Dbl(-10000.0, 10000.0), rows);
  const bool ints = SumCannotOverflow(ValueInterval::Int(-20, 20), rows);

  EXPECT_TRUE(money);
  EXPECT_TRUE(ints);
  EXPECT_TRUE(SumCannotOverflow(ValueInterval::Null(), kMaxProofRowBound));
  EXPECT_FALSE(SumCannotOverflow(ValueInterval::Int(0, kI64Max), 2));
  EXPECT_TRUE(SumCannotOverflow(ValueInterval::Int(0, kI64Max), 1));
  EXPECT_FALSE(SumCannotOverflow(ValueInterval::Int(kI64Min, 0), 2));
  EXPECT_FALSE(SumCannotOverflow(Dbl(0.0, 1e300), 2));
  EXPECT_FALSE(SumCannotOverflow(Dbl(-1.0, 1.0), kMaxProofRowBound + 1));
  EXPECT_FALSE(RowBoundMul(kMaxProofRowBound, 2));
  EXPECT_FALSE(RowBoundAdd(kMaxProofRowBound, 1));
  EXPECT_EQ(RowBoundMul(0, kMaxProofRowBound), std::optional<uint64_t>(0));
  EXPECT_EQ(RowBoundAdd(2, 3), std::optional<uint64_t>(5));
}

}  // namespace
}  // namespace tinylamb::normalize
