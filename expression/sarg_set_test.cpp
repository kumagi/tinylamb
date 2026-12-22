/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/sarg_set.hpp"

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/numeric.hpp"

namespace tinylamb {
namespace {

using BO = BinaryOperation;
using VT = ValueType;

constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
constexpr uint64_t kU64Max = std::numeric_limits<uint64_t>::max();

SargSet Cmp(SargDomain d, BO op, const Value& v) {
  auto s = SargSet::FromComparison(d, op, v);
  EXPECT_TRUE(s.has_value());
  return std::move(*s);
}

TEST(SargSetTest, UnsupportedAndMismatchedDomainsFailClosed) {
  const SargDomain dbl{VT::kDouble};
  const SargDomain iv{VT::kInterval};
  const SargDomain i64{VT::kInt64, false};
  const SargDomain u64{VT::kInt64, true};
  const SargDomain dt{VT::kDate};
  const SargDomain str{VT::kVarChar, false, Collation::kNone};
  const SargDomain bin{VT::kVarChar, false, Collation::kBinary};

  EXPECT_FALSE(dbl.IsSupported());
  EXPECT_FALSE(iv.IsSupported());
  EXPECT_FALSE(SargSet::FromComparison(dbl, BO::kEquals, Value(1.0)));
  EXPECT_FALSE(SargSet::FromComparison(i64, BO::kEquals, Value()));
  EXPECT_FALSE(SargSet::FromComparison(i64, BO::kEquals,
                                       Value(int64_t{1}).WithUnsigned()));
  EXPECT_FALSE(SargSet::FromComparison(u64, BO::kEquals, Value(int64_t{1})));
  EXPECT_FALSE(SargSet::FromComparison(dt, BO::kEquals,
                                       Value(std::string("2024-01-01"))));
  EXPECT_FALSE(SargSet::FromComparison(
      bin, BO::kEquals,
      ApplyCollation(Value(std::string("a")), Collation::kCaseInsensitive)));
  EXPECT_FALSE(SargSet::FromComparison(str, BO::kEquals,
                                       Value::DateFromDays(kDateMinDays)));
}

TEST(SargSetTest, Int64UnionOverlapAdjacentAndComplement) {
  const SargDomain i64{VT::kInt64, false};
  const SargSet r13 =
      SargSet::Intersect(Cmp(i64, BO::kGreaterThanEquals, Value(int64_t{1})),
                         Cmp(i64, BO::kLessThanEquals, Value(int64_t{3})));
  const SargSet r24 =
      SargSet::Intersect(Cmp(i64, BO::kGreaterThanEquals, Value(int64_t{2})),
                         Cmp(i64, BO::kLessThanEquals, Value(int64_t{4})));
  const SargSet r46 =
      SargSet::Intersect(Cmp(i64, BO::kGreaterThanEquals, Value(int64_t{4})),
                         Cmp(i64, BO::kLessThanEquals, Value(int64_t{6})));

  const SargSet u14 = SargSet::Union(r13, r24);
  const SargSet u16 = SargSet::Union(r13, r46);
  const SargSet comp =
      SargSet::Union(Cmp(i64, BO::kLessThan, Value(int64_t{5})),
                     Cmp(i64, BO::kGreaterThan, Value(int64_t{5})));

  ASSERT_EQ(u14.Intervals().size(), 1U);
  EXPECT_EQ(u14.Intervals()[0].lo->value, Value(int64_t{1}));
  EXPECT_EQ(u14.Intervals()[0].hi->value, Value(int64_t{4}));
  ASSERT_EQ(u16.Intervals().size(), 1U);
  EXPECT_EQ(u16.Intervals()[0].lo->value, Value(int64_t{1}));
  EXPECT_EQ(u16.Intervals()[0].hi->value, Value(int64_t{6}));
  EXPECT_TRUE(SargSet::Union(r13, r13.Complement()).IsAll());
  EXPECT_TRUE(SargSet::Intersect(r13, r13.Complement()).IsEmpty());
  const auto excl = comp.TryExtractExcludedPoints(8);
  ASSERT_TRUE(excl.has_value());
  ASSERT_EQ(excl->size(), 1U);
  EXPECT_EQ((*excl)[0], Value(int64_t{5}));
}

TEST(SargSetTest, DiscreteEmptySingletonBoundariesAndExcludedPoints) {
  const SargDomain i64{VT::kInt64, false};
  const SargDomain u64{VT::kInt64, true};

  const SargSet gap =
      SargSet::Intersect(Cmp(i64, BO::kGreaterThan, Value(int64_t{5})),
                         Cmp(i64, BO::kLessThan, Value(int64_t{6})));
  const SargSet single =
      SargSet::Intersect(Cmp(i64, BO::kGreaterThan, Value(int64_t{4})),
                         Cmp(i64, BO::kLessThan, Value(int64_t{6})));
  const SargSet below_min = Cmp(i64, BO::kLessThan, Value(kI64Min));
  const SargSet above_max = Cmp(i64, BO::kGreaterThan, Value(kI64Max));
  const SargSet at_min = Cmp(i64, BO::kLessThanEquals, Value(kI64Min));
  const SargSet ge_min = Cmp(i64, BO::kGreaterThanEquals, Value(kI64Min));
  const SargSet ne12 =
      SargSet::Intersect(Cmp(i64, BO::kNotEquals, Value(int64_t{1})),
                         Cmp(i64, BO::kNotEquals, Value(int64_t{2})));
  const SargSet u_max =
      Cmp(u64, BO::kGreaterThanEquals,
          Value(static_cast<int64_t>(kU64Max)).WithUnsigned());

  EXPECT_TRUE(gap.IsEmpty());
  ASSERT_EQ(single.Intervals().size(), 1U);
  EXPECT_TRUE(single.Intervals()[0].IsSingleton(i64));
  EXPECT_EQ(single.Intervals()[0].lo->value, Value(int64_t{5}));
  EXPECT_TRUE(below_min.IsEmpty());
  EXPECT_TRUE(above_max.IsEmpty());
  EXPECT_TRUE(at_min.Intervals()[0].IsSingleton(i64));
  EXPECT_TRUE(ge_min.IsAll());
  const auto excl = ne12.TryExtractExcludedPoints(8);
  ASSERT_TRUE(excl.has_value());
  ASSERT_EQ(excl->size(), 2U);
  EXPECT_EQ((*excl)[0], Value(int64_t{1}));
  EXPECT_EQ((*excl)[1], Value(int64_t{2}));
  EXPECT_TRUE(u_max.Intervals()[0].IsSingleton(u64));
  EXPECT_FALSE(u_max.Contains(Value(int64_t{0}).WithUnsigned()));
  EXPECT_TRUE(
      u_max.Contains(Value(static_cast<int64_t>(kU64Max)).WithUnsigned()));
}

TEST(SargSetTest, DatePreservesOpenBoundsAndNonDiscreteTypesWork) {
  const SargDomain dt{VT::kDate};
  const SargDomain str{VT::kVarChar, false, Collation::kNone};
  const SargDomain ci{VT::kVarChar, false, Collation::kCaseInsensitive};
  const SargDomain num{VT::kNumeric};

  const SargSet d_half = SargSet::Intersect(
      Cmp(dt, BO::kGreaterThanEquals, Value::Date("2024-01-01")),
      Cmp(dt, BO::kLessThan, Value::Date("2025-01-01")));
  const SargSet d_empty =
      SargSet::Intersect(Cmp(dt, BO::kGreaterThan, Value::Date("2024-01-01")),
                         Cmp(dt, BO::kLessThan, Value::Date("2024-01-02")));
  const SargSet s_open =
      SargSet::Intersect(Cmp(str, BO::kGreaterThan, Value(std::string("a"))),
                         Cmp(str, BO::kLessThan, Value(std::string("b"))));
  const SargSet ci_eq = SargSet::Intersect(
      Cmp(ci, BO::kGreaterThanEquals, Value(std::string("A"))),
      Cmp(ci, BO::kLessThanEquals, Value(std::string("a"))));
  const SargSet n_set = SargSet::Intersect(
      Cmp(num, BO::kGreaterThanEquals,
          Value::Numeric(Numeric128::FromInt64(1))),
      Cmp(num, BO::kLessThanEquals, Value::Numeric(Numeric128::FromInt64(3))));

  ASSERT_EQ(d_half.Intervals().size(), 1U);
  EXPECT_TRUE(d_half.Intervals()[0].lo->inclusive);
  EXPECT_FALSE(d_half.Intervals()[0].hi->inclusive);
  EXPECT_TRUE(d_empty.IsEmpty());
  EXPECT_FALSE(s_open.IsEmpty());
  EXPECT_TRUE(s_open.Contains(Value(std::string("aa"))));
  EXPECT_FALSE(s_open.TryExtractPoints(16).has_value());
  ASSERT_EQ(ci_eq.Intervals().size(), 1U);
  EXPECT_TRUE(ci_eq.Intervals()[0].IsSingleton(ci));
  EXPECT_TRUE(
      n_set.Contains(Value::Numeric(Numeric128::Parse("2.5").MoveValue())));
  EXPECT_FALSE(
      n_set.Contains(Value::Numeric(Numeric128::Parse("3.1").MoveValue())));
}

TEST(SargSetTest, TryExtractPointsRespectsCap) {
  const SargDomain i64{VT::kInt64, false};
  const std::vector<Value> vals = {Value(int64_t{1}), Value(int64_t{3}),
                                   Value(int64_t{5})};

  const auto pts_set = SargSet::FromPoints(i64, vals);

  ASSERT_TRUE(pts_set.has_value());
  EXPECT_EQ(pts_set->Intervals().size(), 3U);
  EXPECT_FALSE(pts_set->TryExtractPoints(2).has_value());
  const auto got = pts_set->TryExtractPoints(3);
  ASSERT_TRUE(got.has_value());
  EXPECT_EQ(got->size(), 3U);
}

}  // namespace
}  // namespace tinylamb
