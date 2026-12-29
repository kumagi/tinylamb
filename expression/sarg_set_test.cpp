/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/sarg_set.hpp"

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/interval_expression.hpp"
#include "gtest/gtest.h"
#include "query/sql_engine.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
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
  const SargDomain i64{VT::kInt64, false};
  const SargDomain u64{VT::kInt64, true};
  const SargDomain dt{VT::kDate};
  const SargDomain str{VT::kVarChar, false, Collation::kNone};
  const SargDomain bin{VT::kVarChar, false, Collation::kBinary};

  EXPECT_FALSE(dbl.IsSupported());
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

TEST(SargSetTest, IntervalUsesEvaluatorFieldWiseOrderAndStaysDense) {
  const SargDomain iv{VT::kInterval};
  const auto ivl = [](int64_t months, int64_t days, int64_t nanos) {
    return Value::Interval(
        IntervalValue{.months = months, .days = days, .nanos = nanos});
  };
  constexpr int64_t kDayNanos = int64_t{86400} * 1000000000;
  const std::vector<Value> samples = {
      ivl(0, 0, 0),      ivl(0, 0, -1),        ivl(0, 0, 1),
      ivl(0, 1, 0),      ivl(0, 0, kDayNanos), ivl(0, 30, 0),
      ivl(1, 0, 0),      ivl(1, -40, 0),       ivl(-1, 400, 0),
      ivl(0, 1, 1),      ivl(kI64Max, 0, 0),   ivl(kI64Min, kI64Min, 0),
      ivl(0, 0, kI64Max)};

  const SargSet month =
      SargSet::Intersect(Cmp(iv, BO::kGreaterThanEquals, ivl(0, 1, 0)),
                         Cmp(iv, BO::kLessThan, ivl(1, 0, 0)));
  const SargSet gap =
      SargSet::Intersect(Cmp(iv, BO::kGreaterThan, ivl(0, 1, 0)),
                         Cmp(iv, BO::kLessThan, ivl(0, 1, 1)));
  const SargSet point =
      SargSet::Intersect(Cmp(iv, BO::kGreaterThanEquals, ivl(0, 30, 0)),
                         Cmp(iv, BO::kLessThanEquals, ivl(0, 30, 0)));
  const SargSet empty =
      SargSet::Intersect(Cmp(iv, BO::kGreaterThan, ivl(0, 30, 0)),
                         Cmp(iv, BO::kLessThanEquals, ivl(0, 30, 0)));

  EXPECT_TRUE(iv.IsSupported());
  EXPECT_FALSE(iv.IsDiscrete());
  EXPECT_FALSE((SargDomain{VT::kInterval, true}).IsSupported());
  EXPECT_FALSE((SargDomain{VT::kInterval, false, Collation::kCaseInsensitive})
                   .IsSupported());
  EXPECT_FALSE(SargSet::FromComparison(iv, BO::kEquals, Value(int64_t{30})));
  EXPECT_FALSE(
      SargSet::FromComparison(iv, BO::kEquals, Value(std::string("1 day"))));
  EXPECT_FALSE(SargSet::FromComparison(iv, BO::kEquals, Value()));
  EXPECT_FALSE(SargSet::FromComparison(SargDomain{VT::kInt64, false},
                                       BO::kEquals, ivl(0, 1, 0)));
  // Field-wise order: 30 DAY != 1 MONTH and 24 HOUR != 1 DAY.
  EXPECT_TRUE(month.Contains(ivl(0, 30, 0)));
  EXPECT_TRUE(month.Contains(ivl(0, 400, 0)));
  EXPECT_FALSE(month.Contains(ivl(1, 0, 0)));
  EXPECT_FALSE(month.Contains(ivl(0, 0, kDayNanos)));
  // Dense: (1 DAY, 1 DAY + 1ns) is never claimed empty.
  EXPECT_FALSE(gap.IsEmpty());
  EXPECT_FALSE(gap.TryExtractPoints(4).has_value());
  EXPECT_TRUE(empty.IsEmpty());
  const auto pts = point.TryExtractPoints(1);
  ASSERT_TRUE(pts.has_value());
  ASSERT_EQ(pts->size(), 1U);
  EXPECT_EQ(pts->front(), ivl(0, 30, 0));
  EXPECT_TRUE(SargSet::Union(month, month.Complement()).IsAll());
  for (const BO op :
       {BO::kEquals, BO::kNotEquals, BO::kLessThan, BO::kLessThanEquals,
        BO::kGreaterThan, BO::kGreaterThanEquals}) {
    for (const Value& rhs : samples) {
      const SargSet s = Cmp(iv, op, rhs);
      for (const Value& lhs : samples) {
        const StatusOr<Value> want = TryEvaluateBinary(op, lhs, rhs);
        ASSERT_TRUE(want.HasValue());
        EXPECT_EQ(s.Contains(lhs), want.Value().Truthy())
            << lhs.AsString() << " op=" << static_cast<int>(op) << " "
            << rhs.AsString();
      }
    }
  }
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

TEST(SargSetTest, ColumnMetaDomainAndAtomParsing) {
  Column ci("ci", VT::kVarChar);
  ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column u("u", VT::kInt64);
  u.SetUnsigned(true);
  Column b("b", VT::kInt64);
  b.SetBool(true);
  const Column x("x", VT::kInt64);
  const Column s("s", VT::kVarChar);
  const Column d("d", VT::kDouble);
  const auto meta_of = [&](const ColumnName& c) -> const Column* {
    for (const Column* col :
         std::initializer_list<const Column*>{&ci, &u, &b, &x, &s, &d}) {
      if (c.name == col->Name().name) {
        return col;
      }
    }
    return nullptr;
  };
  const auto lit = [](const Value& v) { return ConstantValueExp(v); };
  const Expression cx = ColumnValueExp(ColumnName("t", "x"));

  const auto lt = ParseColumnSargAtom(
      BinaryExpressionExp(cx, BO::kLessThan, lit(Value(int64_t{5}))), meta_of);
  const auto flipped = ParseColumnSargAtom(
      BinaryExpressionExp(lit(Value(int64_t{5})), BO::kGreaterThan, cx),
      meta_of);
  const auto in = ParseColumnSargAtom(
      InExpressionExp(cx, {lit(Value(int64_t{1})), lit(Value(int64_t{3}))}),
      meta_of);
  const auto with_null = ParseColumnSargAtom(
      InExpressionExp(cx, {lit(Value(int64_t{1})), lit(Value())}), meta_of);
  const auto coerced = ParseColumnSargAtom(
      BinaryExpressionExp(cx, BO::kLessThan, lit(Value(5.0))), meta_of);
  const auto col_col = ParseColumnSargAtom(
      BinaryExpressionExp(cx, BO::kLessThan, ColumnValueExp("s")), meta_of);
  const auto unknown = ParseColumnSargAtom(
      BinaryExpressionExp(ColumnValueExp("zz"), BO::kLessThan,
                          lit(Value(int64_t{5}))),
      meta_of);

  EXPECT_TRUE(SargDomainOfColumn(&x).has_value());
  EXPECT_TRUE(SargDomainOfColumn(&s).has_value());
  EXPECT_TRUE(SargDomainOfColumn(&u).has_value());
  ASSERT_TRUE(SargDomainOfColumn(&ci).has_value());
  EXPECT_EQ(SargDomainOfColumn(&ci)->collation, Collation::kCaseInsensitive);
  EXPECT_FALSE(SargDomainOfColumn(&b).has_value());
  EXPECT_FALSE(SargDomainOfColumn(&d).has_value());
  EXPECT_FALSE(SargDomainOfColumn(nullptr).has_value());
  EXPECT_FALSE(SargLiteralInDomain(Value(int64_t{5}), *SargDomainOfColumn(&u)));
  EXPECT_TRUE(SargLiteralInDomain(Value(int64_t{5}).WithUnsigned(),
                                  *SargDomainOfColumn(&u)));
  ASSERT_TRUE(lt.has_value());
  EXPECT_EQ(lt->column, ColumnName("t", "x"));
  EXPECT_TRUE(lt->set.Contains(Value(int64_t{4})));
  EXPECT_FALSE(lt->set.Contains(Value(int64_t{5})));
  ASSERT_TRUE(flipped.has_value());
  EXPECT_TRUE(flipped->set.Contains(Value(int64_t{4})));
  EXPECT_FALSE(flipped->set.Contains(Value(int64_t{5})));
  ASSERT_TRUE(in.has_value());
  EXPECT_TRUE(in->set.Contains(Value(int64_t{3})));
  EXPECT_FALSE(in->set.Contains(Value(int64_t{2})));
  EXPECT_FALSE(with_null.has_value());
  EXPECT_FALSE(coerced.has_value());
  EXPECT_FALSE(col_col.has_value());
  EXPECT_FALSE(unknown.has_value());
}

TEST(SargSetTest, ColumnPredicateTreeUnitesAndIntersects) {
  const Column x("x", VT::kInt64);
  const Column y("y", VT::kInt64);
  const auto meta_of = [&](const ColumnName& c) -> const Column* {
    return c.name == "x" ? &x : (c.name == "y" ? &y : nullptr);
  };
  const auto cmp = [](const char* col, BO op, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), op,
                               ConstantValueExp(Value(v)));
  };
  const auto both = [](const Expression& l, BO op, const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };

  const auto disj = ParseColumnSargPredicate(
      both(cmp("x", BO::kLessThan, 3), BO::kOr,
           both(cmp("x", BO::kGreaterThan, 8), BO::kAnd,
                cmp("x", BO::kLessThan, 10))),
      meta_of);
  const auto mixed_cols = ParseColumnSargPredicate(
      both(cmp("x", BO::kLessThan, 3), BO::kOr, cmp("y", BO::kGreaterThan, 8)),
      meta_of);

  ASSERT_TRUE(disj.has_value());
  EXPECT_TRUE(disj->set.Contains(Value(int64_t{2})));
  EXPECT_FALSE(disj->set.Contains(Value(int64_t{5})));
  EXPECT_TRUE(disj->set.Contains(Value(int64_t{9})));
  EXPECT_FALSE(disj->set.Contains(Value(int64_t{10})));
  EXPECT_FALSE(mixed_cols.has_value());
}

TEST(SargSetTest, IntervalAndCaseInsensitiveColumnDomainsAndPredicates) {
  Column ci("ci", VT::kVarChar);
  ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin("bin", VT::kVarChar);
  bin.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Column plain("plain", VT::kVarChar);
  const Column iv("iv", VT::kInterval);
  const auto meta_of = [&](const ColumnName& c) -> const Column* {
    for (const Column* col :
         std::initializer_list<const Column*>{&ci, &bin, &plain, &iv}) {
      if (c.name == col->Name().name) {
        return col;
      }
    }
    return nullptr;
  };
  const auto lit = [](const Value& v) { return ConstantValueExp(v); };
  const auto ivl = [](int64_t months, int64_t days, int64_t nanos) {
    return Value::Interval(
        IntervalValue{.months = months, .days = days, .nanos = nanos});
  };
  const Value a_ci =
      Value(std::string("A"))
          .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Value a_bin =
      Value(std::string("a"))
          .WithCollation(static_cast<uint8_t>(Collation::kBinary));

  const auto iv_dom = SargDomainOfColumn(&iv);
  const auto ci_dom = SargDomainOfColumn(&ci);
  const auto plain_dom = SargDomainOfColumn(&plain);

  ASSERT_TRUE(iv_dom.has_value());
  EXPECT_EQ(iv_dom->type, VT::kInterval);
  EXPECT_FALSE(iv_dom->IsDiscrete());
  EXPECT_TRUE(SargLiteralInDomain(ivl(0, 1, 0), *iv_dom));
  EXPECT_FALSE(SargLiteralInDomain(Value(int64_t{1}), *iv_dom));

  ASSERT_TRUE(ci_dom.has_value());
  EXPECT_EQ(ci_dom->type, VT::kVarChar);
  EXPECT_EQ(ci_dom->collation, Collation::kCaseInsensitive);
  EXPECT_FALSE(ci_dom->IsDiscrete());
  EXPECT_FALSE(SargDomainOfColumn(&bin).has_value());
  EXPECT_TRUE(SargLiteralInDomain(Value(std::string("a")), *ci_dom));
  EXPECT_TRUE(SargLiteralInDomain(a_ci, *ci_dom));
  EXPECT_FALSE(SargLiteralInDomain(a_bin, *ci_dom));
  ASSERT_TRUE(plain_dom.has_value());
  EXPECT_FALSE(SargLiteralInDomain(a_ci, *plain_dom));
  EXPECT_FALSE(SargLiteralInDomain(a_bin, *plain_dom));

  const Expression c_iv = ColumnValueExp(ColumnName("t", "iv"));
  const auto iv_range = ParseColumnSargPredicate(
      BinaryExpressionExp(
          BinaryExpressionExp(c_iv, BO::kGreaterThanEquals, lit(ivl(0, 1, 0))),
          BO::kAnd,
          BinaryExpressionExp(c_iv, BO::kLessThan, lit(ivl(1, 0, 0)))),
      meta_of);
  ASSERT_TRUE(iv_range.has_value());
  EXPECT_TRUE(iv_range->set.Contains(ivl(0, 30, 0)));
  EXPECT_FALSE(iv_range->set.Contains(ivl(1, 0, 0)));
  EXPECT_FALSE(ParseColumnSargAtom(BinaryExpressionExp(c_iv, BO::kEquals,
                                                       lit(Value(int64_t{1}))),
                                   meta_of)
                   .has_value());

  const Expression c_ci = ColumnValueExp(ColumnName("t", "ci"));
  const auto ci_eq = ParseColumnSargPredicate(
      BinaryExpressionExp(
          BinaryExpressionExp(c_ci, BO::kEquals, lit(Value(std::string("a")))),
          BO::kAnd,
          BinaryExpressionExp(c_ci, BO::kEquals, lit(Value(std::string("A"))))),
      meta_of);
  ASSERT_TRUE(ci_eq.has_value());
  ASSERT_EQ(ci_eq->set.Intervals().size(), 1U);
  EXPECT_TRUE(ci_eq->set.Intervals()[0].IsSingleton(*ci_dom));
  EXPECT_TRUE(ci_eq->set.Contains(Value(std::string("a"))));
  EXPECT_TRUE(ci_eq->set.Contains(Value(std::string("A"))));
  EXPECT_TRUE(ci_eq->set.Contains(a_ci));

  const auto ci_le = ParseColumnSargPredicate(
      BinaryExpressionExp(BinaryExpressionExp(c_ci, BO::kGreaterThanEquals,
                                              lit(Value(std::string("a")))),
                          BO::kAnd,
                          BinaryExpressionExp(c_ci, BO::kLessThanEquals,
                                              lit(Value(std::string("B"))))),
      meta_of);
  ASSERT_TRUE(ci_le.has_value());
  EXPECT_TRUE(ci_le->set.Contains(Value(std::string("A"))));
  EXPECT_TRUE(ci_le->set.Contains(Value(std::string("b"))));
  EXPECT_TRUE(ci_le->set.Contains(Value(std::string("ab"))));
  EXPECT_FALSE(ci_le->set.Contains(Value(std::string("c"))));

  const auto ci_empty = ParseColumnSargPredicate(
      BinaryExpressionExp(
          BinaryExpressionExp(c_ci, BO::kEquals, lit(Value(std::string("a")))),
          BO::kAnd,
          BinaryExpressionExp(c_ci, BO::kNotEquals,
                              lit(Value(std::string("A"))))),
      meta_of);
  ASSERT_TRUE(ci_empty.has_value());
  EXPECT_TRUE(ci_empty->set.IsEmpty());

  const auto ci_in = ParseColumnSargAtom(
      InExpressionExp(c_ci, {lit(Value(std::string("a"))),
                             lit(Value(std::string("A"))), lit(a_ci)}),
      meta_of);
  ASSERT_TRUE(ci_in.has_value());
  const auto ci_pts = ci_in->set.TryExtractPoints(4);
  ASSERT_TRUE(ci_pts.has_value());
  EXPECT_EQ(ci_pts->size(), 1U);
  EXPECT_TRUE(ci_in->set.Contains(Value(std::string("A"))));

  const SargSet not_in = ci_in->set.Complement();
  EXPECT_FALSE(not_in.Contains(Value(std::string("a"))));
  EXPECT_FALSE(not_in.Contains(Value(std::string("A"))));
  EXPECT_FALSE(not_in.Contains(a_ci));
  EXPECT_TRUE(not_in.Contains(Value(std::string("b"))));
  EXPECT_FALSE(ParseColumnSargAtom(
                   BinaryExpressionExp(c_ci, BO::kEquals, lit(a_bin)), meta_of)
                   .has_value());
  EXPECT_FALSE(
      ParseColumnSargAtom(
          InExpressionExp(c_ci, {lit(Value(std::string("a"))), lit(a_bin)}),
          meta_of)
          .has_value());
  EXPECT_TRUE(ParseColumnSargAtom(
                  BinaryExpressionExp(c_ci, BO::kEquals, lit(a_ci)), meta_of)
                  .has_value());
  EXPECT_FALSE(ParseColumnSargAtom(
                   BinaryExpressionExp(ColumnValueExp(ColumnName("t", "plain")),
                                       BO::kEquals, lit(a_ci)),
                   meta_of)
                   .has_value());
}

TEST(SargSetTest, IntervalExpLiteralsParseAndMatchSqlEvaluation) {
  const Column iv("iv", VT::kInterval);
  const Column x("x", VT::kInt64);
  const auto meta_of = [&](const ColumnName& c) -> const Column* {
    return c.name == "iv" ? &iv : (c.name == "x" ? &x : nullptr);
  };
  const auto ivl = [](int64_t months, int64_t days, int64_t nanos) {
    return Value::Interval(
        IntervalValue{.months = months, .days = days, .nanos = nanos});
  };
  const Expression c_iv = ColumnValueExp(ColumnName("t", "iv"));
  const Expression iv_1d = IntervalExpressionExp(1, "DAY");
  const Expression iv_1m = IntervalExpressionExp(1, "MONTH");

  const auto ge_1d = ParseColumnSargAtom(
      BinaryExpressionExp(c_iv, BO::kGreaterThanEquals, iv_1d), meta_of);
  const auto flipped_le = ParseColumnSargAtom(
      BinaryExpressionExp(iv_1d, BO::kLessThanEquals, c_iv), meta_of);
  const auto range = ParseColumnSargPredicate(
      BinaryExpressionExp(
          BinaryExpressionExp(c_iv, BO::kGreaterThanEquals, iv_1d), BO::kAnd,
          BinaryExpressionExp(c_iv, BO::kLessThan, iv_1m)),
      meta_of);
  const auto in_list =
      ParseColumnSargAtom(InExpressionExp(c_iv, {iv_1d, iv_1m}), meta_of);
  const auto wrong_col = ParseColumnSargAtom(
      BinaryExpressionExp(ColumnValueExp("x"), BO::kEquals, iv_1d), meta_of);

  ASSERT_TRUE(ge_1d.has_value());
  EXPECT_TRUE(ge_1d->set.Contains(ivl(0, 1, 0)));
  EXPECT_FALSE(ge_1d->set.Contains(ivl(0, 0, 0)));
  ASSERT_TRUE(flipped_le.has_value());
  EXPECT_TRUE(flipped_le->set.Contains(ivl(0, 1, 0)));
  EXPECT_FALSE(flipped_le->set.Contains(ivl(0, 0, 0)));
  ASSERT_TRUE(range.has_value());
  EXPECT_TRUE(range->set.Contains(ivl(0, 30, 0)));
  EXPECT_FALSE(range->set.Contains(ivl(1, 0, 0)));
  ASSERT_TRUE(in_list.has_value());
  EXPECT_TRUE(in_list->set.Contains(ivl(0, 1, 0)));
  EXPECT_TRUE(in_list->set.Contains(ivl(1, 0, 0)));
  EXPECT_FALSE(in_list->set.Contains(ivl(0, 30, 0)));
  EXPECT_FALSE(wrong_col.has_value());

  auto db_res = Database::Create("sarg_set_iv_sql-" + RandomString());
  ASSERT_TRUE(db_res.HasValue()) << db_res.GetStatus().GetMessage();
  auto db = db_res.MoveValue();
  const auto exec = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    auto r = engine.Execute(ctx, sql);
    ASSERT_TRUE(r.HasValue()) << sql << " -> " << r.GetStatus().GetMessage();
    r.Value().ForEach([](const Row&) {});
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess) << sql;
  };
  const auto query_count = [&](const std::string& where) -> int64_t {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    int64_t count = -1;
    auto r = engine.Execute(ctx, "SELECT COUNT(*) FROM t WHERE " + where);
    EXPECT_TRUE(r.HasValue()) << where << " -> " << r.GetStatus().GetMessage();
    if (r.HasValue()) {
      r.Value().ForEach([&](const Row& row) {
        if (!row.values_.empty() && row.values_[0].type == VT::kInt64) {
          count = row.values_[0].value.int_value;
        }
      });
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << where;
    }
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return count;
  };

  exec("CREATE TABLE t (id INT64, iv INTERVAL)");
  exec(
      "INSERT INTO t VALUES (1, INTERVAL 0 DAY), (2, INTERVAL 1 DAY), "
      "(3, INTERVAL 30 DAY), (4, INTERVAL 1 MONTH)");

  EXPECT_EQ(query_count("iv >= INTERVAL 1 DAY"), 3);
  EXPECT_EQ(query_count("INTERVAL 1 DAY <= iv AND iv < INTERVAL 1 MONTH"), 2);
  EXPECT_EQ(query_count("iv IN (INTERVAL 1 DAY, INTERVAL 1 MONTH)"), 2);
}

}  // namespace
}  // namespace tinylamb
