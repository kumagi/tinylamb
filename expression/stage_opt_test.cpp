/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/stage_opt.hpp"

#include <gtest/gtest.h>

#include <bit>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <string>
#include <vector>

#include "common/hash.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "expression/exact_sum.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/ir_editor.hpp"
#include "expression/jit.hpp"
#include "expression/jit_internal.hpp"
#include "expression/tier_c0.hpp"
#include "type/date.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using Inst = LambScalar::Inst;
using Kind = LambScalar::Kind;
using MaskOp = LambScalar::MaskOp;
using Op = BinaryOperation;
using Unary = UnaryOperation;
using VT = ValueType;
using Cut = StageProgram::CutReason;

StageOptResult OptimizeLambScalar(LambScalar& program,
                                  const StageOptOptions& options = {},
                                  const StageInputGuards& guards = {}) {
  if (!program.Valid()) return {};
  const StageOptStats stats = RewriteLambScalar(program, options);
  StageOptResult res = AnalyzeLambScalar(program, options, guards);
  res.stats.commuted = stats.commuted;
  res.stats.gvn_eliminated = stats.gvn_eliminated;
  res.stats.dce_eliminated = stats.dce_eliminated;
  return res;
}

bool ProveOverflowFree(const LambScalar& program,
                       const StageInputGuards& guards = {},
                       ErrorRegime regime = ErrorRegime::kStrict) {
  StageOptOptions opts;
  opts.regime = regime;
  return AnalyzeLambScalar(program, opts, guards).all_unchecked;
}

TEST(StageOptTest, ZoneMapHasNanAndEnvelopeTrusted) {
  ZoneMap empty;
  EXPECT_FALSE(empty.HasNan());
  EXPECT_FALSE(empty.EnvelopeTrusted());

  ZoneMap only_null;
  only_null.AddNull();
  EXPECT_FALSE(only_null.HasNan());
  EXPECT_TRUE(only_null.EnvelopeTrusted());
  EXPECT_EQ(only_null.ValueCount(), 0U);

  ZoneMap opaque;
  opaque.AddOpaque();
  EXPECT_FALSE(opaque.EnvelopeTrusted());

  ZoneMap only_nan;
  only_nan.AddDouble(std::numeric_limits<double>::quiet_NaN());
  EXPECT_TRUE(only_nan.HasNan());
  EXPECT_FALSE(only_nan.EnvelopeTrusted());

  ZoneMap finite_plus_nan;
  finite_plus_nan.AddDouble(1.0);
  finite_plus_nan.AddDouble(std::numeric_limits<double>::quiet_NaN());
  EXPECT_TRUE(finite_plus_nan.HasNan());
  EXPECT_TRUE(finite_plus_nan.EnvelopeTrusted());

  ZoneMap mixed;
  mixed.AddInt(1);
  mixed.AddDouble(2.0);
  EXPECT_TRUE(mixed.HasNan());
  EXPECT_FALSE(mixed.EnvelopeTrusted());

  mixed.Reset();
  EXPECT_FALSE(mixed.HasNan());
  EXPECT_FALSE(mixed.EnvelopeTrusted());

  ZoneMap reversed;
  reversed.AddIntRange(10, 5, 2);
  EXPECT_FALSE(reversed.EnvelopeTrusted());

  ZoneMap clean_double;
  clean_double.AddDouble(-3.5);
  clean_double.AddDouble(7.25);
  EXPECT_FALSE(clean_double.HasNan());
  EXPECT_TRUE(clean_double.EnvelopeTrusted());
}

TEST(StageOptTest, E1CommutativeCanonicalizationAndThrowingRefusal) {
  // Pure b + a and a + b collapse to a single addition after E1 + E6.
  LambScalar pure{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kBinary, 0, 1, Op::kAdd},
       {Kind::kBinary, 1, 0, Op::kAdd}},
      {2, 3},
  };
  ASSERT_TRUE(pure.Valid());

  const auto pure_res = OptimizeLambScalar(pure);

  ASSERT_TRUE(pure.Valid());
  EXPECT_EQ(pure_res.stats.commuted, 1U);
  EXPECT_EQ(pure_res.stats.gvn_eliminated, 1U);
  EXPECT_EQ(pure.code.size(), 3U);
  EXPECT_EQ(pure.outputs[0], pure.outputs[1]);
  EXPECT_EQ(pure.code[2].lhs, 0U);
  EXPECT_EQ(pure.code[2].rhs, 1U);

  // Two potentially-throwing subtrees must NOT be commuted (error order).
  LambScalar throwing{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kBinary, 0, 1, Op::kModulo},
       {Kind::kBinary, 1, 0, Op::kModulo},
       {Kind::kBinary, 3, 2, Op::kAdd}},
  };
  ASSERT_TRUE(throwing.Valid());

  const auto throw_res = OptimizeLambScalar(throwing);

  ASSERT_TRUE(throwing.Valid());
  EXPECT_EQ(throw_res.stats.commuted, 0U);
  EXPECT_EQ(throwing.code[4].lhs, 3U);
  EXPECT_EQ(throwing.code[4].rhs, 2U);

  // Mixed-type INT64 + DOUBLE must NOT be commuted.
  LambScalar mixed{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kInput, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 1, 0, Op::kAdd, VT::kDouble}},
  };
  ASSERT_TRUE(mixed.Valid());

  const auto mixed_res = OptimizeLambScalar(mixed);

  ASSERT_TRUE(mixed.Valid());
  EXPECT_EQ(mixed_res.stats.commuted, 0U);
  EXPECT_EQ(mixed.code[2].lhs, 1U);
  EXPECT_EQ(mixed.code[2].rhs, 0U);
}

TEST(StageOptTest, E1TrueOnlyAndBoolCanonicalPropagation) {
  // Filter: (a > 0) AND (b > 0) — pure RHS makes both conjuncts TRUE-only.
  LambScalar pure_and{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},
       {Kind::kBinary, 1, 2, Op::kGreaterThan},
       {Kind::kBinary, 3, 4, Op::kAnd}},
      {},
      {},
      {},
      {0},
  };
  ASSERT_TRUE(pure_and.Valid());
  StageOptOptions filter_opts;
  filter_opts.root_true_only = true;

  const auto f_res = AnalyzeLambScalar(pure_and, filter_opts);
  const auto v_res = AnalyzeLambScalar(pure_and);

  EXPECT_TRUE(f_res.facts[5].true_only);
  EXPECT_TRUE(f_res.facts[3].true_only);
  EXPECT_TRUE(f_res.facts[4].true_only);
  EXPECT_FALSE(v_res.facts[5].true_only);
  EXPECT_EQ(f_res.facts[3].bool_canonical, FactStrength::kProven);
  EXPECT_EQ(f_res.facts[5].bool_canonical, FactStrength::kProven);

  // Under NOT, child distinguishes FALSE vs NULL -> NOT TRUE-only.
  LambScalar negated{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       {Kind::kUnary, 2, 0, {}, VT::kInt64, Unary::kNot}},
      {},
      {},
      {},
      {0},
  };
  ASSERT_TRUE(negated.Valid());

  const auto not_res = AnalyzeLambScalar(negated, filter_opts);

  EXPECT_TRUE(not_res.facts[3].true_only);
  EXPECT_FALSE(not_res.facts[2].true_only);

  // When AND's RHS may error, LHS must retain FALSE vs NULL distinction.
  LambScalar err_and{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},
       Inst::MakeMask(MaskOp::kAndRight, 3),
       {Kind::kBinary, 0, 1, Op::kModulo},
       {Kind::kBinary, 5, 2, Op::kGreaterThan},
       {Kind::kBinary, 3, 6, Op::kAnd}},
      {},
      {0, 0, 0, 0, 0, 5, 5, 0},
      {},
      {0},
  };
  ASSERT_TRUE(err_and.Valid());

  const auto err_res = AnalyzeLambScalar(err_and, filter_opts);

  EXPECT_TRUE(err_res.facts[7].true_only);
  EXPECT_FALSE(err_res.facts[3].true_only);
  EXPECT_TRUE(err_res.facts[6].true_only);

  // ZoneMap [0, 1] marks an INT64 input as guarded bool_canonical so kCheckBool
  // becomes unchecked.
  LambScalar check_bool{
      {{Kind::kInput, 0}, {Kind::kCheckBool, 0, 0, Op::kAnd}},
  };
  ASSERT_TRUE(check_bool.Valid());
  ZoneMap zm01;
  zm01.AddIntRange(0, 1, 10);
  const Guard<const ZoneMap*> zm_guards[] = {Guard<const ZoneMap*>(&zm01)};
  StageInputGuards guards;
  guards.zone_maps = zm_guards;

  const auto unguarded = AnalyzeLambScalar(check_bool);
  const auto guarded = AnalyzeLambScalar(check_bool, {}, guards);

  EXPECT_EQ(unguarded.facts[1].unchecked, FactStrength::kNone);
  EXPECT_EQ(guarded.facts[0].bool_canonical, FactStrength::kGuarded);
  EXPECT_EQ(guarded.facts[1].unchecked, FactStrength::kGuarded);
  EXPECT_TRUE(guarded.all_unchecked);
}

TEST(StageOptTest, E2Int64OverflowRefusalAndZoneMapGuard) {
  LambScalar add_one{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kAdd}},
      {},
      {},
      {},
      {1},
  };
  ASSERT_TRUE(add_one.Valid());

  // Unbounded INT64 + 1 can overflow at INT64_MAX.
  EXPECT_FALSE(ProveOverflowFree(add_one));

  // ZoneMap reaching INT64_MAX must still refuse.
  ZoneMap zm_max;
  zm_max.AddIntRange(0, INT64_MAX, 5);
  const Guard<const ZoneMap*> max_g[] = {Guard<const ZoneMap*>(&zm_max)};
  EXPECT_FALSE(ProveOverflowFree(add_one, {.zone_maps = max_g}));

  // ZoneMap in [-100, INT64_MAX - 1] proves INT64 + 1 overflow-free via Guard.
  ZoneMap zm_safe;
  zm_safe.AddIntRange(-100, INT64_MAX - 1, 5);
  const Guard<const ZoneMap*> safe_g[] = {Guard<const ZoneMap*>(&zm_safe)};
  const auto res = AnalyzeLambScalar(add_one, {}, {.zone_maps = safe_g});
  EXPECT_EQ(res.facts[2].unchecked, FactStrength::kGuarded);
  EXPECT_TRUE(res.all_unchecked);
  EXPECT_TRUE(res.used_zone_map_guard);

  // Uninitialized or invalidated ZoneMap must refuse.
  ZoneMap zm_uninit;
  const Guard<const ZoneMap*> uninit_g[] = {Guard<const ZoneMap*>(&zm_uninit)};
  EXPECT_FALSE(ProveOverflowFree(add_one, {.zone_maps = uninit_g}));

  ZoneMap zm_bad;
  zm_bad.AddInt(1);
  zm_bad.AddDouble(2.0);
  const Guard<const ZoneMap*> bad_g[] = {Guard<const ZoneMap*>(&zm_bad)};
  EXPECT_FALSE(ProveOverflowFree(add_one, {.zone_maps = bad_g}));

  // Statically proven: x + 0 is overflow-free for all INT64.
  LambScalar add_zero{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kAdd}},
      {},
      {},
      {},
      {0},
  };
  ASSERT_TRUE(add_zero.Valid());
  const auto zero_res = AnalyzeLambScalar(add_zero);
  EXPECT_EQ(zero_res.facts[2].unchecked, FactStrength::kProven);
  EXPECT_TRUE(zero_res.all_unchecked);

  // INT64_MIN negation and INT64_MIN % -1 are refused.
  LambScalar neg{
      {{Kind::kInput, 0}, {Kind::kUnary, 0, 0, {}, VT::kInt64, Unary::kMinus}}};
  ZoneMap zm_min;
  zm_min.AddIntRange(INT64_MIN, 10, 4);
  const Guard<const ZoneMap*> min_g[] = {Guard<const ZoneMap*>(&zm_min)};
  EXPECT_FALSE(ProveOverflowFree(neg, {.zone_maps = min_g}));

  ZoneMap zm_min_plus1;
  zm_min_plus1.AddIntRange(INT64_MIN + 1, INT64_MAX, 4);
  const Guard<const ZoneMap*> mp1_g[] = {Guard<const ZoneMap*>(&zm_min_plus1)};
  EXPECT_TRUE(ProveOverflowFree(neg, {.zone_maps = mp1_g}));

  LambScalar mod_neg1{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kModulo}},
      {},
      {},
      {},
      {-1},
  };
  EXPECT_FALSE(ProveOverflowFree(mod_neg1, {.zone_maps = min_g}));
  EXPECT_TRUE(ProveOverflowFree(mod_neg1, {.zone_maps = mp1_g}));
}

TEST(StageOptTest, E2DateClampAndOutsideErrorPreservation) {
  LambScalar date_add{
      {{Kind::kInput, 0, 0, {}, VT::kDate},
       {Kind::kImm, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 1, Op::kAdd, VT::kDate}},
      {},
      {},
      {},
      {10},
  };
  ASSERT_TRUE(date_add.Valid());

  // Without ZoneMap, raw DATE input is not trusted to lie in bounds.
  const auto unguarded = AnalyzeLambScalar(date_add);
  EXPECT_EQ(unguarded.facts[0].date_clamp_redundant, FactStrength::kNone);
  EXPECT_EQ(unguarded.facts[2].date_range_check_free, FactStrength::kNone);
  EXPECT_FALSE(unguarded.all_unchecked);

  // Near kDateMaxDays: add + 10 can overflow the DATE domain -> preserve check!
  ZoneMap zm_edge;
  zm_edge.AddDateRange(0, kDateMaxDays - 5, 3);
  const Guard<const ZoneMap*> edge_g[] = {Guard<const ZoneMap*>(&zm_edge)};
  const auto edge = AnalyzeLambScalar(date_add, {}, {.zone_maps = edge_g});
  EXPECT_EQ(edge.facts[0].date_clamp_redundant, FactStrength::kGuarded);
  EXPECT_EQ(edge.facts[2].date_range_check_free, FactStrength::kNone);
  EXPECT_FALSE(edge.all_unchecked);

  // Strictly inside [kDateMinDays, kDateMaxDays - 10] -> both safe & redundant.
  ZoneMap zm_safe;
  zm_safe.AddDateRange(0, kDateMaxDays - 10, 3);
  const Guard<const ZoneMap*> safe_g[] = {Guard<const ZoneMap*>(&zm_safe)};
  const auto safe = AnalyzeLambScalar(date_add, {}, {.zone_maps = safe_g});
  EXPECT_EQ(safe.facts[2].date_range_check_free, FactStrength::kGuarded);
  EXPECT_EQ(safe.facts[2].date_clamp_redundant, FactStrength::kGuarded);
  EXPECT_TRUE(safe.all_unchecked);

  // Out-of-range DATE immediate is NOT marked clamp-redundant.
  LambScalar bad_imm{
      {{Kind::kImm, 0, 0, {}, VT::kDate}}, {}, {}, {}, {kDateMaxDays + 1},
  };
  ASSERT_TRUE(bad_imm.Valid());
  EXPECT_EQ(AnalyzeLambScalar(bad_imm).facts[0].date_clamp_redundant,
            FactStrength::kNone);
}

TEST(StageOptTest, E2DoubleNanInfAndUntrustedZoneMapRefusal) {
  const double two = 2.0;
  LambScalar mul2{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kMultiply, VT::kDouble}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(two)},
  };
  ASSERT_TRUE(mul2.Valid());

  ZoneMap zm_nan;
  zm_nan.AddDouble(1.0);
  zm_nan.AddDouble(std::numeric_limits<double>::quiet_NaN());
  const Guard<const ZoneMap*> nan_g[] = {Guard<const ZoneMap*>(&zm_nan)};
  EXPECT_FALSE(ProveOverflowFree(mul2, {.zone_maps = nan_g}));

  ZoneMap zm_inf;
  zm_inf.AddDouble(std::numeric_limits<double>::infinity());
  const Guard<const ZoneMap*> inf_g[] = {Guard<const ZoneMap*>(&zm_inf)};
  EXPECT_FALSE(ProveOverflowFree(mul2, {.zone_maps = inf_g}));

  ZoneMap zm_huge;
  zm_huge.AddDouble(std::numeric_limits<double>::max());
  const Guard<const ZoneMap*> huge_g[] = {Guard<const ZoneMap*>(&zm_huge)};
  EXPECT_FALSE(ProveOverflowFree(mul2, {.zone_maps = huge_g}));

  ZoneMap zm_ok;
  zm_ok.AddDoubleRange(-1000.0, 1000.0, true, false, 8);
  const Guard<const ZoneMap*> ok_g[] = {Guard<const ZoneMap*>(&zm_ok)};
  EXPECT_TRUE(ProveOverflowFree(mul2, {.zone_maps = ok_g}));

  // Division by range spanning 0 (including -0.0) refuses; strictly positive
  // ok.
  LambScalar div_op{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kInput, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kDivide, VT::kDouble}},
  };
  ZoneMap zm_zero;
  zm_zero.AddDoubleRange(-1.0, 1.0, true, false, 4);
  const Guard<const ZoneMap*> z_g[] = {Guard<const ZoneMap*>(&zm_ok),
                                       Guard<const ZoneMap*>(&zm_zero)};
  EXPECT_FALSE(ProveOverflowFree(div_op, {.zone_maps = z_g}));

  ZoneMap zm_pos;
  zm_pos.AddDoubleRange(1.0, 10.0, true, false, 4);
  const Guard<const ZoneMap*> p_g[] = {Guard<const ZoneMap*>(&zm_ok),
                                       Guard<const ZoneMap*>(&zm_pos)};
  EXPECT_TRUE(ProveOverflowFree(div_op, {.zone_maps = p_g}));
}

TEST(StageOptTest, E3ErrorDataflowPermissiveConjAndFatalNonSuppression) {
  // IFERROR(a % b, 0) catches SQL error; ISERROR(UPPER(s)) keeps kMayFatal.
  LambScalar iferr{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kBinary, 0, 1, Op::kModulo},
       {Kind::kImm, 0},
       {Kind::kIfError, 2, 3}},
      {},
      {},
      {},
      {0},
  };
  ASSERT_TRUE(iferr.Valid());

  const auto iferr_res = AnalyzeLambScalar(iferr);

  EXPECT_EQ(iferr_res.facts[2].error_state, ErrorState::kMaySqlError);
  EXPECT_TRUE(iferr_res.facts[4].error_suppressed);
  EXPECT_EQ(iferr_res.facts[4].error_state, ErrorState::kNever);

  LambScalar fatal_iserr{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kVarChar,
        {},
        ScalarFunctionId::kUpper,
        1},
       {Kind::kIsError, 1}},
  };
  ASSERT_TRUE(fatal_iserr.Valid());

  const auto fatal_res = AnalyzeLambScalar(fatal_iserr);

  EXPECT_EQ(fatal_res.facts[1].error_state, ErrorState::kMayFatal);
  EXPECT_EQ(fatal_res.facts[2].error_state, ErrorState::kMayFatal);
  EXPECT_FALSE(fatal_res.facts[2].error_suppressed);

  // SAFE_ADD suppresses SQL error without claiming fatal suppression.
  LambScalar safe_add{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kCallBuiltin,
        0,
        1,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kSafeAdd,
        2}},
  };
  ASSERT_TRUE(safe_add.Valid());
  const auto safe_res = AnalyzeLambScalar(safe_add);
  EXPECT_TRUE(safe_res.facts[2].error_suppressed);
  EXPECT_EQ(safe_res.facts[2].error_state, ErrorState::kNever);
}

TEST(StageOptTest, E4InRangeNarrowingAndPow2Hints) {
  // (x >= 10) AND (20 >= x) -> reversed upper bound still matches InRange.
  LambScalar in_range{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kBinary, 0, 1, Op::kGreaterThanEquals},
       {Kind::kBinary, 2, 0, Op::kGreaterThanEquals},
       {Kind::kBinary, 3, 4, Op::kAnd}},
      {},
      {},
      {},
      {10, 20},
  };
  ASSERT_TRUE(in_range.Valid());

  const auto ir_res = AnalyzeLambScalar(in_range);

  EXPECT_EQ(ir_res.stats.in_range_detected, 1U);
  LambScalar lowered_ir = in_range;
  const auto ir_lower_stats = LowerLambScalarForExec(lowered_ir);
  ASSERT_TRUE(lowered_ir.Valid());
  EXPECT_EQ(ir_lower_stats.in_range_detected, 1U);
  ASSERT_EQ(lowered_ir.code.back().kind, Kind::kInRange);
  EXPECT_EQ(lowered_ir.code.back().InRangeFlags(),
            LambScalar::kInRangeLoInclusive | LambScalar::kInRangeHiInclusive);

  // Distinct kInput slots mapping to the same physical column match InRange;
  // distinct physical columns do not.
  LambScalar split_in_range{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kBinary, 0, 2, Op::kGreaterThanEquals},
       {Kind::kBinary, 1, 3, Op::kLessThanEquals},
       {Kind::kBinary, 4, 5, Op::kAnd}},
      {},
      {},
      {},
      {10, 20},
  };
  ASSERT_TRUE(split_in_range.Valid());
  const size_t same_col[] = {7, 7};
  const size_t diff_col[] = {7, 8};
  EXPECT_EQ(AnalyzeLambScalar(split_in_range, {.input_columns = same_col})
                .stats.in_range_detected,
            1U);
  EXPECT_EQ(AnalyzeLambScalar(split_in_range, {.input_columns = diff_col})
                .stats.in_range_detected,
            0U);

  // Narrowing from ZoneMap ranges + pow2 shift hints.
  LambScalar arith{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kMultiply},
       {Kind::kImm, 1},
       {Kind::kCallBuiltin,
        2,
        3,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kDiv,
        2}},
      {2, 4},
      {},
      {},
      {8, 16},
  };
  ASSERT_TRUE(arith.Valid());
  ZoneMap zm_i8;
  zm_i8.AddIntRange(-10, 10, 4);
  const Guard<const ZoneMap*> g8[] = {Guard<const ZoneMap*>(&zm_i8)};

  const auto a_res = AnalyzeLambScalar(arith, {}, {.zone_maps = g8});

  EXPECT_EQ(a_res.facts[0].narrow_signed_bits, 8U);
  EXPECT_EQ(a_res.facts[2].narrow_signed_bits, 8U);
  EXPECT_EQ(a_res.facts[2].pow2_shift, 3U);
  EXPECT_EQ(a_res.facts[4].pow2_shift, 4U);

  ZoneMap zm_i16;
  zm_i16.AddIntRange(-1000, 1000, 4);
  const Guard<const ZoneMap*> g16[] = {Guard<const ZoneMap*>(&zm_i16)};
  EXPECT_EQ(AnalyzeLambScalar(arith, {}, {.zone_maps = g16})
                .facts[2]
                .narrow_signed_bits,
            16U);

  ZoneMap zm_i32;
  zm_i32.AddIntRange(0, 100000, 4);
  const Guard<const ZoneMap*> g32[] = {Guard<const ZoneMap*>(&zm_i32)};
  EXPECT_EQ(AnalyzeLambScalar(arith, {}, {.zone_maps = g32})
                .facts[2]
                .narrow_signed_bits,
            32U);
}

TEST(StageOptTest, E6MaskedGvnDominanceEqGroupAndDce) {
  // Sibling opposite-polarity masks (kIsTrue vs kIsNotTrue): must NOT merge
  // `a % b` across non-dominating masks.
  LambScalar sibling{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},
       Inst::MakeMask(MaskOp::kIsTrue, 3),
       {Kind::kBinary, 0, 1, Op::kModulo},
       Inst::MakeMask(MaskOp::kIsNotTrue, 3),
       {Kind::kBinary, 0, 1, Op::kModulo},
       {Kind::kSelect, 3, 0}},
      {},
      {0, 0, 0, 0, 0, 5, 0, 7, 0},
      {5, 7},
      {0},
  };
  ASSERT_TRUE(sibling.Valid());

  const auto sib_res = OptimizeLambScalar(sibling);

  ASSERT_TRUE(sibling.Valid());
  EXPECT_EQ(sib_res.stats.gvn_eliminated, 0U);
  EXPECT_EQ(sibling.code.size(), 9U);

  // Dominating mask (kRootMask -> kIsTrue): CAN merge `a % b` into the earlier
  // root-mask definition without widening its domain.
  LambScalar dominated{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},
       {Kind::kBinary, 0, 1, Op::kModulo},
       Inst::MakeMask(MaskOp::kIsTrue, 3),
       {Kind::kBinary, 0, 1, Op::kModulo},
       {Kind::kSelect, 3, 0}},
      {4, 7},
      {0, 0, 0, 0, 0, 0, 6, 0},
      {6, 2},
      {0},
  };
  ASSERT_TRUE(dominated.Valid());

  const auto dom_res = OptimizeLambScalar(dominated);

  ASSERT_TRUE(dominated.Valid());
  EXPECT_EQ(dom_res.stats.gvn_eliminated, 1U);
  EXPECT_EQ(dominated.code.size(), 6U);  // duplicate mod + now-dead kMask gone

  // Distinct eq_group (rhs) on kFrameSlot must NOT merge; identical eq_group
  // merges.
  LambScalar distinct_eq{
      {{Kind::kInput, 0},
       {Kind::kFrameSlot, 0, 0},
       {Kind::kFrameSlot, 1, 1},
       {Kind::kBinary, 0, 1, Op::kAdd},
       {Kind::kBinary, 0, 2, Op::kAdd}},
      {3, 4},
  };
  ASSERT_TRUE(distinct_eq.Valid());
  EXPECT_EQ(OptimizeLambScalar(distinct_eq).stats.gvn_eliminated, 0U);

  LambScalar same_eq{
      {{Kind::kInput, 0},
       {Kind::kFrameSlot, 0, 0},
       {Kind::kFrameSlot, 1, 0},
       {Kind::kBinary, 0, 1, Op::kAdd},
       {Kind::kBinary, 0, 2, Op::kAdd}},
      {3, 4},
  };
  ASSERT_TRUE(same_eq.Valid());
  const auto eq_res = OptimizeLambScalar(same_eq);
  ASSERT_TRUE(same_eq.Valid());
  EXPECT_EQ(eq_res.stats.gvn_eliminated, 2U);
  EXPECT_EQ(same_eq.outputs[0], same_eq.outputs[1]);

  // Distinct -0.0 and +0.0 kImm literals must NOT merge.
  const double pos_z = 0.0;
  const double neg_z = -0.0;
  LambScalar signed_zero{
      {{Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 1, 0, {}, VT::kDouble}},
      {0, 1},
      {},
      {},
      {std::bit_cast<int64_t>(pos_z), std::bit_cast<int64_t>(neg_z)},
  };
  ASSERT_TRUE(signed_zero.Valid());
  EXPECT_EQ(OptimizeLambScalar(signed_zero).stats.gvn_eliminated, 0U);

  // Nested kMask(kIsTrue, p) under kIsTrue(q) must NOT merge into an earlier
  // root-level kMask(kIsTrue, p) (would drop the enclosing q guard).
  LambScalar nested_mask{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},  // 4: p > 0
       {Kind::kBinary, 1, 2, Op::kGreaterThan},  // 5: q > 0
       Inst::MakeMask(MaskOp::kIsTrue, 4),       // 6: root & (p > 0) -> id 7
       {Kind::kBinary, 0, 3, Op::kAdd},          // 7: p + 1 under mask 7
       {Kind::kSelect, 4, 0},                    // 8: IF(p>0, p+1, 0)
       Inst::MakeMask(MaskOp::kIsTrue, 5),       // 9: root & (q > 0) -> id 10
       Inst::MakeMask(MaskOp::kIsTrue, 4),       // 10: (root & q>0) & (p>0)
       {Kind::kBinary, 0, 1, Op::kModulo},       // 11: p % q under mask 11
       {Kind::kSelect, 4, 2},                    // 12: IF(p>0, p%q, 0)
       {Kind::kSelect, 5, 4}},                   // 13: IF(q>0, ..., 0)
      {8, 13},
      {0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 10, 11, 10, 0},
      {7, 2, 11, 2, 12, 2},
      {0, 1},
  };
  ASSERT_TRUE(nested_mask.Valid());
  const auto nm_res = OptimizeLambScalar(nested_mask);
  ASSERT_TRUE(nested_mask.Valid());
  // `kMask` at 6 and `kMask` at 9 have different parents (0 vs 9); `p % q` must
  // remain strictly nested inside a mask whose parent is non-root.
  uint32_t mod_mask = LambScalar::kRootMask;
  for (size_t i = 0; i < nested_mask.code.size(); ++i) {
    if (nested_mask.code[i].kind == Kind::kBinary &&
        nested_mask.code[i].op == Op::kModulo) {
      mod_mask = nested_mask.MaskOf(i);
    }
  }
  ASSERT_NE(mod_mask, LambScalar::kRootMask);
  EXPECT_NE(nested_mask.MaskOf(mod_mask - 1), LambScalar::kRootMask);
  EXPECT_EQ(nm_res.stats.gvn_eliminated, 0U);

  // Dead pure instruction in single-root DAG is removed by effect-aware DCE.
  LambScalar dead_pure{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       {Kind::kBinary, 0, 1, Op::kLessThan}},
      {},
      {},
      {},
      {0},
  };
  ASSERT_TRUE(dead_pure.Valid());
  const auto dce_res = OptimizeLambScalar(dead_pure);
  ASSERT_TRUE(dead_pure.Valid());
  EXPECT_EQ(dce_res.stats.dce_eliminated, 1U);
  EXPECT_EQ(dead_pure.code.size(), 3U);
}

TEST(StageOptTest, L1L2MaximalFusionBoundaries) {
  // Scan -> Filter -> Map -> Reduce(ng==0) fuses into one 4-node span.
  // A shared_cte filter breaks fusion.
  const std::vector<FusionNodeDesc> nodes = {
      {.domain_kind = DomainKind::kBase,
       .producer = FusionNodeDesc::kNoProducer,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kSubset,
       .producer = 0,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kBase,
       .producer = 1,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kWeighted,
       .producer = 2,
       .user_count = 0,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kBase,
       .producer = FusionNodeDesc::kNoProducer,
       .user_count = 1,
       .scalar_eligible = true,
       .shared_cte = true},
      {.domain_kind = DomainKind::kSubset,
       .producer = 4,
       .user_count = 0,
       .scalar_eligible = true},
  };

  const auto spans = PlanMaximalFusion(nodes);

  ASSERT_EQ(spans.size(), 1U);
  EXPECT_EQ(spans[0], (FusionSpan{0, 3, 4}));
}

TEST(StageOptTest, L3RofAllSixCutsAndOneShotIdempotence) {
  const LambScalar filter{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kGreaterThan}},
      {},
      {},
      {},
      {0},
  };
  const LambScalar proj_pure{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kAdd}},
      {},
      {},
      {},
      {1},
  };
  const LambScalar filter_err{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kModulo},
       {Kind::kBinary, 3, 2, Op::kGreaterThan}},
      {},
      {},
      {},
      {0},
  };
  const LambScalar proj_arena{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kVarChar,
        {},
        ScalarFunctionId::kUpper,
        1}},
  };
  const size_t cols[] = {0};
  const LambScalar* projs[] = {&proj_pure};
  const LambScalar* frames[] = {&filter, &proj_pure};

  auto make_stage = [&] { return StageProgram::Build(&filter, projs, cols); };
  // ops: [0: kScanCol, 1: kFilter, 2: kProject, 3: kErrorBarrier]

  // Default: stays fused into 1 region.
  {
    auto sp = make_stage();
    PlanStageRegions(sp, frames);
    ASSERT_TRUE(sp.Valid());
    ASSERT_EQ(sp.regions.size(), 1U);
    EXPECT_EQ(sp.regions[0].entry_cut, Cut::kNone);
    EXPECT_EQ(sp.regions[0].op_begin, 0U);
    EXPECT_EQ(sp.regions[0].op_end, 4U);
    EXPECT_TRUE(sp.rof_planned);
  }

  // Cut 1: random-access state > 256 KiB splits; <= 256 KiB stays fused.
  {
    StageOpPlanHint hints[4]{};
    hints[2].random_state_bytes = size_t{256} << 10;
    auto fused = make_stage();
    PlanStageRegions(fused, frames, {.op_hints = hints});
    EXPECT_EQ(fused.regions.size(), 1U);

    hints[2].random_state_bytes = (size_t{256} << 10) + 1;
    auto split = make_stage();
    PlanStageRegions(split, frames, {.op_hints = hints});
    ASSERT_TRUE(split.Valid());
    ASSERT_EQ(split.regions.size(), 2U);
    EXPECT_EQ(split.regions[1].entry_cut, Cut::kRandomAccess);
    EXPECT_EQ(split.ExplainRegions(), "rof(regions=2,tile=64..1024,cuts=rand)");
  }

  // Cut 2: 0.02 <= sigma < 0.25 with heavy/wide downstream cuts; sigma < 0.02
  // stays fused for L10 Word64 skip; sigma >= 0.25 stays fused.
  {
    StageOpPlanHint hints[4]{};
    hints[2].heavy_compute = true;
    auto mid = make_stage();
    PlanStageRegions(
        mid, frames,
        {.filter_selectivity = Estimate<double>(0.10), .op_hints = hints});
    ASSERT_EQ(mid.regions.size(), 2U);
    EXPECT_EQ(mid.regions[1].entry_cut, Cut::kSelectivityDrop);

    auto ultra = make_stage();
    PlanStageRegions(
        ultra, frames,
        {.filter_selectivity = Estimate<double>(0.01), .op_hints = hints});
    EXPECT_EQ(ultra.regions.size(), 1U);

    auto high = make_stage();
    PlanStageRegions(
        high, frames,
        {.filter_selectivity = Estimate<double>(0.50), .op_hints = hints});
    EXPECT_EQ(high.regions.size(), 1U);
  }

  // Cut 3: 1:N expansion splits.
  {
    StageOpPlanHint hints[4]{};
    hints[2].expands_rows = true;
    auto sp = make_stage();
    PlanStageRegions(sp, frames, {.op_hints = hints});
    ASSERT_EQ(sp.regions.size(), 2U);
    EXPECT_EQ(sp.regions[1].entry_cut, Cut::kExpand);
  }

  // Cut 4: may-error filter before external/arena projection splits; proven
  // pure filter before arena projection does NOT trigger cut 4.
  {
    const LambScalar* arena_projs[] = {&proj_arena};
    const LambScalar* err_frames[] = {&filter_err, &proj_arena};
    auto sp_err = StageProgram::Build(&filter_err, arena_projs, cols);
    PlanStageRegions(sp_err, err_frames);
    ASSERT_TRUE(sp_err.Valid());
    ASSERT_EQ(sp_err.regions.size(), 2U);
    EXPECT_EQ(sp_err.regions[1].entry_cut, Cut::kExternalOrBarrier);

    const LambScalar* pure_frames[] = {&filter, &proj_arena};
    auto sp_pure = StageProgram::Build(&filter, arena_projs, cols);
    PlanStageRegions(sp_pure, pure_frames);
    EXPECT_EQ(sp_pure.regions.size(), 1U);
  }

  // Cut 5: register / I-cache pressure splits, while a long 1-live chain stays
  // fused when I-cache budget allows (verifies O(n) bucketed last-use
  // tracking).
  {
    StagePlanOptions opts;
    opts.max_live_gprs = 2;
    auto sp = make_stage();
    PlanStageRegions(sp, frames, opts);
    ASSERT_EQ(sp.regions.size(), 2U);
    EXPECT_EQ(sp.regions[1].entry_cut, Cut::kRegisterOrIcachePressure);

    LambScalar chain;
    chain.code.push_back({Kind::kInput, 0});
    chain.code.push_back({Kind::kImm, 0});
    chain.imm_words.push_back(0);
    for (uint32_t k = 0; k < 200; ++k) {
      chain.code.push_back({Kind::kBinary,
                            static_cast<uint32_t>(chain.code.size() - 1), 1,
                            Op::kAdd});
    }
    chain.SyncSlotCounts();
    ASSERT_TRUE(chain.Valid());
    const LambScalar* chain_projs[] = {&chain};
    const LambScalar* chain_frames[] = {&filter, &chain};
    auto sp_chain = StageProgram::Build(&filter, chain_projs, cols);
    const StageOptResult pre[] = {AnalyzeLambScalar(filter),
                                  AnalyzeLambScalar(chain)};
    StagePlanOptions wide_ic;
    wide_ic.max_live_gprs = 12;
    wide_ic.max_icache_bytes = 64 * 1024;
    wide_ic.frame_analyses = pre;
    PlanStageRegions(sp_chain, chain_frames, wide_ic);
    EXPECT_EQ(sp_chain.regions.size(), 1U);
  }

  // Cut 6: hit/miss hook splits.
  {
    StageOpPlanHint hints[4]{};
    hints[2].splits_hit_miss = true;
    auto sp = make_stage();
    PlanStageRegions(sp, frames, {.op_hints = hints});
    ASSERT_EQ(sp.regions.size(), 2U);
    EXPECT_EQ(sp.regions[1].entry_cut, Cut::kHitMiss);
  }

  // 1-shot idempotence: second PlanStageRegions call is a no-op even when
  // options would otherwise trigger a split.
  {
    auto sp = make_stage();
    PlanStageRegions(sp, frames);
    ASSERT_EQ(sp.regions.size(), 1U);
    StageOpPlanHint hints[4]{};
    hints[2].splits_hit_miss = true;
    PlanStageRegions(sp, frames, {.op_hints = hints});
    EXPECT_EQ(sp.regions.size(), 1U);
  }

  // Explain() remains unchanged after planning; operator== ignores regions.
  {
    const auto base = make_stage();
    auto planned = base;
    PlanStageRegions(planned, frames);
    EXPECT_EQ(base.Explain(), planned.Explain());
    EXPECT_EQ(base, planned);
  }
}

TEST(StageOptTest, L5aRegionTileRowsFollowLiveColumnWidth) {
  // Folds `cols` inputs into `roots` outputs, reading every input.
  auto make_proj = [](uint32_t cols, uint32_t roots, VT type) {
    LambScalar p;
    for (uint32_t c = 0; c < cols; ++c)
      p.code.push_back({Kind::kInput, c, 0, {}, type});
    for (uint32_t r = 0; r < roots; ++r) {
      uint32_t acc = r % cols;
      auto add = [&](uint32_t c) {
        p.code.push_back({Kind::kBinary, acc, c, Op::kAdd, VT::kInt64});
        acc = static_cast<uint32_t>(p.code.size() - 1U);
      };
      add((r + 1U) % cols);
      for (uint32_t c = r + roots; c < cols; c += roots) add(c);
      p.outputs.push_back(acc);
    }
    p.SyncSlotCounts();
    return p;
  };
  auto tile_of = [](const LambScalar& proj, const StagePlanOptions& options) {
    const LambScalar* frames[] = {&proj};
    auto sp = StageProgram::Build(nullptr, frames);
    PlanStageRegions(sp, frames, options);
    EXPECT_TRUE(sp.Valid());
    EXPECT_EQ(sp.regions.size(), 1U);
    return sp.regions[0].tile_rows;
  };
  const LambScalar narrow = make_proj(2, 1, VT::kInt64);
  const LambScalar wide = make_proj(40, 1, VT::kInt64);
  const LambScalar multi_narrow = make_proj(2, 5, VT::kInt64);
  const LambScalar multi_wide = make_proj(16, 8, VT::kInt64);
  ASSERT_TRUE(wide.Valid());
  ASSERT_TRUE(multi_wide.Valid());

  // (2 + 1) * 9 B: 1024 rows fit half of L2. (40 + 1) * 9 B = 369 B: 355 rows
  // do, so the tile shrinks to 256.
  EXPECT_EQ(tile_of(narrow, {}), 1024U);
  EXPECT_EQ(tile_of(wide, {}), 256U);
  // Vertically sliced multi-root regions stay within half of L1 instead:
  // 7 * 9 B gives 256 rows, 24 * 9 B gives 64.
  EXPECT_EQ(tile_of(multi_narrow, {}), 256U);
  EXPECT_EQ(tile_of(multi_wide, {}), 64U);
  // An explicit width, a smaller L2, and a memory grant still apply.
  EXPECT_EQ(tile_of(wide, {.bytes_per_row = 16}), 1024U);
  EXPECT_EQ(tile_of(wide, {.l2_per_core_bytes = size_t{64} << 10}), 64U);
  EXPECT_EQ(tile_of(narrow, {.grant_bytes = size_t{16} << 10}), 256U);
}

TEST(StageOptTest, L5aCacheAwareTileSizingAndK5bClamp) {
  static_assert(ExactF64Sum::Layout::carry == 1024U);

  // Narrow by default (before L13 DPS): clamped to 1024.
  EXPECT_EQ(ComputeCacheAwareTileRows({.bytes_per_row = 16}), 1024U);

  // Wide allowed without K5b: reaches 4096 when it fits L2 headroom.
  EXPECT_EQ(ComputeCacheAwareTileRows(
                {.bytes_per_row = 16, .allow_wide_tiles = true}),
            4096U);

  // K5b window forces clamp to 1024 even when wide tiles are allowed.
  EXPECT_EQ(ComputeCacheAwareTileRows({.bytes_per_row = 16,
                                       .has_k5b_window = true,
                                       .allow_wide_tiles = true}),
            1024U);

  // Wide row scales down to largest 64-row multiple fitting L2 headroom.
  const uint32_t wide_row = ComputeCacheAwareTileRows({.bytes_per_row = 400});
  EXPECT_EQ(wide_row, 256U);
  EXPECT_EQ(wide_row % 64U, 0U);

  // Tight grant divided across DOP scales tile size down.
  EXPECT_EQ(
      ComputeCacheAwareTileRows(
          {.bytes_per_row = 16, .dop = 4, .grant_bytes = size_t{16} << 10}),
      128U);

  // State exceeding L2 floors at 64.
  EXPECT_EQ(ComputeCacheAwareTileRows(
                {.bytes_per_row = 16, .state_bytes = size_t{512} << 10}),
            64U);

  // StageProgram::Valid rejects non-64-aligned tiles and K5b tiles > 1024.
  const LambScalar filter{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kGreaterThan}},
      {},
      {},
      {},
      {0},
  };
  auto bad_align = StageProgram::Build(&filter, {});
  bad_align.regions.push_back({0, static_cast<uint32_t>(bad_align.ops.size()),
                               0, 1, 100, Cut::kNone, false});
  EXPECT_FALSE(bad_align.Valid());

  auto bad_k5b = StageProgram::Build(&filter, {});
  bad_k5b.regions.push_back({0, static_cast<uint32_t>(bad_k5b.ops.size()), 0, 1,
                             2048, Cut::kNone, true});
  EXPECT_FALSE(bad_k5b.Valid());
}

TEST(StageOptTest, KCallTileValidationExplainAndCut4Boundary) {
  const LambScalar filter_err{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kModulo},
       {Kind::kBinary, 3, 2, Op::kGreaterThan}},
      {},
      {},
      {},
      {0},
  };
  const LambScalar proj_upper{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kVarChar,
        {},
        ScalarFunctionId::kUpper,
        1}},
  };
  const LambScalar* projs[] = {&proj_upper};
  const size_t cols[] = {0};

  StageProgram sp = StageProgram::Build(&filter_err, projs, cols);

  ASSERT_TRUE(sp.Valid());
  ASSERT_FALSE(sp.CanSinkErrors());
  EXPECT_NE(sp.Explain().find("call_tile=1"), std::string::npos);
  const LambScalar* frames[] = {&filter_err, &proj_upper};
  PlanStageRegions(sp, frames);
  ASSERT_EQ(sp.regions.size(), 2U);
  EXPECT_EQ(sp.regions[1].entry_cut, Cut::kExternalOrBarrier);

  StageProgram bad_control = sp;
  for (auto& op : bad_control.ops) {
    if (op.kind == StageProgram::OpKind::kCallTile) {
      op.scalar_id = static_cast<uint32_t>(ScalarFunctionId::kIf);
    }
  }
  EXPECT_FALSE(bad_control.Valid());

  StageProgram bad_unknown = sp;
  for (auto& op : bad_unknown.ops) {
    if (op.kind == StageProgram::OpKind::kCallTile) {
      op.scalar_id = static_cast<uint32_t>(ScalarFunctionId::kUnknown);
    }
  }
  EXPECT_FALSE(bad_unknown.Valid());

  // scalar_id > UINT16_MAX must not wrap to a valid ScalarFunctionId.
  StageProgram bad_trunc = sp;
  for (auto& op : bad_trunc.ops) {
    if (op.kind == StageProgram::OpKind::kCallTile) {
      op.scalar_id = 0x10000U + static_cast<uint32_t>(ScalarFunctionId::kUpper);
    }
  }
  EXPECT_FALSE(bad_trunc.Valid());

  // Multi-builtin projection keeps [kProject, kCallTile_1, kCallTile_2] in one
  // region, and non-inline builtin filter keeps [kCallTile, kFilter] together.
  const LambScalar filter_upper{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kVarChar,
        {},
        ScalarFunctionId::kUpper,
        1},
       {Kind::kImm, 0, 0, {}, VT::kVarChar},
       {Kind::kBinary, 1, 2, Op::kEquals}},
  };
  const LambScalar proj_two_builtins{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kVarChar,
        {},
        ScalarFunctionId::kUpper,
        1},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kVarChar,
        {},
        ScalarFunctionId::kLower,
        1}},
      {1, 2},
  };
  const LambScalar* projs_two[] = {&proj_two_builtins};
  StageProgram sp_multi = StageProgram::Build(&filter_upper, projs_two, cols);
  ASSERT_TRUE(sp_multi.Valid());
  const LambScalar* frames_multi[] = {&filter_upper, &proj_two_builtins};
  PlanStageRegions(sp_multi, frames_multi);
  ASSERT_EQ(sp_multi.regions.size(), 2U);
  EXPECT_EQ(sp_multi.regions[1].entry_cut, Cut::kExternalOrBarrier);
  EXPECT_EQ(sp_multi.ops[sp_multi.regions[1].op_begin].kind,
            StageProgram::OpKind::kProject);
  EXPECT_EQ(sp_multi.ops[sp_multi.regions[0].op_end - 1].kind,
            StageProgram::OpKind::kFilter);
}

TEST(StageOptTest, E5ConstShiftUncheckedAndE15DirectInRangeLowering) {
  const LambScalar shift_ok{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kShiftLeft}},
      {},
      {},
      {},
      {3},
  };
  const LambScalar shift_oob{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kShiftRight}},
      {},
      {},
      {},
      {64},
  };
  const LambScalar pow2_mod{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kModulo}},
      {},
      {},
      {},
      {8},
  };

  const auto ok_res = AnalyzeLambScalar(shift_ok);
  const auto oob_res = AnalyzeLambScalar(shift_oob);
  const auto mod_res = AnalyzeLambScalar(pow2_mod);

  EXPECT_EQ(ok_res.facts[2].unchecked, FactStrength::kProven);
  EXPECT_EQ(oob_res.facts[2].unchecked, FactStrength::kNone);
  EXPECT_EQ(mod_res.facts[2].pow2_shift, 3U);

  // All 4 open/closed bounds, plus RewriteLambScalar must NOT emit kInRange.
  const struct {
    Op lo_op;
    Op hi_op;
    uint8_t flags;
  } cases[] = {
      {Op::kGreaterThanEquals, Op::kLessThanEquals,
       LambScalar::kInRangeLoInclusive | LambScalar::kInRangeHiInclusive},
      {Op::kGreaterThanEquals, Op::kLessThan, LambScalar::kInRangeLoInclusive},
      {Op::kGreaterThan, Op::kLessThanEquals, LambScalar::kInRangeHiInclusive},
      {Op::kGreaterThan, Op::kLessThan, 0U},
  };
  for (const auto& c : cases) {
    LambScalar p{
        {{Kind::kInput, 0},
         {Kind::kImm, 0},
         {Kind::kImm, 1},
         {Kind::kBinary, 0, 1, c.lo_op},
         {Kind::kBinary, 0, 2, c.hi_op},
         {Kind::kBinary, 3, 4, Op::kAnd}},
        {},
        {},
        {},
        {std::numeric_limits<int64_t>::min(),
         std::numeric_limits<int64_t>::max()},
    };
    LambScalar rw = p;
    (void)RewriteLambScalar(rw);
    EXPECT_EQ(rw.code.back().kind, Kind::kBinary);
    const auto st = LowerLambScalarForExec(p);
    ASSERT_TRUE(p.Valid());
    EXPECT_EQ(st.in_range_detected, 1U);
    ASSERT_EQ(p.code.back().kind, Kind::kInRange);
    EXPECT_EQ(p.code.back().InRangeFlags(), c.flags);
    EXPECT_EQ(AnalyzeLambScalar(p).stats.in_range_detected, 1U);
  }

  // Non-adjacent error-free AND chain: (x >= 10 AND y = 1) AND x < 20.
  LambScalar non_adj{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kImm, 2},
       {Kind::kBinary, 0, 2, Op::kGreaterThanEquals},
       {Kind::kBinary, 1, 3, Op::kEquals},
       {Kind::kBinary, 5, 6, Op::kAnd},
       {Kind::kBinary, 0, 4, Op::kLessThan},
       {Kind::kBinary, 7, 8, Op::kAnd}},
      {},
      {},
      {},
      {10, 1, 20},
  };
  ASSERT_TRUE(non_adj.Valid());
  const auto na_st = LowerLambScalarForExec(non_adj);
  ASSERT_TRUE(non_adj.Valid());
  EXPECT_EQ(na_st.in_range_detected, 1U);
  size_t ir_count = 0;
  for (const auto& inst : non_adj.code) {
    if (inst.kind == Kind::kInRange) {
      ++ir_count;
      EXPECT_EQ(inst.InRangeFlags(), LambScalar::kInRangeLoInclusive);
    }
  }
  EXPECT_EQ(ir_count, 1U);
}

TEST(StageOptTest, E7aDirectCaseLutLoweringAndValidation) {
  // CASE x WHEN 10 THEN 42 WHEN 10 THEN 77 WHEN 12 THEN NULL ELSE 99 END
  LambScalar prog{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},  // 10
       {Kind::kImm, 1},  // 12
       {Kind::kImm, 2},  // 42
       {Kind::kImm, 3},  // 77
       {Kind::kNull, 0},
       {Kind::kImm, 4},  // 99
       {Kind::kBinary, 0, 1, Op::kEquals},
       {Kind::kBinary, 0, 2, Op::kEquals},
       {Kind::kSelect, 8, 0},   // id 9: when 12 then NULL else 99
       {Kind::kSelect, 7, 2},   // id 10: when 10 then 77 else id9
       {Kind::kSelect, 7, 4}},  // id 11: when 10 then 42 else id10
      {},
      {},
      {5, 6, 4, 9, 3, 10},
      {10, 12, 42, 77, 99},
  };
  ASSERT_TRUE(prog.Valid());
  EXPECT_EQ(AnalyzeLambScalar(prog).stats.case_luts_detected, 1U);
  LambScalar rw = prog;
  (void)RewriteLambScalar(rw);
  EXPECT_EQ(rw.code.back().kind, Kind::kSelect);

  const auto st = LowerLambScalarForExec(prog);

  ASSERT_TRUE(prog.Valid());
  EXPECT_EQ(st.case_luts_detected, 1U);
  ASSERT_EQ(prog.code.size(), 2U);
  ASSERT_EQ(prog.code.back().kind, Kind::kCaseLut);
  EXPECT_EQ(prog.code.back().lhs, 0U);
  const auto h = prog.DecodeCaseLut(prog.code.back());
  EXPECT_EQ(h.base, 10);
  EXPECT_EQ(h.span, 3U);
  EXPECT_EQ(h.values[0], 42);  // first match wins over 77
  EXPECT_EQ(h.values[1], 99);  // gap gets ELSE
  EXPECT_EQ(h.null_mask, 0b100U);
  EXPECT_EQ(h.else_val, 99);
  EXPECT_FALSE(h.else_is_null);
  EXPECT_TRUE(h.all_byte_values);
  const auto lowered_res = AnalyzeLambScalar(prog);
  EXPECT_EQ(lowered_res.facts.back().int_range, IntRange::Bounded(42, 99));
  EXPECT_EQ(lowered_res.facts.back().null_state, NullState::kMayNull);

  // Bogus all_byte_values flag is rejected by Valid().
  LambScalar bad_lut = prog;
  bad_lut.imm_words[bad_lut.code.back().rhs + 2] = 300;
  EXPECT_FALSE(bad_lut.Valid());

  // Span >= 17 must be rejected.
  LambScalar wide_span{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kImm, 2},
       {Kind::kImm, 3},
       {Kind::kBinary, 0, 1, Op::kEquals},
       {Kind::kBinary, 0, 2, Op::kEquals},
       {Kind::kSelect, 6, 0},
       {Kind::kSelect, 5, 2}},
      {},
      {},
      {3, 4, 3, 7},
      {0, 16, 1, 2},
  };
  ASSERT_TRUE(wide_span.Valid());
  EXPECT_EQ(LowerLambScalarForExec(wide_span).case_luts_detected, 0U);
  EXPECT_EQ(wide_span.code.back().kind, Kind::kSelect);
}

TEST(StageOptTest, E7bAffineAggFactorAndFinalize) {
  const LambScalar expr{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kBinary, 0, 1, Op::kMultiply},
       {Kind::kBinary, 3, 2, Op::kAdd}},
      {},
      {},
      {},
      {3, 5},
  };
  ASSERT_TRUE(expr.Valid());
  // Unguarded INT64 multiply/add may overflow -> refused.
  EXPECT_FALSE(TryFactorAffineSum(expr).has_value());

  ZoneMap zm;
  zm.AddIntRange(-100, 100, 10);
  const Guard<const ZoneMap*> zms[] = {Guard<const ZoneMap*>(&zm)};
  const StageInputGuards guards{.zone_maps = zms};
  const auto factor = TryFactorAffineSum(expr, guards);
  ASSERT_TRUE(factor.has_value());
  EXPECT_EQ(factor->x_input_slot, 0U);
  EXPECT_EQ(factor->scale_a, 3);
  EXPECT_EQ(factor->offset_c, 5);
  EXPECT_EQ(factor->proof_strength, FactStrength::kGuarded);

  const auto empty = FinalizeAffineSum(*factor, 0, 0);
  ASSERT_TRUE(empty.HasValue());
  EXPECT_FALSE(empty.Value().has_value());

  const auto ok = FinalizeAffineSum(*factor, 10, 4);
  ASSERT_TRUE(ok.HasValue());
  EXPECT_EQ(ok.Value(), 50);

  const auto ovf =
      FinalizeAffineSum(*factor, static_cast<platform::Int128>(INT64_MAX), 1);
  EXPECT_FALSE(ovf.HasValue());

  // DOUBLE must be refused.
  const LambScalar dbl_expr{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kMultiply, VT::kDouble}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(2.0)},
  };
  ASSERT_TRUE(dbl_expr.Valid());
  EXPECT_FALSE(TryFactorAffineSum(dbl_expr, guards).has_value());
}

TEST(StageOptTest, K9ConditionalAggMaskZeroOnFalseVsNull) {
  const LambScalar else_zero{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},
       {Kind::kSelect, 3, 0}},
      {},
      {},
      {1, 2},
      {0},
  };
  ASSERT_TRUE(else_zero.Valid());
  const auto m_zero = TryExtractConditionalAggMask(else_zero);
  ASSERT_TRUE(m_zero.has_value());
  EXPECT_TRUE(m_zero->zero_on_false);
  EXPECT_FALSE(m_zero->empty_is_zero);
  EXPECT_TRUE(m_zero->has_value_expr);
  EXPECT_FALSE(CombineConditionalAggResult(*m_zero, 0, 0, std::nullopt));
  EXPECT_EQ(CombineConditionalAggResult(*m_zero, 5, 0, std::nullopt), 0);
  // {(p=TRUE, x=NULL)} -> NULL; {(p=TRUE, x=NULL), (p=FALSE, x=5)} -> 0.
  EXPECT_FALSE(CombineConditionalAggResult(*m_zero, 1, 1, std::nullopt));
  EXPECT_EQ(CombineConditionalAggResult(*m_zero, 2, 1, std::nullopt), 0);
  EXPECT_EQ(CombineConditionalAggResult(*m_zero, 5, 2, 17), 17);

  const LambScalar filter_null{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kNull, 0},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},
       {Kind::kSelect, 4, 0}},
      {},
      {},
      {1, 3},
      {0},
  };
  ASSERT_TRUE(filter_null.Valid());
  const auto m_null = TryExtractConditionalAggMask(filter_null);
  ASSERT_TRUE(m_null.has_value());
  EXPECT_FALSE(m_null->zero_on_false);
  EXPECT_FALSE(m_null->empty_is_zero);
  EXPECT_FALSE(CombineConditionalAggResult(*m_null, 0, 0, std::nullopt));
  EXPECT_FALSE(CombineConditionalAggResult(*m_null, 5, 0, std::nullopt));
  EXPECT_FALSE(CombineConditionalAggResult(*m_null, 1, 1, std::nullopt));
  EXPECT_EQ(CombineConditionalAggResult(*m_null, 5, 2, 17), 17);

  // COUNT(CASE WHEN p THEN 1 END) and COUNTIF(p) return 0 on empty/all-false.
  const LambScalar count_case_one{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kNull, 0},
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       {Kind::kSelect, 4, 0}},
      {},
      {},
      {2, 3},
      {0, 1},
  };
  ASSERT_TRUE(count_case_one.Valid());
  const auto m_cc1 =
      TryExtractConditionalAggMask(count_case_one, ConditionalAggKind::kCount);
  ASSERT_TRUE(m_cc1.has_value());
  EXPECT_TRUE(m_cc1->is_count_one);
  EXPECT_TRUE(m_cc1->zero_on_false);
  EXPECT_TRUE(m_cc1->empty_is_zero);
  EXPECT_EQ(CombineConditionalAggResult(*m_cc1, 0, 0, std::nullopt), 0);
  EXPECT_EQ(CombineConditionalAggResult(*m_cc1, 5, 0, std::nullopt), 0);
  EXPECT_EQ(CombineConditionalAggResult(*m_cc1, 5, 2, 2), 2);

  // COUNT(CASE WHEN p THEN 1 ELSE 0 END) counts 0s -> rejected.
  const LambScalar count_case_one_zero{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       {Kind::kSelect, 3, 0}},
      {},
      {},
      {2, 1},
      {0, 1},
  };
  ASSERT_TRUE(count_case_one_zero.Valid());
  EXPECT_FALSE(TryExtractConditionalAggMask(count_case_one_zero,
                                            ConditionalAggKind::kCount)
                   .has_value());

  // Non-INT64 and potentially-erroring THEN branches are rejected.
  const LambScalar varchar_then{
      {{Kind::kInput, 0},
       {Kind::kInput, 1, 0, {}, VT::kVarChar},
       {Kind::kImm, 0},
       {Kind::kNull, 0, 0, {}, VT::kVarChar},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},
       {Kind::kSelect, 4, 0, {}, VT::kVarChar}},
      {},
      {},
      {1, 3},
      {0},
  };
  ASSERT_TRUE(varchar_then.Valid());
  EXPECT_FALSE(TryExtractConditionalAggMask(varchar_then).has_value());

  const LambScalar div_then{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kBinary, 0, 2, Op::kGreaterThan},
       {Kind::kBinary, 3, 1, Op::kModulo},
       {Kind::kSelect, 4, 0}},
      {},
      {},
      {5, 2},
      {0, 1},
  };
  ASSERT_TRUE(div_then.Valid());
  EXPECT_FALSE(TryExtractConditionalAggMask(div_then).has_value());

  const LambScalar countif{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kGreaterThan}},
      {},
      {},
      {},
      {0},
  };
  ASSERT_TRUE(countif.Valid());
  EXPECT_FALSE(TryExtractConditionalAggMask(countif, ConditionalAggKind::kSum)
                   .has_value());
  EXPECT_FALSE(TryExtractConditionalAggMask(countif, ConditionalAggKind::kCount)
                   .has_value());
  const auto m_ci =
      TryExtractConditionalAggMask(countif, ConditionalAggKind::kCountIf);
  ASSERT_TRUE(m_ci.has_value());
  EXPECT_TRUE(m_ci->is_count_one);
  EXPECT_TRUE(m_ci->zero_on_false);
  EXPECT_TRUE(m_ci->empty_is_zero);
  EXPECT_EQ(CombineConditionalAggResult(*m_ci, 0, 0, std::nullopt), 0);
  EXPECT_EQ(CombineConditionalAggResult(*m_ci, 3, 0, std::nullopt), 0);
}

TEST(StageOptTest, S1ThroughS5SchedulingHeuristicsAndSoundness) {
  // S1: pure commutable AND reorders cheap high-stop-prob conjunct first and
  // forces P(stop) == 0 to the tail.
  const LambScalar pure_and{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},  // 0: heavy slice
       {Kind::kInput, 1},                       // 1: cheap int
       {Kind::kImm, 0},                         // 2
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kLength,
        1},                                      // 3: LENGTH(s)
       {Kind::kBinary, 3, 2, Op::kGreaterThan},  // 4: heavy conjunct (0)
       {Kind::kBinary, 1, 2, Op::kEquals},       // 5: cheap conjunct (1)
       {Kind::kBinary, 1, 2, Op::kGreaterThan},  // 6: zero-stop conjunct (2)
       {Kind::kBinary, 4, 5, Op::kAnd},          // 7
       {Kind::kBinary, 7, 6, Op::kAnd}},         // 8
      {},
      {},
      {},
      {0},
  };
  ASSERT_TRUE(pure_and.Valid());
  const Estimate<double> probs[] = {
      Estimate<double>(0.5),
      Estimate<double>(0.9),
      Estimate<double>(0.0),
  };
  const auto order = PlanConjunctOrder(pure_and, 8, probs);
  ASSERT_EQ(order.size(), 3U);
  EXPECT_EQ(order[0], 5U);
  EXPECT_EQ(order[1], 4U);
  EXPECT_EQ(order[2], 6U);

  // S1 refuses to split or reorder throwing conjuncts.
  const LambScalar err_and{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kModulo},
       {Kind::kBinary, 3, 2, Op::kEquals},
       {Kind::kBinary, 1, 2, Op::kEquals},
       {Kind::kBinary, 4, 5, Op::kAnd}},
      {},
      {},
      {},
      {0},
  };
  ASSERT_TRUE(err_and.Valid());
  const auto kept = PlanConjunctOrder(err_and, 6, probs);
  ASSERT_EQ(kept.size(), 1U);
  EXPECT_EQ(kept[0], 6U);

  // S2: splits cheap fixed-width predicates from heavy/slice predicates.
  const auto analysis = AnalyzeLambScalar(pure_and);
  const auto clusters = PlanPredicateClusters(pure_and, analysis);
  EXPECT_EQ(clusters.cheap_simd_ids.size(), 2U);
  EXPECT_EQ(clusters.gated_heavy_ids.size(), 1U);
  EXPECT_TRUE(clusters.emit_empty_mask_check);

  // S3: u16 row list only for tile_rows <= 65536.
  EXPECT_EQ(ChooseMaskRepr(1024, 0.0, false), MaskRepr::kEmpty);
  EXPECT_EQ(ChooseMaskRepr(1024, 1.0, false), MaskRepr::kAll);
  EXPECT_EQ(ChooseMaskRepr(1024, 0.5, false, true), MaskRepr::kRunWeighted);
  EXPECT_EQ(ChooseMaskRepr(1024, 0.5, true), MaskRepr::kRange);
  EXPECT_EQ(ChooseMaskRepr(65536, 0.01, false), MaskRepr::kRowListU16);
  EXPECT_EQ(ChooseMaskRepr(65537, 0.01, false), MaskRepr::kRowListU32);
  EXPECT_EQ(ChooseMaskRepr(1024, 0.25, false), MaskRepr::kBitmask);

  // S4: branching strategy.
  EXPECT_EQ(ChooseBranchStrategy(true, true, 0.5),
            BranchStrategy::kActiveMaskSplit);
  EXPECT_EQ(ChooseBranchStrategy(false, true, 0.01),
            BranchStrategy::kSparseRowList);
  EXPECT_EQ(ChooseBranchStrategy(false, true, 0.5),
            BranchStrategy::kTrapFreeSelect);
  EXPECT_EQ(ChooseBranchStrategy(false, false, 0.5),
            BranchStrategy::kMaskedBranch);

  // S5: gather strictly limited to initialized in-bounds Flat columns.
  EXPECT_EQ(ChooseLoadStrategy(false, 8, 0.05), LoadStrategy::kScalarIndexed);
  EXPECT_EQ(ChooseLoadStrategy(true, 8, 0.5), LoadStrategy::kContiguousBulk);
  EXPECT_EQ(ChooseLoadStrategy(true, 8, 0.1), LoadStrategy::kGather);
}

TEST(StageOptTest, E1CodecAll11PaxAnd14TlcsC1ThroughC7AndL14) {
  // C1: every PAX scheme (0..10) and TLCS encoding (0..13) maps validly.
  static_assert(kPaxSchemeCount == 11);
  for (uint8_t s = 0; s < kPaxSchemeCount; ++s) {
    const auto scheme = static_cast<PaxChunk::Scheme>(s);
    const ValueType vt = scheme == PaxChunk::Scheme::kFsst ? ValueType::kVarChar
                         : (scheme == PaxChunk::Scheme::kAlp ||
                            scheme == PaxChunk::Scheme::kChimp128)
                             ? ValueType::kDouble
                             : ValueType::kInt64;
    const CodecDesc cd = BindPaxCodecDesc(
        scheme, vt, BlockVisibility::kAllVisible, false, false, 64, 0, 1, 1, 8);
    EXPECT_TRUE(CodecBoundaryValid(cd)) << "pax=" << static_cast<int>(s);
  }
  for (uint8_t e = 0;
       e <= static_cast<uint8_t>(TlcsColumnEncoding::kPaxNativeVarChar); ++e) {
    const auto enc = static_cast<TlcsColumnEncoding>(e);
    const ValueType vt = enc == TlcsColumnEncoding::kConstNull
                             ? ValueType::kNull
                         : (enc == TlcsColumnEncoding::kRawDouble ||
                            enc == TlcsColumnEncoding::kXorDouble)
                             ? ValueType::kDouble
                         : (enc == TlcsColumnEncoding::kVarChar ||
                            enc == TlcsColumnEncoding::kVarCharFrontDict ||
                            enc == TlcsColumnEncoding::kVarCharPhraseTable ||
                            enc == TlcsColumnEncoding::kZstdVarChar ||
                            enc == TlcsColumnEncoding::kPaxNativeVarChar)
                             ? ValueType::kVarChar
                             : ValueType::kInt64;
    const TlcsDictKind dk = (enc == TlcsColumnEncoding::kNarrowDict ||
                             enc == TlcsColumnEncoding::kVarCharFrontDict)
                                ? TlcsDictKind::kCompleteNarrow
                                : TlcsDictKind::kNone;
    const CodecDesc cd =
        BindTlcsCodecDesc(enc, dk, vt, BlockVisibility::kAllVisible, false,
                          false, 64, 0, 2, 1, 16);
    EXPECT_TRUE(CodecBoundaryValid(cd)) << "tlcs=" << static_cast<int>(e);
  }

  // kPartialFrozen forces kFlat (never drops exception rows silently).
  const CodecDesc partial = BindTlcsCodecDesc(
      TlcsColumnEncoding::kVarCharFrontDict, TlcsDictKind::kPartialFrozen,
      ValueType::kVarChar, BlockVisibility::kAllVisible, false, false, 64, 0, 1,
      1, 16);
  EXPECT_EQ(partial.canonical_repr, CanonicalRepr::kFlat);
  const LambScalar id_str_partial{{{Kind::kInput, 0, 0, {}, VT::kVarChar}}};
  EXPECT_FALSE(PlanCodecStage(id_str_partial, std::span{&partial, 1})
                   .dict_functors[0]
                   .eligible);

  // C2: incomparable Dict(col=0, id, gen) vs Run(col=1, 0) joins to a
  // row-varying fiber (never kTile), so it is not hoisted above row level.
  const LambScalar two_in{
      {{Kind::kInput, 0}, {Kind::kInput, 1}, {Kind::kBinary, 0, 1, Op::kAdd}},
  };
  const CodecDesc c2_in[2] = {
      BindPaxCodecDesc(PaxChunk::Scheme::kDict, ValueType::kInt64,
                       BlockVisibility::kAllVisible, false, false, 64, 0, 7, 1,
                       8),
      BindPaxCodecDesc(PaxChunk::Scheme::kRle, ValueType::kInt64,
                       BlockVisibility::kAllVisible),
  };
  const auto hoist = PlanCodecStage(two_in, c2_in).hoist;
  ASSERT_EQ(hoist.scopes.size(), 3U);
  EXPECT_EQ(hoist.scopes[2].rank, TemporalRank::kSubRegion);
  EXPECT_EQ(hoist.scopes[2].fiber, IndexFiber::Row());
  EXPECT_TRUE(hoist.scopes[2].IsRowVarying());
  EXPECT_EQ(hoist.observe_err_on_active_only[2], 0U);

  // C3: kFsst empty-only, kAlp requires exception patch path, dict checks
  // collation.
  const CodecDesc fsst = BindPaxCodecDesc(
      PaxChunk::Scheme::kFsst, ValueType::kVarChar, BlockVisibility::kBitmask);
  EXPECT_FALSE(CanPushCodecPredicate(fsst, 0, false).can_push);
  EXPECT_TRUE(CanPushCodecPredicate(fsst, 0, true).can_push);
  const CodecDesc alp = BindPaxCodecDesc(
      PaxChunk::Scheme::kAlp, ValueType::kDouble, BlockVisibility::kAllVisible);
  EXPECT_FALSE(CanPushCodecPredicate(alp, 0, false, false).can_push);
  EXPECT_TRUE(CanPushCodecPredicate(alp, 0, false, true).can_push);
  const CodecDesc dict_ci = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kVarChar,
      BlockVisibility::kAllVisible, false, false, 64, 2, 1, 1, 12);
  EXPECT_FALSE(CanPushCodecPredicate(dict_ci, 0).can_push);
  EXPECT_TRUE(CanPushCodecPredicate(dict_ci, 2).can_push);

  // C4: <= 16 enables SIMD shuffle; injectivity and monotonicity are separate.
  const LambScalar str_len{{{Kind::kInput, 0, 0, {}, VT::kVarChar},
                            {Kind::kCallBuiltin,
                             0,
                             0,
                             {},
                             VT::kInt64,
                             {},
                             ScalarFunctionId::kLength,
                             1}}};
  const auto f16 =
      PlanCodecStage(str_len, std::span{&dict_ci, 1}).dict_functors[0];
  EXPECT_TRUE(f16.eligible);
  EXPECT_TRUE(f16.simd_shuffle_16);
  EXPECT_TRUE(f16.invalidates_uniqueness);
  EXPECT_TRUE(f16.invalidates_order);
  const CodecDesc dict_i64_c4 = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kInt64, BlockVisibility::kAllVisible,
      false, false, 64, 0, 1, 1, 12);
  const LambScalar i64_neg{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UnaryOperation::kMinus}}};
  const auto f_neg =
      PlanCodecStage(i64_neg, std::span{&dict_i64_c4, 1}).dict_functors[0];
  EXPECT_FALSE(f_neg.invalidates_uniqueness);
  EXPECT_TRUE(f_neg.invalidates_order);
  EXPECT_EQ(f_neg.monotonicity, Monotonicity::kDesc);
  const CodecDesc dict_dbl_c4 = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kDouble, BlockVisibility::kAllVisible,
      false, false, 64, 0, 1, 1, 12);
  const LambScalar dbl_floor{{{Kind::kInput, 0, 0, {}, VT::kDouble},
                              {Kind::kCallBuiltin,
                               0,
                               0,
                               {},
                               VT::kDouble,
                               {},
                               ScalarFunctionId::kFloor,
                               1}}};
  const auto f_div =
      PlanCodecStage(dbl_floor, std::span{&dict_dbl_c4, 1}).dict_functors[0];
  EXPECT_TRUE(f_div.invalidates_uniqueness);
  EXPECT_FALSE(f_div.invalidates_order);

  // C5: AllVisible required; ALP/DOUBLE forbid int sum.
  EXPECT_FALSE(
      CanPushCodecAggregate(alp, CodecAggKind::kSum, true).can_push_summary);
  EXPECT_FALSE(
      CanPushCodecAggregate(alp, CodecAggKind::kSum, true).allow_int_sum);
  const CodecDesc rle_bm = BindPaxCodecDesc(
      PaxChunk::Scheme::kRle, ValueType::kInt64, BlockVisibility::kBitmask);
  EXPECT_FALSE(
      CanPushCodecAggregate(rle_bm, CodecAggKind::kSum, true).can_push_summary);
  const CodecDesc dict_av = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kInt64, BlockVisibility::kAllVisible,
      false, false, 64, 0, 1, 1, 8);
  const auto agg_ok =
      CanPushCodecAggregate(dict_av, CodecAggKind::kSum, true, 16, 256, 256);
  EXPECT_TRUE(agg_ok.can_push_summary);
  EXPECT_TRUE(agg_ok.allow_int_sum);
  EXPECT_TRUE(agg_ok.dict_two_stage_local);
  // Zero/exhausted grant fails closed; overflow-sized dict_size fails closed.
  EXPECT_FALSE(
      CanPushCodecAggregate(dict_av, CodecAggKind::kSum, true, 16, 256, 0)
          .dict_two_stage_local);
  EXPECT_FALSE(CanPushCodecAggregate(dict_av, CodecAggKind::kSum, true,
                                     std::numeric_limits<size_t>::max() / 2,
                                     256, 256)
                   .dict_two_stage_local);
  // Unsupported SUM / und:ci MIN/MAX fail closed.
  const CodecDesc dict_u64 = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kInt64, BlockVisibility::kAllVisible,
      true, false, 64, 0, 1, 1, 8);
  EXPECT_FALSE(CanPushCodecAggregate(dict_u64, CodecAggKind::kSum, true)
                   .can_push_summary);
  EXPECT_FALSE(CanPushCodecAggregate(dict_ci, CodecAggKind::kSum, true)
                   .can_push_summary);
  EXPECT_FALSE(CanPushCodecAggregate(dict_ci, CodecAggKind::kMinMax, true)
                   .can_push_summary);

  // C6: TLCS VARCHAR/dict requires BufferPin; direct pinned kInput slice
  // passthroughs can forward pins zero-copy when not spilling, whereas
  // spilling or arena/non-input slice outputs require an owned copy.
  const CodecDesc tlcs_str = BindTlcsCodecDesc(
      TlcsColumnEncoding::kVarCharFrontDict, TlcsDictKind::kCompleteNarrow,
      ValueType::kVarChar, BlockVisibility::kAllVisible, false, false, 64, 0, 5,
      1, 16);
  const LambScalar id_str{{{Kind::kInput, 0, 0, {}, VT::kVarChar}}};
  const auto plan_fwd =
      PlanCodecStage(id_str, std::span{&tlcs_str, 1}, /*sink_spills=*/false);
  EXPECT_TRUE(plan_fwd.boundary_ok);
  EXPECT_TRUE(plan_fwd.pin_plan.requires_buffer_pin);
  EXPECT_FALSE(plan_fwd.pin_plan.owns_copy_before_spill);
  EXPECT_TRUE(plan_fwd.remat_recommended);
  const auto plan_spill =
      PlanCodecStage(id_str, std::span{&tlcs_str, 1}, /*sink_spills=*/true);
  EXPECT_TRUE(plan_spill.pin_plan.requires_buffer_pin);
  EXPECT_TRUE(plan_spill.pin_plan.owns_copy_before_spill);
  const LambScalar upper_str{{{Kind::kInput, 0, 0, {}, VT::kVarChar},
                              {Kind::kCallBuiltin,
                               0,
                               0,
                               {},
                               VT::kVarChar,
                               {},
                               ScalarFunctionId::kUpper,
                               1}}};
  const auto plan_arena =
      PlanCodecStage(upper_str, std::span{&tlcs_str, 1}, /*sink_spills=*/false);
  EXPECT_TRUE(plan_arena.pin_plan.requires_buffer_pin);
  EXPECT_TRUE(plan_arena.pin_plan.owns_copy_before_spill);

  // C7: same (dict_id, gen, collation) -> direct; different small dict ->
  // remap; mismatched type/sign, DOUBLE, or zero dict_id/dict_gen refuse direct
  // compare.
  EXPECT_EQ(PlanDictCodeJoin(dict_av, dict_av, 1000).strategy,
            DictJoinStrategy::kDirectCodeCompare);
  const CodecDesc dict_other = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kInt64, BlockVisibility::kAllVisible,
      false, false, 64, 0, 9, 1, 8);
  EXPECT_EQ(PlanDictCodeJoin(dict_av, dict_other, 1000).strategy,
            DictJoinStrategy::kBuildCodeRemap);
  const CodecDesc dict_huge = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kInt64, BlockVisibility::kAllVisible,
      false, false, 64, 0, 10, 1, 5000);
  EXPECT_EQ(PlanDictCodeJoin(dict_av, dict_huge, 1000000).strategy,
            DictJoinStrategy::kDecode);
  EXPECT_TRUE(PlanDictCodeJoin(dict_ci, dict_ci, 1000).many_to_one);
  EXPECT_NE(PlanDictCodeJoin(dict_ci, dict_ci, 1000).strategy,
            DictJoinStrategy::kDirectCodeCompare);
  EXPECT_EQ(PlanDictCodeJoin(dict_av, dict_u64, 1000).strategy,
            DictJoinStrategy::kDecode);
  const CodecDesc dict_dbl = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kDouble, BlockVisibility::kAllVisible,
      false, false, 64, 0, 1, 1, 8);
  EXPECT_EQ(PlanDictCodeJoin(dict_dbl, dict_dbl, 1000).strategy,
            DictJoinStrategy::kDecode);
  const CodecDesc dict_zero_id = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kInt64, BlockVisibility::kAllVisible,
      false, false, 64, 0, 0, 0, 8);
  EXPECT_NE(PlanDictCodeJoin(dict_zero_id, dict_zero_id, 1000).strategy,
            DictJoinStrategy::kDirectCodeCompare);
  const CodecDesc dict_non_bytewise = BindTlcsCodecDesc(
      TlcsColumnEncoding::kNarrowDict, TlcsDictKind::kCompleteNarrow,
      ValueType::kVarChar, BlockVisibility::kAllVisible, false, false, 8, 0, 42,
      1, 8, 0, 1, /*bytewise_equality=*/false);
  EXPECT_EQ(
      PlanDictCodeJoin(dict_non_bytewise, dict_non_bytewise, 1000).strategy,
      DictJoinStrategy::kDecode);
  EXPECT_EQ(PlanCodecStage(two_in, std::array{dict_zero_id, dict_zero_id})
                .hoist.scopes[0],
            FreqScope::Row());

  // L14: refuses non-duplicable or unguarded error-bearing expressions.
  EXPECT_FALSE(ShouldRematAcrossCut(false, true, true, 1.0, 4.0, 4.0));
  EXPECT_FALSE(ShouldRematAcrossCut(true, false, false, 1.0, 4.0, 4.0));
  EXPECT_TRUE(ShouldRematAcrossCut(true, false, true, 1.0, 2.0, 2.0, 1.0));
}

TEST(StageOptTest, FreqScopeProductLatticeAndPlanScopeHoist) {
  const CodecDesc shared_dict = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, ValueType::kInt64, BlockVisibility::kAllVisible,
      false, false, 64, 0, 42, 3, 8);
  const CodecDesc rle_col = BindPaxCodecDesc(
      PaxChunk::Scheme::kRle, ValueType::kInt64, BlockVisibility::kAllVisible);
  const CodecDesc flat_col =
      BindPaxCodecDesc(PaxChunk::Scheme::kPlain, ValueType::kInt64,
                       BlockVisibility::kAllVisible);
  const CodecDesc const_str =
      BindPaxCodecDesc(PaxChunk::Scheme::kConst, ValueType::kVarChar,
                       BlockVisibility::kAllVisible);
  const LambScalar two_in{
      {{Kind::kInput, 0}, {Kind::kInput, 1}, {Kind::kBinary, 0, 1, Op::kAdd}},
  };
  const LambScalar same_dict_add{
      {{Kind::kInput, 0},
       {Kind::kFrameSlot, 0, 0},
       {Kind::kBinary, 0, 1, Op::kAdd}},
  };
  LambScalar masked_const;
  masked_const.code = {
      {Kind::kInput, 0},
      {Kind::kImm, 0},
      {Kind::kBinary, 0, 1, Op::kGreaterThan},
      LambScalar::Inst::MakeMask(LambScalar::MaskOp::kIsTrue, 2),
      {Kind::kFrameSlot, 0, 0},
      {Kind::kBinary, 4, 1, Op::kAdd},
      {Kind::kSelect, 2, 0},
  };
  masked_const.masks = {0, 0, 0, 0, 0, 4, 0};
  masked_const.extra_operands = {5, 1};
  masked_const.imm_words = {1};
  masked_const.SyncSlotCounts();
  ASSERT_TRUE(masked_const.Valid());
  const LambScalar fatal_const{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kVarChar,
        {},
        ScalarFunctionId::kUpper,
        1}},
  };
  ASSERT_TRUE(fatal_const.Valid());
  LambScalar in_set_prog;
  in_set_prog.code = {
      LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0, 0,
                                    VT::kInt64),
      {Kind::kInput, 0},
      {Kind::kInSet, 1, 0, {}, VT::kInt64},
  };
  in_set_prog.SyncSlotCounts();
  ASSERT_TRUE(in_set_prog.Valid());

  const auto two_dict =
      PlanCodecStage(two_in, std::array{shared_dict, shared_dict}).hoist;
  const auto two_rle =
      PlanCodecStage(two_in, std::array{rle_col, rle_col}).hoist;
  const auto one_dict =
      PlanCodecStage(same_dict_add, std::array{shared_dict}).hoist;
  const auto masked = PlanCodecStage(masked_const, std::array{flat_col}).hoist;
  const auto masked_dict =
      PlanCodecStage(masked_const, std::array{shared_dict}).hoist;
  const auto fatal = PlanCodecStage(fatal_const, std::array{const_str}).hoist;
  const auto in_set =
      PlanCodecStage(in_set_prog, std::array{shared_dict}).hoist;

  EXPECT_EQ(two_dict.scopes[2].fiber, IndexFiber::Row());
  EXPECT_TRUE(two_dict.scopes[2].IsRowVarying());
  EXPECT_EQ(two_rle.scopes[2].fiber, IndexFiber::Row());
  EXPECT_TRUE(two_rle.scopes[2].IsRowVarying());
  EXPECT_EQ(one_dict.scopes[2], FreqScope::Dict(0, 42, 3));
  EXPECT_FALSE(one_dict.scopes[2].IsRowVarying());
  EXPECT_EQ(one_dict.observe_err_on_active_only[2], 1U);
  EXPECT_EQ(masked.scopes[3], FreqScope::Row());
  EXPECT_EQ(masked.scopes[5], FreqScope::Row());
  EXPECT_EQ(masked.observe_err_on_active_only[5], 0U);
  EXPECT_EQ(masked_dict.scopes[3], FreqScope::Dict(0, 42, 3));
  EXPECT_EQ(masked_dict.scopes[5], FreqScope::Dict(0, 42, 3));
  EXPECT_EQ(masked_dict.observe_err_on_active_only[5], 1U);
  EXPECT_EQ(fatal.scopes[1], FreqScope::Row());
  EXPECT_EQ(fatal.observe_err_on_active_only[1], 0U);
  EXPECT_EQ(in_set.scopes[2], FreqScope::Row());
  EXPECT_EQ(in_set.observe_err_on_active_only[2], 0U);
}

TEST(StageOptTest, DoubleRangeSignedZeroAndNanSemantics) {
  const DoubleRange pos_z = DoubleRange::Singleton(0.0);
  const DoubleRange neg_z = DoubleRange::Singleton(-0.0);
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const DoubleRange nan_a{qnan, qnan, true, false};
  const DoubleRange nan_b{qnan, qnan, true, false};

  const DoubleRange u_pn = DoubleRange::Union(pos_z, neg_z);
  const DoubleRange u_np = DoubleRange::Union(neg_z, pos_z);
  const DoubleRange abs_neg_z = DoubleRange::Abs(neg_z);
  const DoubleRange abs_neg_span =
      DoubleRange::Abs(DoubleRange::Finite(-5.0, -0.0));
  const DoubleRange mul_a = DoubleRange::FromChecked(
      DoubleRange::Mul(DoubleRange::Finite(-1.0, 1.0), pos_z));
  const DoubleRange mul_b = DoubleRange::FromChecked(
      DoubleRange::Mul(pos_z, DoubleRange::Finite(-1.0, 1.0)));

  EXPECT_NE(pos_z, neg_z);
  EXPECT_EQ(u_pn, u_np);
  EXPECT_TRUE(std::signbit(u_pn.lo));
  EXPECT_FALSE(std::signbit(u_pn.hi));
  EXPECT_EQ(abs_neg_z, pos_z);
  EXPECT_FALSE(std::signbit(abs_neg_z.lo));
  EXPECT_FALSE(std::signbit(abs_neg_z.hi));
  EXPECT_FALSE(std::signbit(abs_neg_span.lo));
  EXPECT_EQ(abs_neg_span.hi, 5.0);
  EXPECT_EQ(mul_a, mul_b);
  EXPECT_TRUE(std::signbit(mul_a.lo));
  EXPECT_FALSE(std::signbit(mul_a.hi));
  EXPECT_EQ(nan_a, nan_b);
  EXPECT_EQ(DoubleRange::Empty(), (DoubleRange{9.0, 2.0, true, true}));
}

TEST(StageOptTest, CastInt64ToDateLowerBoundAndFactStrengthNoLaundering) {
  const LambScalar cast_date{
      {{Kind::kInput, 0}, {Kind::kCast, 0, 0, {}, VT::kDate}},
  };
  ASSERT_TRUE(cast_date.Valid());
  ZoneMap zm_bc;
  zm_bc.AddIntRange(-719163, -719163, 2);
  ZoneMap zm_ok;
  zm_ok.AddIntRange(-719162, 0, 2);
  const Guard<const ZoneMap*> g_bc[] = {Guard<const ZoneMap*>(&zm_bc)};
  const Guard<const ZoneMap*> g_ok[] = {Guard<const ZoneMap*>(&zm_ok)};

  const auto r_bc = AnalyzeLambScalar(cast_date, {}, {.zone_maps = g_bc});
  const auto r_ok = AnalyzeLambScalar(cast_date, {}, {.zone_maps = g_ok});

  EXPECT_EQ(r_bc.facts[1].unchecked, FactStrength::kNone);
  EXPECT_EQ(r_bc.facts[1].date_range_check_free, FactStrength::kNone);
  EXPECT_EQ(r_bc.facts[1].error_state, ErrorState::kMaySqlError);
  EXPECT_EQ(r_bc.facts[1].error_strength, FactStrength::kNone);
  EXPECT_EQ(r_ok.facts[1].unchecked, FactStrength::kGuarded);
  EXPECT_EQ(r_ok.facts[1].date_range_check_free, FactStrength::kGuarded);
  EXPECT_EQ(r_ok.facts[1].error_state, ErrorState::kNever);
  EXPECT_EQ(r_ok.facts[1].error_strength, FactStrength::kGuarded);

  // ZoneMap NullCount()==0 must set used_zone_map_guard and kGuarded strength,
  // and COALESCE must not launder a guarded kNotNull into kProven.
  const LambScalar coal{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kCoalesce, 0, 1}},
      {},
      {},
      {},
      {5},
  };
  ASSERT_TRUE(coal.Valid());
  ZoneMap zm_wide_nn;
  zm_wide_nn.AddIntRange(-10, 10, 4);
  const Guard<const ZoneMap*> g_nn[] = {Guard<const ZoneMap*>(&zm_wide_nn)};
  const Proven<bool> bc_true[] = {Proven<bool>(true)};

  const auto r_coal = AnalyzeLambScalar(
      coal, {}, {.zone_maps = g_nn, .bool_canonical = bc_true});

  EXPECT_TRUE(r_coal.used_zone_map_guard);
  EXPECT_EQ(r_coal.facts[0].null_state, NullState::kNotNull);
  EXPECT_EQ(r_coal.facts[0].null_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_coal.facts[0].int_range, IntRange::Bounded(0, 1));
  EXPECT_EQ(r_coal.facts[0].range_strength, FactStrength::kProven);
  EXPECT_EQ(r_coal.facts[2].null_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_coal.facts[2].bool_canonical, FactStrength::kGuarded);
  EXPECT_EQ(r_coal.facts[2].range_strength, FactStrength::kGuarded);

  // Proven bool_canonical [0, 1] intersected with ZoneMap [1, 5] -> [1, 1].
  ZoneMap zm_1_5;
  zm_1_5.AddIntRange(1, 5, 3);
  const Guard<const ZoneMap*> g_1_5[] = {Guard<const ZoneMap*>(&zm_1_5)};
  const auto r_inter = AnalyzeLambScalar(
      coal, {}, {.zone_maps = g_1_5, .bool_canonical = bc_true});
  EXPECT_EQ(r_inter.facts[0].int_range, IntRange::Singleton(1));
  EXPECT_EQ(r_inter.facts[0].range_strength, FactStrength::kGuarded);

  // Unsigned ZoneMap bounds must be ignored for signed IntRange.
  ZoneMap zm_u;
  zm_u.Add(Value(int64_t{1}).WithUnsigned());
  zm_u.Add(Value(int64_t{5}).WithUnsigned());
  const Guard<const ZoneMap*> g_u[] = {Guard<const ZoneMap*>(&zm_u)};
  const auto r_u = AnalyzeLambScalar(cast_date, {}, {.zone_maps = g_u});
  EXPECT_TRUE(r_u.facts[0].int_range.IsFull());
  EXPECT_EQ(r_u.facts[1].unchecked, FactStrength::kNone);

  // IFERROR dropping recovery arm via guarded kNever must stay kGuarded.
  const LambScalar iferr_date{
      {{Kind::kInput, 0},
       {Kind::kCast, 0, 0, {}, VT::kDate},
       {Kind::kImm, 0, 0, {}, VT::kDate},
       {Kind::kIfError, 1, 2, {}, VT::kDate}},
      {},
      {},
      {},
      {100},
  };
  ASSERT_TRUE(iferr_date.Valid());
  const auto r_ie = AnalyzeLambScalar(iferr_date, {}, {.zone_maps = g_ok});
  EXPECT_EQ(r_ie.facts[3].error_state, ErrorState::kNever);
  EXPECT_EQ(r_ie.facts[3].error_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_ie.facts[3].range_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_ie.facts[3].date_clamp_redundant, FactStrength::kGuarded);

  // Double ZoneMap containing +0.0 widens zero endpoints to [-0.0, +0.0].
  const LambScalar dbl_id{{{Kind::kInput, 0, 0, {}, VT::kDouble}}};
  ZoneMap zm_dz;
  zm_dz.AddDouble(0.0);
  zm_dz.AddDouble(-0.0);
  const Guard<const ZoneMap*> g_dz[] = {Guard<const ZoneMap*>(&zm_dz)};
  const auto r_dz = AnalyzeLambScalar(dbl_id, {}, {.zone_maps = g_dz});
  EXPECT_TRUE(std::signbit(r_dz.facts[0].double_range.lo));
  EXPECT_FALSE(std::signbit(r_dz.facts[0].double_range.hi));
  EXPECT_EQ(r_dz.facts[0].range_strength, FactStrength::kGuarded);

  // Guarded kNotNull / kNever must not drop a kMayFatal fallback arm and let
  // downstream ISERROR launder it to (kNever, kProven).
  ZoneMap zm_str;
  zm_str.AddString("a");
  const Guard<const ZoneMap*> g_str[] = {Guard<const ZoneMap*>(&zm_str),
                                         Guard<const ZoneMap*>(nullptr)};
  const LambScalar iserr_coal_upper{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kInput, 1, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin,
        1,
        0,
        {},
        VT::kVarChar,
        {},
        ScalarFunctionId::kUpper,
        1},
       {Kind::kCoalesce, 0, 2, {}, VT::kVarChar},
       {Kind::kIsError, 3}},
  };
  ASSERT_TRUE(iserr_coal_upper.Valid());
  const auto r_cu_g =
      AnalyzeLambScalar(iserr_coal_upper, {}, {.zone_maps = g_str});
  EXPECT_EQ(r_cu_g.facts[2].error_state, ErrorState::kMayFatal);
  EXPECT_EQ(r_cu_g.facts[3].error_state, ErrorState::kMayFatal);
  EXPECT_EQ(r_cu_g.facts[3].error_strength, FactStrength::kNone);
  EXPECT_EQ(r_cu_g.facts[4].error_state, ErrorState::kMayFatal);
  const Proven<bool> p_nn[] = {Proven<bool>{true}, Proven<bool>{false}};
  const auto r_cu_p =
      AnalyzeLambScalar(iserr_coal_upper, {}, {.not_null = p_nn});
  EXPECT_EQ(r_cu_p.facts[3].error_state, ErrorState::kNever);
  EXPECT_EQ(r_cu_p.facts[3].error_strength, FactStrength::kProven);
  EXPECT_EQ(r_cu_p.facts[4].error_state, ErrorState::kNever);

  const Guard<const ZoneMap*> g_bc2[] = {Guard<const ZoneMap*>(&zm_bc),
                                         Guard<const ZoneMap*>(nullptr)};
  const LambScalar iserr_coal_date{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kCast, 0, 0, {}, VT::kDate},
       {Kind::kInput, 1, 0, {}, VT::kVarChar},
       {Kind::kCast, 2, 0, {}, VT::kDate},
       {Kind::kCoalesce, 1, 3, {}, VT::kDate},
       {Kind::kIsError, 4}},
  };
  ASSERT_TRUE(iserr_coal_date.Valid());
  const auto r_cd =
      AnalyzeLambScalar(iserr_coal_date, {}, {.zone_maps = g_bc2});
  EXPECT_EQ(r_cd.facts[3].error_state, ErrorState::kMayFatal);
  EXPECT_EQ(r_cd.facts[4].error_state, ErrorState::kMayFatal);
  EXPECT_EQ(r_cd.facts[5].error_state, ErrorState::kMayFatal);

  const Guard<const ZoneMap*> g_ok2[] = {Guard<const ZoneMap*>(&zm_ok),
                                         Guard<const ZoneMap*>(nullptr)};
  const LambScalar iserr_iferr_date{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kCast, 0, 0, {}, VT::kDate},
       {Kind::kInput, 1, 0, {}, VT::kVarChar},
       {Kind::kCast, 2, 0, {}, VT::kDate},
       {Kind::kIfError, 1, 3, {}, VT::kDate},
       {Kind::kIsError, 4}},
  };
  ASSERT_TRUE(iserr_iferr_date.Valid());
  const auto r_id =
      AnalyzeLambScalar(iserr_iferr_date, {}, {.zone_maps = g_ok2});
  EXPECT_EQ(r_id.facts[3].error_state, ErrorState::kMayFatal);
  EXPECT_EQ(r_id.facts[4].error_state, ErrorState::kMayFatal);
  EXPECT_EQ(r_id.facts[5].error_state, ErrorState::kMayFatal);
}

TEST(StageOptTest, E6InputColumnsAndTrailingDerivedFrameAndS1Diamond) {
  LambScalar dup_col{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 2, Op::kAdd},
       {Kind::kBinary, 1, 2, Op::kAdd},
       {Kind::kBinary, 3, 4, Op::kAdd}},
      {},
      {},
      {},
      {7},
  };
  ASSERT_TRUE(dup_col.Valid());
  const size_t same_cols[] = {3, 3};

  const auto st_col = RewriteLambScalar(dup_col, {.input_columns = same_cols});

  ASSERT_TRUE(dup_col.Valid());
  EXPECT_EQ(st_col.gvn_eliminated, 2U);
  EXPECT_EQ(dup_col.code.size(), 4U);

  // Multi-root DAG where eliminating the trailing duplicate root would leave
  // kDerivedFrame at code.back() must still succeed without silent discard.
  LambScalar multi;
  multi.code = {
      {Kind::kInput, 0},
      {Kind::kFrameSlot, 0, 0},
      {Kind::kBinary, 0, 1, Op::kModulo},
      Inst::MakeDerived(LambScalar::DerivedKind::kDivMagicI64, 0, 0,
                        VT::kInt64),
      {Kind::kBinary, 0, 1, Op::kModulo},
  };
  multi.outputs = {2, 4};
  multi.SyncSlotCounts();
  ASSERT_TRUE(multi.Valid());

  const auto st_multi = RewriteLambScalar(multi);

  ASSERT_TRUE(multi.Valid());
  EXPECT_EQ(st_multi.gvn_eliminated, 1U);
  EXPECT_EQ(multi.outputs[0], multi.outputs[1]);
  EXPECT_TRUE(LambScalar::IsValueKind(multi.code.back().kind));

  // PlanCodecStage must not hardcode injective=true for non-identity programs.
  const CodecDesc dict_i64 = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, VT::kInt64, BlockVisibility::kAllVisible, false,
      false, 64, 0, 9, 1, 8);
  const LambScalar id_prog{{{Kind::kInput, 0}}};
  const LambScalar neg_prog{
      {{Kind::kInput, 0}, {Kind::kUnary, 0, 0, {}, VT::kInt64, Unary::kMinus}},
  };
  const LambScalar abs_prog{
      {{Kind::kInput, 0},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kAbs,
        1}},
  };
  const auto id_plan = PlanCodecStage(id_prog, std::span{&dict_i64, 1});
  const auto neg_plan = PlanCodecStage(neg_prog, std::span{&dict_i64, 1});
  const auto abs_plan = PlanCodecStage(abs_prog, std::span{&dict_i64, 1});
  EXPECT_FALSE(id_plan.dict_functors[0].invalidates_uniqueness);
  EXPECT_FALSE(id_plan.dict_functors[0].invalidates_order);
  EXPECT_FALSE(neg_plan.dict_functors[0].invalidates_uniqueness);
  EXPECT_TRUE(neg_plan.dict_functors[0].invalidates_order);
  EXPECT_EQ(neg_plan.dict_functors[0].monotonicity, Monotonicity::kDesc);
  EXPECT_TRUE(abs_plan.dict_functors[0].invalidates_uniqueness);
  EXPECT_TRUE(abs_plan.dict_functors[0].invalidates_order);

  // OpTraits::{injective, monotonicity} propagation through 1-arg builtins:
  // DATE_FROM_UNIX_DATE (inj=true, kAsc), TO_HEX (inj=true, kNone),
  // FLOOR (inj=false, kAsc), ACOS (inj=false, kDesc).
  using SF = ScalarFunctionId;
  const LambScalar date_fn{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                            {Kind::kCallBuiltin,
                             0,
                             0,
                             {},
                             VT::kDate,
                             {},
                             SF::kDateFromUnixDate,
                             1}}};
  const LambScalar hex_fn{
      {{Kind::kInput, 0, 0, {}, VT::kBytes},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kToHex, 1}}};
  const LambScalar floor_fn{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kFloor, 1}}};
  const LambScalar acos_fn{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kAcos, 1}}};
  const CodecDesc dict_bytes = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, VT::kBytes, BlockVisibility::kAllVisible, false,
      false, 64, 0, 11, 1, 8);
  const CodecDesc dict_dbl = BindPaxCodecDesc(
      PaxChunk::Scheme::kDict, VT::kDouble, BlockVisibility::kAllVisible, false,
      false, 64, 0, 12, 1, 8);
  const auto date_plan = PlanCodecStage(date_fn, std::span{&dict_i64, 1});
  const auto hex_plan = PlanCodecStage(hex_fn, std::span{&dict_bytes, 1});
  const auto floor_plan = PlanCodecStage(floor_fn, std::span{&dict_dbl, 1});
  const auto acos_plan = PlanCodecStage(acos_fn, std::span{&dict_dbl, 1});
  EXPECT_FALSE(date_plan.dict_functors[0].invalidates_uniqueness);
  EXPECT_FALSE(date_plan.dict_functors[0].invalidates_order);
  EXPECT_EQ(date_plan.dict_functors[0].monotonicity, Monotonicity::kAsc);
  EXPECT_FALSE(hex_plan.dict_functors[0].invalidates_uniqueness);
  EXPECT_TRUE(hex_plan.dict_functors[0].invalidates_order);
  EXPECT_EQ(hex_plan.dict_functors[0].monotonicity, Monotonicity::kNone);
  EXPECT_TRUE(floor_plan.dict_functors[0].invalidates_uniqueness);
  EXPECT_FALSE(floor_plan.dict_functors[0].invalidates_order);
  EXPECT_EQ(floor_plan.dict_functors[0].monotonicity, Monotonicity::kAsc);
  EXPECT_TRUE(acos_plan.dict_functors[0].invalidates_uniqueness);
  EXPECT_TRUE(acos_plan.dict_functors[0].invalidates_order);
  EXPECT_EQ(acos_plan.dict_functors[0].monotonicity, Monotonicity::kDesc);

  // Depth-40 diamond of pure ANDs must finish in O(N) (not 2^40).
  LambScalar diamond;
  diamond.code = {
      {Kind::kInput, 0},
      {Kind::kImm, 0},
      {Kind::kBinary, 0, 1, Op::kGreaterThan},
  };
  diamond.imm_words = {0};
  for (uint32_t d = 0; d < 40; ++d) {
    const auto prev = static_cast<uint32_t>(diamond.code.size() - 1);
    diamond.code.push_back({Kind::kBinary, prev, prev, Op::kAnd});
  }
  diamond.SyncSlotCounts();
  ASSERT_TRUE(diamond.Valid());
  const auto root = static_cast<uint32_t>(diamond.code.size() - 1);

  const auto order = PlanConjunctOrder(diamond, root);
  const auto clusters =
      PlanPredicateClusters(diamond, AnalyzeLambScalar(diamond));

  ASSERT_EQ(order.size(), 1U);
  EXPECT_EQ(order[0], 2U);
  EXPECT_EQ(clusters.cheap_simd_ids.size(), 1U);
  EXPECT_TRUE(clusters.gated_heavy_ids.empty());
}

TEST(StageOptTest, StageProgramRejectsDuplicateErrorBarrier) {
  const LambScalar proj{{{Kind::kInput, 0}}};
  const LambScalar* projs[] = {&proj};
  StageProgram sp = StageProgram::Build(nullptr, projs);
  ASSERT_TRUE(sp.Valid());
  ASSERT_TRUE(sp.ValidFor(nullptr, projs));

  StageProgram::Op extra = sp.ops.back();
  extra.aux = static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane);
  sp.ops.push_back(extra);

  EXPECT_FALSE(sp.Valid());
  EXPECT_FALSE(sp.ValidFor(nullptr, projs));
}

TEST(StageOptTest, ExactF64SumRoundWithSignedZeroMatchesAddThenRound) {
  auto bits = [](double d) { return std::bit_cast<uint64_t>(d); };
  auto check = [&](const ExactF64Sum& s, const char* label) {
    for (const double extra : {0.0, -0.0}) {
      ExactF64Sum copy = s;
      copy.Add(extra);
      const double expected = copy.Round();
      const double actual = s.RoundWith(extra);
      if (std::isnan(expected)) {
        EXPECT_TRUE(std::isnan(actual)) << label;
      } else {
        EXPECT_EQ(bits(actual), bits(expected))
            << label << " extra_neg=" << std::signbit(extra);
      }
    }
  };

  ExactF64Sum empty;
  ExactF64Sum neg_zero;
  neg_zero.Add(-0.0);
  ExactF64Sum pos_zero;
  pos_zero.Add(0.0);
  ExactF64Sum cancelled;
  cancelled.Add(1.0);
  cancelled.Add(-1.0);
  ExactF64Sum nan_sum;
  nan_sum.Add(std::numeric_limits<double>::quiet_NaN());
  ExactF64Sum pinf;
  pinf.Add(std::numeric_limits<double>::infinity());
  ExactF64Sum ninf;
  ninf.Add(-std::numeric_limits<double>::infinity());

  check(empty, "empty");
  check(neg_zero, "neg_zero");
  check(pos_zero, "pos_zero");
  check(cancelled, "cancelled");
  check(nan_sum, "nan");
  check(pinf, "pinf");
  check(ninf, "ninf");
  EXPECT_TRUE(std::signbit(empty.RoundWith(-0.0)));
  EXPECT_FALSE(std::signbit(empty.RoundWith(0.0)));
  EXPECT_TRUE(std::signbit(neg_zero.RoundWith(-0.0)));
  EXPECT_FALSE(std::signbit(neg_zero.RoundWith(0.0)));
  EXPECT_FALSE(std::signbit(pos_zero.RoundWith(-0.0)));
  EXPECT_FALSE(std::signbit(cancelled.RoundWith(-0.0)));
}

TEST(StageOptTest, CallBuiltinPropagatesStrictNullabilityFromOpTraits) {
  const LambScalar greatest{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kInput, 1, 0, {}, VT::kInt64},
       {Kind::kCallBuiltin,
        0,
        1,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kGreatest,
        2}},
  };
  const LambScalar safe_add{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kInput, 1, 0, {}, VT::kInt64},
       {Kind::kCallBuiltin,
        0,
        1,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kSafeAdd,
        2}},
  };
  const LambScalar safe_add_null{
      {{Kind::kNull, 0, 0, {}, VT::kInt64},
       {Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kCallBuiltin,
        0,
        1,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kSafeAdd,
        2}},
  };
  const LambScalar sign_dbl{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kDouble,
        {},
        ScalarFunctionId::kSign,
        1}},
  };
  ASSERT_TRUE(greatest.Valid());
  ASSERT_TRUE(safe_add.Valid());
  ASSERT_TRUE(safe_add_null.Valid());
  ASSERT_TRUE(sign_dbl.Valid());
  const Proven<bool> both_nn[] = {Proven<bool>{true}, Proven<bool>{true}};
  const Proven<bool> one_nn[] = {Proven<bool>{true}, Proven<bool>{false}};
  ZoneMap zm_nn;
  zm_nn.AddIntRange(1, 10, 4);
  const Guard<const ZoneMap*> g_second[] = {Guard<const ZoneMap*>(nullptr),
                                            Guard<const ZoneMap*>(&zm_nn)};

  const auto r_g_proven =
      AnalyzeLambScalar(greatest, {}, {.not_null = both_nn});
  const auto r_g_guarded = AnalyzeLambScalar(
      greatest, {}, {.zone_maps = g_second, .not_null = one_nn});
  const auto r_g_may = AnalyzeLambScalar(greatest, {}, {.not_null = one_nn});
  const auto r_sa_nn = AnalyzeLambScalar(safe_add, {}, {.not_null = both_nn});
  const auto r_sa_null = AnalyzeLambScalar(safe_add_null);
  const auto r_sign =
      AnalyzeLambScalar(sign_dbl, {}, {.not_null = std::span{both_nn, 1}});

  EXPECT_EQ(r_g_proven.facts[2].null_state, NullState::kNotNull);
  EXPECT_EQ(r_g_proven.facts[2].null_strength, FactStrength::kProven);
  EXPECT_EQ(r_g_guarded.facts[2].null_state, NullState::kNotNull);
  EXPECT_EQ(r_g_guarded.facts[2].null_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_g_may.facts[2].null_state, NullState::kMayNull);
  EXPECT_EQ(r_sa_nn.facts[2].null_state, NullState::kMayNull);
  EXPECT_EQ(r_sa_null.facts[2].null_state, NullState::kAlwaysNull);
  EXPECT_EQ(r_sa_null.facts[2].null_strength, FactStrength::kProven);
  EXPECT_EQ(r_sign.facts[1].null_state, NullState::kNotNull);
  EXPECT_EQ(r_sign.facts[1].null_strength, FactStrength::kProven);
}

TEST(StageOptTest, U4aSingleExplicitOutputAndNaryBuiltinsAndHeapFallback) {
  LambScalar single_out(
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kAdd}},
      {2}, {}, {}, {7});
  LambScalar single_out_dead({{Kind::kInput, 0},
                              {Kind::kImm, 0},
                              {Kind::kImm, 1},
                              {Kind::kBinary, 0, 1, Op::kAdd}},
                             {3}, {}, {}, {7, 99});
  LambScalar concat4({{Kind::kInput, 0, 0, {}, VT::kVarChar},
                      {Kind::kInput, 1, 0, {}, VT::kVarChar},
                      {Kind::kInput, 2, 0, {}, VT::kVarChar},
                      {Kind::kInput, 3, 0, {}, VT::kVarChar},
                      {Kind::kCallBuiltin,
                       0,
                       0,
                       {},
                       VT::kVarChar,
                       {},
                       ScalarFunctionId::kConcat,
                       4}},
                     {}, {}, {1, 2, 3});
  LambScalar greatest4({{Kind::kInput, 0},
                        {Kind::kInput, 1},
                        {Kind::kInput, 2},
                        {Kind::kInput, 3},
                        {Kind::kCallBuiltin,
                         0,
                         0,
                         {},
                         VT::kInt64,
                         {},
                         ScalarFunctionId::kGreatest,
                         4}},
                       {}, {}, {1, 2, 3});
  LambScalar least4({{Kind::kInput, 0},
                     {Kind::kInput, 1},
                     {Kind::kInput, 2},
                     {Kind::kInput, 3},
                     {Kind::kCallBuiltin,
                      0,
                      0,
                      {},
                      VT::kInt64,
                      {},
                      ScalarFunctionId::kLeast,
                      4}},
                    {}, {}, {1, 2, 3});
  LambScalar big_dag;
  big_dag.code.push_back(Inst{Kind::kInput, 0});
  for (uint32_t i = 0; i < 300; ++i) {
    big_dag.code.push_back(
        Inst{Kind::kUnary, i, 0, {}, VT::kInt64, Unary::kBitwiseNot});
  }
  big_dag.SyncSlotCounts();
  LambScalar many_derived;
  many_derived.code.push_back(Inst{Kind::kInput, 0});
  for (uint32_t s = 0; s < 40; ++s) {
    many_derived.code.push_back(Inst::MakeDerived(
        LambScalar::DerivedKind::kDivMagicI64, s, s, VT::kInt64));
  }
  many_derived.code.push_back(Inst{Kind::kFrameSlot, 0, 0});
  many_derived.code.push_back(Inst{Kind::kBinary, 0, 41, Op::kModulo});
  many_derived.SyncSlotCounts();
  LambScalar dead_slice_lit(
      {{Kind::kInput, 0},
       {Kind::kImm, 0, 2, {}, VT::kVarChar},
       {Kind::kNull, 0, 0, {}, VT::kVarChar},
       {Kind::kCoalesce, 1, 2, {}, VT::kVarChar},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, Unary::kBitwiseNot}},
      {}, {}, {}, {0x6261});

  const bool single_ok = single_out.Valid();
  const bool single_dead_ok = single_out_dead.Valid();
  const bool concat_ok = concat4.Valid();
  const bool greatest_ok = greatest4.Valid();
  const bool least_ok = least4.Valid();
  const bool big_ok = big_dag.Valid();
  const bool derived_ok = many_derived.Valid();
  const bool dead_slice_ok = dead_slice_lit.Valid();

  EXPECT_TRUE(single_ok);
  EXPECT_FALSE(single_dead_ok);
  EXPECT_TRUE(concat_ok);
  EXPECT_TRUE(greatest_ok);
  EXPECT_TRUE(least_ok);
  EXPECT_TRUE(greatest4.IsInlineBuiltin(4));
  EXPECT_TRUE(least4.IsInlineBuiltin(4));
  if (JitInt64Kernels::Available()) {
    EXPECT_TRUE(JitInt64Kernels::CompileStage(concat4).has_value());
    EXPECT_TRUE(JitInt64Kernels::CompileStage(greatest4).has_value());
    EXPECT_TRUE(JitInt64Kernels::CompileStage(least4).has_value());
  }
  EXPECT_TRUE(big_ok);
  EXPECT_TRUE(derived_ok);
  EXPECT_FALSE(dead_slice_ok);
}

TEST(StageOptTest, U4aScalarEditorHashConsRauwCanonicalizeAndCycleReject) {
  const size_t phys_cols[] = {5, 5, 9};
  const LambScalar init(
      {LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kDivMagicI64, 0,
                                     2, VT::kInt64),
       {Kind::kInput, 0},
       {Kind::kInput, 2},
       {Kind::kFrameSlot, 2, 0, {}, VT::kInt64},
       {Kind::kCallBuiltin,
        1,
        3,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kMod,
        2},
       {Kind::kBinary, 4, 2, Op::kAdd}});
  auto ed_opt = ScalarEditor::FromProgram(
      init, ScalarEditor::Options{.input_columns = phys_cols});
  ASSERT_TRUE(ed_opt.has_value());
  ScalarEditor& ed = *ed_opt;
  constexpr uint32_t kModId = 4;
  ASSERT_EQ(ed.InstAt(kModId).kind, Kind::kBinary);
  ASSERT_EQ(ed.InstAt(kModId).op, Op::kModulo);
  const uint32_t x0 = ed.AddInput(0, VT::kInt64);
  const uint32_t x1 = ed.AddInput(1, VT::kInt64);
  const uint32_t y = ed.AddInput(2, VT::kInt64);
  const uint32_t pz = ed.AddImmFixed(VT::kDouble, std::bit_cast<int64_t>(+0.0));
  const uint32_t nz = ed.AddImmFixed(VT::kDouble, std::bit_cast<int64_t>(-0.0));
  const uint32_t s_a = ed.AddFrameSlot(0, 0, VT::kInt64);
  const uint32_t s_b = ed.AddFrameSlot(1, 0, VT::kInt64);
  const uint32_t s_pin = ed.AddFrameSlot(2, 0, VT::kInt64);
  const uint32_t repl_id = ed.AddBinary(Op::kSubtract, x0, s_a, VT::kInt64);

  const bool replaced = ed.ReplaceAllUsesWith(kModId, repl_id);
  const auto committed = ed.Commit();

  EXPECT_EQ(x0, x1);
  EXPECT_NE(x0, y);
  EXPECT_NE(pz, nz);
  EXPECT_EQ(s_a, s_b);
  EXPECT_NE(s_a, s_pin);
  EXPECT_EQ(ed.CanonicalizedCount(), 1U);
  EXPECT_TRUE(replaced);
  EXPECT_EQ(ed.Resolve(kModId), repl_id);
  EXPECT_TRUE(ed.IsForwarded(kModId));
  EXPECT_FALSE(ed.ReplaceAllUsesWith(repl_id, pz));
  ASSERT_TRUE(committed.has_value());
  EXPECT_TRUE(committed->Valid());
  EXPECT_EQ(committed->code.back().op, Op::kAdd);
  EXPECT_GE(ed.LastDceEliminated(), 3U);

  const LambScalar cyc_prog(
      {{Kind::kInput, 0},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, Unary::kBitwiseNot}});
  auto cyc = ScalarEditor::FromProgram(cyc_prog);
  ASSERT_TRUE(cyc.has_value());
  EXPECT_TRUE(cyc->ReplaceAllUsesWith(0, 1));
  EXPECT_FALSE(cyc->Commit().has_value());

  LambScalar with_mod({{Kind::kInput, 0},
                       {Kind::kInput, 1},
                       {Kind::kCallBuiltin,
                        0,
                        1,
                        {},
                        VT::kInt64,
                        {},
                        ScalarFunctionId::kMod,
                        2}});
  auto ed_canon = ScalarEditor::FromProgram(with_mod);
  auto ed_keep = ScalarEditor::FromProgram(
      with_mod, ScalarEditor::Options{.canonicalize_builtin_binary = false});
  ASSERT_TRUE(ed_canon.has_value());
  ASSERT_TRUE(ed_keep.has_value());
  EXPECT_EQ(ed_canon->CanonicalizedCount(), 1U);
  EXPECT_EQ(ed_canon->InstAt(2).kind, Kind::kBinary);
  EXPECT_EQ(ed_canon->InstAt(2).op, Op::kModulo);
  EXPECT_EQ(ed_keep->CanonicalizedCount(), 0U);
}

TEST(StageOptTest, U4aScalarEditorFromProgramCountsImportedDeadAndNaryGvn) {
  LambScalar prog({{Kind::kInput, 0},
                   {Kind::kImm, 0},
                   {Kind::kInput, 1},
                   {Kind::kInput, 2},
                   {Kind::kInput, 3},
                   {Kind::kCallBuiltin,
                    0,
                    0,
                    {},
                    VT::kInt64,
                    {},
                    ScalarFunctionId::kGreatest,
                    4},
                   {Kind::kCallBuiltin,
                    0,
                    3,
                    {},
                    VT::kInt64,
                    {},
                    ScalarFunctionId::kGreatest,
                    4},
                   {Kind::kBinary, 5, 6, Op::kAdd}},
                  {}, {}, {2, 3, 4, 2, 3, 4}, {42});
  ASSERT_TRUE(prog.Valid());

  const StageOptStats stats = RewriteLambScalar(prog);

  EXPECT_TRUE(prog.Valid());
  EXPECT_EQ(stats.gvn_eliminated, 1U);
  EXPECT_EQ(stats.dce_eliminated, 1U);
  EXPECT_EQ(prog.code.size(), 6U);
  EXPECT_EQ(prog.extra_operands.size(), 3U);

  LambScalar sibling_order({{Kind::kInput, 0},
                            {Kind::kInput, 1},
                            {Kind::kBinary, 0, 1, Op::kSubtract},
                            {Kind::kBinary, 0, 1, Op::kAdd},
                            {Kind::kBinary, 3, 2, Op::kMultiply}},
                           {});
  ASSERT_TRUE(sibling_order.Valid());
  auto ed_sib = ScalarEditor::FromProgram(sibling_order);
  ASSERT_TRUE(ed_sib.has_value());
  const auto committed_sib = ed_sib->Commit();
  ASSERT_TRUE(committed_sib.has_value());
  ASSERT_EQ(committed_sib->code.size(), 5U);
  EXPECT_EQ(committed_sib->code[2].op, Op::kSubtract);
  EXPECT_EQ(committed_sib->code[3].op, Op::kAdd);

  LambScalar rev_outputs({{Kind::kInput, 0},
                          {Kind::kInput, 1},
                          {Kind::kBinary, 0, 1, Op::kSubtract},
                          {Kind::kBinary, 0, 1, Op::kAdd}},
                         {3, 2});
  ASSERT_TRUE(rev_outputs.Valid());
  auto ed_rev = ScalarEditor::FromProgram(rev_outputs);
  ASSERT_TRUE(ed_rev.has_value());
  const auto committed_rev = ed_rev->Commit();
  ASSERT_TRUE(committed_rev.has_value());
  ASSERT_EQ(committed_rev->code.size(), 4U);
  EXPECT_EQ(committed_rev->code[2].op, Op::kSubtract);
  EXPECT_EQ(committed_rev->code[3].op, Op::kAdd);
  EXPECT_EQ(committed_rev->outputs, (std::vector<uint32_t>{3, 2}));
}

TEST(StageOptTest, U4bStageProgramEighteenFamiliesAndStageRegions) {
  using OK = StageProgram::OpKind;
  using OF = StageProgram::OpFamily;
  std::array<bool, StageProgram::kOpFamilyCount> seen{};
  for (uint8_t k = 0; k <= static_cast<uint8_t>(OK::kGuardAssume); ++k) {
    const auto fam = StageProgram::FamilyOf(static_cast<OK>(k));
    seen[static_cast<size_t>(fam)] = true;
  }
  StageProgram built;
  built.input_cols = {3};
  built.domains = {{0, DomainKind::kBase, LambScalar::kRootMask},
                   {0, DomainKind::kSubset, LambScalar::kRootMask},
                   {1, DomainKind::kExpand, LambScalar::kRootMask}};
  built.ops = {
      {.kind = OK::kScanCol,
       .domain_in = 0,
       .domain_out = 0,
       .scalar_id = 0,
       .aux = StageProgram::kInputAliasSet},
      {.kind = OK::kFilter,
       .domain_in = 0,
       .domain_out = 1,
       .scalar_id = 0,
       .aux = 2},
      {.kind = OK::kDomainExpand, .domain_in = 1, .domain_out = 2},
      {.kind = OK::kProject,
       .domain_in = 2,
       .domain_out = 2,
       .scalar_id = 1,
       .aux = 1},
      {.kind = OK::kErrorBarrier,
       .domain_in = 2,
       .domain_out = 2,
       .scalar_id = 0,
       .aux = static_cast<uint32_t>(StageProgram::BarrierMode::kPostLoop)},
  };
  const LambScalar filt(
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kEquals}},
      {}, {}, {}, {1});
  const LambScalar proj(
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kAdd}}, {},
      {}, {}, {2});
  const LambScalar* projs[] = {&proj};
  const LambScalar* frames[] = {&filt, &proj};

  for (size_t i = 0; i < seen.size(); ++i) EXPECT_TRUE(seen[i]) << i;
  EXPECT_EQ(StageProgram::FamilyOf(OK::kDomainExpand), OF::kDomain);
  EXPECT_EQ(StageProgram::FamilyOf(OK::kGuardAssume), OF::kBarrier);
  EXPECT_TRUE(built.Valid());
  EXPECT_FALSE(built.ValidFor(&filt, projs));
  EXPECT_NE(built.Explain().find(",other=1"), std::string::npos);

  StageProgram planned = built;
  PlanStageRegions(planned, frames);
  ASSERT_GE(planned.regions.size(), 2U);
  EXPECT_EQ(planned.regions[1].entry_cut, Cut::kExpand);

  StageProgram bad = built;
  bad.ops.insert(bad.ops.end() - 1,
                 StageProgram::Op{.kind = OK::kScanCol,
                                  .domain_in = 0,
                                  .domain_out = 0,
                                  .scalar_id = 0,
                                  .aux = StageProgram::kInputAliasSet});
  EXPECT_FALSE(bad.Valid());

  StageProgram guarded;
  guarded.input_cols = {0};
  guarded.domains = {{0, DomainKind::kBase, LambScalar::kRootMask}};
  guarded.ops = {
      {.kind = OK::kScanCol,
       .domain_in = 0,
       .domain_out = 0,
       .scalar_id = 0,
       .aux = StageProgram::kInputAliasSet},
      {.kind = OK::kGuardAssume, .domain_in = 0, .domain_out = 0},
      {.kind = OK::kProject,
       .domain_in = 0,
       .domain_out = 0,
       .scalar_id = 0,
       .aux = 1},
      {.kind = OK::kErrorBarrier,
       .domain_in = 0,
       .domain_out = 0,
       .scalar_id = 0,
       .aux = static_cast<uint32_t>(StageProgram::BarrierMode::kPostLoop)},
  };
  EXPECT_TRUE(guarded.Valid());
  EXPECT_FALSE(guarded.ValidFor(nullptr, projs));
}

TEST(StageOptTest, U4cKnownBitsLogicalShiftAndBoolCanonicalNoLaundering) {
  static_assert(KnownBits::Lshr(KnownBits::Constant(-1), 63).ToIntRange() ==
                IntRange::Singleton(1));
  static_assert(KnownBits::Shl(KnownBits::Constant(3), 64).ToIntRange() ==
                IntRange::Singleton(0));
  static_assert(KnownBits::Lshr(KnownBits::Unknown(), 63).ToIntRange() ==
                IntRange::Bounded(0, 1));

  const LambScalar and1({{Kind::kInput, 0},
                         {Kind::kImm, 0},
                         {Kind::kCallBuiltin,
                          0,
                          1,
                          {},
                          VT::kInt64,
                          {},
                          ScalarFunctionId::kInternalBitAnd,
                          2}},
                        {}, {}, {}, {1});
  const LambScalar and3({{Kind::kInput, 0},
                         {Kind::kImm, 0},
                         {Kind::kCallBuiltin,
                          0,
                          1,
                          {},
                          VT::kInt64,
                          {},
                          ScalarFunctionId::kInternalBitAnd,
                          2}},
                        {}, {}, {}, {3});
  const LambScalar lshr63({{Kind::kInput, 0},
                           {Kind::kImm, 0},
                           {Kind::kBinary, 0, 1, Op::kShiftRight}},
                          {}, {}, {}, {63});
  const LambScalar and_ff({{Kind::kInput, 0},
                           {Kind::kImm, 0},
                           {Kind::kCallBuiltin,
                            0,
                            1,
                            {},
                            VT::kInt64,
                            {},
                            ScalarFunctionId::kInternalBitAnd,
                            2}},
                          {}, {}, {}, {0xFF});
  ZoneMap zm_wide;
  zm_wide.AddIntRange(10, 20, 4);
  ZoneMap zm_bool;
  zm_bool.AddIntRange(0, 1, 4);
  const Guard<const ZoneMap*> g_wide[] = {Guard<const ZoneMap*>(&zm_wide)};
  const Guard<const ZoneMap*> g_bool[] = {Guard<const ZoneMap*>(&zm_bool)};

  const auto r_and1 = AnalyzeLambScalar(and1, {}, {.zone_maps = g_wide});
  const auto r_and3_u = AnalyzeLambScalar(and3);
  const auto r_and3_g = AnalyzeLambScalar(and3, {}, {.zone_maps = g_bool});
  const auto r_lshr = AnalyzeLambScalar(lshr63);
  const auto r_ff = AnalyzeLambScalar(and_ff);

  EXPECT_EQ(r_and1.facts[2].int_range, IntRange::Bounded(0, 1));
  EXPECT_EQ(r_and1.facts[2].range_strength, FactStrength::kProven);
  EXPECT_EQ(r_and1.facts[2].bool_canonical, FactStrength::kProven);
  EXPECT_EQ(r_and3_u.facts[2].int_range, IntRange::Bounded(0, 3));
  EXPECT_EQ(r_and3_u.facts[2].bool_canonical, FactStrength::kNone);
  EXPECT_EQ(r_and3_g.facts[2].int_range, IntRange::Bounded(0, 1));
  EXPECT_EQ(r_and3_g.facts[2].range_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_and3_g.facts[2].bool_canonical, FactStrength::kGuarded);
  EXPECT_EQ(r_lshr.facts[2].int_range, IntRange::Bounded(0, 1));
  EXPECT_EQ(r_lshr.facts[2].bool_canonical, FactStrength::kProven);
  EXPECT_EQ(r_ff.facts[2].int_range, IntRange::Bounded(0, 255));
  EXPECT_EQ(r_ff.facts[2].narrow_signed_bits, 16U);
}

TEST(StageOptTest, C14BackwardWpGuardSoundnessAndEdgeCases) {
  const LambScalar add_prog{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kAdd}},
      {},
      {},
      {},
      {10},
  };
  const LambScalar neg_prog{
      {{Kind::kInput, 0},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UnaryOperation::kMinus}},
  };
  const LambScalar date_cast{
      {{Kind::kInput, 0}, {Kind::kCast, 0, 0, {}, VT::kDate}},
  };
  const LambScalar dbl_add{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kInput, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kAdd, VT::kDouble}},
  };
  const LambScalar cmp_only{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kEquals}},
      {},
      {},
      {},
      {7},
  };
  ZoneMap zm_ok;
  zm_ok.Add(Value(int64_t{0}));
  zm_ok.Add(Value(int64_t{100}));
  ZoneMap zm_max;
  zm_max.Add(Value(std::numeric_limits<int64_t>::max()));
  ZoneMap zm_min;
  zm_min.Add(Value(std::numeric_limits<int64_t>::min()));
  ZoneMap zm_unsigned;
  zm_unsigned.Add(Value(int64_t{1}).WithUnsigned());
  zm_unsigned.Add(Value(int64_t{5}).WithUnsigned());
  ZoneMap zm_null;
  zm_null.AddNull();
  ZoneMap zm_date_ok;
  zm_date_ok.Add(Value(int64_t{-719162}));
  zm_date_ok.Add(Value(int64_t{0}));
  ZoneMap zm_date_lo;
  zm_date_lo.Add(Value(int64_t{-719163}));
  ZoneMap zm_dbl_ok;
  zm_dbl_ok.AddDouble(-10.0);
  zm_dbl_ok.AddDouble(10.0);
  ZoneMap zm_dbl_nan;
  zm_dbl_nan.AddDouble(1.0);
  zm_dbl_nan.AddDouble(std::numeric_limits<double>::quiet_NaN());

  const auto wp_add = ComputeStageWpGuard(add_prog);
  const auto wp_neg = ComputeStageWpGuard(neg_prog);
  const auto wp_date = ComputeStageWpGuard(date_cast);
  const auto wp_dbl = ComputeStageWpGuard(dbl_add);
  const auto wp_cmp = ComputeStageWpGuard(cmp_only);
  const Guard<const ZoneMap*> g_ok[] = {Guard<const ZoneMap*>{&zm_ok}};
  const Guard<const ZoneMap*> g_max[] = {Guard<const ZoneMap*>{&zm_max}};
  const Guard<const ZoneMap*> g_min[] = {Guard<const ZoneMap*>{&zm_min}};
  const Guard<const ZoneMap*> g_u[] = {Guard<const ZoneMap*>{&zm_unsigned}};
  const Guard<const ZoneMap*> g_null[] = {Guard<const ZoneMap*>{&zm_null}};
  const Guard<const ZoneMap*> g_dok[] = {Guard<const ZoneMap*>{&zm_date_ok}};
  const Guard<const ZoneMap*> g_dlo[] = {Guard<const ZoneMap*>{&zm_date_lo}};
  const Guard<const ZoneMap*> g_fok[] = {Guard<const ZoneMap*>{&zm_dbl_ok},
                                         Guard<const ZoneMap*>{&zm_dbl_ok}};
  const Guard<const ZoneMap*> g_fnan[] = {Guard<const ZoneMap*>{&zm_dbl_ok},
                                          Guard<const ZoneMap*>{&zm_dbl_nan}};

  EXPECT_TRUE(wp_add.covers_all_checks);
  EXPECT_TRUE(wp_add.SatisfiedBy({.zone_maps = g_ok}));
  EXPECT_FALSE(wp_add.SatisfiedBy({.zone_maps = g_max}));
  EXPECT_FALSE(wp_add.SatisfiedBy({.zone_maps = g_u}));
  EXPECT_TRUE(wp_add.SatisfiedBy({.zone_maps = g_null}));
  EXPECT_TRUE(wp_neg.covers_all_checks);
  EXPECT_TRUE(wp_neg.SatisfiedBy({.zone_maps = g_ok}));
  EXPECT_FALSE(wp_neg.SatisfiedBy({.zone_maps = g_min}));
  EXPECT_TRUE(wp_date.covers_all_checks);
  EXPECT_TRUE(wp_date.SatisfiedBy({.zone_maps = g_dok}));
  EXPECT_FALSE(wp_date.SatisfiedBy({.zone_maps = g_dlo}));
  EXPECT_TRUE(wp_dbl.covers_all_checks);
  EXPECT_TRUE(wp_dbl.SatisfiedBy({.zone_maps = g_fok}));
  EXPECT_FALSE(wp_dbl.SatisfiedBy({.zone_maps = g_fnan}));
  EXPECT_TRUE(wp_cmp.covers_all_checks);
  EXPECT_TRUE(wp_cmp.slots.empty());
  EXPECT_TRUE(wp_cmp.SatisfiedBy({}));
}

TEST(StageOptTest, E14PathSensitiveMaskRefinementAndNoLaundering) {
  using MO = LambScalar::MaskOp;
  // IF(x > 0, DIV(a, x), 0): under kIsTrue(x > 0), x is [1, INT64_MAX] and
  // kNotNull, so DIV(a, x) is kProven unchecked; outer x stays Full/MayNull.
  const LambScalar if_pos_div{
      {{Kind::kInput, 0},  // 0: a
       {Kind::kInput, 1},  // 1: x
       {Kind::kImm, 0},    // 2: 0
       {Kind::kBinary, 1, 2, Op::kGreaterThan},
       Inst::MakeMask(MO::kIsTrue, 3),  // 4 -> mask 5
       {Kind::kCallBuiltin,
        0,
        1,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kDiv,
        2},
       {Kind::kSelect, 3, 0}},
      {},
      {0, 0, 0, 0, 0, 5, 0},
      {5, 2},
      {0},
  };
  ASSERT_TRUE(if_pos_div.Valid());

  // IF(x != 0, DIV(a, x), 0): without a > INT64_MIN, INT64_MIN / -1 can still
  // overflow; with ZoneMap a in [0, 100], DIV is kGuarded (never kProven!).
  const LambScalar if_ne_div{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kBinary, 1, 2, Op::kNotEquals},
       Inst::MakeMask(MO::kIsTrue, 3),
       {Kind::kCallBuiltin,
        0,
        1,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kDiv,
        2},
       {Kind::kSelect, 3, 0}},
      {},
      {0, 0, 0, 0, 0, 5, 0},
      {5, 2},
      {0},
  };
  ASSERT_TRUE(if_ne_div.Valid());

  // x > 0 AND (DIV(10, x) = 2): kAndRight allows NULL x, so x's non-NULL range
  // is [1, INT64_MAX] (DIV unchecked) while DIV's null_state stays kMayNull!
  const LambScalar and_right_div{
      {{Kind::kInput, 0},  // 0: x
       {Kind::kImm, 0},    // 1: 0
       {Kind::kImm, 1},    // 2: 10
       {Kind::kImm, 2},    // 3: 2
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       Inst::MakeMask(MO::kAndRight, 4),  // 5 -> mask 6
       {Kind::kCallBuiltin,
        2,
        0,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kDiv,
        2},
       {Kind::kBinary, 6, 3, Op::kEquals},
       {Kind::kBinary, 4, 7, Op::kAnd}},
      {},
      {0, 0, 0, 0, 0, 0, 6, 6, 0},
      {},
      {0, 10, 2},
  };
  ASSERT_TRUE(and_right_div.Valid());

  // x > y AND (DIV(10, x) = 2) with nullable y in [1, 5]: kAndRight MUST NOT
  // refine x because y = NULL makes (x > y) NULL even when x == 0.
  const LambScalar and_right_nullable_y{
      {{Kind::kInput, 0},  // 0: x
       {Kind::kInput, 1},  // 1: y (nullable)
       {Kind::kImm, 0},    // 2: 10
       {Kind::kImm, 1},    // 3: 2
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       Inst::MakeMask(MO::kAndRight, 4),
       {Kind::kCallBuiltin,
        2,
        0,
        {},
        VT::kInt64,
        {},
        ScalarFunctionId::kDiv,
        2},
       {Kind::kBinary, 6, 3, Op::kEquals},
       {Kind::kBinary, 4, 7, Op::kAnd}},
      {},
      {0, 0, 0, 0, 0, 0, 6, 6, 0},
      {},
      {10, 2},
  };
  ASSERT_TRUE(and_right_nullable_y.Valid());

  ZoneMap zm_a;
  zm_a.Add(Value(int64_t{0}));
  zm_a.Add(Value(int64_t{100}));
  ZoneMap zm_y;
  zm_y.Add(Value(int64_t{1}));
  zm_y.Add(Value(int64_t{5}));
  zm_y.AddNull();
  const Guard<const ZoneMap*> g_a[] = {Guard<const ZoneMap*>{&zm_a},
                                       Guard<const ZoneMap*>{nullptr}};
  const Guard<const ZoneMap*> g_y[] = {Guard<const ZoneMap*>{nullptr},
                                       Guard<const ZoneMap*>{&zm_y}};

  const auto r_pos = AnalyzeLambScalar(if_pos_div);
  const auto r_ne_u = AnalyzeLambScalar(if_ne_div);
  const auto r_ne_g = AnalyzeLambScalar(if_ne_div, {}, {.zone_maps = g_a});
  const auto r_and = AnalyzeLambScalar(and_right_div);
  const auto r_ny =
      AnalyzeLambScalar(and_right_nullable_y, {}, {.zone_maps = g_y});

  EXPECT_EQ(r_pos.facts[5].unchecked, FactStrength::kProven);
  EXPECT_TRUE(r_pos.facts[1].int_range.IsFull());
  EXPECT_EQ(r_pos.facts[1].null_state, NullState::kMayNull);
  EXPECT_EQ(r_ne_u.facts[5].unchecked, FactStrength::kNone);
  EXPECT_EQ(r_ne_g.facts[5].unchecked, FactStrength::kGuarded);
  EXPECT_EQ(r_and.facts[6].unchecked, FactStrength::kProven);
  EXPECT_EQ(r_and.facts[6].null_state, NullState::kMayNull);
  EXPECT_EQ(r_ny.facts[6].unchecked, FactStrength::kNone);
}

TEST(StageOptTest, E15ScalarAlgebraAndE16LcaHoistAndC13ShapeClass) {
  using MO = LambScalar::MaskOp;
  // (x + 3) + 4 -> x + 7 (same sign preserves overflow); (x + 1) + (-1) MUST
  // stay unmerged (INT64_MAX + 1 overflows).
  LambScalar same_sign{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kAdd},
       {Kind::kImm, 1},
       {Kind::kBinary, 2, 3, Op::kAdd}},
      {},
      {},
      {},
      {3, 4},
  };
  LambScalar opp_sign{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kAdd},
       {Kind::kImm, 1},
       {Kind::kBinary, 2, 3, Op::kAdd}},
      {},
      {},
      {},
      {1, -1},
  };
  // Nullable x * 0 stays; non-null (x IS NULL) cast/frame-slot * 0 folds to 0.
  LambScalar nullable_mul0{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kMultiply}},
      {},
      {},
      {},
      {0},
  };
  LambScalar nonnull_mul0{
      {{Kind::kFrameSlot, 0, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kMultiply}},
      {},
      {},
      {},
      {0},
  };
  // ~~x -> x; (x + 0) * 1 -> x; DOUBLE (d + 1.0) + 2.0 untouched.
  LambScalar id_chain{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kBinary, 0, 1, Op::kAdd},
       {Kind::kBinary, 3, 2, Op::kMultiply},
       {Kind::kUnary, 4, 0, {}, VT::kInt64, UnaryOperation::kBitwiseNot},
       {Kind::kUnary, 5, 0, {}, VT::kInt64, UnaryOperation::kBitwiseNot}},
      {},
      {},
      {},
      {0, 1},
  };
  LambScalar dbl_chain{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kAdd, VT::kDouble},
       {Kind::kImm, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 2, 3, Op::kAdd, VT::kDouble}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(1.0), std::bit_cast<int64_t>(2.0)},
  };
  // E16: hoist pure `~x` across sibling kIsTrue/kIsNotTrue masks. Fallible
  // `x + 1` moves too, because the two arms of an error-free condition
  // partition their parent mask (see E16MaskUnionNeverWidensFallibleDomain).
  LambScalar hoist_pure{
      {{Kind::kInput, 0},  // 0: x
       {Kind::kImm, 0},    // 1: 0
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       Inst::MakeMask(MO::kIsTrue, 2),     // 3 -> mask 4
       Inst::MakeMask(MO::kIsNotTrue, 2),  // 4 -> mask 5
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UnaryOperation::kBitwiseNot},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UnaryOperation::kBitwiseNot},
       {Kind::kSelect, 2, 0}},
      {},
      {0, 0, 0, 0, 0, 4, 5, 0},
      {5, 6},
      {0},
  };
  LambScalar union_add{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       Inst::MakeMask(MO::kIsTrue, 3),     // 4 -> mask 5
       Inst::MakeMask(MO::kIsNotTrue, 3),  // 5 -> mask 6
       {Kind::kBinary, 0, 2, Op::kAdd},
       {Kind::kBinary, 0, 2, Op::kAdd},
       {Kind::kSelect, 3, 0}},
      {},
      {0, 0, 0, 0, 0, 0, 5, 6, 0},
      {6, 7},
      {0, 1},
  };

  (void)LowerLambScalarForExec(same_sign);
  (void)LowerLambScalarForExec(opp_sign);
  (void)LowerLambScalarForExec(nullable_mul0);
  (void)LowerLambScalarForExec(nonnull_mul0);
  (void)LowerLambScalarForExec(id_chain);
  (void)LowerLambScalarForExec(dbl_chain);
  (void)LowerLambScalarForExec(hoist_pure);
  (void)LowerLambScalarForExec(union_add);

  ASSERT_TRUE(same_sign.Valid());
  ASSERT_EQ(same_sign.code.size(), 3U);
  EXPECT_EQ(same_sign.imm_words[same_sign.code[1].lhs], 7);
  EXPECT_EQ(opp_sign.code.size(), 5U);
  EXPECT_EQ(nullable_mul0.code.back().kind, Kind::kBinary);
  ASSERT_EQ(nonnull_mul0.code.size(), 1U);
  EXPECT_EQ(nonnull_mul0.code[0].kind, Kind::kImm);
  ASSERT_EQ(id_chain.code.size(), 1U);
  EXPECT_EQ(id_chain.code[0].kind, Kind::kInput);
  EXPECT_EQ(dbl_chain.code.size(), 5U);

  ASSERT_TRUE(hoist_pure.Valid());
  size_t bnot_count = 0;
  for (size_t i = 0; i < hoist_pure.code.size(); ++i) {
    if (hoist_pure.code[i].kind == Kind::kUnary &&
        hoist_pure.code[i].unary == UnaryOperation::kBitwiseNot) {
      ++bnot_count;
      EXPECT_EQ(hoist_pure.MaskOf(i), LambScalar::kRootMask);
    }
  }
  EXPECT_EQ(bnot_count, 1U);
  ASSERT_TRUE(union_add.Valid());
  size_t add_count = 0;
  for (const auto& inst : union_add.code) {
    if (inst.kind == Kind::kBinary && inst.op == Op::kAdd) ++add_count;
  }
  EXPECT_EQ(add_count, 1U);

  EXPECT_EQ(ClassifyDivMagic(uint64_t{LambScalar::kDerivedErrSql}
                             << LambScalar::kDivMagicErrShift),
            DivClass::kZero);
  EXPECT_EQ(ClassifyDivMagic(uint64_t{LambScalar::kDerivedErrReplay}
                             << LambScalar::kDivMagicErrShift),
            DivClass::kReplay);
  EXPECT_EQ(ClassifyDivMagic(LambScalar::kDivMagicPosOne), DivClass::kPosOne);
  EXPECT_EQ(ClassifyDivMagic(LambScalar::kDivMagicNegOne), DivClass::kNegOne);
  EXPECT_EQ(ClassifyDivMagic(LambScalar::kDivMagicPow2), DivClass::kPow2Pos);
  EXPECT_EQ(ClassifyDivMagic(LambScalar::kDivMagicNegPow2), DivClass::kPow2Neg);
  EXPECT_EQ(ClassifyDivMagic(LambScalar::kDivMagicHasI32), DivClass::kI32Magic);
  EXPECT_EQ(ClassifyDivMagic(0), DivClass::kI64Magic);
  EXPECT_EQ(ClassifySliceLen(0), SliceLenClass::kEmpty);
  EXPECT_EQ(ClassifySliceLen(4), SliceLenClass::kTiny1To4);
  EXPECT_EQ(ClassifySliceLen(12), SliceLenClass::kInline5To12);
  EXPECT_EQ(ClassifySliceLen(16), SliceLenClass::kShort13To16);
  EXPECT_EQ(ClassifySliceLen(17), SliceLenClass::kLong);
}

TEST(StageOptTest, E16MaskUnionNeverWidensFallibleDomain) {
  using MO = LambScalar::MaskOp;
  const auto count_op = [](const LambScalar& p, Op op) {
    return std::ranges::count_if(p.code, [op](const Inst& inst) {
      return inst.kind == Kind::kBinary && inst.op == op;
    });
  };
  // CASE WHEN x > 0 THEN <arm> WHEN y > 0 THEN <arm> ELSE <last> END where
  // <arm> = x * 3 (fallible) or ~x (total), each with its own copies of
  // the leaves under the arm's mask.
  const auto make_case = [](bool arm_mul, bool last_same) {
    LambScalar p{
        {{Kind::kInput, 0},                        // 0: x
         {Kind::kImm, 0},                          // 1: 0
         {Kind::kBinary, 0, 1, Op::kGreaterThan},  // 2: x > 0
         Inst::MakeMask(MO::kIsTrue, 2),           // 3 -> mask 4
         Inst::MakeMask(MO::kIsNotTrue, 2),        // 4 -> mask 5
         {Kind::kInput, 1},                        // 5: y @5
         {Kind::kBinary, 5, 1, Op::kGreaterThan},  // 6: y > 0 @5
         Inst::MakeMask(MO::kIsTrue, 6),           // 7 -> mask 8
         Inst::MakeMask(MO::kIsNotTrue, 6),        // 8 -> mask 9
         {Kind::kInput, 0},                        // 9: x @4
         {Kind::kImm, 1},                          // 10 @4
         {Kind::kBinary, 9, 10, Op::kMultiply},    // 11 @4
         {Kind::kInput, 0},                        // 12: x @8
         {Kind::kImm, 1},                          // 13 @8
         {Kind::kBinary, 12, 13, Op::kMultiply},   // 14 @8
         {Kind::kInput, 0},                        // 15: x @9
         {Kind::kImm, 1},                          // 16 @9
         {Kind::kBinary, 15, 16, Op::kMultiply},   // 17 @9
         {Kind::kSelect, 6, 0},                    // 18 @5
         {Kind::kSelect, 2, 2}},                   // 19
        {},
        {0, 0, 0, 0, 0, 5, 5, 5, 5, 4, 4, 4, 8, 8, 8, 9, 9, 9, 5, 0},
        {14, 17, 11, 18},
        {0, 3},
    };
    if (!arm_mul) {
      for (const uint32_t id : {11U, 14U}) {
        p.code[id] = {Kind::kUnary, id - 2U,    0,
                      {},           VT::kInt64, Unary::kBitwiseNot};
      }
    }
    if (!last_same) p.code[17].op = Op::kSubtract;
    return p;
  };
  LambScalar covered = make_case(/*arm_mul=*/true, /*last_same=*/true);
  LambScalar partial = make_case(/*arm_mul=*/true, /*last_same=*/false);
  LambScalar total = make_case(/*arm_mul=*/false, /*last_same=*/false);
  ASSERT_TRUE(covered.Valid());
  ASSERT_TRUE(partial.Valid());
  ASSERT_TRUE(total.Valid());

  const auto covered_stats = LowerLambScalarForExec(covered);
  const auto partial_stats = LowerLambScalarForExec(partial);
  const auto total_stats = LowerLambScalarForExec(total);

  // All three arms: the nested ELSE chain covers every row, so one checked
  // multiply remains, at the root.
  ASSERT_TRUE(covered.Valid());
  EXPECT_EQ(covered_stats.masks_hoisted, 3U);
  EXPECT_EQ(count_op(covered, Op::kMultiply), 1);
  // Two of three arms: rows reaching the last arm would observe a new
  // overflow, so both copies stay in place.
  ASSERT_TRUE(partial.Valid());
  EXPECT_EQ(partial_stats.masks_hoisted, 0U);
  EXPECT_EQ(count_op(partial, Op::kMultiply), 2);
  // The same shape with a strictly total arm may widen to the common ancestor.
  ASSERT_TRUE(total.Valid());
  EXPECT_EQ(total_stats.masks_hoisted, 2U);
  EXPECT_EQ(std::ranges::count(total.code, Kind::kUnary, &Inst::kind), 1);

  // Guarded hoisting with ZoneMap [0, 1000] lifts `x * 3` across partial arms.
  ZoneMap zm;
  zm.AddIntRange(0, 1000, 64);
  const std::array<Guard<const ZoneMap*>, 2> zms{
      Guard<const ZoneMap*>{&zm}, Guard<const ZoneMap*>{nullptr}};
  const StageInputGuards guards{.zone_maps = zms};
  LambScalar guarded = make_case(/*arm_mul=*/true, /*last_same=*/false);
  const auto guarded_stats = LowerLambScalarForExec(guarded, {}, &guards);

  ASSERT_TRUE(guarded.Valid());
  EXPECT_EQ(guarded_stats.masks_hoisted, 2U);
  EXPECT_EQ(count_op(guarded, Op::kMultiply), 1);

  // CASE WHEN x < 100 THEN (x + 1) * 3 WHEN x > 400 THEN (x + 1) * 3 ELSE 0:
  // the uncovered ELSE mask satisfies 100 <= x <= 400 (or NULL), so both `+ 1`
  // and `* 3` are overflow-free there and hoist to the root without guards.
  LambScalar bounded_else{
      {{Kind::kInput, 0},                          // 0: x
       {Kind::kImm, 0},                            // 1: 100
       {Kind::kBinary, 0, 1, Op::kLessThan},       // 2: x < 100
       Inst::MakeMask(MO::kIsTrue, 2),             // 3 -> mask 4
       Inst::MakeMask(MO::kIsNotTrue, 2),          // 4 -> mask 5
       {Kind::kInput, 0},                          // 5: x @4
       {Kind::kImm, 1},                            // 6: 1 @4
       {Kind::kBinary, 5, 6, Op::kAdd},            // 7: x + 1 @4
       {Kind::kImm, 2},                            // 8: 3 @4
       {Kind::kBinary, 7, 8, Op::kMultiply},       // 9: (x + 1) * 3 @4
       {Kind::kInput, 0},                          // 10: x @5
       {Kind::kImm, 3},                            // 11: 400 @5
       {Kind::kBinary, 10, 11, Op::kGreaterThan},  // 12: x > 400 @5
       Inst::MakeMask(MO::kIsTrue, 12),            // 13 -> mask 14
       Inst::MakeMask(MO::kIsNotTrue, 12),         // 14 -> mask 15
       {Kind::kInput, 0},                          // 15: x @14
       {Kind::kImm, 1},                            // 16: 1 @14
       {Kind::kBinary, 15, 16, Op::kAdd},          // 17: x + 1 @14
       {Kind::kImm, 2},                            // 18: 3 @14
       {Kind::kBinary, 17, 18, Op::kMultiply},     // 19: (x + 1) * 3 @14
       {Kind::kImm, 4},                            // 20: 0 @15
       {Kind::kSelect, 12, 0},                     // 21 @5
       {Kind::kSelect, 2, 2}},                     // 22
      {},
      {0, 0, 0, 0,  0,  4,  4,  4,  4,  4, 5, 5,
       5, 5, 5, 14, 14, 14, 14, 14, 15, 5, 0},
      {19, 20, 9, 21},
      {100, 1, 3, 400, 0},
  };
  ASSERT_TRUE(bounded_else.Valid());
  const auto be_stats = LowerLambScalarForExec(bounded_else);

  ASSERT_TRUE(bounded_else.Valid());
  EXPECT_EQ(be_stats.masks_hoisted, 4U);
  EXPECT_EQ(count_op(bounded_else, Op::kAdd), 1);
  EXPECT_EQ(count_op(bounded_else, Op::kMultiply), 1);
}

TEST(StageOptTest, DivMagicSlotHashConsMergesEqualGroupAndKeepsMixedPinned) {
  using DK = LambScalar::DerivedKind;
  using SF = ScalarFunctionId;
  const auto make_mod = [](uint32_t in_id, uint32_t slot_id) {
    return LambScalar::Inst{Kind::kCallBuiltin, in_id, slot_id,  {},
                            VT::kInt64,         {},    SF::kMod, 2};
  };
  const LambScalar merge_prog(
      {LambScalar::Inst::MakeDerived(DK::kDivMagicI64, 0, 1, VT::kInt64),
       LambScalar::Inst::MakeDerived(DK::kDivMagicI64, 1, 2, VT::kInt64),
       LambScalar::Inst::MakeDerived(DK::kDivMagicI64, 2, 3, VT::kInt64),
       {Kind::kInput, 0},
       {Kind::kFrameSlot, 1, 1, {}, VT::kInt64},
       {Kind::kFrameSlot, 2, 1, {}, VT::kInt64},
       {Kind::kFrameSlot, 3, 3, {}, VT::kInt64},
       {Kind::kFrameSlot, 4, 1, {}, VT::kInt64},
       make_mod(3, 4),
       make_mod(3, 5),
       make_mod(3, 6),
       {Kind::kBinary, 3, 7, Op::kAdd}},
      {8, 9, 10, 11});
  const auto ed_merge = ScalarEditor::FromProgram(merge_prog);
  ASSERT_TRUE(ed_merge.has_value());
  ScalarEditor ed_mixed(ScalarEditor::Options{.hash_cons = true});
  ed_mixed.Emit(
      LambScalar::Inst::MakeDerived(DK::kDivMagicI64, 0, 1, VT::kInt64), {},
      LambScalar::kRootMask, false, false);
  ed_mixed.Emit(LambScalar::Inst::MakeDerived(DK::kInSetDesc, 1, 1, VT::kInt64),
                {}, LambScalar::kRootMask, false, false);
  ed_mixed.Emit(
      LambScalar::Inst::MakeDerived(DK::kDivMagicI64, 2, 2, VT::kInt64), {},
      LambScalar::kRootMask, false, false);
  const uint32_t m_s1 = ed_mixed.Emit({Kind::kFrameSlot, 1, 1, {}, VT::kInt64});
  const uint32_t m_s2 = ed_mixed.Emit({Kind::kFrameSlot, 2, 1, {}, VT::kInt64});

  const auto out_merge = ScalarEditor(*ed_merge).Commit();

  ASSERT_TRUE(out_merge.has_value());
  ASSERT_TRUE(out_merge->Valid());
  size_t merge_dm = 0;
  size_t merge_mod = 0;
  for (const auto& inst : out_merge->code) {
    if (inst.kind == Kind::kDerivedFrame &&
        inst.GetDerivedKind() == DK::kDivMagicI64) {
      ++merge_dm;
    }
    if (inst.kind == Kind::kBinary && inst.op == Op::kModulo) {
      ++merge_mod;
    }
  }
  EXPECT_EQ(merge_dm, 2U);
  EXPECT_EQ(merge_mod, 2U);
  EXPECT_EQ(out_merge->outputs[0], out_merge->outputs[1]);
  EXPECT_NE(out_merge->outputs[0], out_merge->outputs[2]);
  EXPECT_EQ(out_merge->code[out_merge->outputs[3]].kind, Kind::kBinary);
  EXPECT_NE(out_merge->code[out_merge->code[out_merge->outputs[3]].rhs].lhs,
            1U);
  EXPECT_NE(m_s1, m_s2);
}

TEST(StageOptTest, DI07DictFunctorWidensTo256) {
  const LambScalar id{{{Kind::kInput, 0, 0, {}, VT::kInt64}}};
  const CodecDesc d200 = BindPaxCodecDesc(PaxChunk::Scheme::kDict, VT::kInt64,
                                          BlockVisibility::kAllVisible, false,
                                          false, 64, 0, 1, 1, 200);
  const CodecDesc d257 = BindPaxCodecDesc(PaxChunk::Scheme::kDict, VT::kInt64,
                                          BlockVisibility::kAllVisible, false,
                                          false, 64, 0, 1, 1, 257);

  const auto f200 = PlanCodecStage(id, std::span{&d200, 1}).dict_functors[0];
  const auto f257 = PlanCodecStage(id, std::span{&d257, 1}).dict_functors[0];

  EXPECT_TRUE(f200.eligible);
  EXPECT_TRUE(f200.u256_bitset_pred);
  EXPECT_FALSE(f257.eligible);
}

TEST(StageOptTest, B1ShapeClassClassifiersCoverAllBuckets) {
  constexpr uint64_t kExactW1 = 0ULL;
  constexpr uint64_t kPrefixW1 = 0ULL;
  constexpr uint64_t kSuffixW1 = 1ULL << 2U;
  constexpr uint64_t kContainsW1 = 2ULL << 2U;
  constexpr uint64_t kAffixW1 = 3ULL << 2U;
  constexpr uint64_t kInvalidW1 = 1ULL;

  const LikeShape exact = ClassifyLikeDesc(5, kExactW1, 5);
  const LikeShape prefix = ClassifyLikeDesc(5, kPrefixW1, 6);
  const LikeShape suffix = ClassifyLikeDesc(4, kSuffixW1, 5);
  const LikeShape contains = ClassifyLikeDesc(5, kContainsW1, 7);
  const LikeShape affix = ClassifyLikeDesc(3, kAffixW1, 8);
  const LikeShape general = ClassifyLikeDesc(UINT64_MAX, 0, 8);
  const LikeShape invalid = ClassifyLikeDesc(5, kInvalidW1, 5);

  EXPECT_EQ(exact, LikeShape::kExact);
  EXPECT_EQ(prefix, LikeShape::kPrefix);
  EXPECT_EQ(suffix, LikeShape::kSuffix);
  EXPECT_EQ(contains, LikeShape::kContains);
  EXPECT_EQ(affix, LikeShape::kAffix);
  EXPECT_EQ(general, LikeShape::kGeneral);
  EXPECT_EQ(invalid, LikeShape::kInvalid);

  EXPECT_EQ(ClassifyInTier(1, false, true), InTier::kInline1To8);
  EXPECT_EQ(ClassifyInTier(2, false, true), InTier::kMask64);
  EXPECT_EQ(ClassifyInTier(3, false, true), InTier::kBitset);
  EXPECT_EQ(ClassifyInTier(4, false, true), InTier::kHash);
  EXPECT_EQ(ClassifyInTier(5, true, true), InTier::kSmallStr);
  EXPECT_EQ(ClassifyInTier(4, true, true), InTier::kReplay);
  EXPECT_EQ(ClassifyInTier(1, false, false), InTier::kReplay);

  EXPECT_EQ(ClassifyDecScale(0), DecScaleClass::kZero);
  EXPECT_EQ(ClassifyDecScale(2), DecScaleClass::kSmall1To2);
  EXPECT_EQ(ClassifyDecScale(6), DecScaleClass::kMid3To6);
  EXPECT_EQ(ClassifyDecScale(18), DecScaleClass::kHigh7To18);
  EXPECT_EQ(ClassifyDecScale(19), DecScaleClass::kWide);
}

TEST(StageOptTest, B3ParameterizedC14WpGuardOverFrameSlots) {
  // 1) qty * $0 + $1 (frame slots instead of kImm).
  const LambScalar affine_slot{
      {{Kind::kInput, 0},
       {Kind::kFrameSlot, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 1, Op::kMultiply},
       {Kind::kFrameSlot, 1, 1, {}, VT::kInt64},
       {Kind::kBinary, 2, 3, Op::kAdd}},
  };
  // 2) price * ($0 - disc) (DOUBLE frame slot).
  const LambScalar fp_slot{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kFrameSlot, 0, 0, {}, VT::kDouble},
       {Kind::kInput, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 1, 2, Op::kSubtract, VT::kDouble},
       {Kind::kBinary, 0, 3, Op::kMultiply, VT::kDouble}},
  };
  // 3) MOD(qty, $0) (divisor frame slot).
  const LambScalar mod_slot{
      {{Kind::kInput, 0},
       {Kind::kFrameSlot, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 1, Op::kModulo}},
  };
  // 4) x << $0 (frame-slot-only shift guard).
  const LambScalar shl_slot{
      {{Kind::kInput, 0},
       {Kind::kFrameSlot, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 1, Op::kShiftLeft}},
  };
  // 5) price * qty_dbl (two kInput DOUBLE slots -> kDblMulSlots).
  const LambScalar dbl_mul_slots{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kInput, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kMultiply, VT::kDouble}},
  };
  ASSERT_TRUE(affine_slot.Valid());
  ASSERT_TRUE(fp_slot.Valid());
  ASSERT_TRUE(mod_slot.Valid());
  ASSERT_TRUE(shl_slot.Valid());
  ASSERT_TRUE(dbl_mul_slots.Valid());

  ZoneMap zm_qty_ok, zm_qty_big, zm_qty_min;
  zm_qty_ok.AddIntRange(1, 50, 10);
  zm_qty_big.AddIntRange(1, std::numeric_limits<int64_t>::max() / 2, 10);
  zm_qty_min.AddIntRange(std::numeric_limits<int64_t>::min(), 10, 10);
  ZoneMap zm_price, zm_disc, zm_huge, zm_nan;
  zm_price.AddDoubleRange(1.0, 1000.0, true, false, 10);
  zm_disc.AddDoubleRange(0.0, 0.1, true, false, 10);
  zm_huge.AddDoubleRange(1e200, 1e201, true, false, 10);
  zm_nan.AddDoubleRange(1.0, 2.0, true, true, 10);

  const auto wp_aff = ComputeStageWpGuard(affine_slot);
  const auto wp_fp = ComputeStageWpGuard(fp_slot);
  const auto wp_mod = ComputeStageWpGuard(mod_slot);
  const auto wp_shl = ComputeStageWpGuard(shl_slot);
  const auto wp_dmul = ComputeStageWpGuard(dbl_mul_slots);

  const Guard<const ZoneMap*> g_qty_ok[] = {Guard<const ZoneMap*>{&zm_qty_ok}};
  const Guard<const ZoneMap*> g_qty_big[] = {
      Guard<const ZoneMap*>{&zm_qty_big}};
  const Guard<const ZoneMap*> g_qty_min[] = {
      Guard<const ZoneMap*>{&zm_qty_min}};
  const Guard<const ZoneMap*> g_fp_ok[] = {Guard<const ZoneMap*>{&zm_price},
                                           Guard<const ZoneMap*>{&zm_disc}};
  const Guard<const ZoneMap*> g_fp_nan[] = {Guard<const ZoneMap*>{&zm_price},
                                            Guard<const ZoneMap*>{&zm_nan}};
  const Guard<const ZoneMap*> g_dmul_ok[] = {Guard<const ZoneMap*>{&zm_huge},
                                             Guard<const ZoneMap*>{&zm_disc}};
  const Guard<const ZoneMap*> g_dmul_ovf[] = {Guard<const ZoneMap*>{&zm_huge},
                                              Guard<const ZoneMap*>{&zm_huge}};
  const int64_t aff_lits_ok[] = {2, 1};
  const int64_t aff_lits_ovf[] = {10, 1};
  const int64_t fp_one[] = {std::bit_cast<int64_t>(1.0)};
  const int64_t fp_inf[] = {
      std::bit_cast<int64_t>(std::numeric_limits<double>::infinity())};
  const int64_t div_ok[] = {8};
  const int64_t div_zero[] = {0};
  const int64_t div_neg1[] = {-1};
  const int64_t sh_ok[] = {3};
  const int64_t sh_bad[] = {64};

  EXPECT_TRUE(wp_aff.covers_all_checks);
  EXPECT_TRUE(wp_aff.SatisfiedBy(
      {.zone_maps = g_qty_ok, .frame_literals = aff_lits_ok}));
  EXPECT_FALSE(wp_aff.SatisfiedBy({.zone_maps = g_qty_ok}));
  EXPECT_FALSE(wp_aff.SatisfiedBy(
      {.zone_maps = g_qty_big, .frame_literals = aff_lits_ovf}));

  EXPECT_TRUE(wp_fp.covers_all_checks);
  EXPECT_TRUE(
      wp_fp.SatisfiedBy({.zone_maps = g_fp_ok, .frame_literals = fp_one}));
  EXPECT_FALSE(
      wp_fp.SatisfiedBy({.zone_maps = g_fp_nan, .frame_literals = fp_one}));
  EXPECT_FALSE(
      wp_fp.SatisfiedBy({.zone_maps = g_fp_ok, .frame_literals = fp_inf}));

  EXPECT_TRUE(wp_mod.covers_all_checks);
  EXPECT_TRUE(
      wp_mod.SatisfiedBy({.zone_maps = g_qty_ok, .frame_literals = div_ok}));
  EXPECT_FALSE(
      wp_mod.SatisfiedBy({.zone_maps = g_qty_ok, .frame_literals = div_zero}));
  EXPECT_FALSE(
      wp_mod.SatisfiedBy({.zone_maps = g_qty_min, .frame_literals = div_neg1}));
  EXPECT_TRUE(
      wp_mod.SatisfiedBy({.zone_maps = g_qty_ok, .frame_literals = div_neg1}));

  EXPECT_TRUE(wp_shl.covers_all_checks);
  EXPECT_TRUE(wp_shl.slots.empty());
  EXPECT_TRUE(wp_shl.SatisfiedBy({.frame_literals = sh_ok}));
  EXPECT_FALSE(wp_shl.SatisfiedBy({.frame_literals = sh_bad}));

  EXPECT_TRUE(wp_dmul.covers_all_checks);
  EXPECT_TRUE(wp_dmul.SatisfiedBy({.zone_maps = g_dmul_ok}));
  EXPECT_FALSE(wp_dmul.SatisfiedBy({.zone_maps = g_dmul_ovf}));

  const auto opt_aff = AnalyzeLambScalar(
      affine_slot, {}, {.zone_maps = g_qty_ok, .frame_literals = aff_lits_ok});
  EXPECT_TRUE(opt_aff.all_unchecked);
  EXPECT_EQ(opt_aff.facts[2].unchecked, FactStrength::kGuarded);
  EXPECT_EQ(opt_aff.facts[4].unchecked, FactStrength::kGuarded);

  const auto opt_fp = AnalyzeLambScalar(
      fp_slot, {}, {.zone_maps = g_fp_ok, .frame_literals = fp_one});
  EXPECT_TRUE(opt_fp.all_unchecked);
  EXPECT_EQ(opt_fp.facts[3].unchecked, FactStrength::kGuarded);
  EXPECT_EQ(opt_fp.facts[4].unchecked, FactStrength::kGuarded);
}

TEST(StageOptTest, StageProgramLoopFusableOpsAndBuildReduce) {
  using OK = StageProgram::OpKind;
  using BM = StageProgram::BarrierMode;

  const LambScalar filt({{Kind::kInput, 0},
                         {Kind::kImm, 0},
                         {Kind::kBinary, 0, 1, Op::kGreaterThan}},
                        {}, {}, {}, {0});
  const LambScalar proj(
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, Op::kAdd}}, {},
      {}, {}, {1});
  const LambScalar* projs[] = {&proj};
  const size_t in_cols[] = {0, 1};
  const uint32_t agg_exprs[] = {0U, UINT32_MAX};

  const StageProgram ungrouped = StageProgram::BuildReduce(
      &filt, projs, agg_exprs, /*grouped=*/false, in_cols);
  const StageProgram grouped = StageProgram::BuildReduce(
      &filt, projs, agg_exprs, /*grouped=*/true, in_cols, /*key_count=*/2);

  StageProgram with_mask_compact = StageProgram::Build(&filt, projs, in_cols);
  auto barrier = with_mask_compact.ops.back();
  with_mask_compact.ops.pop_back();
  with_mask_compact.ops.push_back(StageProgram::Op{
      .kind = OK::kMaskOp,
      .domain_in = 1,
      .domain_out = 1,
      .aux = static_cast<uint32_t>(StageProgram::MaskSubOp::kAnd),
  });
  with_mask_compact.ops.push_back(StageProgram::Op{
      .kind = OK::kCompact,
      .domain_in = 1,
      .domain_out = 1,
  });
  with_mask_compact.ops.push_back(StageProgram::Op{
      .kind = OK::kOutStore,
      .domain_in = 1,
      .domain_out = 1,
      .scalar_id = 0,
  });
  with_mask_compact.ops.push_back(barrier);

  StageProgram call_row_per_lane = StageProgram::Build(nullptr, projs, in_cols);
  call_row_per_lane.ops.pop_back();
  call_row_per_lane.ops.push_back(StageProgram::Op{
      .kind = OK::kCallRow,
      .domain_in = 0,
      .domain_out = 0,
      .scalar_id = 0,
      .aux = 1,
  });
  call_row_per_lane.ops.push_back(StageProgram::Op{
      .kind = OK::kErrorBarrier,
      .domain_in = 0,
      .domain_out = 0,
      .aux = static_cast<uint32_t>(BM::kPerLane),
  });

  StageProgram call_row_post_loop = call_row_per_lane;
  call_row_post_loop.ops.back().aux = static_cast<uint32_t>(BM::kPostLoop);

  StageProgram bad_key_order = grouped;
  for (auto& op : bad_key_order.ops) {
    if (op.kind == OK::kKeyPack) {
      op.kind = OK::kHash;
    } else if (op.kind == OK::kHtUpsertHit) {
      op.kind = OK::kKeyPack;
      break;
    }
  }

  EXPECT_TRUE(StageProgram::IsLoopFusable(OK::kMaskOp));
  EXPECT_TRUE(StageProgram::IsLoopFusable(OK::kCompact));
  EXPECT_TRUE(StageProgram::IsLoopFusable(OK::kKeyPack));
  EXPECT_TRUE(StageProgram::IsLoopFusable(OK::kHash));
  EXPECT_TRUE(StageProgram::IsLoopFusable(OK::kHtUpsertHit));
  EXPECT_TRUE(StageProgram::IsLoopFusable(OK::kAggUpdate));
  EXPECT_TRUE(StageProgram::IsLoopFusable(OK::kCallRow));
  EXPECT_FALSE(StageProgram::IsLoopFusable(OK::kDomainExpand));
  EXPECT_FALSE(StageProgram::IsLoopFusable(OK::kGuardAssume));
  EXPECT_FALSE(StageProgram::IsLoopFusable(OK::kSwcScatter));

  EXPECT_TRUE(ungrouped.ValidFor(&filt, projs, /*agg_count=*/2, false));
  EXPECT_TRUE(grouped.ValidFor(&filt, projs, /*agg_count=*/2, true));
  EXPECT_NE(grouped.Explain().find(",key=2,hash=1,upsert=1,agg=2,"),
            std::string::npos)
      << grouped.Explain();
  EXPECT_TRUE(with_mask_compact.ValidFor(&filt, projs));
  EXPECT_NE(with_mask_compact.Explain().find(",compact=1,"), std::string::npos)
      << with_mask_compact.Explain();
  EXPECT_TRUE(call_row_per_lane.ValidFor(nullptr, projs));
  EXPECT_FALSE(call_row_post_loop.ValidFor(nullptr, projs));
  EXPECT_FALSE(bad_key_order.ValidFor(&filt, projs, /*agg_count=*/2, true));
}

TEST(StageOptTest, PlanStageRegionsCut3CallEscapeAndCut6L19VerticalSlicing) {
  using Kind = LambScalar::Kind;
  using Op = BinaryOperation;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  using Cut = StageProgram::CutReason;

  const LambScalar filter{
      {{Kind::kInput, 0},
       {Kind::kImm, 0},
       {Kind::kBinary, 0, 1, Op::kGreaterThan}},
      {},
      {},
      {},
      {10},
  };
  ASSERT_TRUE(filter.Valid());

  // 4 pure arithmetic roots + 1 opaque REGEXP_CONTAINS root (Q4 shape).
  LambScalar mixed_proj;
  mixed_proj.code = {
      {Kind::kInput, 0, 0, {}, VT::kInt64},
      {Kind::kInput, 1, 0, {}, VT::kVarChar},
      {Kind::kFrameSlot, 0, 0, {}, VT::kVarChar},
      {Kind::kImm, 0, 0, {}, VT::kInt64},
      {Kind::kBinary, 0, 3, Op::kAdd, VT::kInt64},
      {Kind::kBinary, 0, 3, Op::kSubtract, VT::kInt64},
      {Kind::kBinary, 0, 3, Op::kMultiply, VT::kInt64},
      {Kind::kBinary, 4, 5, Op::kAdd, VT::kInt64},
      {Kind::kCallBuiltin, 1, 2, {}, VT::kInt64, {}, SF::kRegexpContains, 2},
  };
  mixed_proj.outputs = {4, 5, 6, 7, 8};
  mixed_proj.imm_words = {7};
  mixed_proj.SyncSlotCounts();
  ASSERT_TRUE(mixed_proj.Valid());

  const LambScalar* projs[] = {&mixed_proj};
  const size_t in_cols[] = {0, 1};
  StageProgram sp = StageProgram::Build(&filter, projs, in_cols);
  ASSERT_TRUE(sp.Valid());
  const LambScalar* frames[] = {&filter, &mixed_proj};

  PlanStageRegions(sp, frames);

  ASSERT_TRUE(sp.Valid());
  ASSERT_EQ(sp.regions.size(), 2U) << sp.ExplainRegions();
  EXPECT_EQ(sp.regions[0].root_mask, 0b01111ULL);
  EXPECT_EQ(sp.regions[0].escape_root_mask, 0ULL);
  EXPECT_EQ(sp.regions[1].entry_cut, Cut::kExternalOrBarrier);
  EXPECT_EQ(sp.regions[1].root_mask, 0ULL);
  EXPECT_EQ(sp.regions[1].escape_root_mask, 0b10000ULL);

  // Wide 8-root pure projection triggers Cut 6 L19 vertical slicing
  // (tile_rows clamped into L1-sized [64, 256]).
  LambScalar wide_proj;
  wide_proj.code.push_back({Kind::kInput, 0, 0, {}, VT::kInt64});
  wide_proj.code.push_back({Kind::kInput, 1, 0, {}, VT::kInt64});
  for (uint32_t k = 0; k < 8U; ++k) {
    wide_proj.imm_words.push_back(static_cast<int64_t>(k + 1U));
    const uint32_t imm_idx = static_cast<uint32_t>(wide_proj.code.size());
    wide_proj.code.push_back({Kind::kImm, k, 0, {}, VT::kInt64});
    const uint32_t add_idx = static_cast<uint32_t>(wide_proj.code.size());
    wide_proj.code.push_back(
        {Kind::kBinary, k & 1U, imm_idx, Op::kAdd, VT::kInt64});
    wide_proj.outputs.push_back(add_idx);
  }
  wide_proj.SyncSlotCounts();
  ASSERT_TRUE(wide_proj.Valid());

  const LambScalar* wide_projs[] = {&wide_proj};
  StageProgram wide_sp = StageProgram::Build(nullptr, wide_projs, in_cols);
  const LambScalar* wide_frames[] = {&wide_proj};

  PlanStageRegions(wide_sp, wide_frames, {.bytes_per_row = 128U});

  ASSERT_TRUE(wide_sp.Valid());
  ASSERT_FALSE(wide_sp.regions.empty());
  EXPECT_GE(wide_sp.regions[0].tile_rows, 64U);
  EXPECT_LE(wide_sp.regions[0].tile_rows, 256U);
  EXPECT_EQ(wide_sp.regions[0].tile_rows % 64U, 0U);
  EXPECT_EQ(wide_sp.regions[0].root_mask, 0xFFULL);
  EXPECT_EQ(wide_sp.regions[0].escape_root_mask, 0ULL);
}

TEST(StageOptTest, D1A1TerminalReduceFusionSpanPlanning) {
  // 1. PlanMaximalFusion: Scan -> Filter -> Map -> Reduce(terminal) fuses into
  //    one 4-node span, and never fuses Reduce into a downstream Map.
  const std::vector<FusionNodeDesc> nodes = {
      {.domain_kind = DomainKind::kBase,
       .producer = FusionNodeDesc::kNoProducer,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kSubset,
       .producer = 0,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kBase,
       .producer = 1,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kGroup,
       .producer = 2,
       .user_count = 1,
       .scalar_eligible = false,
       .terminal_reduce_sink = true},
      {.domain_kind = DomainKind::kBase,
       .producer = 3,
       .user_count = 0,
       .scalar_eligible = true},
  };
  const auto spans = PlanMaximalFusion(nodes);
  ASSERT_EQ(spans.size(), 1U);
  EXPECT_EQ(spans[0], (FusionSpan{0, 3, 4}));

  // 2. A non-terminal kGroup node (e.g. bare Scan -> Reduce without
  //    terminal_reduce_sink) remains an unfused blocking boundary.
  const std::vector<FusionNodeDesc> bare = {
      {.domain_kind = DomainKind::kBase,
       .producer = FusionNodeDesc::kNoProducer,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kGroup,
       .producer = 0,
       .user_count = 1,
       .scalar_eligible = false,
       .terminal_reduce_sink = false},
  };
  EXPECT_TRUE(PlanMaximalFusion(bare).empty());
}

TEST(StageOptTest, A5MultiConsumerFanoutLiftsSingleUserBarrier) {
  // Single-use barrier remains fail-closed unless `allow_multi_consumer` is
  // set.
  const FusionNodeDesc prod_locked{.domain_kind = DomainKind::kBase,
                                   .producer = FusionNodeDesc::kNoProducer,
                                   .user_count = 2,
                                   .scalar_eligible = true,
                                   .allow_multi_consumer = false};
  const FusionNodeDesc cons_filter{.domain_kind = DomainKind::kSubset,
                                   .producer = 0,
                                   .user_count = 1,
                                   .scalar_eligible = true};
  EXPECT_FALSE(CanFuseStageEdge(prod_locked, cons_filter));

  FusionNodeDesc prod_fanout = prod_locked;
  prod_fanout.allow_multi_consumer = true;
  EXPECT_TRUE(CanFuseStageEdge(prod_fanout, cons_filter));

  // Shared producer feeding 2 Filter branches + 1 terminal Reduce sink forms
  // one FanoutGroup; a region-bearing producer stays excluded.
  const std::vector<FusionNodeDesc> dag = {
      {.domain_kind = DomainKind::kBase,
       .producer = FusionNodeDesc::kNoProducer,
       .user_count = 3,
       .scalar_eligible = true,
       .shared_cte = true,
       .allow_multi_consumer = true},
      {.domain_kind = DomainKind::kSubset,
       .producer = 0,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kSubset,
       .producer = 0,
       .user_count = 1,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kGroup,
       .producer = 0,
       .user_count = 0,
       .scalar_eligible = false,
       .terminal_reduce_sink = true},
      {.domain_kind = DomainKind::kBase,
       .producer = FusionNodeDesc::kNoProducer,
       .user_count = 2,
       .scalar_eligible = true,
       .has_regions = true,
       .allow_multi_consumer = true},
      {.domain_kind = DomainKind::kSubset,
       .producer = 4,
       .user_count = 0,
       .scalar_eligible = true},
      {.domain_kind = DomainKind::kSubset,
       .producer = 4,
       .user_count = 0,
       .scalar_eligible = true},
  };
  const auto groups = PlanMultiConsumerFanout(dag);

  ASSERT_EQ(groups.size(), 1U);
  EXPECT_EQ(groups[0].producer, 0U);
  EXPECT_EQ(groups[0].consumers, (std::vector<uint32_t>{1U, 2U, 3U}));
}

TEST(StageOptTest, P05FrameLiteralPow2ModAndDoubleZoneMapUnchecked) {
  using Kind = LambScalar::Kind;
  using Op = BinaryOperation;
  using VT = ValueType;

  // MOD(g2, 4) with kFrameSlot RHS = 4 and ZoneMap g2 in [0, 63]
  const LambScalar mod_prog({
      {Kind::kInput, 0, 0, Op::kAdd, VT::kInt64},
      {Kind::kFrameSlot, 0, 0, Op::kAdd, VT::kInt64},
      {Kind::kCallBuiltin,
       0,
       1,
       Op::kAdd,
       VT::kInt64,
       {},
       ScalarFunctionId::kMod,
       2},
  });
  ASSERT_TRUE(mod_prog.Valid());
  ZoneMap zm_g2;
  zm_g2.AddIntRange(0, 63, 64);
  const std::array<Guard<const ZoneMap*>, 1> zms_mod{
      Guard<const ZoneMap*>{&zm_g2}};
  const std::array<int64_t, 1> lits_mod{4};
  const StageInputGuards guards_mod{.zone_maps = zms_mod,
                                    .frame_literals = lits_mod};

  const auto mod_res = AnalyzeLambScalar(mod_prog, {}, guards_mod);

  EXPECT_TRUE(mod_res.used_zone_map_guard);
  EXPECT_EQ(mod_res.facts[0].range_strength, FactStrength::kGuarded);
  EXPECT_EQ(mod_res.facts[0].int_range.lo, 0);
  EXPECT_EQ(mod_res.facts[2].unchecked, FactStrength::kGuarded);
  EXPECT_EQ(mod_res.facts[2].pow2_shift, 2U);

  // price * (1.0 - disc) with DOUBLE ZoneMaps and kFrameSlot 1.0
  const LambScalar fp_prog({
      {Kind::kInput, 0, 0, Op::kAdd, VT::kDouble},
      {Kind::kFrameSlot, 0, 0, Op::kAdd, VT::kDouble},
      {Kind::kInput, 1, 0, Op::kAdd, VT::kDouble},
      {Kind::kBinary, 1, 2, Op::kSubtract, VT::kDouble},
      {Kind::kBinary, 0, 3, Op::kMultiply, VT::kDouble},
  });
  ASSERT_TRUE(fp_prog.Valid());
  ZoneMap zm_price, zm_disc;
  zm_price.AddDoubleRange(0.0, 1e100, true, false, 64);
  zm_disc.AddDoubleRange(0.0, 1e100, true, false, 64);
  const std::array<Guard<const ZoneMap*>, 2> zms_fp{
      Guard<const ZoneMap*>{&zm_price}, Guard<const ZoneMap*>{&zm_disc}};
  const std::array<int64_t, 1> lits_fp{std::bit_cast<int64_t>(1.0)};
  const StageInputGuards guards_fp{.zone_maps = zms_fp,
                                   .frame_literals = lits_fp};

  const auto fp_res = AnalyzeLambScalar(fp_prog, {}, guards_fp);

  EXPECT_TRUE(fp_res.used_zone_map_guard);
  EXPECT_EQ(fp_res.facts[3].unchecked, FactStrength::kGuarded);
  EXPECT_EQ(fp_res.facts[4].unchecked, FactStrength::kGuarded);
  EXPECT_TRUE(fp_res.facts[4].double_range.IsFiniteNoNan());
}

TEST(StageOptTest, K7HashEquivReuseRequiresExactSeedNormWidthAndOrder) {
  HashEquivKey base = HashEquivKey::Single(0, HashNormRule::kInt64Exact,
                                           /*col_id=*/7, 64, false);
  HashEquivKey diff_seed = HashEquivKey::Single(1, HashNormRule::kInt64Exact,
                                                /*col_id=*/7, 64, false);
  HashEquivKey diff_width = HashEquivKey::Single(0, HashNormRule::kInt64Exact,
                                                 /*col_id=*/7, 32, false);
  HashEquivKey diff_sign = HashEquivKey::Single(0, HashNormRule::kInt64Exact,
                                                /*col_id=*/7, 64, true);
  HashEquivKey bytes_bin = HashEquivKey::Single(0, HashNormRule::kBytesBinary,
                                                /*col_id=*/7, 64, false);
  HashEquivKey bytes_ci = HashEquivKey::Single(0, HashNormRule::kBytesAsciiCi,
                                               /*col_id=*/7, 64, false);
  HashEquivKey dbl_canon = HashEquivKey::Single(
      0, HashNormRule::kDoubleCanonical, /*col_id=*/7, 64, false);
  HashEquivKey null_sent = HashEquivKey::Single(0, HashNormRule::kNullSentinel,
                                                /*col_id=*/7, 64, false);

  HashEquivMap map;
  ASSERT_TRUE(map.Record(base, 10U));
  EXPECT_FALSE(map.Record(base, 20U));
  EXPECT_EQ(map.Lookup(base), 10U);
  EXPECT_EQ(map.Lookup(diff_seed), HashEquivMap::kNoHashValue);
  EXPECT_EQ(map.Lookup(diff_width), HashEquivMap::kNoHashValue);
  EXPECT_EQ(map.Lookup(diff_sign), HashEquivMap::kNoHashValue);
  EXPECT_EQ(map.Lookup(dbl_canon), HashEquivMap::kNoHashValue);
  EXPECT_EQ(map.Lookup(null_sent), HashEquivMap::kNoHashValue);

  ASSERT_TRUE(map.Record(bytes_bin, 30U));
  EXPECT_EQ(map.Lookup(bytes_bin), 30U);
  EXPECT_EQ(map.Lookup(bytes_ci), HashEquivMap::kNoHashValue);

  HashEquivKey pair_ab;
  pair_ab.key_count = 2;
  pair_ab.key_cols[0] = 3;
  pair_ab.key_cols[1] = 7;
  HashEquivKey pair_ba = pair_ab;
  pair_ba.key_cols[0] = 7;
  pair_ba.key_cols[1] = 3;
  ASSERT_TRUE(map.Record(pair_ab, 40U));
  EXPECT_EQ(map.Lookup(pair_ab), 40U);
  EXPECT_EQ(map.Lookup(pair_ba), HashEquivMap::kNoHashValue);

  // Double -0.0 and NaN payloads fold identically under kDoubleCanonical,
  // while never matching kInt64Exact.
  const double neg_zero = -0.0;
  const double pos_zero = +0.0;
  const double nan_a = std::bit_cast<double>(uint64_t{0x7FF8000000000001ULL});
  const double nan_b = std::bit_cast<double>(uint64_t{0xFFF8000000000042ULL});

  EXPECT_EQ(HashDouble64(neg_zero), HashDouble64(pos_zero));
  EXPECT_EQ(HashDouble64(nan_a), HashDouble64(nan_b));
  EXPECT_NE(HashDouble64(neg_zero),
            HashUint64(std::bit_cast<uint64_t>(neg_zero)));
  EXPECT_FALSE(dbl_canon.Matches(base));
}

TEST(StageOptTest, K7PlanStageHashReuseRespectsDomainDominance) {
  StageProgram stage;
  stage.domains = {
      {.parent = 0,
       .kind = DomainKind::kBase,
       .mask_id = LambScalar::kRootMask},
      {.parent = 0, .kind = DomainKind::kSubset, .mask_id = 1},
      {.parent = 0, .kind = DomainKind::kSubset, .mask_id = 2},
  };
  stage.ops = {
      {.kind = StageProgram::OpKind::kHtProbe, .domain_in = 0, .domain_out = 0},
      {.kind = StageProgram::OpKind::kHash, .domain_in = 1, .domain_out = 1},
      {.kind = StageProgram::OpKind::kHtProbe, .domain_in = 1, .domain_out = 1},
      {.kind = StageProgram::OpKind::kHash, .domain_in = 2, .domain_out = 2},
      {.kind = StageProgram::OpKind::kHash, .domain_in = 1, .domain_out = 1},
  };
  const HashEquivKey k_int =
      HashEquivKey::Single(0, HashNormRule::kInt64Exact, 0, 64, false);
  const HashEquivKey k_ci =
      HashEquivKey::Single(0, HashNormRule::kBytesAsciiCi, 1, 64, false);
  const HashEquivKey k_bin =
      HashEquivKey::Single(0, HashNormRule::kBytesBinary, 1, 64, false);
  const std::array<std::optional<HashEquivKey>, 5> keys{k_int, k_int, k_ci,
                                                        k_ci, k_bin};

  const std::vector<uint32_t> reuse = PlanStageHashReuse(stage, keys);

  ASSERT_EQ(reuse.size(), 5U);
  EXPECT_EQ(reuse[0], HashEquivMap::kNoHashValue);
  EXPECT_EQ(reuse[1], 0U);  // Child domain reuses ancestor kHtProbe hash.
  EXPECT_EQ(reuse[2], HashEquivMap::kNoHashValue);
  EXPECT_EQ(reuse[3], HashEquivMap::kNoHashValue);  // Sibling domain blocked.
  EXPECT_EQ(reuse[4], HashEquivMap::kNoHashValue);  // und:ci != binary.
}

TEST(StageOptTest, C13ConstDivisorParityAcrossAstC0DAndAB) {
  struct ScopedEnv {
    const char* name;
    bool had_old{false};
    std::string old_val;
    ScopedEnv(const char* n, const char* v) : name(n) {
      if (const char* cur = platform::GetEnv(name); cur != nullptr) {
        had_old = true;
        old_val = cur;
      }
      if (v != nullptr) {
        platform::SetEnv(name, v, 1);
      } else {
        platform::UnsetEnv(name);
      }
    }
    ~ScopedEnv() {
      if (had_old) {
        platform::SetEnv(name, old_val.c_str(), 1);
      } else {
        platform::UnsetEnv(name);
      }
    }
  };

  constexpr std::array<int64_t, 12> kDivisors = {
      -1, 0, 1, 2, -2, 3, -3, 7, 10, 100, INT64_MIN, INT64_MAX};
  constexpr std::array<int64_t, 9> kDividends = {
      INT64_MIN, INT64_MIN + 1, -7, -1, 0, 1, 7, INT64_MAX - 1, INT64_MAX};
  constexpr size_t kRows = 73;  // >= 64 (SIMD dense) + 9-row scalar tail.
  std::vector<int64_t> xs(kRows, 0);
  for (size_t i = 0; i < kRows; ++i) xs[i] = kDividends[i % kDividends.size()];
  const LambScalar::Input in_col{xs.data(), nullptr};

  const ScopedEnv sync_env("TINYLAMB_JIT_SYNC", "1");
  const auto x_col = ColumnValueExp("x");

  auto eval_ast_expect = [&](bool is_mod, int64_t x, int64_t d,
                             int64_t* out_val) -> bool {
    Row r({Value(x)});
    const Schema sch("t", {Column("x", ValueType::kInt64)});
    auto expr = FunctionCallExp(is_mod ? "mod" : "div",
                                {x_col, ConstantValueExp(Value(d))});
    try {
      const Value v = expr->Evaluate(r, sch);
      if (v.IsNull()) return false;
      *out_val = v.AsInt64();
      return true;
    } catch (...) {
      return false;
    }
  };

  const std::array<const char*, 3> kTiers = {"d", "a", "b"};
  for (int mode = 0; mode < 3; ++mode) {
    const bool is_mod = mode != 0;
    for (int is_frame = 0; is_frame < 2; ++is_frame) {
      for (const int64_t d : kDivisors) {
        bool expect_err = (d == 0);
        std::vector<int64_t> expected(kRows, 0);
        for (size_t i = 0; i < kRows; ++i) {
          const int64_t x = xs[i];
          const bool row_err = (d == 0) || (d == -1 && x == INT64_MIN);
          if (i < kDividends.size()) {
            int64_t ast_val = 0;
            const bool ast_ok = eval_ast_expect(is_mod, x, d, &ast_val);
            ASSERT_EQ(ast_ok, !row_err)
                << "mode=" << mode << " x=" << x << " d=" << d;
            if (!row_err) {
              expected[i] = is_mod ? (x % d) : (x / d);
              ASSERT_EQ(ast_val, expected[i])
                  << "mode=" << mode << " x=" << x << " d=" << d;
            }
          }
          if (row_err) {
            expect_err = true;
            break;
          }
          expected[i] = is_mod ? (x % d) : (x / d);
        }

        LambScalar prog;
        std::vector<int64_t> frame;
        if (is_frame == 0) {
          prog.code = {
              {Kind::kInput, 0},
              {Kind::kImm, 0, 0, {}, ValueType::kInt64},
              mode == 0 ? Inst(Kind::kCallBuiltin, 0, 1, {}, ValueType::kInt64,
                               {}, ScalarFunctionId::kDiv, 2)
              : mode == 1
                  ? Inst(Kind::kCallBuiltin, 0, 1, {}, ValueType::kInt64, {},
                         ScalarFunctionId::kMod, 2)
                  : Inst(Kind::kBinary, 0, 1, BinaryOperation::kModulo,
                         ValueType::kInt64),
          };
          prog.imm_words = {d};
        } else {
          prog.code = {
              {Kind::kInput, 0},
              {Kind::kFrameSlot, 0, 0, {}, ValueType::kInt64},
              Inst::MakeDerived(LambScalar::DerivedKind::kDivMagicI64, 0, 0,
                                ValueType::kInt64),
              mode == 0 ? Inst(Kind::kCallBuiltin, 0, 1, {}, ValueType::kInt64,
                               {}, ScalarFunctionId::kDiv, 2)
              : mode == 1
                  ? Inst(Kind::kCallBuiltin, 0, 1, {}, ValueType::kInt64, {},
                         ScalarFunctionId::kMod, 2)
                  : Inst(Kind::kBinary, 0, 1, BinaryOperation::kModulo,
                         ValueType::kInt64),
          };
          prog.num_derived = 1;
          prog.SyncSlotCounts();
          frame.assign(3, 0);
          frame[0] = d;
          ASSERT_TRUE(PopulateLambDerivedFrame(prog, frame));
        }
        prog.SyncSlotCounts();
        ASSERT_TRUE(prog.Valid());

        std::vector<int64_t> out_c0(kRows, 0);
        std::vector<uint64_t> null_c0((kRows + 63) / 64, 0);
        const LambScalar::Output c0_out{&in_col,
                                        frame.empty() ? nullptr : frame.data(),
                                        out_c0.data(), null_c0.data()};
        const std::array<const LambScalar*, 1> progs{&prog};
        const uint64_t c0_rc =
            RunStageTierC0(progs, nullptr, {&c0_out, 1}, nullptr, 0, kRows,
                           nullptr, nullptr, nullptr, nullptr);
        if (expect_err) {
          EXPECT_EQ(c0_rc, UINT64_MAX)
              << "tier=C0 mode=" << mode << " frame=" << is_frame << " d=" << d;
        } else {
          ASSERT_EQ(c0_rc, kRows)
              << "tier=C0 mode=" << mode << " frame=" << is_frame << " d=" << d;
          EXPECT_EQ(out_c0, expected)
              << "tier=C0 mode=" << mode << " frame=" << is_frame << " d=" << d;
        }

        if (!JitInt64Kernels::Available()) continue;
        for (const char* tier : kTiers) {
          const ScopedEnv tier_env("TINYLAMB_JIT_TIER", tier);
          auto kernel = JitInt64Kernels::CompileStage(prog);
          ASSERT_TRUE(kernel.has_value());
          std::vector<int64_t> out(kRows, 0);
          std::vector<uint64_t> nulls((kRows + 63) / 64, 0);
          // Warm twice so shape-specialized SIMD variant runs on second call.
          uint64_t rc = 0;
          for (int run = 0; run < 2; ++run) {
            std::fill(out.begin(), out.end(), 0);
            std::fill(nulls.begin(), nulls.end(), 0);
            rc = kernel->RunStage(&in_col,
                                  frame.empty() ? nullptr : frame.data(),
                                  nullptr, kRows, out.data(), nulls.data());
          }
          if (expect_err) {
            EXPECT_EQ(rc, UINT64_MAX) << "tier=" << tier << " mode=" << mode
                                      << " frame=" << is_frame << " d=" << d;
          } else {
            ASSERT_EQ(rc, kRows) << "tier=" << tier << " mode=" << mode
                                 << " frame=" << is_frame << " d=" << d;
            for (size_t i = 0; i < kRows; ++i) {
              EXPECT_EQ(out[i], expected[i])
                  << "tier=" << tier << " mode=" << mode
                  << " frame=" << is_frame << " d=" << d << " x=" << xs[i];
            }
          }
        }
      }
    }
  }
}

TEST(StageOptTest, BcHelpersStringSliceAndInWithNullsParityAcrossTiers) {
  struct ScopedEnv {
    const char* name;
    bool had_old{false};
    std::string old_val;
    ScopedEnv(const char* n, const char* v) : name(n) {
      if (const char* cur = platform::GetEnv(name); cur != nullptr) {
        had_old = true;
        old_val = cur;
      }
      if (v != nullptr) {
        platform::SetEnv(name, v, 1);
      } else {
        platform::UnsetEnv(name);
      }
    }
    ~ScopedEnv() {
      if (had_old) {
        platform::SetEnv(name, old_val.c_str(), 1);
      } else {
        platform::UnsetEnv(name);
      }
    }
  };
  const ScopedEnv sync_env("TINYLAMB_JIT_SYNC", "1");

  // 1. Raw StringSlice* comparisons wired through TinylambBcSliceEq /
  //    TinylambBcSliceCmp (empty, inline, >12B, embedded NUL).
  const std::string long_a = "abcdefghijklmnop_a";
  const std::string long_b = "abcdefghijklmnop_b";
  const std::string nul_a("ab\0cd", 5);
  const std::string nul_b("ab\0ce", 5);
  const std::array<std::pair<std::string_view, std::string_view>, 8> pairs = {{
      {"", ""},
      {"", "abc"},
      {"abc", "abc"},
      {"abcdefghijkl", "abcdefghijkl"},
      {nul_a, nul_b},
      {long_a, long_a},
      {long_a, long_b},
      {long_b, long_a},
  }};
  const size_t n_str = 65;  // >= 64 exercises Tier A/B .bc inline path + tail.
  std::vector<StringSlice> lhs_s(n_str), rhs_s(n_str);
  auto to_slice = [](std::string_view sv) {
    return sv.size() <= StringSlice::kInlineLimit
               ? StringSlice::MakeInline(sv)
               : StringSlice::MakePointer(sv.data(),
                                          static_cast<uint32_t>(sv.size()));
  };
  for (size_t i = 0; i < n_str; ++i) {
    const auto& p = pairs[i % pairs.size()];
    lhs_s[i] = to_slice(p.first);
    rhs_s[i] = to_slice(p.second);
  }
  const std::array<LambScalar::Input, 2> str_ins{{
      {lhs_s.data(), nullptr},
      {rhs_s.data(), nullptr},
  }};
  const std::array<BinaryOperation, 6> ops = {
      Op::kEquals,         Op::kNotEquals,   Op::kLessThan,
      Op::kLessThanEquals, Op::kGreaterThan, Op::kGreaterThanEquals};
  const std::array<const char*, 3> tiers = {"d", "a", "b"};

  for (const BinaryOperation op : ops) {
    LambScalar prog;
    prog.code = {
        {Kind::kInput, 0, 0, {}, VT::kVarChar},
        {Kind::kInput, 1, 0, {}, VT::kVarChar},
        {Kind::kBinary, 0, 1, op, VT::kInt64},
    };
    prog.SyncSlotCounts();
    ASSERT_TRUE(prog.Valid());

    std::vector<int64_t> expected(n_str, 0);
    for (size_t i = 0; i < n_str; ++i) {
      const auto a = pairs[i % pairs.size()].first;
      const auto b = pairs[i % pairs.size()].second;
      bool r = false;
      switch (op) {
        case Op::kEquals:
          r = a == b;
          break;
        case Op::kNotEquals:
          r = a != b;
          break;
        case Op::kLessThan:
          r = a < b;
          break;
        case Op::kLessThanEquals:
          r = a <= b;
          break;
        case Op::kGreaterThan:
          r = a > b;
          break;
        case Op::kGreaterThanEquals:
          r = a >= b;
          break;
        default:
          break;
      }
      expected[i] = r ? 1 : 0;
    }

    std::vector<int64_t> out_c0(n_str, 0);
    std::vector<uint64_t> null_c0((n_str + 63) / 64, 0);
    const LambScalar::Output c0_out{str_ins.data(), nullptr, out_c0.data(),
                                    null_c0.data()};
    const std::array<const LambScalar*, 1> progs{&prog};
    ASSERT_EQ(RunStageTierC0(progs, nullptr, {&c0_out, 1}, nullptr, 0, n_str,
                             nullptr, nullptr, nullptr, nullptr),
              n_str);
    EXPECT_EQ(out_c0, expected);

    if (!JitInt64Kernels::Available()) continue;
    for (const char* tier : tiers) {
      const ScopedEnv tier_env("TINYLAMB_JIT_TIER", tier);
      auto kernel = JitInt64Kernels::CompileStage(prog);
      ASSERT_TRUE(kernel.has_value());
      std::vector<int64_t> out(n_str, 0);
      std::vector<uint64_t> nulls((n_str + 63) / 64, 0);
      ASSERT_EQ(kernel->RunStage(str_ins.data(), nullptr, nullptr, n_str,
                                 out.data(), nulls.data()),
                n_str)
          << "tier=" << tier;
      EXPECT_EQ(out, expected) << "tier=" << tier;
      for (const uint64_t w : nulls) {
        EXPECT_EQ(w, 0ULL) << "tier=" << tier;
      }
    }
  }

  // 2. Scalar IN with NULLs wired through TinylambBcProbeInInt64 across
  //    kMask64, kInlineInt, kBitset, and kIntHash.
  auto ci = [](int64_t v) { return ConstantValueExp(Value(v)); };
  auto cn = []() { return ConstantValueExp(Value()); };
  const std::vector<std::vector<Expression>> in_lists = {
      {ci(10), ci(20), cn()},  // kInlineInt + NULL
      {ci(1), ci(2), ci(3), ci(4), ci(5), ci(6), ci(7), ci(8), ci(9), ci(40),
       cn()},  // kMask64 + NULL
      {ci(0), ci(100), ci(200), ci(300), ci(400), ci(500), ci(600), ci(700),
       ci(800), ci(900), cn()},  // kBitset + NULL
      {ci(-1000000000LL), ci(10), ci(1000000000LL), ci(2000000000LL),
       ci(3000000000LL), ci(4000000000LL), ci(5000000000LL), ci(6000000000LL),
       ci(7000000000LL), ci(8000000000LL), cn()},  // kIntHash + NULL
  };
  const std::array<int64_t, 5> probe_vals = {10, 40, 500, 1000000000LL, -999};
  const LambScalar::Input in_probe{probe_vals.data(), nullptr};
  for (const auto& items : in_lists) {
    InExpression expr(ConstantValueExp(Value(int64_t{0})), items);
    ASSERT_TRUE(expr.CompiledSetPtr() != nullptr);
    CompiledInPhysicalView view{};
    expr.CompiledSetPtr()->ExportPhysicalView(&view);
    LambScalar prog;
    prog.code = {
        {Kind::kInput, 0, 0, {}, VT::kInt64},
        Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0, 0,
                          VT::kInt64),
        {Kind::kInSet, 0, 0, {}, VT::kInt64},
    };
    prog.num_inputs = 1;
    prog.num_frame_slots = 1;
    prog.num_derived = 1;
    ASSERT_TRUE(prog.Valid());
    std::vector<int64_t> frame(prog.FrameHeaderWords(), 0);
    frame[0] = std::bit_cast<int64_t>(&expr);
    ASSERT_TRUE(PopulateLambDerivedFrame(prog, frame));

    std::vector<int64_t> exp_v(probe_vals.size(), 0);
    uint64_t exp_null = 0;
    for (size_t i = 0; i < probe_vals.size(); ++i) {
      const auto ast = expr.ProbeConstantList(Value(probe_vals[i]));
      ASSERT_TRUE(ast.HasValue());
      if (ast.Value().IsNull()) {
        exp_null |= (uint64_t{1} << i);
      } else {
        exp_v[i] = ast.Value().Truthy() ? 1 : 0;
      }
    }

    if (!JitInt64Kernels::Available()) continue;
    for (const char* tier : tiers) {
      const ScopedEnv tier_env("TINYLAMB_JIT_TIER", tier);
      auto kernel = JitInt64Kernels::CompileStage(prog);
      ASSERT_TRUE(kernel.has_value());
      std::vector<int64_t> out(probe_vals.size(), 0);
      std::vector<uint64_t> nulls(1, 0);
      ASSERT_EQ(kernel->RunStage(&in_probe, frame.data(), nullptr,
                                 probe_vals.size(), out.data(), nulls.data()),
                probe_vals.size())
          << "tier=" << tier << " kind=" << view.kind;
      EXPECT_EQ(nulls[0], exp_null) << "tier=" << tier << " kind=" << view.kind;
      for (size_t i = 0; i < probe_vals.size(); ++i) {
        if (((exp_null >> i) & 1ULL) == 0ULL) {
          EXPECT_EQ(out[i], exp_v[i])
              << "tier=" << tier << " kind=" << view.kind << " i=" << i;
        }
      }
    }
  }
}

TEST(StageOptTest, E21DoubleRangeIeee754AndKnownBitsAndNoLaundering) {
  using MO = LambScalar::MaskOp;
  using SF = ScalarFunctionId;

  // 1. Overflow (DBL_MAX * 2.0), 0/0, NaN, and -0.0 preservation.
  const double dbl_max = std::numeric_limits<double>::max();
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const LambScalar ovf_mul{
      {{Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kMultiply, VT::kDouble}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(dbl_max), std::bit_cast<int64_t>(2.0)},
  };
  const LambScalar zero_div_zero{
      {{Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kDivide, VT::kDouble}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(0.0), std::bit_cast<int64_t>(-0.0)},
  };
  const LambScalar nan_add{
      {{Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kAdd, VT::kDouble}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(qnan), std::bit_cast<int64_t>(1.0)},
  };
  const LambScalar inf_neg{
      {{Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kUnary, 0, 0, {}, VT::kDouble, UnaryOperation::kMinus}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(inf)},
  };
  const LambScalar neg_zero_abs{
      {{Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kAbs, 1}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(-0.0)},
  };
  const auto r_ovf = AnalyzeLambScalar(ovf_mul);
  const auto r_zdz = AnalyzeLambScalar(zero_div_zero);
  const auto r_nan = AnalyzeLambScalar(nan_add);
  const auto r_inf = AnalyzeLambScalar(inf_neg);
  const auto r_nz_abs = AnalyzeLambScalar(neg_zero_abs);

  EXPECT_FALSE(r_ovf.facts[2].double_range.IsFiniteNoNan());
  EXPECT_TRUE(r_ovf.facts[2].double_range.may_be_nan);
  EXPECT_EQ(r_ovf.facts[2].unchecked, FactStrength::kNone);
  EXPECT_FALSE(r_zdz.facts[2].double_range.IsFiniteNoNan());
  EXPECT_TRUE(r_zdz.facts[2].double_range.may_be_nan);
  EXPECT_EQ(r_zdz.facts[2].unchecked, FactStrength::kNone);
  EXPECT_FALSE(r_nan.facts[2].double_range.IsFiniteNoNan());
  EXPECT_TRUE(r_nan.facts[2].double_range.may_be_nan);
  EXPECT_EQ(r_nan.facts[2].unchecked, FactStrength::kNone);
  EXPECT_FALSE(r_inf.facts[1].double_range.IsFiniteNoNan());
  EXPECT_EQ(r_inf.facts[1].double_range.lo, -inf);
  EXPECT_EQ(r_inf.facts[1].double_range.hi, -inf);
  EXPECT_FALSE(std::signbit(r_nz_abs.facts[1].double_range.lo));
  EXPECT_TRUE(r_nz_abs.facts[1].double_range.IsFiniteNoNan());

  // 2. Path-sensitive DoubleRange narrowing: kIsTrue(x >= 0.0) widens lo to
  //    -0.0 and proves sqrt(x) unchecked (even on nullable x!); kIsNotTrue
  //    MUST keep may_be_nan=true because NaN takes the ELSE branch.
  const LambScalar if_ge0_sqrt{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kGreaterThanEquals},
       Inst::MakeMask(MO::kIsTrue, 2),
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kSqrt, 1},
       Inst::MakeMask(MO::kIsNotTrue, 2),
       {Kind::kBinary, 0, 1, Op::kAdd, VT::kDouble},
       {Kind::kSelect, 2, 0, {}, VT::kDouble}},
      {},
      {0, 0, 0, 0, 4, 0, 6, 0},
      {4, 6},
      {std::bit_cast<int64_t>(0.0)},
  };
  ASSERT_TRUE(if_ge0_sqrt.Valid());
  const auto r_ge0 = AnalyzeLambScalar(if_ge0_sqrt);
  EXPECT_EQ(r_ge0.facts[4].unchecked, FactStrength::kProven);
  EXPECT_EQ(r_ge0.facts[4].null_state, NullState::kNotNull);
  EXPECT_TRUE(std::signbit(r_ge0.facts[4].double_range.lo));
  EXPECT_EQ(r_ge0.facts[4].double_range.hi, inf);
  EXPECT_FALSE(r_ge0.facts[4].double_range.may_be_nan);
  EXPECT_EQ(r_ge0.facts[6].unchecked, FactStrength::kNone);
  EXPECT_TRUE(r_ge0.facts[6].double_range.may_be_nan);
  EXPECT_EQ(r_ge0.facts[0].null_state, NullState::kMayNull);

  // 3. Bounded ZoneMap x in [-10.0, 10.0] narrowed by kIsTrue(x >= 1.0) stays
  //    kGuarded (never laundered to kProven) and flows into unchecked_guarded.
  //    Also verify x > -Inf && x < +Inf proves finite no-NaN (kProven), and
  //    NOT ISNAN(x) && NOT ISINF(x) proves finite no-NaN (kProven).
  const LambScalar between_add{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kGreaterThanEquals},
       Inst::MakeMask(MO::kIsTrue, 2),
       {Kind::kBinary, 0, 1, Op::kAdd, VT::kDouble},
       {Kind::kSelect, 2, 0, {}, VT::kDouble}},
      {},
      {0, 0, 0, 0, 4, 0},
      {4, 1},
      {std::bit_cast<int64_t>(1.0)},
  };
  ASSERT_TRUE(between_add.Valid());
  ZoneMap zm_d;
  zm_d.AddDoubleRange(-10.0, 10.0, /*has_bounds=*/true, /*saw_nan=*/false, 8);
  const Guard<const ZoneMap*> g_d[] = {Guard<const ZoneMap*>{&zm_d}};
  const auto r_zm_n = AnalyzeLambScalar(between_add, {}, {.zone_maps = g_d});
  EXPECT_EQ(r_zm_n.facts[4].double_range.lo, 2.0);
  EXPECT_EQ(r_zm_n.facts[4].double_range.hi, 11.0);
  EXPECT_TRUE(r_zm_n.facts[4].double_range.IsFiniteNoNan());
  EXPECT_EQ(r_zm_n.facts[4].range_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_zm_n.facts[4].unchecked, FactStrength::kGuarded);
  EXPECT_EQ(r_zm_n.stats.unchecked_guarded, 1U);
  EXPECT_EQ(r_zm_n.stats.unchecked_proven, 0U);

  const LambScalar finite_pair{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kGreaterThan},
       Inst::MakeMask(MO::kIsTrue, 3),
       {Kind::kBinary, 0, 2, Op::kLessThan},
       Inst::MakeMask(MO::kIsTrue, 5),
       {Kind::kBinary, 0, 0, Op::kAdd, VT::kDouble},
       {Kind::kImm, 2, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 8, Op::kAdd, VT::kDouble},
       {Kind::kBinary, 7, 9, Op::kAdd, VT::kDouble},
       {Kind::kSelect, 5, 0, {}, VT::kDouble},
       {Kind::kSelect, 3, 2, {}, VT::kDouble}},
      {},
      {0, 0, 0, 0, 0, 5, 5, 7, 0, 7, 7, 5, 0},
      {10, 8, 11, 8},
      {std::bit_cast<int64_t>(-inf), std::bit_cast<int64_t>(inf),
       std::bit_cast<int64_t>(0.0)},
  };
  ASSERT_TRUE(finite_pair.Valid());
  const auto r_fp = AnalyzeLambScalar(finite_pair);
  EXPECT_FALSE(r_fp.facts[7].double_range.IsFiniteNoNan());
  EXPECT_EQ(r_fp.facts[7].unchecked, FactStrength::kNone);
  EXPECT_TRUE(r_fp.facts[9].double_range.IsFiniteNoNan());
  EXPECT_EQ(r_fp.facts[9].unchecked, FactStrength::kProven);

  // x == x and NOT (x != x) prove non-NaN (still possibly +/-Inf);
  // x == 0.0 widens to [-0.0, +0.0] to preserve signed zero.
  const LambScalar self_eq{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 0, Op::kEquals},
       Inst::MakeMask(MO::kIsTrue, 1),
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kUnary, 0, 0, {}, VT::kDouble, UnaryOperation::kMinus},
       {Kind::kSelect, 1, 0, {}, VT::kDouble}},
      {},
      {0, 0, 0, 0, 3, 0},
      {4, 3},
      {std::bit_cast<int64_t>(0.0)},
  };
  const LambScalar not_self_ne{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 0, Op::kNotEquals},
       Inst::MakeMask(MO::kIsNotTrue, 1),
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kUnary, 0, 0, {}, VT::kDouble, UnaryOperation::kMinus},
       {Kind::kSelect, 1, 0, {}, VT::kDouble}},
      {},
      {0, 0, 0, 0, 3, 0},
      {3, 4},
      {std::bit_cast<int64_t>(0.0)},
  };
  const LambScalar eq_zero{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kEquals},
       Inst::MakeMask(MO::kIsTrue, 2),
       {Kind::kUnary, 0, 0, {}, VT::kDouble, UnaryOperation::kMinus},
       {Kind::kSelect, 2, 0, {}, VT::kDouble}},
      {},
      {0, 0, 0, 0, 4, 0},
      {4, 1},
      {std::bit_cast<int64_t>(0.0)},
  };
  ASSERT_TRUE(self_eq.Valid());
  ASSERT_TRUE(not_self_ne.Valid());
  ASSERT_TRUE(eq_zero.Valid());
  const auto r_seq = AnalyzeLambScalar(self_eq);
  const auto r_nsn = AnalyzeLambScalar(not_self_ne);
  const auto r_eqz = AnalyzeLambScalar(eq_zero);
  EXPECT_FALSE(r_seq.facts[4].double_range.may_be_nan);
  EXPECT_FALSE(r_seq.facts[4].double_range.IsFiniteNoNan());
  EXPECT_FALSE(r_nsn.facts[4].double_range.may_be_nan);
  EXPECT_FALSE(r_nsn.facts[4].double_range.IsFiniteNoNan());
  EXPECT_TRUE(r_eqz.facts[4].double_range.IsFiniteNoNan());
  EXPECT_TRUE(std::signbit(r_eqz.facts[4].double_range.lo));
  EXPECT_FALSE(std::signbit(r_eqz.facts[4].double_range.hi));

  const LambScalar tight_pair{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kGreaterThanEquals},
       Inst::MakeMask(MO::kIsTrue, 3),
       {Kind::kBinary, 0, 2, Op::kLessThanEquals},
       Inst::MakeMask(MO::kIsTrue, 5),
       {Kind::kBinary, 0, 0, Op::kAdd, VT::kDouble},
       {Kind::kSelect, 5, 0, {}, VT::kDouble},
       {Kind::kSelect, 3, 2, {}, VT::kDouble}},
      {},
      {0, 0, 0, 0, 0, 5, 5, 7, 5, 0},
      {7, 1, 8, 1},
      {std::bit_cast<int64_t>(-10.0), std::bit_cast<int64_t>(10.0)},
  };
  ASSERT_TRUE(tight_pair.Valid());
  const auto r_tp = AnalyzeLambScalar(tight_pair);
  EXPECT_TRUE(r_tp.facts[7].double_range.IsFiniteNoNan());
  EXPECT_EQ(r_tp.facts[7].double_range.lo, -20.0);
  EXPECT_EQ(r_tp.facts[7].double_range.hi, 20.0);
  EXPECT_EQ(r_tp.facts[7].range_strength, FactStrength::kProven);
  EXPECT_EQ(r_tp.facts[7].unchecked, FactStrength::kProven);
  EXPECT_GE(r_tp.stats.unchecked_proven, 1U);

  const LambScalar not_nan_inf{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kIsNan, 1},
       {Kind::kUnary, 1, 0, {}, VT::kInt64, UnaryOperation::kNot},
       Inst::MakeMask(MO::kIsTrue, 2),
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kIsInf, 1},
       {Kind::kUnary, 4, 0, {}, VT::kInt64, UnaryOperation::kNot},
       Inst::MakeMask(MO::kIsTrue, 5),
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kFloor, 1},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 7, 8, Op::kAdd, VT::kDouble},
       {Kind::kSelect, 5, 0, {}, VT::kDouble},
       {Kind::kSelect, 2, 2, {}, VT::kDouble}},
      {},
      {0, 0, 0, 0, 4, 4, 4, 7, 0, 7, 4, 0},
      {9, 8, 10, 8},
      {std::bit_cast<int64_t>(0.0)},
  };
  ASSERT_TRUE(not_nan_inf.Valid());
  const auto r_nni = AnalyzeLambScalar(not_nan_inf);
  EXPECT_TRUE(r_nni.facts[7].double_range.IsFiniteNoNan());
  EXPECT_EQ(r_nni.facts[9].unchecked, FactStrength::kProven);

  // 4. Bounded INT64 -> DOUBLE cast and ceil/trunc/round -0.0 preservation.
  const LambScalar int_to_dbl{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kCast, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kBinary, 1, 2, Op::kAdd, VT::kDouble}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(0.5)},
  };
  ZoneMap zm_i;
  zm_i.AddIntRange(0, 100, 4);
  const Guard<const ZoneMap*> g_i[] = {Guard<const ZoneMap*>{&zm_i}};
  const auto r_i2d = AnalyzeLambScalar(int_to_dbl, {}, {.zone_maps = g_i});
  EXPECT_EQ(r_i2d.facts[1].double_range.lo, 0.0);
  EXPECT_EQ(r_i2d.facts[1].double_range.hi, 100.0);
  EXPECT_EQ(r_i2d.facts[1].range_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_i2d.facts[3].unchecked, FactStrength::kGuarded);

  const LambScalar ceil_neg_zero{
      {{Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kCeil, 1}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(-0.5)},
  };
  const auto r_cnz = AnalyzeLambScalar(ceil_neg_zero);
  EXPECT_EQ(r_cnz.facts[1].double_range.lo, 0.0);
  EXPECT_TRUE(std::signbit(r_cnz.facts[1].double_range.lo));
  EXPECT_TRUE(r_cnz.facts[1].double_range.IsFiniteNoNan());

  // 5. KnownBits through Add/Sub/Mul and singleton kFrameSlot shift.
  const LambScalar kb_arith{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kImm, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 1, Op::kMultiply},
       {Kind::kImm, 1, 0, {}, VT::kInt64},
       {Kind::kBinary, 2, 3, Op::kAdd},
       {Kind::kImm, 2, 0, {}, VT::kInt64},
       {Kind::kBinary, 4, 5, Op::kSubtract},
       {Kind::kImm, 3, 0, {}, VT::kInt64},
       {Kind::kCallBuiltin, 6, 7, {}, VT::kInt64, {}, SF::kInternalBitAnd, 2}},
      {},
      {},
      {},
      {4, 1, 1, 3},
  };
  ASSERT_TRUE(kb_arith.Valid());
  const auto r_kba = AnalyzeLambScalar(kb_arith);
  EXPECT_EQ(r_kba.facts[8].int_range, IntRange::Singleton(0));
  EXPECT_EQ(r_kba.facts[8].range_strength, FactStrength::kProven);

  const LambScalar kb_slot_shift{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       {Kind::kFrameSlot, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 1, Op::kShiftRight}},
  };
  ASSERT_TRUE(kb_slot_shift.Valid());
  const int64_t sh_lits[] = {63};
  const auto r_kbs =
      AnalyzeLambScalar(kb_slot_shift, {}, {.frame_literals = sh_lits});
  EXPECT_EQ(r_kbs.facts[2].int_range, IntRange::Bounded(0, 1));
  EXPECT_EQ(r_kbs.facts[2].range_strength, FactStrength::kGuarded);
  EXPECT_EQ(r_kbs.facts[2].bool_canonical, FactStrength::kGuarded);
  EXPECT_EQ(r_kbs.facts[2].unchecked, FactStrength::kGuarded);

  // 6. IEEE_DIVIDE propagates finite DoubleRange without SQL overflow check.
  const LambScalar ieee_div{
      {{Kind::kImm, 0, 0, {}, VT::kDouble},
       {Kind::kImm, 1, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kDouble, {}, SF::kIeeeDivide, 2}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(10.0), std::bit_cast<int64_t>(2.0)},
  };
  ASSERT_TRUE(ieee_div.Valid());
  const auto r_idiv = AnalyzeLambScalar(ieee_div);
  EXPECT_TRUE(r_idiv.facts[2].double_range.IsFiniteNoNan());
  EXPECT_EQ(r_idiv.facts[2].double_range.lo, 5.0);
  EXPECT_EQ(r_idiv.facts[2].double_range.hi, 5.0);
}

TEST(StageOptTest, EncodedStageBridgesDoubleRangeFactAndPreservesEdges) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP() << "LLVM JIT disabled";
  namespace fs = std::filesystem;
  const fs::path dump_dir =
      fs::temp_directory_path() / ("s11-enc-dbl-" + RandomString());
  ASSERT_TRUE(fs::create_directory(dump_dir));
  const ScopeExit cleanup([&] {
    std::error_code ignored;
    fs::remove_all(dump_dir, ignored);
  });
  const ScopedEnvVar dump_env("TINYLAMB_JIT_DUMP_DIR",
                              dump_dir.string().c_str());
  const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", "a");

  const LambScalar prog({{Kind::kInput, 0, 0, {}, VT::kDouble},
                         {Kind::kInput, 1, 0, {}, VT::kDouble},
                         {Kind::kBinary, 0, 1, Op::kAdd, VT::kDouble}});
  const std::array<StageProgram::EncodedReadSpec, 2> specs{
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .width_spec = 8,
          .is_f64 = true,
          .has_nulls = true},
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .width_spec = 8,
          .is_f64 = true,
          .has_nulls = true},
  };
  ZoneMap zm_a;
  zm_a.AddNulls(1);
  zm_a.AddDouble(-1e308);
  zm_a.AddDouble(1e308);
  const std::array<Guard<const ZoneMap*>, 2> zms{
      Guard<const ZoneMap*>{&zm_a},
      Guard<const ZoneMap*>{nullptr},
  };
  const StageInputGuards guards{.zone_maps = zms};

  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const auto guarded =
      JitEncodedStage::Compile(prog, specs, /*is_filter=*/false, &guards);
  ASSERT_TRUE(guarded.has_value());
  EXPECT_FALSE(
      JitEncodedStage::Lookup(prog, specs, /*is_filter=*/false).has_value());
  EXPECT_TRUE(JitEncodedStage::Lookup(prog, specs, /*is_filter=*/false, &guards)
                  .has_value());

  auto run_add = [](const JitEncodedStage& stg, const std::vector<double>& a,
                    const std::vector<double>& b, uint64_t null_a,
                    uint64_t null_b, std::vector<double>* out,
                    uint64_t* out_nulls) {
    out->assign(a.size(), 0.0);
    *out_nulls = 0;
    const std::array<EncodedColRuntime, 2> cols{
        EncodedColRuntime{.data = a.data(),
                          .null_bm = &null_a,
                          .phys_rows = static_cast<uint32_t>(a.size())},
        EncodedColRuntime{.data = b.data(),
                          .null_bm = &null_b,
                          .phys_rows = static_cast<uint32_t>(b.size())},
    };
    size_t out_n = 0;
    const bool ok =
        stg.Run(cols, nullptr, nullptr, a.size(), nullptr,
                reinterpret_cast<uint64_t*>(out->data()), out_nulls, &out_n);
    if (ok) EXPECT_EQ(out_n, a.size());
    return ok;
  };

  constexpr double kInf = std::numeric_limits<double>::infinity();
  constexpr double kNan = std::numeric_limits<double>::quiet_NaN();
  const std::vector<double> a{1.5, -0.0, 0.0, 1.0, 1.0, 1.0};
  const std::vector<double> b{2.5, -0.0, 5.0, 0.0, kInf, kNan};
  std::vector<double> out;
  uint64_t out_nulls = 0;

  ASSERT_TRUE(run_add(*guarded, a, b, /*null_a=*/1ULL << 2,
                      /*null_b=*/1ULL << 3, &out, &out_nulls));
  EXPECT_EQ(out[0], 4.0);
  EXPECT_EQ(out[1], 0.0);
  EXPECT_TRUE(std::signbit(out[1]));
  EXPECT_TRUE((out_nulls & (1ULL << 2)) != 0);
  EXPECT_TRUE((out_nulls & (1ULL << 3)) != 0);
  EXPECT_TRUE(std::isinf(out[4]) && out[4] > 0);
  EXPECT_TRUE(std::isnan(out[5]));
  // Finite + finite overflow to Inf must still fail closed.
  EXPECT_FALSE(run_add(*guarded, {1e308}, {1e308}, 0, 0, &out, &out_nulls));

  jit_detail::FlushJitStatsForTest();
  const auto stats_path =
      dump_dir / ("jit_stats-" + std::to_string(platform::GetPid()) + ".json");
  ASSERT_TRUE(fs::exists(stats_path));
  std::ifstream ifs(stats_path);
  const std::string stats_json((std::istreambuf_iterator<char>(ifs)),
                               std::istreambuf_iterator<char>());
  EXPECT_NE(stats_json.find("\"double_range_proven\":"), std::string::npos)
      << stats_json;
  EXPECT_EQ(stats_json.find("\"double_range_proven\":0"), std::string::npos)
      << stats_json;

  // Unguarded compile preserves NaN/Inf/overflow identically.
  const auto unguarded =
      JitEncodedStage::Compile(prog, specs, /*is_filter=*/false);
  ASSERT_TRUE(unguarded.has_value());
  ASSERT_TRUE(
      run_add(*unguarded, {kNan, kInf}, {1.0, 1.0}, 0, 0, &out, &out_nulls));
  EXPECT_TRUE(std::isnan(out[0]));
  EXPECT_TRUE(std::isinf(out[1]));
  EXPECT_FALSE(run_add(*unguarded, {1e308}, {1e308}, 0, 0, &out, &out_nulls));

  // ZoneMap containing NaN or Inf must not create a distinct finite-guarded
  // cache entry or suppress Inf/NaN semantics.
  ZoneMap zm_nan;
  zm_nan.AddDouble(1.0);
  zm_nan.AddDouble(kNan);
  const std::array<Guard<const ZoneMap*>, 2> zms_nan{
      Guard<const ZoneMap*>{&zm_nan}, Guard<const ZoneMap*>{nullptr}};
  const StageInputGuards guards_nan{.zone_maps = zms_nan};
  const auto nan_stg =
      JitEncodedStage::Compile(prog, specs, /*is_filter=*/false, &guards_nan);
  ASSERT_TRUE(nan_stg.has_value());
  ASSERT_TRUE(
      run_add(*nan_stg, {kNan, kInf}, {1.0, 1.0}, 0, 0, &out, &out_nulls));
  EXPECT_TRUE(std::isnan(out[0]));
  EXPECT_TRUE(std::isinf(out[1]));

  ZoneMap zm_inf;
  zm_inf.AddDouble(-1.0);
  zm_inf.AddDouble(kInf);
  const std::array<Guard<const ZoneMap*>, 2> zms_inf{
      Guard<const ZoneMap*>{&zm_inf}, Guard<const ZoneMap*>{nullptr}};
  const StageInputGuards guards_inf{.zone_maps = zms_inf};
  const auto inf_stg =
      JitEncodedStage::Compile(prog, specs, /*is_filter=*/false, &guards_inf);
  ASSERT_TRUE(inf_stg.has_value());
  ASSERT_TRUE(run_add(*inf_stg, {kInf}, {1.0}, 0, 0, &out, &out_nulls));
  EXPECT_TRUE(std::isinf(out[0]));

  // Tier D oracle ignores seeded facts and matches every edge value.
  const ScopedEnvVar tier_d("TINYLAMB_JIT_TIER", "d");
  const auto tier_d_stg =
      JitEncodedStage::Compile(prog, specs, /*is_filter=*/false, &guards);
  ASSERT_TRUE(tier_d_stg.has_value());
  ASSERT_TRUE(run_add(*tier_d_stg, a, b, /*null_a=*/1ULL << 2,
                      /*null_b=*/1ULL << 3, &out, &out_nulls));
  EXPECT_EQ(out[0], 4.0);
  EXPECT_TRUE(std::signbit(out[1]));
  EXPECT_TRUE((out_nulls & (1ULL << 2)) != 0);
  EXPECT_TRUE((out_nulls & (1ULL << 3)) != 0);
  EXPECT_TRUE(std::isinf(out[4]) && out[4] > 0);
  EXPECT_TRUE(std::isnan(out[5]));
  EXPECT_FALSE(run_add(*tier_d_stg, {1e308}, {1e308}, 0, 0, &out, &out_nulls));
}

TEST(StageOptTest, EncodedStagePreservesDerivedDoubleFactsAndEdges) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP() << "LLVM JIT disabled";
  namespace fs = std::filesystem;
  const fs::path dump_dir =
      fs::temp_directory_path() / ("s1p11-enc-drv-" + RandomString());
  ASSERT_TRUE(fs::create_directory(dump_dir));
  const ScopeExit cleanup([&] {
    std::error_code ignored;
    fs::remove_all(dump_dir, ignored);
  });
  const ScopedEnvVar dump_env("TINYLAMB_JIT_DUMP_DIR",
                              dump_dir.string().c_str());
  const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", "a");

  constexpr double kInf = std::numeric_limits<double>::infinity();
  constexpr double kNan = std::numeric_limits<double>::quiet_NaN();
  const std::array<StageProgram::EncodedReadSpec, 2> specs2{
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .width_spec = 8,
          .is_f64 = true,
          .has_nulls = true},
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .width_spec = 8,
          .is_f64 = true,
          .has_nulls = true},
  };
  const std::array<StageProgram::EncodedReadSpec, 3> specs3{
      specs2[0], specs2[1], specs2[0]};

  // 1. `a / b` with finite ZoneMaps `a in [0, 10], b in [1, 10]`:
  // `seed_stage_facts` attaches a finite DoubleRange to `kFDiv`, which must
  // survive `RunLatticeFoldPass` so `IsInf(a / b)` folds away.
  const LambScalar div_prog({{Kind::kInput, 0, 0, {}, VT::kDouble},
                             {Kind::kInput, 1, 0, {}, VT::kDouble},
                             {Kind::kBinary, 0, 1, Op::kDivide, VT::kDouble}});
  // 2. `(a + b) IS DISTINCT FROM c` with finite ZoneMaps `a, b in [0, 10]`:
  // `seed_stage_facts` attaches a finite DoubleRange to `kFAdd`, which must
  // survive `RunLatticeFoldPass` so `IsNaN(a + b)` folds away.
  const LambScalar add_dist_prog(
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kInput, 1, 0, {}, VT::kDouble},
       {Kind::kInput, 2, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, Op::kAdd, VT::kDouble},
       {Kind::kBinary, 3, 2, Op::kIsDistinctFrom, VT::kInt64}});

  ZoneMap zm_a;
  zm_a.AddDouble(0.0);
  zm_a.AddDouble(10.0);
  ZoneMap zm_b_pos;
  zm_b_pos.AddDouble(1.0);
  zm_b_pos.AddDouble(10.0);
  ZoneMap zm_b_zero;
  zm_b_zero.AddDouble(0.0);
  zm_b_zero.AddDouble(10.0);
  ZoneMap zm_nan;
  zm_nan.AddDouble(0.0);
  zm_nan.AddDouble(kNan);
  ZoneMap zm_inf;
  zm_inf.AddDouble(0.0);
  zm_inf.AddDouble(kInf);

  const std::array<Guard<const ZoneMap*>, 2> zms_div_fin{
      Guard<const ZoneMap*>{&zm_a}, Guard<const ZoneMap*>{&zm_b_pos}};
  const std::array<Guard<const ZoneMap*>, 3> zms_add_fin{
      Guard<const ZoneMap*>{&zm_a}, Guard<const ZoneMap*>{&zm_b_zero},
      Guard<const ZoneMap*>{nullptr}};
  const StageInputGuards g_div_fin{.zone_maps = zms_div_fin};
  const StageInputGuards g_add_fin{.zone_maps = zms_add_fin};

  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const auto div_stg =
      JitEncodedStage::Compile(div_prog, specs2, false, &g_div_fin);
  const auto add_stg =
      JitEncodedStage::Compile(add_dist_prog, specs3, false, &g_add_fin);
  ASSERT_TRUE(div_stg.has_value());
  ASSERT_TRUE(add_stg.has_value());

  auto run_div = [](const JitEncodedStage& stg, const std::vector<double>& a,
                    const std::vector<double>& b, uint64_t null_a,
                    uint64_t null_b, std::vector<double>* out,
                    uint64_t* out_nulls) {
    out->assign(a.size(), 0.0);
    *out_nulls = 0;
    const std::array<EncodedColRuntime, 2> cols{
        EncodedColRuntime{.data = a.data(),
                          .null_bm = &null_a,
                          .phys_rows = static_cast<uint32_t>(a.size())},
        EncodedColRuntime{.data = b.data(),
                          .null_bm = &null_b,
                          .phys_rows = static_cast<uint32_t>(b.size())},
    };
    size_t out_n = 0;
    const bool ok =
        stg.Run(cols, nullptr, nullptr, a.size(), nullptr,
                reinterpret_cast<uint64_t*>(out->data()), out_nulls, &out_n);
    if (ok) EXPECT_EQ(out_n, a.size());
    return ok;
  };
  auto run_add_dist =
      [](const JitEncodedStage& stg, const std::vector<double>& a,
         const std::vector<double>& b, const std::vector<double>& c,
         std::vector<uint64_t>* out, uint64_t* out_nulls) {
        out->assign(a.size(), 0);
        *out_nulls = 0;
        const uint64_t zero_bm = 0;
        const std::array<EncodedColRuntime, 3> cols{
            EncodedColRuntime{.data = a.data(),
                              .null_bm = &zero_bm,
                              .phys_rows = static_cast<uint32_t>(a.size())},
            EncodedColRuntime{.data = b.data(),
                              .null_bm = &zero_bm,
                              .phys_rows = static_cast<uint32_t>(b.size())},
            EncodedColRuntime{.data = c.data(),
                              .null_bm = &zero_bm,
                              .phys_rows = static_cast<uint32_t>(c.size())},
        };
        size_t out_n = 0;
        const bool ok = stg.Run(cols, nullptr, nullptr, a.size(), nullptr,
                                out->data(), out_nulls, &out_n);
        if (ok) EXPECT_EQ(out_n, a.size());
        return ok;
      };

  std::vector<double> div_out;
  std::vector<uint64_t> dist_out;
  uint64_t out_nulls = 0;
  ASSERT_TRUE(run_div(*div_stg, {6.0, 0.0, 5.0}, {2.0, 4.0, 2.0}, 0, 1ULL << 2,
                      &div_out, &out_nulls));
  EXPECT_EQ(div_out[0], 3.0);
  EXPECT_EQ(div_out[1], 0.0);
  EXPECT_TRUE((out_nulls & (1ULL << 2)) != 0);
  ASSERT_TRUE(run_add_dist(*add_stg, {1.0, 2.0, 0.0}, {2.0, 3.0, 0.0},
                           {3.0, 6.0, -0.0}, &dist_out, &out_nulls));
  EXPECT_EQ(dist_out[0], 0ULL);
  EXPECT_EQ(dist_out[1], 1ULL);
  EXPECT_EQ(dist_out[2], 0ULL);

  // Guarded finite compiles must record proven double-range folds.
  jit_detail::FlushJitStatsForTest();
  const auto stats_path =
      dump_dir / ("jit_stats-" + std::to_string(platform::GetPid()) + ".json");
  ASSERT_TRUE(fs::exists(stats_path));
  std::ifstream ifs(stats_path);
  const std::string stats_json((std::istreambuf_iterator<char>(ifs)),
                               std::istreambuf_iterator<char>());
  const std::string key = "\"double_range_proven\":";
  const size_t pos = stats_json.find(key);
  ASSERT_NE(pos, std::string::npos) << stats_json;
  const uint64_t proven =
      std::strtoull(stats_json.c_str() + pos + key.size(), nullptr, 10);
  // Both `a / b` (`IsFinite(a)`, `IsFinite(b)`, `IsInf(a/b)`) and
  // `(a + b) IS DISTINCT FROM c` (`IsNaN(a+b)`) fold.
  EXPECT_GE(proven, 4U) << stats_json;

  // Inf / NaN ZoneMaps stay un-folded and preserve exact IEEE-754 semantics.
  const std::array<Guard<const ZoneMap*>, 2> zms_div_inf{
      Guard<const ZoneMap*>{&zm_inf}, Guard<const ZoneMap*>{&zm_b_pos}};
  const std::array<Guard<const ZoneMap*>, 2> zms_div_nan{
      Guard<const ZoneMap*>{&zm_nan}, Guard<const ZoneMap*>{&zm_b_pos}};
  const std::array<Guard<const ZoneMap*>, 3> zms_add_nan{
      Guard<const ZoneMap*>{&zm_nan}, Guard<const ZoneMap*>{&zm_b_zero},
      Guard<const ZoneMap*>{nullptr}};
  const StageInputGuards g_div_inf{.zone_maps = zms_div_inf};
  const StageInputGuards g_div_nan{.zone_maps = zms_div_nan};
  const StageInputGuards g_add_nan{.zone_maps = zms_add_nan};
  const auto div_inf =
      JitEncodedStage::Compile(div_prog, specs2, false, &g_div_inf);
  const auto div_nan =
      JitEncodedStage::Compile(div_prog, specs2, false, &g_div_nan);
  const auto add_nan =
      JitEncodedStage::Compile(add_dist_prog, specs3, false, &g_add_nan);
  ASSERT_TRUE(div_inf.has_value() && div_nan.has_value() &&
              add_nan.has_value());
  ASSERT_TRUE(
      run_div(*div_inf, {kInf, 1.0}, {2.0, 2.0}, 0, 0, &div_out, &out_nulls));
  EXPECT_TRUE(std::isinf(div_out[0]) && div_out[0] > 0);
  EXPECT_EQ(div_out[1], 0.5);
  EXPECT_FALSE(run_div(*div_inf, {1e308}, {0.5}, 0, 0, &div_out, &out_nulls));
  ASSERT_TRUE(run_div(*div_nan, {kNan}, {2.0}, 0, 0, &div_out, &out_nulls));
  EXPECT_TRUE(std::isnan(div_out[0]));
  ASSERT_TRUE(run_add_dist(*add_nan, {kNan, kNan}, {1.0, 1.0}, {kNan, 1.0},
                           &dist_out, &out_nulls));
  EXPECT_EQ(dist_out[0], 0ULL);
  EXPECT_EQ(dist_out[1], 1ULL);
}

TEST(StageOptTest, EncodedStageWidenedIntRangeCacheKeysAndTierDParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP() << "LLVM JIT disabled";
  const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", "a");

  const LambScalar prog({{Kind::kInput, 0, 0, {}, VT::kInt64},
                         {Kind::kImm, 0, 0, {}, VT::kInt64},
                         {Kind::kBinary, 0, 1, Op::kLessThan, VT::kInt64}},
                        {}, {}, {}, {1000});
  const std::array<StageProgram::EncodedReadSpec, 1> specs{
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .width_spec = 8,
          .has_nulls = true},
  };
  ZoneMap zm_i8;
  zm_i8.AddNulls(1);
  zm_i8.AddIntRange(0, 100, 4);
  ZoneMap zm_i16;
  zm_i16.AddNulls(1);
  zm_i16.AddIntRange(0, 5000, 4);
  const std::array<Guard<const ZoneMap*>, 1> g_i8{
      Guard<const ZoneMap*>{&zm_i8}};
  const std::array<Guard<const ZoneMap*>, 1> g_i16{
      Guard<const ZoneMap*>{&zm_i16}};
  const StageInputGuards guards_i8{.zone_maps = g_i8};
  const StageInputGuards guards_i16{.zone_maps = g_i16};

  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const auto stg_i8 =
      JitEncodedStage::Compile(prog, specs, /*is_filter=*/false, &guards_i8);
  ASSERT_TRUE(stg_i8.has_value());
  EXPECT_FALSE(
      JitEncodedStage::Lookup(prog, specs, false, &guards_i16).has_value());
  EXPECT_FALSE(JitEncodedStage::Lookup(prog, specs, false).has_value());

  const auto stg_i16 =
      JitEncodedStage::Compile(prog, specs, /*is_filter=*/false, &guards_i16);
  ASSERT_TRUE(stg_i16.has_value());
  const auto stg_none = JitEncodedStage::Compile(prog, specs, false);
  ASSERT_TRUE(stg_none.has_value());

  auto run_lt = [](const JitEncodedStage& stg, const std::vector<int64_t>& in,
                   uint64_t null_in, std::vector<uint64_t>* out,
                   uint64_t* out_nulls) {
    out->assign(in.size(), 99);
    *out_nulls = 0;
    const std::array<EncodedColRuntime, 1> cols{
        EncodedColRuntime{.data = in.data(),
                          .null_bm = &null_in,
                          .phys_rows = static_cast<uint32_t>(in.size())}};
    size_t out_n = 0;
    ASSERT_TRUE(stg.Run(cols, nullptr, nullptr, in.size(), nullptr, out->data(),
                        out_nulls, &out_n));
    EXPECT_EQ(out_n, in.size());
  };

  std::vector<uint64_t> out;
  uint64_t out_nulls = 0;
  run_lt(*stg_i8, {0, 50, 0, 100}, 1ULL << 2, &out, &out_nulls);
  EXPECT_EQ(out, (std::vector<uint64_t>{1, 1, 0, 1}));
  EXPECT_EQ(out_nulls, 1ULL << 2);

  run_lt(*stg_i16, {500, 1000, 0, 2000}, 1ULL << 2, &out, &out_nulls);
  EXPECT_EQ(out, (std::vector<uint64_t>{1, 0, 0, 0}));
  EXPECT_EQ(out_nulls, 1ULL << 2);

  run_lt(*stg_none, {500, 1000, 0, 2000, INT64_MAX}, 1ULL << 2, &out,
         &out_nulls);
  EXPECT_EQ(out, (std::vector<uint64_t>{1, 0, 0, 0, 0}));
  EXPECT_EQ(out_nulls, 1ULL << 2);

  const ScopedEnvVar tier_d("TINYLAMB_JIT_TIER", "d");
  const auto stg_d =
      JitEncodedStage::Compile(prog, specs, /*is_filter=*/false, &guards_i8);
  ASSERT_TRUE(stg_d.has_value());
  run_lt(*stg_d, {500, 1000, 0, 2000}, 1ULL << 2, &out, &out_nulls);
  EXPECT_EQ(out, (std::vector<uint64_t>{1, 0, 0, 0}));
  EXPECT_EQ(out_nulls, 1ULL << 2);
}

TEST(StageOptTest, EncodedStageConstNullDoubleAndDateNullRowsRemainSound) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP() << "LLVM JIT disabled";
  const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", "a");

  const LambScalar dbl_prog({{Kind::kInput, 0, 0, {}, VT::kDouble},
                             {Kind::kInput, 1, 0, {}, VT::kDouble},
                             {Kind::kBinary, 0, 1, Op::kAdd, VT::kDouble}});
  const std::array<StageProgram::EncodedReadSpec, 2> dbl_specs{
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kConst,
          .width_spec = 8,
          .is_f64 = true,
          .const_is_null = true},
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .width_spec = 8,
          .is_f64 = true,
          .has_nulls = true},
  };
  ZoneMap zm_b;
  zm_b.AddDouble(-10.0);
  zm_b.AddDouble(10.0);
  const std::array<Guard<const ZoneMap*>, 2> zms{Guard<const ZoneMap*>{nullptr},
                                                 Guard<const ZoneMap*>{&zm_b}};
  const StageInputGuards dbl_guards{.zone_maps = zms};
  const auto dbl_stg =
      JitEncodedStage::Compile(dbl_prog, dbl_specs, false, &dbl_guards);
  ASSERT_TRUE(dbl_stg.has_value());
  const std::vector<double> b{1.0, 2.0, std::numeric_limits<double>::infinity(),
                              std::numeric_limits<double>::quiet_NaN()};
  uint64_t null_b = 1ULL << 1;
  std::vector<uint64_t> out(b.size(), 123);
  uint64_t out_nulls = 0;
  size_t out_n = 0;
  const std::array<EncodedColRuntime, 2> dbl_cols{
      EncodedColRuntime{.phys_rows = static_cast<uint32_t>(b.size())},
      EncodedColRuntime{.data = b.data(),
                        .null_bm = &null_b,
                        .phys_rows = static_cast<uint32_t>(b.size())},
  };
  ASSERT_TRUE(dbl_stg->Run(dbl_cols, nullptr, nullptr, b.size(), nullptr,
                           out.data(), &out_nulls, &out_n));
  EXPECT_EQ(out_n, b.size());
  EXPECT_EQ(out_nulls, 0xFULL);

  // DATE with guarded [kDateMinDays, kDateMaxDays] and NULL rows.
  const LambScalar date_prog({{Kind::kInput, 0, 0, {}, VT::kDate},
                              {Kind::kImm, 0, 0, {}, VT::kInt64},
                              {Kind::kBinary, 0, 1, Op::kAdd, VT::kDate}},
                             {}, {}, {}, {0});
  ASSERT_TRUE(date_prog.Valid());
  const std::array<StageProgram::EncodedReadSpec, 1> date_specs{
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .width_spec = 8,
          .has_nulls = true},
  };
  ZoneMap zm_d;
  zm_d.AddNulls(1);
  zm_d.AddDateRange(kDateMinDays, kDateMaxDays, 4);
  const std::array<Guard<const ZoneMap*>, 1> g_d{Guard<const ZoneMap*>{&zm_d}};
  const StageInputGuards date_guards{.zone_maps = g_d};
  const auto date_stg =
      JitEncodedStage::Compile(date_prog, date_specs, false, &date_guards);
  ASSERT_TRUE(date_stg.has_value());
  const std::vector<int64_t> days{kDateMinDays, 0, 12345, kDateMaxDays};
  uint64_t null_d = 1ULL << 1;
  out.assign(days.size(), 0);
  out_nulls = 0;
  const std::array<EncodedColRuntime, 1> date_cols{
      EncodedColRuntime{.data = days.data(),
                        .null_bm = &null_d,
                        .phys_rows = static_cast<uint32_t>(days.size())}};
  ASSERT_TRUE(date_stg->Run(date_cols, nullptr, nullptr, days.size(), nullptr,
                            out.data(), &out_nulls, &out_n));
  EXPECT_EQ(out_n, days.size());
  EXPECT_EQ(static_cast<int64_t>(out[0]), kDateMinDays);
  EXPECT_EQ(out_nulls, 1ULL << 1);
  EXPECT_EQ(static_cast<int64_t>(out[2]), 12345);
  EXPECT_EQ(static_cast<int64_t>(out[3]), kDateMaxDays);
}

namespace {

std::vector<int64_t> PackStrWords(std::string_view sv) {
  const size_t wc = (sv.size() + 7U) / 8U;
  std::vector<int64_t> words(wc, 0);
  if (!sv.empty()) {
    std::memcpy(words.data(), sv.data(), sv.size());
  }
  return words;
}

LambScalar MakeStrCaseArm(std::string_view day, ValueType val_type,
                          std::optional<int64_t> else_i64,
                          bool else_double_zero = false,
                          bool else_neg_zero = false) {
  const auto words = PackStrWords(day);
  const auto len = static_cast<uint32_t>(day.size());
  std::vector<Inst> ops = {
      {Kind::kInput, 0, 0, {}, VT::kVarChar},  // 0: d_day_name
      {Kind::kInput, 1, 0, {}, val_type},      // 1: price
      {Kind::kImm, 0, len, {}, VT::kVarChar},  // 2: '<day>'
  };
  uint32_t else_id = 3;
  std::vector<int64_t> imms = words;
  if (else_i64.has_value()) {
    ops.push_back(
        {Kind::kImm, static_cast<uint32_t>(imms.size()), 0, {}, VT::kInt64});
    imms.push_back(*else_i64);
  } else if (else_double_zero || else_neg_zero) {
    ops.push_back(
        {Kind::kImm, static_cast<uint32_t>(imms.size()), 0, {}, VT::kDouble});
    imms.push_back(std::bit_cast<int64_t>(else_neg_zero ? -0.0 : 0.0));
  } else {
    ops.push_back({Kind::kNull, 0, 0, {}, val_type});
  }
  ops.push_back({Kind::kBinary, 0, 2, Op::kEquals});   // 4
  ops.push_back({Kind::kSelect, 4, 0, {}, val_type});  // 5
  LambScalar prog{std::move(ops), {}, {}, {1, else_id}, std::move(imms)};
  return prog;
}

}  // namespace

TEST(StageOptTest, E23DiscriminantDispatchSevenDayQ59AndElseModes) {
  const std::array<std::string_view, 7> kDays = {
      "Sunday",   "Monday", "Tuesday",  "Wednesday",
      "Thursday", "Friday", "Saturday",
  };
  std::vector<LambScalar> progs;
  progs.reserve(kDays.size());
  for (const auto d : kDays) {
    progs.push_back(MakeStrCaseArm(d, VT::kDouble, std::nullopt));
    ASSERT_TRUE(progs.back().Valid());
  }
  std::vector<DiscriminantArmCandidate> cands;
  for (size_t i = 0; i < kDays.size(); ++i) {
    cands.push_back(DiscriminantArmCandidate{
        .program = &progs[i],
        .agg_index = i,
        .agg_kind = ConditionalAggKind::kSum,
    });
  }

  const auto groups = TryExtractDiscriminantDispatchGroups(cands);

  ASSERT_EQ(groups.size(), 1U);
  EXPECT_EQ(groups[0].disc_column, 0U);
  EXPECT_EQ(groups[0].disc_type, VT::kVarChar);
  EXPECT_FALSE(groups[0].disc_is_unsigned);
  EXPECT_EQ(groups[0].collation, Collation::kNone);
  ASSERT_EQ(groups[0].arms.size(), 7U);
  for (size_t i = 0; i < 7; ++i) {
    EXPECT_EQ(groups[0].arms[i].agg_index, i);
    EXPECT_TRUE(groups[0].arms[i].has_value_expr);
    EXPECT_FALSE(groups[0].arms[i].is_count_one);
    EXPECT_FALSE(groups[0].arms[i].zero_on_false);
    EXPECT_FALSE(groups[0].arms[i].empty_is_zero);
    ASSERT_EQ(groups[0].arms[i].keys.size(), 1U);
    EXPECT_EQ(groups[0].arms[i].keys[0].str_val, kDays[i]);
  }

  // ELSE 0 / ELSE +0.0 vs ELSE NULL; -0.0 rejected.
  const LambScalar arm_zero_i = MakeStrCaseArm("Mon", VT::kInt64, 0);
  const LambScalar arm_zero_d =
      MakeStrCaseArm("Tue", VT::kDouble, std::nullopt, true, false);
  const LambScalar arm_null = MakeStrCaseArm("Wed", VT::kInt64, std::nullopt);
  const LambScalar arm_neg_zero =
      MakeStrCaseArm("Thu", VT::kDouble, std::nullopt, false, true);
  ASSERT_TRUE(arm_zero_i.Valid());
  ASSERT_TRUE(arm_zero_d.Valid());
  ASSERT_TRUE(arm_null.Valid());
  ASSERT_TRUE(arm_neg_zero.Valid());
  const std::array<DiscriminantArmCandidate, 3> else_cands{{
      {.program = &arm_zero_i,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &arm_zero_d,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &arm_null,
       .agg_index = 2,
       .agg_kind = ConditionalAggKind::kSum},
  }};
  const auto else_groups = TryExtractDiscriminantDispatchGroups(else_cands);
  ASSERT_EQ(else_groups.size(), 1U);
  ASSERT_EQ(else_groups[0].arms.size(), 3U);
  EXPECT_TRUE(else_groups[0].arms[0].zero_on_false);
  EXPECT_TRUE(else_groups[0].arms[1].zero_on_false);
  EXPECT_FALSE(else_groups[0].arms[2].zero_on_false);

  const std::array<DiscriminantArmCandidate, 2> neg_zero_cands{{
      {.program = &arm_zero_d,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &arm_neg_zero,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(neg_zero_cands).empty());
}

TEST(StageOptTest, E23DiscriminantDispatchOverlapCollationAndDictLut) {
  const LambScalar arm_a1 = MakeStrCaseArm("a", VT::kInt64, std::nullopt);
  const LambScalar arm_a2 = MakeStrCaseArm("a", VT::kInt64, std::nullopt);
  const std::array<DiscriminantArmCandidate, 2> overlap{{
      {.program = &arm_a1,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &arm_a2,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(overlap).empty());

  // und:ci rejects 'Monday' vs 'MONDAY'.
  const LambScalar mon1 = MakeStrCaseArm("Monday", VT::kInt64, std::nullopt);
  const LambScalar mon2 = MakeStrCaseArm("MONDAY", VT::kInt64, std::nullopt);
  const std::array<DiscriminantArmCandidate, 2> ci_collide{{
      {.program = &mon1,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum,
       .collation = Collation::kCaseInsensitive},
      {.program = &mon2,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum,
       .collation = Collation::kCaseInsensitive},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(ci_collide).empty());

  // und:ci accepts 'Monday' and 'Tuesday', and Dict LUT folds case.
  const LambScalar tue = MakeStrCaseArm("Tuesday", VT::kInt64, std::nullopt);
  const std::array<DiscriminantArmCandidate, 2> ci_ok{{
      {.program = &mon1,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum,
       .collation = Collation::kCaseInsensitive},
      {.program = &tue,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum,
       .collation = Collation::kCaseInsensitive},
  }};
  const auto ci_groups = TryExtractDiscriminantDispatchGroups(ci_ok);
  ASSERT_EQ(ci_groups.size(), 1U);
  EXPECT_EQ(ci_groups[0].collation, Collation::kCaseInsensitive);

  const Value v_mon(std::string("monday"));
  const Value v_tue(std::string("TUESDAY"));
  const Value v_null;
  const Value v_other(std::string("other"));
  const Value v_bin =
      Value(std::string("monday"))
          .WithCollation(static_cast<uint8_t>(Collation::kBinary));
  const std::array<Value, 5> dict_vals = {v_mon, v_tue, v_null, v_other, v_bin};
  std::array<int16_t, 5> lut{};
  BuildDiscriminantDictLut(ci_groups[0], dict_vals, lut);
  EXPECT_EQ(lut[0], 0);
  EXPECT_EQ(lut[1], 1);
  EXPECT_EQ(lut[2], -1);
  EXPECT_EQ(lut[3], -1);
  EXPECT_EQ(lut[4], -1);

  // Mixed collation across arms targeting the same column is rejected.
  const std::array<DiscriminantArmCandidate, 2> mixed_coll{{
      {.program = &mon1,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum,
       .collation = Collation::kCaseInsensitive},
      {.program = &tue,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum,
       .collation = Collation::kNone},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(mixed_coll).empty());
}

TEST(StageOptTest,
     E23DiscriminantDispatchRejectsInvalidShapesAndAcceptsIntDate) {
  // k == 1 -> rejected.
  const LambScalar one_arm = MakeStrCaseArm("Mon", VT::kInt64, std::nullopt);
  const std::array<DiscriminantArmCandidate, 1> single{{
      {.program = &one_arm,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(single).empty());

  // Mixed discriminant columns (d1 vs d2) -> rejected.
  const LambScalar arm_b = MakeStrCaseArm("Tue", VT::kInt64, std::nullopt);
  const std::array<size_t, 2> cols_a = {0, 2};
  const std::array<size_t, 2> cols_b = {1, 2};
  const std::array<DiscriminantArmCandidate, 2> diff_cols{{
      {.program = &one_arm,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum,
       .input_columns = cols_a},
      {.program = &arm_b,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum,
       .input_columns = cols_b},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(diff_cols).empty());

  // d = NULL -> rejected.
  const LambScalar eq_null{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kNull, 0},
       {Kind::kBinary, 0, 2, Op::kEquals},
       {Kind::kSelect, 3, 0}},
      {},
      {},
      {1, 2},
      {},
  };
  ASSERT_TRUE(eq_null.Valid());
  const std::array<DiscriminantArmCandidate, 2> with_null{{
      {.program = &eq_null,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &arm_b, .agg_index = 1, .agg_kind = ConditionalAggKind::kSum},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(with_null).empty());

  // Volatile/opaque/parameter flag -> rejected.
  const std::array<DiscriminantArmCandidate, 2> opaque_cands{{
      {.program = &one_arm,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum,
       .has_opaque_or_param = true},
      {.program = &arm_b, .agg_index = 1, .agg_kind = ConditionalAggKind::kSum},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(opaque_cands).empty());

  // Throwing discriminant expression (d % 2 = 0) -> rejected.
  const LambScalar throwing_disc{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kNull, 0},
       {Kind::kBinary, 0, 2, Op::kModulo},
       {Kind::kBinary, 5, 3, Op::kEquals},
       {Kind::kSelect, 6, 0}},
      {},
      {},
      {1, 4},
      {2, 0},
  };
  ASSERT_TRUE(throwing_disc.Valid());
  const LambScalar int_arm0{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kNull, 0},
       {Kind::kBinary, 0, 2, Op::kEquals},
       {Kind::kSelect, 4, 0}},
      {},
      {},
      {1, 3},
      {10},
  };
  ASSERT_TRUE(int_arm0.Valid());
  const std::array<DiscriminantArmCandidate, 2> throw_cands{{
      {.program = &throwing_disc,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &int_arm0,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(throw_cands).empty());

  // Unbound ParameterSlot / kFrameSlot without frame_literals -> rejected.
  const LambScalar frame_arm{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kFrameSlot, 0, 0},
       {Kind::kNull, 0},
       {Kind::kBinary, 0, 2, Op::kEquals},
       {Kind::kSelect, 4, 0}},
      {},
      {},
      {1, 3},
      {},
  };
  ASSERT_TRUE(frame_arm.Valid());
  const std::array<DiscriminantArmCandidate, 2> no_lits{{
      {.program = &frame_arm,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &int_arm0,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum},
  }};
  EXPECT_TRUE(TryExtractDiscriminantDispatchGroups(no_lits).empty());

  // INT64 discriminant succeeds (incl. frame_literals and OR arm).
  const LambScalar int_arm1{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kImm, 0},
       {Kind::kImm, 1},
       {Kind::kNull, 0},
       {Kind::kBinary, 0, 2, Op::kEquals},
       {Kind::kBinary, 0, 3, Op::kEquals},
       {Kind::kBinary, 5, 6, Op::kOr},
       {Kind::kSelect, 7, 0}},
      {},
      {},
      {1, 4},
      {20, 30},
  };
  ASSERT_TRUE(int_arm1.Valid());
  const std::array<DiscriminantArmCandidate, 2> int_cands{{
      {.program = &int_arm0,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &int_arm1,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum},
  }};
  const auto int_groups = TryExtractDiscriminantDispatchGroups(int_cands);
  ASSERT_EQ(int_groups.size(), 1U);
  EXPECT_EQ(int_groups[0].disc_type, VT::kInt64);
  const std::array<Value, 5> int_dict = {Value(int64_t{10}), Value(int64_t{20}),
                                         Value(int64_t{30}), Value(int64_t{99}),
                                         Value()};
  std::array<int16_t, 5> int_lut{};
  BuildDiscriminantDictLut(int_groups[0], int_dict, int_lut);
  EXPECT_EQ(int_lut[0], 0);
  EXPECT_EQ(int_lut[1], 1);
  EXPECT_EQ(int_lut[2], 1);
  EXPECT_EQ(int_lut[3], -1);
  EXPECT_EQ(int_lut[4], -1);

  // DATE discriminant succeeds.
  const LambScalar date_arm0{
      {{Kind::kInput, 0, 0, {}, VT::kDate},
       {Kind::kInput, 1, 0, {}, VT::kInt64},
       {Kind::kImm, 0, 0, {}, VT::kDate},
       {Kind::kNull, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 2, Op::kEquals},
       {Kind::kSelect, 4, 0}},
      {},
      {},
      {1, 3},
      {20000},
  };
  const LambScalar date_arm1{
      {{Kind::kInput, 0, 0, {}, VT::kDate},
       {Kind::kInput, 1, 0, {}, VT::kInt64},
       {Kind::kImm, 0, 0, {}, VT::kDate},
       {Kind::kNull, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 2, Op::kEquals},
       {Kind::kSelect, 4, 0}},
      {},
      {},
      {1, 3},
      {20001},
  };
  ASSERT_TRUE(date_arm0.Valid());
  ASSERT_TRUE(date_arm1.Valid());
  const std::array<DiscriminantArmCandidate, 2> date_cands{{
      {.program = &date_arm0,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum},
      {.program = &date_arm1,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum},
  }};
  const auto date_groups = TryExtractDiscriminantDispatchGroups(date_cands);
  ASSERT_EQ(date_groups.size(), 1U);
  EXPECT_EQ(date_groups[0].disc_type, VT::kDate);
  const std::array<Value, 3> date_dict = {Value::DateFromDays(20000),
                                          Value::DateFromDays(20001),
                                          Value::DateFromDays(20002)};
  std::array<int16_t, 3> date_lut{};
  BuildDiscriminantDictLut(date_groups[0], date_dict, date_lut);
  EXPECT_EQ(date_lut[0], 0);
  EXPECT_EQ(date_lut[1], 1);
  EXPECT_EQ(date_lut[2], -1);

  // Hash path (total_keys > 32) for INT64 and VARCHAR, plus kFrameSlot
  // literals.
  std::vector<LambScalar> many_int_progs;
  std::vector<DiscriminantArmCandidate> many_int_cands;
  many_int_progs.reserve(40);
  for (int64_t k = 0; k < 40; ++k) {
    many_int_progs.push_back(LambScalar{
        {{Kind::kInput, 0},
         {Kind::kInput, 1},
         {Kind::kImm, 0},
         {Kind::kNull, 0},
         {Kind::kBinary, 0, 2, Op::kEquals},
         {Kind::kSelect, 4, 0}},
        {},
        {},
        {1, 3},
        {k * 3},
    });
    ASSERT_TRUE(many_int_progs.back().Valid());
    many_int_cands.push_back(DiscriminantArmCandidate{
        .program = &many_int_progs.back(),
        .agg_index = static_cast<size_t>(k),
        .agg_kind = ConditionalAggKind::kSum,
    });
  }
  const auto many_int_groups =
      TryExtractDiscriminantDispatchGroups(many_int_cands);
  ASSERT_EQ(many_int_groups.size(), 1U);
  ASSERT_EQ(many_int_groups[0].arms.size(), 40U);
  std::vector<Value> many_int_dict = {Value(int64_t{0}), Value(int64_t{21}),
                                      Value(int64_t{117}), Value(int64_t{2}),
                                      Value()};
  std::array<int16_t, 5> many_int_lut{};
  BuildDiscriminantDictLut(many_int_groups[0], many_int_dict, many_int_lut);
  EXPECT_EQ(many_int_lut[0], 0);
  EXPECT_EQ(many_int_lut[1], 7);
  EXPECT_EQ(many_int_lut[2], 39);
  EXPECT_EQ(many_int_lut[3], -1);
  EXPECT_EQ(many_int_lut[4], -1);

  std::vector<LambScalar> many_str_progs;
  std::vector<std::vector<int64_t>> str_frames;
  std::vector<DiscriminantArmCandidate> many_str_cands;
  many_str_progs.reserve(36);
  str_frames.reserve(36);
  for (int i = 0; i < 36; ++i) {
    const std::string label = "Day_" + std::to_string(i);
    std::vector<int64_t> frame = {1, static_cast<int64_t>(label.size())};
    const auto packed = PackStrWords(label);
    frame.insert(frame.end(), packed.begin(), packed.end());
    str_frames.push_back(std::move(frame));
    many_str_progs.push_back(LambScalar{
        {{Kind::kInput, 0, 0, {}, VT::kVarChar},
         {Kind::kInput, 1, 0, {}, VT::kInt64},
         {Kind::kFrameSlot, 0, 0, {}, VT::kVarChar},
         {Kind::kNull, 0, 0, {}, VT::kInt64},
         {Kind::kBinary, 0, 2, Op::kEquals},
         {Kind::kSelect, 4, 0}},
        {},
        {},
        {1, 3},
        {},
    });
    ASSERT_TRUE(many_str_progs.back().Valid());
    many_str_cands.push_back(DiscriminantArmCandidate{
        .program = &many_str_progs.back(),
        .agg_index = static_cast<size_t>(i),
        .agg_kind = ConditionalAggKind::kSum,
        .collation = Collation::kCaseInsensitive,
        .frame_literals = str_frames.back(),
    });
  }
  const auto many_str_groups =
      TryExtractDiscriminantDispatchGroups(many_str_cands);
  ASSERT_EQ(many_str_groups.size(), 1U);
  ASSERT_EQ(many_str_groups[0].arms.size(), 36U);
  const std::array<Value, 4> many_str_dict = {
      Value(std::string("day_0")), Value(std::string("DAY_35")),
      Value(std::string("day_99")), Value()};
  std::array<int16_t, 4> many_str_lut{};
  BuildDiscriminantDictLut(many_str_groups[0], many_str_dict, many_str_lut);
  EXPECT_EQ(many_str_lut[0], 0);
  EXPECT_EQ(many_str_lut[1], 35);
  EXPECT_EQ(many_str_lut[2], -1);
  EXPECT_EQ(many_str_lut[3], -1);

  // kFrameSlot INT64 literal resolves cleanly when frame_literals is supplied.
  const std::array<int64_t, 1> lit_a = {42};
  const std::array<int64_t, 1> lit_b = {43};
  const std::array<DiscriminantArmCandidate, 2> frame_ok{{
      {.program = &frame_arm,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum,
       .frame_literals = lit_a},
      {.program = &frame_arm,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum,
       .frame_literals = lit_b},
  }};
  const auto frame_groups = TryExtractDiscriminantDispatchGroups(frame_ok);
  ASSERT_EQ(frame_groups.size(), 1U);
  EXPECT_EQ(frame_groups[0].arms[0].keys[0].int_val, 42);
  EXPECT_EQ(frame_groups[0].arms[1].keys[0].int_val, 43);

  // kSliceHeader8 derived descriptor (emitted for real SQL VARCHAR equality)
  // is accepted; other derived kinds remain rejected.
  LambScalar slice_hdr_arm{
      {Inst::MakeDerived(LambScalar::DerivedKind::kSliceHeader8, 0, 0,
                         VT::kVarChar),
       {Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kInput, 1, 0, {}, VT::kInt64},
       {Kind::kFrameSlot, 0, 0, {}, VT::kVarChar},
       {Kind::kNull, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 1, 3, Op::kEquals},
       {Kind::kSelect, 5, 0}},
      {},
      {},
      {2, 4},
      {},
  };
  ASSERT_TRUE(slice_hdr_arm.Valid());
  const std::array<int64_t, 2> sh_lit0 = {1, 0};
  const std::vector<int64_t> sh_lit1 = [] {
    std::vector<int64_t> f = {1, 3};
    const auto w = PackStrWords("Mon");
    f.insert(f.end(), w.begin(), w.end());
    return f;
  }();
  const std::array<DiscriminantArmCandidate, 2> sh_cands{{
      {.program = &slice_hdr_arm,
       .agg_index = 0,
       .agg_kind = ConditionalAggKind::kSum,
       .frame_literals = sh_lit0},
      {.program = &slice_hdr_arm,
       .agg_index = 1,
       .agg_kind = ConditionalAggKind::kSum,
       .frame_literals = sh_lit1},
  }};
  ASSERT_EQ(TryExtractDiscriminantDispatchGroups(sh_cands).size(), 1U);
}

}  // namespace
}  // namespace tinylamb
