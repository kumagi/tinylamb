/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/bytecode.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <optional>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#if defined(__AVX2__)
#include <immintrin.h>
#elif defined(__ARM_NEON)
#include <arm_neon.h>
#endif

#include "common/constants.hpp"
#include "common/encoder.hpp"
#include "common/exc_shim.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/math_utils.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"

namespace tinylamb {
using VT = ValueType;
using TT = TypeTag;
using BO = BinaryOperation;
using UO = UnaryOperation;
using Op = BytecodeOp;
using FE = BytecodeProgram::FastEval;
using SC = StatusCode;

namespace {

int64_t Utf8CodePointCount(std::string_view s) {
  int64_t count = 0;
  for (const char ch : s) {
    if ((static_cast<unsigned char>(ch) & 0xC0U) != 0x80U) {
      ++count;
    }
  }
  return count;
}

VT ValueTypeFor(const Type& type) {
  switch (type.GetType()) {
    case TT::kInteger:
    case TT::kBigInt:
      return VT::kInt64;
    case TT::kDouble:
      return VT::kDouble;
    case TT::kNumeric:
      return VT::kNumeric;
    case TT::kVarChar:
      return VT::kVarChar;
    case TT::kBytes:
      return VT::kBytes;
    case TT::kDate:
      return VT::kDate;
    case TT::kArray:
      return VT::kArray;
    default:
      return VT::kNull;
  }
}

VT NodeValueType(const Expression& expr, const Schema& schema) {
  return ValueTypeFor(expr->ResultType(schema));
}

ExpressionRuleSet MakeValueRules(const ExpressionRuleSet& base_rules) {
  ExpressionRuleSet rules = base_rules;
  rules.Remove("inner_join_not_null_inference");
  // Keep truthiness collapses and neutral-constant identities disabled in value
  // context to preserve AST bool normalization and mixed INT64<->DOUBLE types.
  for (const char* name :
       {"boolean_identity", "double_negation", "de_morgan",
        "xor_boolean_identity", "xor_to_or_and_not", "and_idempotent",
        "or_idempotent", "absorption_and", "absorption_or",
        "absorption_and_reversed", "absorption_or_reversed",
        "factor_or_common_and", "boolean_filter_pullup", "identity_add_zero",
        "identity_subtract_zero", "identity_multiply_one",
        "identity_divide_one"}) {
    rules.Remove(name);
  }
  return rules;
}

const ExpressionRuleSet& DefaultValueRules() {
  static const ExpressionRuleSet rules =
      MakeValueRules(ExpressionRuleSet::Default());
  return rules;
}

const ExpressionRuleSet& NotComparisonValueRules() {
  static const ExpressionRuleSet rules =
      MakeValueRules(NotComparisonFreeRules());
  return rules;
}

std::optional<Op> BinaryOpcode(VT type) {
  switch (type) {
    case VT::kInt64:
      return Op::kBinaryInt64;
    case VT::kDouble:
      return Op::kBinaryDouble;
    case VT::kVarChar:
      return Op::kBinaryVarchar;
    case VT::kDate:
      return Op::kBinaryDate;
    case VT::kNumeric:
      return Op::kBinaryNumeric;
    default:
      return std::nullopt;
  }
}

std::optional<int64_t> ExtractDatePartDays(int64_t days, uint16_t part) {
  if (days < kDateMinDays || kDateMaxDays < days) {
    return std::nullopt;
  }
  const std::chrono::year_month_day ymd{
      std::chrono::sys_days{std::chrono::days{static_cast<int>(days)}}};
  if (part == 0) {
    return static_cast<int64_t>(static_cast<int>(ymd.year()));
  }
  return static_cast<int64_t>(part == 1 ? static_cast<unsigned>(ymd.month())
                                        : static_cast<unsigned>(ymd.day()));
}

bool ParseTwoDigits(std::string_view sv, size_t pos, int* out) noexcept {
  const unsigned c0 = static_cast<unsigned char>(sv[pos]) - '0';
  const unsigned c1 = static_cast<unsigned char>(sv[pos + 1]) - '0';
  if (c0 > 9U || c1 > 9U) {
    return false;
  }
  *out = static_cast<int>((c0 * 10U) + c1);
  return true;
}

bool TryParseIsoTimestamp19(std::string_view sv, int* year, int* month,
                            int* day, int* hour, int* minute,
                            int* second) noexcept {
  if (sv.size() != 19 || sv[4] != '-' || sv[7] != '-' ||
      (sv[10] != ' ' && sv[10] != 'T' && sv[10] != 't') || sv[13] != ':' ||
      sv[16] != ':') {
    return false;
  }
  int y_hi = 0, y_lo = 0, mo = 0, d = 0, h = 0, mi = 0, s = 0;
  if (!ParseTwoDigits(sv, 0, &y_hi) || !ParseTwoDigits(sv, 2, &y_lo) ||
      !ParseTwoDigits(sv, 5, &mo) || !ParseTwoDigits(sv, 8, &d) ||
      !ParseTwoDigits(sv, 11, &h) || !ParseTwoDigits(sv, 14, &mi) ||
      !ParseTwoDigits(sv, 17, &s)) {
    return false;
  }
  const int y = (y_hi * 100) + y_lo;
  if (y < 1 || y > 9999 || mo < 1 || mo > 12 || d < 1 || h > 23 || mi > 59 ||
      s > 59) {
    return false;
  }
  static constexpr std::array<int, 12> kDays = {31, 28, 31, 30, 31, 30,
                                                31, 31, 30, 31, 30, 31};
  int max_d = kDays[static_cast<size_t>(mo - 1)];
  if (mo == 2 && ((y % 4 == 0 && y % 100 != 0) || (y % 400 == 0))) {
    max_d = 29;
  }
  if (d > max_d) {
    return false;
  }
  *year = y;
  *month = mo;
  *day = d;
  *hour = h;
  *minute = mi;
  *second = s;
  return true;
}

bool TryFastExtractIsoTimestampPart(std::string_view sv, uint16_t part,
                                    int64_t* out) noexcept {
  int y = 0, mo = 0, d = 0, h = 0, mi = 0, s = 0;
  if (!TryParseIsoTimestamp19(sv, &y, &mo, &d, &h, &mi, &s)) {
    return false;
  }
  switch (part) {
    case 0:
      *out = y;
      return true;
    case 1:
      *out = mo;
      return true;
    case 2:
      *out = d;
      return true;
    case 3:
      *out = h;
      return true;
    case 4:
      *out = mi;
      return true;
    case 5:
      *out = s;
      return true;
    default:
      return false;
  }
}

StatusOr<Value> TryExtractDatePart(const Value& value, uint16_t part) {
  if (value.IsNull()) {
    return Value();
  }
  if (value.type == VT::kVarChar && !value.IsInterval()) {
    int64_t fast = 0;
    if (part <= 5 &&
        TryFastExtractIsoTimestampPart(value.AsStringView(), part, &fast)) {
      return Value(fast);
    }
  }
  if (value.IsInterval() || value.type == VT::kVarChar || part >= 3) {
    static constexpr std::array<const char*, 6> kExtractNames = {
        "extract_year", "extract_month",  "extract_day",
        "extract_hour", "extract_minute", "extract_second",
    };
    return ExecuteFunction(
        part < kExtractNames.size() ? kExtractNames[part] : "extract_day",
        {value});
  }
  if (value.type != VT::kDate) {
    return StatusError(SC::kInvalidArgument, "EXTRACT requires DATE or STRING");
  }
  const auto res = ExtractDatePartDays(value.value.int_value, part);
  if (!res.has_value()) {
    return StatusError(SC::kInvalidArgument, "DATE value out of range");
  }
  return Value(*res);
}

StatusOr<Value> TryTimestampTrunc(const Value& value, uint16_t mode) {
  if (value.IsNull()) {
    return Value();
  }
  if (mode <= 3 && value.type == VT::kVarChar && !value.IsInterval() &&
      GetDefaultTimeZone() == "UTC") {
    const std::string_view sv = value.AsStringView();
    int y = 0, mo = 0, d = 0, h = 0, mi = 0, s = 0;
    if (TryParseIsoTimestamp19(sv, &y, &mo, &d, &h, &mi, &s)) {
      std::string out;
      out.reserve(22);
      out.assign(sv.data(), 19);
      out[10] = ' ';
      if (mode >= 1) {
        out[17] = '0';
        out[18] = '0';
      }
      if (mode >= 2) {
        out[14] = '0';
        out[15] = '0';
      }
      if (mode >= 3) {
        out[11] = '0';
        out[12] = '0';
      }
      out.append("+00", 3);
      return Value(std::move(out));
    }
  }
  static constexpr std::array<const char*, 4> kTruncUnits = {"second", "minute",
                                                             "hour", "day"};
  return ExecuteFunction("timestamp_trunc",
                         {value, Value(kTruncUnits[mode < 4 ? mode : 3])});
}

constexpr std::array<const char*, 5> kDisableEnvNames = {
    "TINYLAMB_DISABLE_SIMD_IN_RANGE", "TINYLAMB_DISABLE_RECIPROCAL_DIVMOD",
    "TINYLAMB_DISABLE_FILTER_ORDER",  "TINYLAMB_DISABLE_ROW_IN_MASK",
    "TINYLAMB_DISABLE_BYTECODE",
};

uint8_t CachedEnvDisableMask() noexcept {
  struct CacheState {
    std::atomic<uint64_t> env_gen{std::numeric_limits<uint64_t>::max()};
    std::atomic<uint8_t> mask{0};
  };
  static CacheState state;
  const uint64_t cur_gen = ::tinylamb::platform::EnvGeneration();
  if (state.env_gen.load(std::memory_order_acquire) != cur_gen) {
    uint8_t bits = 0;
    for (size_t i = 0; i < kDisableEnvNames.size(); ++i) {
      if (::tinylamb::platform::EnvTruthy(kDisableEnvNames[i])) {
        bits |= static_cast<uint8_t>(1U << i);
      }
    }
    state.mask.store(bits, std::memory_order_release);
    state.env_gen.store(cur_gen, std::memory_order_release);
  }
  return state.mask.load(std::memory_order_acquire);
}

bool EnvDisabled(const char* name) noexcept {
  const std::string_view sv(name);
  for (size_t i = 0; i < kDisableEnvNames.size(); ++i) {
    if (sv == kDisableEnvNames[i]) {
      return (CachedEnvDisableMask() & static_cast<uint8_t>(1U << i)) != 0;
    }
  }
  return ::tinylamb::platform::EnvTruthy(name);
}

bool ContainsCollateCall(const Expression& expr) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TT::kFunctionCallExp &&
      expr->AsFunctionCallExpression().FuncName() == "collate") {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr), ContainsCollateCall);
}

bool CaseInsensitiveContains(std::string_view hay, std::string_view needle) {
  return !std::ranges::search(hay, needle, [](char a, char b) {
            return std::tolower(static_cast<unsigned char>(a)) ==
                   std::tolower(static_cast<unsigned char>(b));
          }).empty();
}

bool ExprMayBeUnsigned(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema) {
  if (!expr) {
    return true;
  }
  switch (expr->Type()) {
    case TT::kColumnValue: {
      const int offset = schema.Offset(expr->AsColumnValue().GetColumnName());
      if (offset < 0) {
        return true;
      }
      const Column& col = schema.GetColumn(offset);
      return col.Type() != VT::kInt64 || col.IsUnsigned();
    }
    case TT::kConstantValue: {
      const Value& v = expr->AsConstantValue().GetValue();
      return !v.IsNull() && (v.type != VT::kInt64 || v.IsUnsigned());
    }
    case TT::kCastExp: {
      const CastExpression& cast = expr->AsCastExpression();
      return cast.TargetValueType() != VT::kInt64 ||
             CaseInsensitiveContains(cast.TargetTypeName(), "uint");
    }
    case TT::kUnaryExp:
    case TT::kBinaryExp:
    case TT::kFunctionCallExp:
      return std::ranges::any_of(
          ExpressionChildren(expr),
          [&](const Expression& ch) { return ExprMayBeUnsigned(ch, schema); });
    default:
      return true;
  }
}

Collation StaticCollationOf(const Expression& expr) {
  const Collation explicit_col = CollationOfExpression(expr);
  if (explicit_col != Collation::kNone || !expr ||
      expr->Type() != TT::kConstantValue) {
    return explicit_col;
  }
  return CollationOf(expr->AsConstantValue().GetValue().Collation());
}

bool HasStaticCollationConflict(const Expression& lhs, const Expression& rhs) {
  const Collation lcol = StaticCollationOf(lhs);
  const Collation rcol = StaticCollationOf(rhs);
  return lcol != Collation::kNone && rcol != Collation::kNone && lcol != rcol;
}

std::optional<Value> TryReadConstantValue(const Expression& expression) {
  if (!expression || expression->Type() != TT::kConstantValue) {
    return std::nullopt;
  }
  const ExpressionBase& expr_base = *expression;
  if (typeid(expr_base) == typeid(ConstantValue)) {
    return expression->AsConstantValue().GetValue();
  }
  const auto evaluated = expression->TryEvaluate(Row(), Schema());
  return evaluated.HasValue() ? std::optional<Value>(evaluated.Value())
                              : std::nullopt;
}

bool StaticMayBeInterval(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema) {
  if (!expr) {
    return false;
  }
  switch (expr->Type()) {
    case TT::kIntervalExp:
      return true;
    case TT::kColumnValue: {
      const int offset = schema.Offset(expr->AsColumnValue().GetColumnName());
      return offset >= 0 &&
             schema.GetColumn(static_cast<size_t>(offset)).IsInterval();
    }
    case TT::kConstantValue: {
      const auto value = TryReadConstantValue(expr);
      return !value.has_value() || value->IsInterval();
    }
    case TT::kCastExp: {
      const std::string& target = expr->AsCastExpression().TargetTypeName();
      return target.size() == 8 && CaseInsensitiveContains(target, "interval");
    }
    case TT::kFunctionCallExp: {
      const auto& call = expr->AsFunctionCallExpression();
      const std::string_view name = call.FuncName();
      if (name == "make_interval" || name == "justify_days" ||
          name == "justify_hours" || name == "justify_interval") {
        return true;
      }
      if (name == "coalesce" || name == "ifnull" || name == "if" ||
          name == "iferror" || name == "nullif") {
        return std::ranges::any_of(call.Args(), [&](const Expression& arg) {
          return StaticMayBeInterval(arg, schema);
        });
      }
      return false;
    }
    case TT::kBinaryExp:
    case TT::kCaseExp:
      return std::ranges::any_of(
          ExpressionChildren(expr),
          [&](const Expression& c) { return StaticMayBeInterval(c, schema); });
    default:
      return false;
  }
}

bool IsStaticallyBoolForOrdering(const Expression& node) {
  if (!node) {
    return false;
  }
  if (node->Type() == TT::kConstantValue) {
    const Value& v = node->AsConstantValue().GetValue();
    return v.IsNull() || (v.type == VT::kInt64 && !v.IsUnsigned() &&
                          (v.value.int_value == 0 || v.value.int_value == 1));
  }
  if (node->Type() == TT::kUnaryExp) {
    const UO u = node->AsUnaryExpression().Op();
    return u == UO::kNot || u == UO::kIsNull || u == UO::kIsNotNull ||
           u == UO::kIsTrue || u == UO::kIsNotTrue || u == UO::kIsFalse ||
           u == UO::kIsNotFalse;
  }
  if (node->Type() == TT::kBinaryExp) {
    const BO b = node->AsBinaryExpression().Op();
    return IsComparisonBinaryOp(b) || b == BO::kIsDistinctFrom ||
           b == BO::kIsNotDistinctFrom || b == BO::kAnd || b == BO::kOr ||
           b == BO::kXor;
  }
  return node->Type() == TT::kInExp ||
         (node->Type() == TT::kFunctionCallExp &&
          node->AsFunctionCallExpression().FuncName() == "regexp_contains");
}

bool IsNullLiteral(const Expression& e) {
  return e && e->Type() == TT::kConstantValue &&
         e->AsConstantValue().GetValue().IsNull();
}

// Lean proof: lean/TinylambOpt/FilterEvalOrder.lean (filter_eval_order_sound)
bool ErrorFreePred(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& sc, bool vol = true) {
  if (!expr) {
    return false;
  }
  auto rec = [&](const Expression& e) { return ErrorFreePred(e, sc, vol); };
  auto vt = [&](const Expression& e) { return NodeValueType(e, sc); };
  auto col_off = [&](const Expression& e) {
    return sc.Offset(e->AsColumnValue().GetColumnName());
  };
  switch (expr->Type()) {
    case TT::kColumnValue:
      return col_off(expr) >= 0;
    case TT::kConstantValue:
      return true;
    case TT::kUnaryExp: {
      const UnaryExpression& u = expr->AsUnaryExpression();
      if (u.Op() == UO::kIsNull || u.Op() == UO::kIsNotNull) {
        return rec(u.Child());
      }
      return u.Op() == UO::kNot && IsStaticallyBoolForOrdering(u.Child()) &&
             rec(u.Child());
    }
    case TT::kBinaryExp: {
      const BinaryExpression& b = expr->AsBinaryExpression();
      const BO op = b.Op();
      if (op == BO::kAnd || op == BO::kOr || op == BO::kXor) {
        return IsStaticallyBoolForOrdering(b.Left()) &&
               IsStaticallyBoolForOrdering(b.Right()) && rec(b.Left()) &&
               rec(b.Right());
      }
      if (op == BO::kLike || op == BO::kNotLike) {
        if (ContainsCollateCall(b.Left()) || ContainsCollateCall(b.Right()) ||
            !b.Left() || !b.Right() ||
            b.Right()->Type() != TT::kConstantValue ||
            vt(b.Left()) != VT::kVarChar || vt(b.Right()) != VT::kVarChar) {
          return false;
        }
        const Value& pat = b.Right()->AsConstantValue().GetValue();
        if (!pat.IsNull()) {
          if (pat.type != VT::kVarChar ||
              HasTrailingUnescapedBackslash(pat.value.varchar_value) ||
              HasStaticCollationConflict(b.Left(), b.Right())) {
            return false;
          }
          const bool l_cols = !b.Left()->TouchedColumns().empty();
          const Collation lc = StaticCollationOf(b.Left());
          const Collation rc = StaticCollationOf(b.Right());
          if ((l_cols && rc != Collation::kNone) ||
              (HasUnescapedLikeUnderscore(pat.value.varchar_value) &&
               (l_cols || lc != Collation::kNone || rc != Collation::kNone))) {
            return false;
          }
        }
        return rec(b.Left());
      }
      if (!IsComparisonBinaryOp(op) && op != BO::kIsDistinctFrom &&
          op != BO::kIsNotDistinctFrom) {
        return false;
      }
      if (!rec(b.Left()) || !rec(b.Right())) {
        return false;
      }
      if (IsNullLiteral(b.Left()) || IsNullLiteral(b.Right())) {
        return true;
      }
      const VT lt = vt(b.Left()), rt = vt(b.Right());
      if (lt == VT::kArray || rt == VT::kArray || lt == VT::kStruct ||
          rt == VT::kStruct || lt == VT::kNumeric || rt == VT::kNumeric ||
          lt == VT::kNull || rt == VT::kNull) {
        return false;
      }
      if (lt == VT::kVarChar && rt == VT::kVarChar &&
          (StaticMayBeInterval(b.Left(), sc) ||
           StaticMayBeInterval(b.Right(), sc) ||
           !b.Left()->TouchedColumns().empty() ||
           !b.Right()->TouchedColumns().empty() ||
           HasStaticCollationConflict(b.Left(), b.Right()))) {
        return false;
      }
      return lt == rt || ((lt == VT::kInt64 || lt == VT::kDouble) &&
                          (rt == VT::kInt64 || rt == VT::kDouble));
    }
    case TT::kInExp: {
      const InExpression& in = expr->AsInExpression();
      if (!rec(in.child_)) {
        return false;
      }
      const VT ct = vt(in.child_);
      if (ct == VT::kArray || ct == VT::kStruct || ct == VT::kNumeric ||
          (ct == VT::kNull && !IsNullLiteral(in.child_))) {
        return false;
      }
      for (const Expression& cand : in.list_) {
        if (!cand || cand->Type() != TT::kConstantValue) {
          return false;
        }
        const Value& cv = cand->AsConstantValue().GetValue();
        if (!cv.IsNull() && vt(cand) != ct) {
          return false;
        }
      }
      return ct != VT::kVarChar ||
             (!StaticMayBeInterval(in.child_, sc) &&
              in.child_->TouchedColumns().empty() &&
              std::ranges::none_of(in.list_, [&](const Expression& item) {
                return StaticMayBeInterval(item, sc) ||
                       HasStaticCollationConflict(in.child_, item);
              }));
    }
    case TT::kFunctionCallExp: {
      const auto& call = expr->AsFunctionCallExpression();
      if (call.FuncName() == "rand" && call.Args().empty()) {
        return vol;
      }
      return call.FuncName() == "regexp_contains" && call.Args().size() == 2 &&
             rec(call.Args()[0]) && call.Args()[1] &&
             call.Args()[1]->Type() == TT::kConstantValue &&
             call.Args()[1]->AsConstantValue().GetValue().IsNull();
    }
    default:
      return false;
  }
}

int PredicateOrderCost(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema, int* tie_col_out) {
  *tie_col_out = std::numeric_limits<int>::max();
  if (!expr) {
    return 100;
  }
  switch (expr->Type()) {
    case TT::kUnaryExp: {
      const UnaryExpression& u = expr->AsUnaryExpression();
      if (u.Op() == UO::kIsNull || u.Op() == UO::kIsNotNull) {
        if (u.Child() && u.Child()->Type() == TT::kColumnValue) {
          *tie_col_out =
              schema.Offset(u.Child()->AsColumnValue().GetColumnName());
        }
        return 1;
      }
      return PredicateOrderCost(u.Child(), schema, tie_col_out) + 1;
    }
    case TT::kBinaryExp: {
      const BinaryExpression& bin = expr->AsBinaryExpression();
      if (bin.Op() == BO::kLike || bin.Op() == BO::kNotLike) {
        return 25;
      }
      if (bin.Op() == BO::kOr) {
        int dl = 0, dr = 0;
        return std::min(55, PredicateOrderCost(bin.Left(), schema, &dl) +
                                PredicateOrderCost(bin.Right(), schema, &dr));
      }
      const VT lt = NodeValueType(bin.Left(), schema);
      const VT rt = NodeValueType(bin.Right(), schema);
      if (lt == VT::kInt64 || lt == VT::kDate || rt == VT::kInt64 ||
          rt == VT::kDate) {
        if (bin.Left()->Type() == TT::kColumnValue) {
          *tie_col_out =
              schema.Offset(bin.Left()->AsColumnValue().GetColumnName());
        } else if (bin.Right()->Type() == TT::kColumnValue) {
          *tie_col_out =
              schema.Offset(bin.Right()->AsColumnValue().GetColumnName());
        }
        return 2;
      }
      return (lt == VT::kDouble || rt == VT::kDouble) ? 3 : 6;
    }
    case TT::kInExp:
      return 8;
    case TT::kFunctionCallExp:
      return expr->AsFunctionCallExpression().FuncName() == "regexp_contains"
                 ? 60
                 : 30;
    default:
      return 10;
  }
}

void FlattenAndConjuncts(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::vector<Expression>* out) {
  if (expr && expr->Type() == TT::kBinaryExp &&
      expr->AsBinaryExpression().Op() == BO::kAnd) {
    FlattenAndConjuncts(expr->AsBinaryExpression().Left(), out);
    FlattenAndConjuncts(expr->AsBinaryExpression().Right(), out);
    return;
  }
  out->push_back(expr);
}

bool TryExtractInt64Bound(const Expression& expr, const Schema& schema,
                          uint16_t* col_out, VT* col_type_out,
                          int64_t* bound_out, bool* is_lower_out) {
  if (!expr || expr->Type() != TT::kBinaryExp) {
    return false;
  }
  const BinaryExpression& bin = expr->AsBinaryExpression();
  Expression col_expr, const_expr;
  BO op = bin.Op();
  if (bin.Left() && bin.Left()->Type() == TT::kColumnValue && bin.Right() &&
      bin.Right()->Type() == TT::kConstantValue) {
    col_expr = bin.Left();
    const_expr = bin.Right();
  } else if (bin.Left() && bin.Left()->Type() == TT::kConstantValue &&
             bin.Right() && bin.Right()->Type() == TT::kColumnValue) {
    col_expr = bin.Right();
    const_expr = bin.Left();
    if (op == BO::kLessThan) {
      op = BO::kGreaterThan;
    } else if (op == BO::kLessThanEquals) {
      op = BO::kGreaterThanEquals;
    } else if (op == BO::kGreaterThan) {
      op = BO::kLessThan;
    } else if (op == BO::kGreaterThanEquals) {
      op = BO::kLessThanEquals;
    } else {
      return false;
    }
  } else {
    return false;
  }
  const int offset = schema.Offset(col_expr->AsColumnValue().GetColumnName());
  if (offset < 0 ||
      std::cmp_greater(offset, std::numeric_limits<uint16_t>::max())) {
    return false;
  }
  const Column& col = schema.GetColumn(offset);
  if ((col.Type() != VT::kInt64 && col.Type() != VT::kDate) ||
      col.IsUnsigned()) {
    return false;
  }
  const Value& cv = const_expr->AsConstantValue().GetValue();
  if (cv.IsNull() || cv.IsUnsigned() || cv.type != col.Type()) {
    return false;
  }
  const int64_t val = cv.value.int_value;
  int64_t closed_bound = val;
  bool is_lower = false;
  switch (op) {
    case BO::kGreaterThanEquals:
      is_lower = true;
      break;
    case BO::kGreaterThan:
      if (val == std::numeric_limits<int64_t>::max()) {
        return false;
      }
      closed_bound = val + 1;
      is_lower = true;
      break;
    case BO::kLessThanEquals:
      break;
    case BO::kLessThan:
      if (val == std::numeric_limits<int64_t>::min()) {
        return false;
      }
      closed_bound = val - 1;
      break;
    default:
      return false;
  }
  *col_out = static_cast<uint16_t>(offset);
  *col_type_out = col.Type();
  *bound_out = closed_bound;
  *is_lower_out = is_lower;
  return true;
}

bool TryReadStructJsonFlagTruthy(const FunctionCallExpression& call,
                                 size_t flag_idx, bool* out) {
  const Expression& flag_arg = call.Args()[flag_idx];
  if (!flag_arg || flag_arg->Type() != TT::kConstantValue) {
    return false;
  }
  const Value& fv = flag_arg->AsConstantValue().GetValue();
  if (fv.IsNull()) {
    return false;
  }
  *out = fv.Truthy();
  return true;
}

bool TryParseRowInMaskConstInt(const Value& cv, size_t stride,
                               bool is_quoted_text,
                               std::optional<int64_t>* out) {
  if (cv.IsNull() || (stride == 3 && !is_quoted_text &&
                      cv.type == VT::kVarChar && cv.Collation() == 0 &&
                      !cv.IsInterval() && cv.value.varchar_value == "null")) {
    *out = std::nullopt;
    return true;
  }
  if (!is_quoted_text && cv.type == VT::kInt64 && !cv.IsUnsigned()) {
    *out = cv.value.int_value;
    return true;
  }
  return false;
}

bool TryExtractRowInMask(const InExpression& in, const Schema& sc,
                         std::vector<Expression>* fields,
                         RowInMaskSpec* spec_out) {
  if (!in.child_ || in.list_.empty() || in.list_.size() > 256 ||
      in.child_->Type() != TT::kFunctionCallExp) {
    return false;
  }
  const auto& call = in.child_->AsFunctionCallExpression();
  const size_t stride = StructJsonFieldWidth(call);
  if (stride == 0 || call.Args().size() < stride ||
      call.Args().size() % stride != 0) {
    return false;
  }
  const size_t k = call.Args().size() / stride;
  if (k == 0 || k > 64) {
    return false;
  }
  fields->clear();
  fields->reserve(k);
  for (size_t c = 0; c < k; ++c) {
    const Expression& name_arg = call.Args()[c * stride];
    if (!name_arg || name_arg->Type() != TT::kConstantValue) {
      return false;
    }
    bool quoted = false;
    if (stride == 3 &&
        (!TryReadStructJsonFlagTruthy(call, (c * stride) + 2, &quoted) ||
         quoted)) {
      return false;
    }
    Expression fe = call.Args()[(c * stride) + 1];
    if (!fe) {
      return false;
    }
    if (fe->Type() == TT::kConstantValue) {
      std::optional<int64_t> parsed;
      if (!TryParseRowInMaskConstInt(fe->AsConstantValue().GetValue(), stride,
                                     false, &parsed)) {
        return false;
      }
      fields->push_back(parsed.has_value() ? fe : ConstantValueExp(Value()));
      continue;
    }
    if (NodeValueType(fe, sc) != VT::kInt64 || ExprMayBeUnsigned(fe, sc) ||
        ContainsCollateCall(fe)) {
      return false;
    }
    fields->push_back(std::move(fe));
  }

  std::vector<std::vector<std::optional<int64_t>>> cands;
  cands.reserve(in.list_.size());
  std::vector<std::optional<int64_t>> row;
  for (const Expression& item : in.list_) {
    if (!item) {
      return false;
    }
    if (item->Type() == TT::kConstantValue) {
      const Value& cv = item->AsConstantValue().GetValue();
      if (cv.IsNull()) {
        cands.emplace_back(k, std::nullopt);
        continue;
      }
      if (cv.type != VT::kStruct || cv.StructFields().size() != k) {
        return false;
      }
      row.assign(k, std::nullopt);
      for (size_t c = 0; c < k; ++c) {
        if (!TryParseRowInMaskConstInt(cv.StructFields()[c].second, 2, false,
                                       &row[c])) {
          return false;
        }
      }
      cands.push_back(row);
      continue;
    }
    if (item->Type() == TT::kFunctionCallExp &&
        item->AsFunctionCallExpression().FuncName() == "__struct_json__") {
      const auto& cc = item->AsFunctionCallExpression();
      const size_t cs = StructJsonFieldWidth(cc);
      if (cs == 0 || cc.Args().size() != k * cs) {
        return false;
      }
      row.assign(k, std::nullopt);
      for (size_t c = 0; c < k; ++c) {
        const Expression& na = cc.Args()[c * cs];
        const Expression& va = cc.Args()[(c * cs) + 1];
        if (!na || na->Type() != TT::kConstantValue || !va ||
            va->Type() != TT::kConstantValue) {
          return false;
        }
        bool quoted = false;
        if (cs == 3 &&
            !TryReadStructJsonFlagTruthy(cc, (c * cs) + 2, &quoted)) {
          return false;
        }
        if (!TryParseRowInMaskConstInt(va->AsConstantValue().GetValue(), cs,
                                       quoted, &row[c])) {
          return false;
        }
      }
      cands.push_back(row);
      continue;
    }
    return false;
  }

  spec_out->num_fields = static_cast<uint32_t>(k);
  spec_out->chunks.clear();
  for (size_t off = 0; off < cands.size(); off += 64) {
    const size_t cnt = std::min<size_t>(64, cands.size() - off);
    RowInMaskSpec::Chunk chunk;
    chunk.count = static_cast<uint32_t>(cnt);
    chunk.enabled =
        (cnt == 64) ? ~uint64_t{0} : ((uint64_t{1} << cnt) - uint64_t{1});
    chunk.columns.resize(k);
    for (size_t s = 0; s < cnt; ++s) {
      const uint64_t bit = uint64_t{1} << s;
      for (size_t c = 0; c < k; ++c) {
        if (const auto& cand = cands[off + s][c]; cand.has_value()) {
          chunk.columns[c].non_null_mask |= bit;
          chunk.columns[c].values[s] = *cand;
        } else {
          chunk.columns[c].null_mask |= bit;
        }
      }
    }
    spec_out->chunks.push_back(std::move(chunk));
  }
  return true;
}

void EmitOp(BytecodeProgram* p, Op op, uint16_t operand = 0, BO bin = BO::kAdd,
            UO un = UO::kNot) {
  p->AddInstruction(
      {.opcode = op, .operand = operand, .binary = bin, .unary = un});
}

template <typename AddFn>
bool EmitSpec(BytecodeProgram* p, Op op, AddFn&& add_fn) {
  uint16_t idx = 0;
  if (!add_fn(&idx)) {
    return false;
  }
  EmitOp(p, op, idx);
  return true;
}

bool EmitConstantValue(Value val, BytecodeProgram* program) {
  return EmitSpec(program, Op::kLoadConstant, [&](uint16_t* idx) {
    return program->AddConstant(std::move(val), idx);
  });
}

void PatchJumpsToHere(std::span<const size_t> jump_indices,
                      BytecodeProgram* program) {
  const auto target = static_cast<int32_t>(program->Size());
  for (const size_t idx : jump_indices) {
    program->SetJumpTarget(idx, target - static_cast<int32_t>(idx));
  }
}

std::optional<Op> PromotedBinaryOpcode(VT lhs, VT rhs) noexcept {
  if (lhs == VT::kDouble || rhs == VT::kDouble) {
    lhs = VT::kDouble;
  } else if (lhs == VT::kNumeric || rhs == VT::kNumeric) {
    lhs = VT::kNumeric;
  }
  return BinaryOpcode(lhs);
}

bool EmitNumericPromotionCast(bool target_is_double, BytecodeProgram* program) {
  return EmitSpec(program, Op::kCast, [&](uint16_t* idx) {
    return program->AddCast(target_is_double
                                ? CastSpec{.target_type_name = "FLOAT64",
                                           .target_value_type = VT::kDouble,
                                           .return_null_on_error = false}
                                : CastSpec{.target_type_name = "NUMERIC",
                                           .target_value_type = VT::kNumeric,
                                           .return_null_on_error = false},
                            idx);
  });
}

bool IsUntypedNullLiteral(const Expression& expr, TT tag) {
  return tag == TT::kInvalid && expr->Type() == TT::kConstantValue &&
         expr->AsConstantValue().GetValue().IsNull();
}

bool IsSafeLeafForCasePromotion(const Expression& branch, const Schema& schema,
                                bool date_only, bool target_is_double) {
  const TT tag = branch->ResultType(schema).GetType();
  if (date_only) {
    return tag == TT::kDate || IsUntypedNullLiteral(branch, tag);
  }
  return tag == TT::kInteger || tag == TT::kBigInt || tag == TT::kNumeric ||
         (target_is_double && tag == TT::kDouble) ||
         IsUntypedNullLiteral(branch, tag);
}

// NOLINTNEXTLINE(misc-no-recursion)
bool CaseTreeBranchesSafe(const Expression& branch, const Schema& schema,
                          bool date_only, bool target_is_double) {
  if (!branch) {
    return true;
  }
  if (branch->Type() == TT::kCaseExp) {
    const auto& inner = branch->AsCaseExpression();
    return std::ranges::all_of(inner.when_clauses_,
                               [&](const auto& w) {
                                 return CaseTreeBranchesSafe(w.second, schema,
                                                             date_only,
                                                             target_is_double);
                               }) &&
           CaseTreeBranchesSafe(inner.else_clause_, schema, date_only,
                                target_is_double);
  }
  return IsSafeLeafForCasePromotion(branch, schema, date_only,
                                    target_is_double);
}

bool IsTimezoneSensitiveCastType(std::string_view target_type_name,
                                 std::string* upper_out) {
  upper_out->clear();
  upper_out->reserve(target_type_name.size());
  for (char c : target_type_name) {
    upper_out->push_back(
        static_cast<char>(std::toupper(static_cast<unsigned char>(c))));
  }
  const bool is_compound_temporal =
      (upper_out->starts_with("STRUCT") || upper_out->starts_with("ARRAY")) &&
      (upper_out->find("TIMESTAMP") != std::string::npos ||
       upper_out->find("DATETIME") != std::string::npos ||
       upper_out->find("TIME") != std::string::npos ||
       upper_out->find("DATE") != std::string::npos);
  return *upper_out == "TIMESTAMP" || *upper_out == "DATETIME" ||
         *upper_out == "TIME" || is_compound_temporal;
}

bool CompileNode(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema,
    BytecodeProgram* program);

bool TryCompileConstDivMod(const Expression& lhs, const Expression& rhs,
                           Op opcode, const Schema& schema,
                           BytecodeProgram* program, bool* handled) {
  *handled = false;
  if (EnvDisabled("TINYLAMB_DISABLE_RECIPROCAL_DIVMOD") || !lhs || !rhs ||
      rhs->Type() != TT::kConstantValue ||
      NodeValueType(lhs, schema) != VT::kInt64 ||
      ExprMayBeUnsigned(lhs, schema)) {
    return false;
  }
  const Value& dv = rhs->AsConstantValue().GetValue();
  if (dv.IsNull() || dv.IsUnsigned() || dv.type != VT::kInt64 ||
      dv.value.int_value == 0 || dv.value.int_value == 1 ||
      dv.value.int_value == -1) {
    return false;
  }
  *handled = true;
  if (!CompileNode(lhs, schema, program)) {
    return false;
  }
  return EmitSpec(program, opcode, [&](uint16_t* idx) {
    return program->AddReciprocal(
        ReciprocalDivModSpec::FromDivisor(dv.value.int_value), idx);
  });
}

bool BuildStringSetSpec(const std::vector<Expression>& list,
                        StringSetSpec* spec_out) {
  StringSetSpec spec;
  spec.non_empty = true;
  std::vector<std::string_view> views;
  views.reserve(list.size());
  size_t total_bytes = 0;
  for (const Expression& item : list) {
    if (!item || item->Type() != TT::kConstantValue) {
      return false;
    }
    const Value& v = item->AsConstantValue().GetValue();
    if (v.IsNull()) {
      spec.has_null = true;
      continue;
    }
    if (v.type != VT::kVarChar || v.Collation() != 0 || v.IsInterval()) {
      return false;
    }
    const std::string_view sv = v.value.varchar_value;
    if ((sv.size() >= 2 && sv.front() == '{' && sv.back() == '}') ||
        LooksLikeTimestampText(sv)) {
      return false;
    }
    views.push_back(sv);
    total_bytes += sv.size();
  }
  if (total_bytes > (uint32_t{1} << 28U)) {
    return false;
  }
  if (!views.empty()) {
    uint32_t cap = 4;
    while (cap < views.size() * 2U) {
      cap <<= 1U;
    }
    spec.table.resize(cap);
    spec.mask = cap - 1U;
    spec.arena.reserve(total_bytes);
    for (const std::string_view sv : views) {
      const uint64_t h = StringSetSpec::HashView(sv);
      uint32_t pos = static_cast<uint32_t>(h) & spec.mask;
      bool exists = false;
      while (spec.table[pos].offset != std::numeric_limits<uint32_t>::max()) {
        const StringSetSpec::Slot& s = spec.table[pos];
        if (s.hash == h && s.len == sv.size() &&
            (sv.empty() || std::memcmp(spec.arena.data() + s.offset, sv.data(),
                                       sv.size()) == 0)) {
          exists = true;
          break;
        }
        pos = (pos + 1U) & spec.mask;
      }
      if (!exists) {
        const auto off = static_cast<uint32_t>(spec.arena.size());
        spec.arena.append(sv.data(), sv.size());
        spec.table[pos] = {
            .hash = h, .offset = off, .len = static_cast<uint32_t>(sv.size())};
      }
    }
  }
  *spec_out = std::move(spec);
  return true;
}

bool CompileAndChain(const Expression& expr, const Schema& sc,
                     BytecodeProgram* p) {
  std::vector<Expression> conjs;
  FlattenAndConjuncts(expr, &conjs);
  if (!EnvDisabled("TINYLAMB_DISABLE_FILTER_ORDER") && conjs.size() >= 2 &&
      std::ranges::all_of(conjs, [&](const Expression& c) {
        return ErrorFreePred(c, sc, /*vol=*/false);
      })) {
    struct Ranked {
      int cost, tie;
      size_t idx;
      Expression expr;
    };
    std::vector<Ranked> ranked;
    ranked.reserve(conjs.size());
    for (size_t i = 0; i < conjs.size(); ++i) {
      int tie = std::numeric_limits<int>::max();
      ranked.push_back(
          {PredicateOrderCost(conjs[i], sc, &tie), tie, i, conjs[i]});
    }
    std::stable_sort(ranked.begin(), ranked.end(),
                     [](const Ranked& a, const Ranked& b) {
                       return std::tie(a.cost, a.tie, a.idx) <
                              std::tie(b.cost, b.tie, b.idx);
                     });
    for (size_t i = 0; i < conjs.size(); ++i) {
      conjs[i] = std::move(ranked[i].expr);
    }
  }
  struct AndItem {
    bool is_range{false};
    uint16_t col{0}, spec{0};
    Expression expr;
  };
  std::vector<AndItem> items;
  items.reserve(conjs.size());
  const bool en_range = !EnvDisabled("TINYLAMB_DISABLE_SIMD_IN_RANGE");
  for (size_t i = 0; i < conjs.size();) {
    uint16_t c1 = 0, c2 = 0;
    VT t1 = VT::kNull, t2 = VT::kNull;
    int64_t b1 = 0, b2 = 0;
    bool l1 = false, l2 = false;
    if (en_range && i + 1 < conjs.size() &&
        TryExtractInt64Bound(conjs[i], sc, &c1, &t1, &b1, &l1) &&
        TryExtractInt64Bound(conjs[i + 1], sc, &c2, &t2, &b2, &l2) &&
        c1 == c2 && t1 == t2 && l1 != l2) {
      const int64_t lo = l1 ? b1 : b2, hi = l1 ? b2 : b1;
      if (lo <= hi) {
        uint16_t sidx = 0;
        if (!p->AddInt64Range({.lo = lo, .hi = hi, .expected_type = t1},
                              &sidx)) {
          return false;
        }
        items.push_back({true, c1, sidx, {}});
        i += 2;
        continue;
      }
    }
    items.push_back({false, 0, 0, conjs[i++]});
  }
  auto emit_item = [&](const AndItem& it) {
    if (it.is_range) {
      EmitOp(p, Op::kLoadColumn, it.col);
      EmitOp(p, Op::kInt64InRange, it.spec);
      return true;
    }
    return CompileNode(it.expr, sc, p);
  };
  if (items.size() == 1) {
    return emit_item(items[0]);
  }
  std::vector<size_t> jumps;
  jumps.reserve(items.size());
  for (size_t k = 0; k < items.size(); ++k) {
    if (!emit_item(items[k])) {
      return false;
    }
    if (k != 0) {
      EmitOp(p, Op::kBinaryInt64, 0, BO::kAnd);
    }
    if (k + 1 < items.size()) {
      jumps.push_back(p->Size());
      EmitOp(p, Op::kJumpIfFalse, 1);
    }
  }
  PatchJumpsToHere(jumps, p);
  return true;
}

bool CompileBinaryExp(const BinaryExpression& bin, const Expression& expr,
                      const Schema& sc, BytecodeProgram* p) {
  const BO op = bin.Op();
  if (op == BO::kAnd) {
    return CompileAndChain(expr, sc, p);
  }
  if (op == BO::kOr) {
    if (!CompileNode(bin.Left(), sc, p)) {
      return false;
    }
    const size_t j = p->Size();
    EmitOp(p, Op::kJumpIfTrue, 1);
    if (!CompileNode(bin.Right(), sc, p)) {
      return false;
    }
    EmitOp(p, Op::kBinaryInt64, 0, BO::kOr);
    PatchJumpsToHere(std::array{j}, p);
    return true;
  }
  if (op == BO::kModulo) {
    bool handled = false;
    const bool ok = TryCompileConstDivMod(bin.Left(), bin.Right(),
                                          Op::kModInt64Const, sc, p, &handled);
    if (handled) {
      return ok;
    }
  }
  if (!CompileNode(bin.Left(), sc, p) || !CompileNode(bin.Right(), sc, p)) {
    return false;
  }
  const VT lt = NodeValueType(bin.Left(), sc),
           rt = NodeValueType(bin.Right(), sc);
  if ((op == BO::kLike || op == BO::kNotLike) &&
      (lt != VT::kVarChar || rt != VT::kVarChar)) {
    return false;
  }
  const bool arith = op == BO::kAdd || op == BO::kSubtract ||
                     op == BO::kMultiply || op == BO::kDivide ||
                     op == BO::kModulo;
  if (arith && (lt == VT::kVarChar || rt == VT::kVarChar || lt == VT::kNull ||
                rt == VT::kNull)) {
    return false;
  }
  const std::optional<Op> opcode = PromotedBinaryOpcode(lt, rt);
  if (!opcode.has_value()) {
    return false;
  }
  const uint16_t operand =
      (*opcode == Op::kBinaryVarchar && IsComparisonBinaryOp(op))
          ? EncodeBinaryCollationOverride(bin.Left().get(), bin.Right().get(),
                                          sc)
          : 0;
  EmitOp(p, *opcode, operand, op);
  return true;
}

bool CompileInExp(const InExpression& in, const Schema& sc,
                  BytecodeProgram* p) {
  if (!in.child_) {
    return false;
  }
  if (in.list_.empty()) {
    if (!CompileNode(in.child_, sc, p)) {
      return false;
    }
    EmitOp(p, Op::kPop);
    return EmitConstantValue(Value(false), p);
  }
  if (!EnvDisabled("TINYLAMB_DISABLE_ROW_IN_MASK")) {
    std::vector<Expression> fields;
    RowInMaskSpec row_spec;
    if (TryExtractRowInMask(in, sc, &fields, &row_spec)) {
      for (const Expression& fe : fields) {
        if (!CompileNode(fe, sc, p)) {
          return false;
        }
      }
      return EmitSpec(p, Op::kRowInMask, [&](uint16_t* idx) {
        return p->AddRowInMask(std::move(row_spec), idx);
      });
    }
  }
  const VT ct = NodeValueType(in.child_, sc);
  const bool uncollated = StaticCollationOf(in.child_) == Collation::kNone &&
                          !StaticMayBeInterval(in.child_, sc);
  if (ct == VT::kVarChar && uncollated) {
    StringSetSpec spec;
    if (BuildStringSetSpec(in.list_, &spec)) {
      return CompileNode(in.child_, sc, p) &&
             EmitSpec(p, Op::kInStringSet, [&](uint16_t* idx) {
               return p->AddStringSet(std::move(spec), idx);
             });
    }
  }
  if (ct == VT::kInt64 && uncollated && !ExprMayBeUnsigned(in.child_, sc)) {
    const auto& iset = in.CompiledSetPtr();
    if (iset && iset->ValidForSize(in.list_.size()) &&
        iset->domain_type == VT::kInt64 &&
        (iset->kind == CompiledInConstantSet::Kind::kIntBitset ||
         iset->kind == CompiledInConstantSet::Kind::kIntHash)) {
      return CompileNode(in.child_, sc, p) &&
             EmitSpec(p, Op::kInInt64Set,
                      [&](uint16_t* idx) { return p->AddIntSet(iset, idx); });
    }
  }
  auto is_num_or_date = [&](const Expression& op) {
    if (!op) {
      return false;
    }
    const VT t = NodeValueType(op, sc);
    return t == VT::kInt64 || t == VT::kDouble || t == VT::kNumeric ||
           t == VT::kDate;
  };
  if (!is_num_or_date(in.child_) ||
      !std::ranges::all_of(in.list_, is_num_or_date) ||
      !CompileNode(in.child_, sc, p)) {
    return false;
  }
  std::vector<size_t> jumps;
  jumps.reserve(in.list_.size());
  for (size_t i = 0; i < in.list_.size(); ++i) {
    const std::optional<Op> op =
        PromotedBinaryOpcode(ct, NodeValueType(in.list_[i], sc));
    if (!op.has_value()) {
      return false;
    }
    if (i != 0) {
      jumps.push_back(p->Size());
      EmitOp(p, Op::kJumpIfTrue);
    }
    EmitOp(p, Op::kDup, static_cast<uint16_t>(i != 0));
    if (!CompileNode(in.list_[i], sc, p)) {
      return false;
    }
    EmitOp(p, *op, 0, BO::kEquals);
    if (i != 0) {
      EmitOp(p, Op::kBinaryInt64, 0, BO::kOr);
    }
  }
  PatchJumpsToHere(jumps, p);
  EmitOp(p, Op::kPop, 1);
  return true;
}

bool CompileCaseExp(const CaseExpression& ce, const Schema& sc,
                    BytecodeProgram* p) {
  if (ce.when_clauses_.empty()) {
    return false;
  }
  std::vector<size_t> then_j, ends;
  then_j.reserve(ce.when_clauses_.size());
  ends.reserve(ce.when_clauses_.size() + 1);
  for (const auto& w : ce.when_clauses_) {
    if (!w.first || !w.second || !CompileNode(w.first, sc, p)) {
      return false;
    }
    then_j.push_back(p->Size());
    EmitOp(p, Op::kJumpIfTrue);
    EmitOp(p, Op::kPop);
  }
  if (ce.else_clause_ != nullptr) {
    if (!CompileNode(ce.else_clause_, sc, p)) {
      return false;
    }
  } else if (!EmitConstantValue(Value(), p)) {
    return false;
  }
  ends.push_back(p->Size());
  EmitOp(p, Op::kJump);
  for (size_t i = 0; i < ce.when_clauses_.size(); ++i) {
    PatchJumpsToHere(std::array{then_j[i]}, p);
    EmitOp(p, Op::kPop);
    if (!CompileNode(ce.when_clauses_[i].second, sc, p)) {
      return false;
    }
    ends.push_back(p->Size());
    EmitOp(p, Op::kJump);
  }
  PatchJumpsToHere(ends, p);
  const TT res_tag = ce.ResultType(sc).GetType();
  const bool chk_d = (res_tag == TT::kDate);
  const bool chk_p = (res_tag == TT::kDouble || res_tag == TT::kNumeric);
  if (chk_d || chk_p) {
    const bool dbl = (res_tag == TT::kDouble);
    const bool safe = std::ranges::all_of(ce.when_clauses_,
                                          [&](const auto& w) {
                                            return CaseTreeBranchesSafe(
                                                w.second, sc, chk_d, dbl);
                                          }) &&
                      CaseTreeBranchesSafe(ce.else_clause_, sc, chk_d, dbl);
    if (!safe || (chk_p && !EmitNumericPromotionCast(dbl, p))) {
      return false;
    }
  }
  return true;
}

bool CompileUnaryExp(const UnaryExpression& unary, const Schema& schema,
                     BytecodeProgram* program) {
  if (!CompileNode(unary.Child(), schema, program)) {
    return false;
  }
  switch (unary.Op()) {
    case UO::kIsNull:
    case UO::kIsNotNull:
    case UO::kIsTrue:
    case UO::kIsNotTrue:
    case UO::kIsFalse:
    case UO::kIsNotFalse:
      EmitOp(program, Op::kUnaryInt64, 0, BO::kAdd, unary.Op());
      return true;
    default:
      break;
  }
  const VT ot = NodeValueType(unary.Child(), schema);
  if (ot != VT::kInt64 && ot != VT::kDouble && ot != VT::kNumeric) {
    return false;
  }
  const Op op = ot == VT::kDouble ? Op::kUnaryDouble
                                  : (ot == VT::kNumeric ? Op::kUnaryNumeric
                                                        : Op::kUnaryInt64);
  EmitOp(program, op, 0, BO::kAdd, unary.Op());
  return true;
}

bool CompileFunctionCallExp(const FunctionCallExpression& call,
                            const Schema& schema, BytecodeProgram* program) {
  struct UnaryBuiltin {
    constexpr UnaryBuiltin(std::string_view n, Op o, uint16_t a)
        : name(n), op(o), operand(a) {}
    std::string_view name;
    Op op;
    uint16_t operand;
  };
  static constexpr std::array<UnaryBuiltin, 12> kUnaryBuiltins{{
      {"byte_length", Op::kByteLength, 0},
      {"octet_length", Op::kByteLength, 0},
      {"length", Op::kCharLength, 0},
      {"char_length", Op::kCharLength, 0},
      {"character_length", Op::kCharLength, 0},
      {"abs", Op::kAbs, 0},
      {"extract_year", Op::kExtractDatePart, 0},
      {"extract_month", Op::kExtractDatePart, 1},
      {"extract_day", Op::kExtractDatePart, 2},
      {"extract_hour", Op::kExtractDatePart, 3},
      {"extract_minute", Op::kExtractDatePart, 4},
      {"extract_second", Op::kExtractDatePart, 5},
  }};
  const std::string_view name = call.FuncName();
  for (const auto& entry : kUnaryBuiltins) {
    if (name == entry.name) {
      if (call.Args().size() != 1 ||
          !CompileNode(call.Args()[0], schema, program)) {
        return false;
      }
      EmitOp(program, entry.op, entry.operand);
      return true;
    }
  }
  if (name == "timestamp_trunc" && call.Args().size() == 2 && call.Args()[0] &&
      call.Args()[1]) {
    const std::optional<Value> unit_const =
        TryReadConstantValue(call.Args()[1]);
    if (unit_const.has_value() && !unit_const->IsNull() &&
        unit_const->type == VT::kVarChar) {
      std::string unit(unit_const->AsStringView());
      for (char& ch : unit) {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
      }
      uint16_t mode = 99;
      if (unit == "second") {
        mode = 0;
      } else if (unit == "minute") {
        mode = 1;
      } else if (unit == "hour") {
        mode = 2;
      } else if (unit == "day") {
        mode = 3;
      }
      if (mode <= 3 && CompileNode(call.Args()[0], schema, program)) {
        EmitOp(program, Op::kTimestampTrunc, mode);
        return true;
      }
    }
  }
  if ((name == "div" || name == "mod") && call.Args().size() == 2) {
    bool handled = false;
    const bool ok = TryCompileConstDivMod(
        call.Args()[0], call.Args()[1],
        name == "div" ? Op::kDivInt64Const : Op::kModInt64Const, schema,
        program, &handled);
    if (handled) {
      return ok;
    }
  }
  if (name == "round" || name == "trunc" || name == "truncate") {
    const size_t arity = call.Args().size();
    if ((arity != 1 && arity != 2) || !call.Args()[0] ||
        (arity == 2 && !call.Args()[1])) {
      return false;
    }
    const Expression& val_arg = call.Args()[0];
    const VT arg_type = NodeValueType(val_arg, schema);
    const std::optional<Value> val_const = TryReadConstantValue(val_arg);
    if (val_const.has_value() && val_const->IsUnsigned()) {
      return false;
    }
    const bool is_null_lit =
        arg_type == VT::kNull && val_const.has_value() && val_const->IsNull();
    if (arg_type != VT::kDouble &&
        (arg_type != VT::kInt64 || ExprMayBeUnsigned(val_arg, schema)) &&
        !is_null_lit) {
      return false;
    }
    int64_t digits = 0;
    bool digits_is_null = false;
    if (arity == 2) {
      const std::optional<Value> dv = TryReadConstantValue(call.Args()[1]);
      if (!dv.has_value()) {
        return false;
      }
      if (dv->IsNull()) {
        digits_is_null = true;
      } else if (dv->type != VT::kInt64 || dv->IsUnsigned()) {
        return false;
      } else {
        digits = dv->value.int_value;
      }
    }
    if (!CompileNode(val_arg, schema, program)) {
      return false;
    }
    if (digits_is_null) {
      EmitOp(program, Op::kPop);
      return EmitConstantValue(Value(), program);
    }
    const RoundSpec::Mode mode =
        name == "trunc" ? RoundSpec::Mode::kTrunc
                        : (name == "truncate" ? RoundSpec::Mode::kTruncate
                                              : RoundSpec::Mode::kRound);
    return EmitSpec(program, Op::kRound, [&](uint16_t* idx) {
      return program->AddRound({.digits = digits, .mode = mode}, idx);
    });
  }
  if (name == "substr" || name == "substring") {
    if ((call.Args().size() != 2 && call.Args().size() != 3) ||
        !call.Args()[0] ||
        NodeValueType(call.Args()[0], schema) != VT::kVarChar) {
      return false;
    }
    for (size_t i = 1; i < call.Args().size(); ++i) {
      if (!call.Args()[i] ||
          NodeValueType(call.Args()[i], schema) != VT::kInt64) {
        return false;
      }
    }
    for (const Expression& arg : call.Args()) {
      if (!CompileNode(arg, schema, program)) {
        return false;
      }
    }
    program->MarkHasSubstr();
    EmitOp(program, Op::kSubstr, static_cast<uint16_t>(call.Args().size()));
    return true;
  }
  if (name == "coalesce" || name == "ifnull") {
    if (call.Args().empty() || (name == "ifnull" && call.Args().size() != 2)) {
      return false;
    }
    std::vector<size_t> exits;
    exits.reserve(call.Args().size());
    for (size_t i = 0; i < call.Args().size(); ++i) {
      if (!CompileNode(call.Args()[i], schema, program)) {
        return false;
      }
      if (i + 1 != call.Args().size()) {
        exits.push_back(program->Size());
        EmitOp(program, Op::kJumpIfNotNull);
        EmitOp(program, Op::kPop);
      }
    }
    PatchJumpsToHere(exits, program);
    const auto common = call.CoalesceType(schema);
    if (!common.HasValue()) {
      return false;
    }
    if (common.Value() == TT::kDouble || common.Value() == TT::kNumeric) {
      const bool target_is_double = (common.Value() == TT::kDouble);
      for (const auto& arg : call.Args()) {
        if (!IsSafeLeafForCasePromotion(arg, schema, /*date_only=*/false,
                                        target_is_double)) {
          return false;
        }
      }
      return EmitNumericPromotionCast(target_is_double, program);
    }
    return true;
  }
  return false;
}

bool CompileCastExp(const CastExpression& cast, const Schema& schema,
                    BytecodeProgram* program) {
  std::string upper_target;
  const Expression& child = cast.Child();
  const bool tz_sensitive =
      IsTimezoneSensitiveCastType(cast.TargetTypeName(), &upper_target) ||
      (upper_target == "DATE" &&
       (!child || child->Type() != TT::kConstantValue ||
        (!child->AsConstantValue().GetValue().IsNull() &&
         child->AsConstantValue().GetValue().type != VT::kDate &&
         child->AsConstantValue().GetValue().type != VT::kInt64 &&
         (child->AsConstantValue().GetValue().type != VT::kVarChar ||
          child->AsConstantValue().GetValue().value.varchar_value.size() >
              10))));
  if (!tz_sensitive && child && child->Type() == TT::kConstantValue) {
    StatusOr<Value> folded = cast.TryCast(child->AsConstantValue().GetValue());
    if (folded.HasValue()) {
      return EmitConstantValue(folded.MoveValue(), program);
    }
  }
  if (!child || !CompileNode(child, schema, program)) {
    return false;
  }
  if (cast.TargetValueType() == VT::kDouble &&
      (upper_target == "FLOAT64" || upper_target == "DOUBLE") &&
      !program->Instructions().empty()) {
    const BytecodeInstruction& last = program->Instructions().back();
    if (last.opcode == Op::kBinaryDouble &&
        (last.binary == BO::kAdd || last.binary == BO::kSubtract ||
         last.binary == BO::kMultiply || last.binary == BO::kDivide)) {
      return true;
    }
  }
  return EmitSpec(program, Op::kCast, [&](uint16_t* idx) {
    return program->AddCast({.target_type_name = cast.TargetTypeName(),
                             .target_value_type = cast.TargetValueType(),
                             .return_null_on_error = cast.ReturnNullOnError()},
                            idx);
  });
}

bool CompileNode(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema,
    BytecodeProgram* program) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TT::kColumnValue: {
      const int offset =
          schema.Offset(expression->AsColumnValue().GetColumnName());
      if (offset < 0 ||
          std::cmp_greater(offset, std::numeric_limits<uint16_t>::max())) {
        return false;
      }
      EmitOp(program, Op::kLoadColumn, static_cast<uint16_t>(offset));
      return true;
    }
    case TT::kConstantValue: {
      const std::optional<Value> constant = TryReadConstantValue(expression);
      return constant.has_value() && EmitConstantValue(*constant, program);
    }
    case TT::kBinaryExp:
      return CompileBinaryExp(expression->AsBinaryExpression(), expression,
                              schema, program);
    case TT::kInExp:
      return CompileInExp(expression->AsInExpression(), schema, program);
    case TT::kCaseExp:
      return CompileCaseExp(expression->AsCaseExpression(), schema, program);
    case TT::kUnaryExp:
      return CompileUnaryExp(expression->AsUnaryExpression(), schema, program);
    case TT::kFunctionCallExp:
      return CompileFunctionCallExp(expression->AsFunctionCallExpression(),
                                    schema, program);
    case TT::kCastExp:
      return CompileCastExp(expression->AsCastExpression(), schema, program);
    default:
      return false;
  }
}

}  // namespace

bool AuditIsErrorFreePredicateForOrdering(const Expression& expr,
                                          const Schema& schema) {
  return ErrorFreePred(expr, schema);
}

namespace {

StatusOr<Value> TryAbsValue(const Value& value) {
  if (value.IsNull()) {
    return Value();
  }
  if (value.type == VT::kInt64) {
    if (value.IsUnsigned()) {
      return value;
    }
    if (value.value.int_value == std::numeric_limits<int64_t>::min()) {
      return StatusError(SC::kIsInfinity, "integer overflow in ABS");
    }
    return Value(std::abs(value.value.int_value));
  }
  if (value.type == VT::kDouble) {
    return Value(std::fabs(value.value.double_value));
  }
  if (value.type == VT::kNumeric) {
    ASSIGN_OR_RETURN(Numeric128, abs_val, value.AsNumeric().Abs());
    return Value::Numeric(abs_val);
  }
  return StatusError(SC::kInvalidArgument, "ABS requires numeric argument");
}

const char* RoundFunctionName(RoundSpec::Mode mode) noexcept {
  constexpr std::array<const char*, 3> kNames{"round", "trunc", "truncate"};
  return kNames[static_cast<size_t>(mode)];
}

const char* RoundOverflowMessage(RoundSpec::Mode mode) noexcept {
  constexpr std::array<const char*, 3> kMsgs{
      "Floating point overflow in function: ROUND",
      "Floating point overflow in function: trunc",
      "Floating point overflow in function: truncate"};
  return kMsgs[static_cast<size_t>(mode)];
}

StatusOr<Value> TryEvalRoundCanonical(const Value& value,
                                      const RoundSpec& spec) {
  if (value.IsNull()) {
    return Value();
  }
  const bool trunc = spec.mode != RoundSpec::Mode::kRound;
  if (value.type == VT::kDouble) {
    const auto r =
        ScaleRoundDouble(value.value.double_value, spec.digits, trunc);
    if (!r.has_value()) {
      return StatusError(SC::kIsInfinity, RoundOverflowMessage(spec.mode));
    }
    return Value(*r);
  }
  if (value.type == VT::kInt64 && !value.IsUnsigned()) {
    int64_t r = 0;
    if (!TryRoundSignedInt64(value.value.int_value, spec.digits, trunc, &r)) {
      return StatusError(SC::kIsInfinity, "integer overflow in ROUND");
    }
    return Value(r);
  }
  return ExecuteFunction(RoundFunctionName(spec.mode),
                         {value, Value(spec.digits)});
}

bool IsAllAsciiFast(std::string_view s) noexcept {
  const auto* p = reinterpret_cast<const unsigned char*>(s.data());
  size_t i = 0;
  const size_t n = s.size();
  while (i + 8 <= n) {
    uint64_t word = 0;
    std::memcpy(&word, p + i, sizeof(word));
    if ((word & 0x8080808080808080ULL) != 0) {
      return false;
    }
    i += 8;
  }
  for (; i < n; ++i) {
    if ((p[i] & 0x80U) != 0) {
      return false;
    }
  }
  return true;
}

size_t ResolveOneBasedSubstrStart(int64_t start, size_t total) noexcept {
  int64_t actual = 0;
  if (start > 0) {
    actual = start - 1;
  } else if (start < 0) {
    const uint64_t neg_mag = uint64_t{0} - static_cast<uint64_t>(start);
    actual = neg_mag >= total ? 0 : static_cast<int64_t>(total - neg_mag);
  }
  actual = std::max<int64_t>(actual, 0);
  return std::cmp_greater_equal(actual, total) ? total
                                               : static_cast<size_t>(actual);
}

StatusOr<std::string_view> TryEvalSubstrView(std::string_view input,
                                             int64_t start,
                                             std::optional<int64_t> opt_len,
                                             bool byte_mode = false) {
  if (opt_len.has_value()) {
    if (*opt_len < 0) {
      return StatusError(SC::kInvalidArgument,
                         "SUBSTR length cannot be negative");
    }
    if (*opt_len == 0) {
      return std::string_view{};
    }
  }
  if (byte_mode || IsAllAsciiFast(input)) [[likely]] {
    const size_t ustart = ResolveOneBasedSubstrStart(start, input.size());
    if (ustart >= input.size()) {
      return std::string_view{};
    }
    const size_t rem = input.size() - ustart;
    const size_t take = opt_len.has_value()
                            ? std::min(rem, static_cast<size_t>(*opt_len))
                            : rem;
    return input.substr(ustart, take);
  }
  const auto total_cps = static_cast<size_t>(Utf8CodePointCount(input));
  const size_t cp_begin = ResolveOneBasedSubstrStart(start, total_cps);
  if (cp_begin >= total_cps) {
    return std::string_view{};
  }
  const size_t max_take =
      opt_len.has_value() ? static_cast<size_t>(*opt_len) : total_cps;
  const size_t cp_end =
      max_take >= total_cps - cp_begin ? total_cps : cp_begin + max_take;
  size_t cur_cp = 0, byte_begin = input.size(), byte_end = input.size();
  for (size_t i = 0; i < input.size(); ++i) {
    if ((static_cast<unsigned char>(input[i]) & 0xC0U) == 0x80U) {
      continue;
    }
    if (cur_cp == cp_begin) {
      byte_begin = i;
    }
    if (cur_cp == cp_end) {
      byte_end = i;
      break;
    }
    ++cur_cp;
  }
  return byte_begin > byte_end
             ? std::string_view{}
             : input.substr(byte_begin, byte_end - byte_begin);
}

StatusOr<Value> TryEvalTextLength(const Value& child, bool utf8_chars) {
  if (child.IsNull()) {
    return Value();
  }
  auto measure = [utf8_chars](std::string_view s) {
    return Value(utf8_chars ? Utf8CodePointCount(s)
                            : static_cast<int64_t>(s.size()));
  };
  if (child.type == VT::kBytes) {
    return Value(static_cast<int64_t>(child.value.varchar_value.size()));
  }
  if (child.type == VT::kVarChar) {
    return measure(child.value.varchar_value);
  }
  if (child.type == VT::kDate) {
    ASSIGN_OR_RETURN(std::string, formatted,
                     TryFormatDateDays(child.DateDays()));
    return measure(formatted);
  }
  return measure(child.AsString());
}

StatusOr<Value> TryEvalSubstrCanonical(const Value& str_v, const Value& start_v,
                                       const Value* len_v) {
  if (str_v.IsNull() || start_v.IsNull() ||
      (len_v != nullptr && len_v->IsNull())) {
    return Value();
  }
  if ((str_v.type != VT::kVarChar && str_v.type != VT::kBytes) ||
      start_v.type != VT::kInt64 ||
      (len_v != nullptr && len_v->type != VT::kInt64)) {
    return StatusError(SC::kInvalidArgument, "SUBSTR argument type mismatch");
  }
  const std::optional<int64_t> opt_len =
      len_v != nullptr
          ? std::optional<int64_t>(
                len_v->IsUnsigned()
                    ? SaturatingUnsignedToInt64(
                          static_cast<uint64_t>(len_v->value.int_value))
                    : len_v->value.int_value)
          : std::nullopt;
  const bool is_bytes = str_v.type == VT::kBytes;
  ASSIGN_OR_RETURN(
      std::string_view, sliced,
      TryEvalSubstrView(str_v.value.varchar_value, start_v.value.int_value,
                        opt_len, is_bytes));
  return is_bytes ? Value::Bytes(std::string(sliced))
                  : Value(std::string(sliced));
}

StatusOr<Value> TryEvalInStringSetCanonical(const Value& child,
                                            const StringSetSpec& spec) {
  if (!spec.non_empty) {
    return Value(false);
  }
  if (child.IsNull()) {
    return Value();
  }
  if (spec.table.empty()) {
    return spec.has_null ? Value() : Value(false);
  }
  if (child.type != VT::kVarChar || child.IsInterval()) {
    return StatusError(SC::kInvalidArgument, "IN string-set operand mismatch");
  }
  if (child.Collation() != 0) {
    for (const auto& slot : spec.table) {
      if (slot.offset == std::numeric_limits<uint32_t>::max()) {
        continue;
      }
      const Value cand(std::string(spec.arena.data() + slot.offset, slot.len));
      ASSIGN_OR_RETURN(Value, match,
                       TryEvaluateBinary(BO::kEquals, child, cand));
      if (!match.IsNull() && match.Truthy()) {
        return Value(true);
      }
    }
    return spec.has_null ? Value() : Value(false);
  }
  return spec.Contains(child.value.varchar_value)
             ? Value(true)
             : (spec.has_null ? Value() : Value(false));
}

StatusOr<Value> TryEvalInInt64SetCanonical(const Value& child,
                                           const CompiledInConstantSet& spec) {
  if (std::optional<Value> hit = spec.Probe(child); hit.has_value()) {
    return std::move(*hit);
  }
  return spec.LinearFallbackForIntSet(child);
}

StatusOr<Value> TryEvalInt64InRangeCanonical(const Value& child,
                                             const Int64RangeSpec& spec) {
  if (child.IsNull()) {
    return Value();
  }
  if (child.type != spec.expected_type || child.IsUnsigned()) {
    return StatusError(SC::kInvalidArgument,
                       "int64 range operand type mismatch");
  }
  return Value(spec.Contains(child.value.int_value));
}

StatusOr<Value> TryEvalReciprocalDivModCanonical(
    const Value& child, const ReciprocalDivModSpec& spec, bool is_div) {
  if (child.IsNull()) {
    return Value();
  }
  if (child.type != VT::kInt64) {
    return StatusError(SC::kInvalidArgument,
                       "reciprocal div/mod operand type mismatch");
  }
  if (child.IsUnsigned()) {
    return child.TryArithmetic(Value(spec.divisor),
                               is_div ? BO::kDivide : BO::kModulo);
  }
  return Value(is_div ? spec.Div(child.value.int_value)
                      : spec.Mod(child.value.int_value));
}

template <typename IsNullFn, typename BitsFn>
inline int8_t EvalRowInMaskBitset(const RowInMaskSpec& spec, IsNullFn is_null,
                                  BitsFn bits) noexcept {
  const uint32_t k = spec.num_fields;
  uint64_t any_sure = 0, any_possible = 0;
  for (const RowInMaskSpec::Chunk& chunk : spec.chunks) {
    uint64_t sure = chunk.enabled, possible = chunk.enabled;
    for (uint32_t c = 0; c < k; ++c) {
      const RowInMaskSpec::Column& col = chunk.columns[c];
      if (is_null(c)) {
        sure = 0;
      } else {
        const int64_t xv = bits(c);
        uint64_t eq = 0;
        for (uint32_t i = 0; i < chunk.count; ++i) {
          eq |= static_cast<uint64_t>(col.values[i] == xv) << i;
        }
        eq &= col.non_null_mask;
        sure &= eq;
        possible &= (col.null_mask | eq);
        if (possible == 0) {
          break;
        }
      }
    }
    any_sure |= sure;
    any_possible |= possible;
    if (any_sure != 0) {
      break;
    }
  }
  return static_cast<int8_t>(any_sure != 0 ? 1 : (any_possible != 0 ? -1 : 0));
}

StatusOr<Value> TryEvalRowInMaskCanonical(std::span<const Value> fields,
                                          const RowInMaskSpec& spec) {
  const uint32_t k = spec.num_fields;
  if (k == 0 || fields.size() != k) {
    return StatusError(SC::kCorrupt, "invalid RowInMask arity");
  }
  const bool all_int = std::ranges::all_of(fields, [](const Value& v) {
    return v.IsNull() || (v.type == VT::kInt64 && !v.IsUnsigned());
  });
  if (all_int) {
    const int8_t res = EvalRowInMaskBitset(
        spec, [&](uint32_t c) { return fields[c].IsNull(); },
        [&](uint32_t c) { return fields[c].value.int_value; });
    return res < 0 ? Value() : Value(res != 0);
  }
  std::vector<std::pair<std::string, Value>> lhs_fields, rhs_fields(k);
  lhs_fields.reserve(k);
  for (uint32_t c = 0; c < k; ++c) {
    std::string name = "f" + std::to_string(c + 1);
    lhs_fields.emplace_back(name, fields[c]);
    rhs_fields[c].first = std::move(name);
  }
  const Value lhs = Value::Struct(std::move(lhs_fields));
  bool saw_null = false;
  for (const RowInMaskSpec::Chunk& chunk : spec.chunks) {
    for (uint32_t i = 0; i < chunk.count; ++i) {
      const uint64_t bit = uint64_t{1} << i;
      for (uint32_t c = 0; c < k; ++c) {
        rhs_fields[c].second = ((chunk.columns[c].non_null_mask & bit) != 0)
                                   ? Value(chunk.columns[c].values[i])
                                   : Value();
      }
      ASSIGN_OR_RETURN(
          Value, eq,
          TryEvaluateBinary(BO::kEquals, lhs, Value::Struct(rhs_fields)));
      if (eq.IsNull()) {
        saw_null = true;
      } else if (eq.Truthy()) {
        return Value(true);
      }
    }
  }
  return saw_null ? Value() : Value(false);
}

bool FastOpcode(Op opcode) {
  return opcode != Op::kByteLength && opcode != Op::kCharLength &&
         opcode != Op::kUnaryNumeric && opcode != Op::kBinaryNumeric;
}

bool ProgramIsFastInterpretable(const BytecodeProgram& program) {
  return !program.Instructions().empty() &&
         std::ranges::all_of(
             program.Instructions(), [&](const BytecodeInstruction& ins) {
               if (!FastOpcode(ins.opcode)) {
                 return false;
               }
               if (ins.opcode == Op::kRound &&
                   ins.operand >= program.Rounds().size()) {
                 return false;
               }
               if (ins.opcode == Op::kCast) {
                 const auto& cs = program.Casts()[ins.operand];
                 const VT vt = cs.target_value_type;
                 if ((vt != VT::kInt64 && vt != VT::kDouble &&
                      vt != VT::kDate) ||
                     AsciiToUpper(cs.target_type_name).starts_with("UINT")) {
                   return false;
                 }
               }
               if (ins.opcode == Op::kInInt64Set &&
                   (ins.operand >= program.IntSets().size() ||
                    !program.IntSets()[ins.operand])) {
                 return false;
               }
               if (ins.opcode == Op::kLoadConstant) {
                 const Value& c = program.Constants()[ins.operand];
                 if (c.IsUnsigned() || c.IsJson() || c.IsInterval() ||
                     c.IsVector() ||
                     (c.type == VT::kVarChar && c.Collation() != 0) ||
                     (c.type != VT::kNull && c.type != VT::kInt64 &&
                      c.type != VT::kDouble && c.type != VT::kDate &&
                      c.type != VT::kVarChar)) {
                   return false;
                 }
               }
               return true;
             });
}

}  // namespace

namespace {

bool IsCacheableFunctionName(std::string_view name) {
  return name == "coalesce" || name == "ifnull" || name == "byte_length" ||
         name == "octet_length" || name == "length" || name == "char_length" ||
         name == "character_length" || name == "abs" || name == "round" ||
         name == "trunc" || name == "truncate" || name == "substr" ||
         name == "substring" || name == "__struct_json__";
}

bool EncodeCompileTree(const Expression& expression, Encoder* encoder,
                       size_t* nodes, size_t depth = 0) {
  if (++*nodes > 2048 || depth > 128) {
    return false;
  }
  *encoder << static_cast<bool>(expression);
  if (!expression) {
    return true;
  }
  *encoder << static_cast<uint32_t>(expression->Type());
  const auto child = [&](const Expression& value) {
    return EncodeCompileTree(value, encoder, nodes, depth + 1);
  };
  switch (expression->Type()) {
    case TT::kColumnValue:
      *encoder << expression->AsColumnValue().GetColumnName();
      return true;
    case TT::kConstantValue: {
      const Value& value = expression->AsConstantValue().GetValue();
      if (value.type == VT::kArray || value.type == VT::kStruct ||
          ((value.type == VT::kVarChar || value.type == VT::kBytes) &&
           value.value.varchar_value.size() > 16384)) {
        return false;
      }
      const ExpressionBase& expr_base = *expression;
      if (typeid(expr_base) != typeid(ConstantValue)) {
        const auto evaluated = expression->TryEvaluate(Row(), Schema());
        if (!evaluated.HasValue() || evaluated.Value().type != value.type ||
            evaluated.Value().Collation() != value.Collation()) {
          return false;
        }
        const auto encoded = TryEncode(evaluated.Value());
        if (!encoded.HasValue() || encoded.Value() != Encode(value)) {
          return false;
        }
      }
      *encoder
          << value << value.Collation()
          << static_cast<uint8_t>(expression->AsConstantValue().GetTextDomain())
          << static_cast<uint8_t>(expression->AsConstantValue().GetCivilKind());
      return true;
    }
    case TT::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      *encoder << static_cast<uint32_t>(binary.Op());
      return child(binary.Left()) && child(binary.Right());
    }
    case TT::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      *encoder << static_cast<uint32_t>(unary.Op());
      return child(unary.Child());
    }
    case TT::kInExp: {
      const auto& in = expression->AsInExpression();
      *encoder << static_cast<uint64_t>(in.list_.size());
      return child(in.child_) && std::ranges::all_of(in.list_, child);
    }
    case TT::kCaseExp: {
      const auto& conditional = expression->AsCaseExpression();
      *encoder << conditional.IsFromIf()
               << static_cast<uint64_t>(conditional.when_clauses_.size());
      for (const auto& clause : conditional.when_clauses_) {
        if (!child(clause.first) || !child(clause.second)) {
          return false;
        }
      }
      return child(conditional.else_clause_);
    }
    case TT::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      if (!IsCacheableFunctionName(call.FuncName())) {
        return false;
      }
      *encoder << call.FuncName() << static_cast<uint64_t>(call.Args().size());
      return std::ranges::all_of(call.Args(), child);
    }
    case TT::kCastExp: {
      const auto& cast = expression->AsCastExpression();
      std::string upper_target;
      if (IsTimezoneSensitiveCastType(cast.TargetTypeName(), &upper_target)) {
        return false;
      }
      if (upper_target == "DATE" && cast.Child() &&
          cast.Child()->Type() == TT::kConstantValue &&
          cast.Child()->AsConstantValue().GetValue().type == VT::kVarChar &&
          cast.Child()
                  ->AsConstantValue()
                  .GetValue()
                  .value.varchar_value.size() > 10) {
        return false;
      }
      *encoder << cast.TargetTypeName() << cast.ReturnNullOnError();
      return child(cast.Child());
    }
    default:
      return false;
  }
}

template <typename T>
size_t VecCapBytes(const std::vector<T>& v) noexcept {
  return v.capacity() * sizeof(T);
}

size_t EstimateBytecodeProgramBytes(
    const std::string& key, const std::optional<BytecodeProgram>& value) {
  size_t result = key.capacity() + 128;
  if (!value) {
    return result;
  }
  result += VecCapBytes(value->Instructions()) +
            VecCapBytes(value->Constants()) + VecCapBytes(value->Casts()) +
            VecCapBytes(value->StringSets()) + VecCapBytes(value->IntSets()) +
            VecCapBytes(value->Int64Ranges()) +
            VecCapBytes(value->Reciprocals()) +
            VecCapBytes(value->RowInMasks()) + VecCapBytes(value->Rounds());
  for (const Value& c : value->Constants()) {
    if (c.type == VT::kVarChar || c.type == VT::kBytes) {
      result += (2 * c.value.varchar_value.size()) + 32;
    }
  }
  for (const CastSpec& cast : value->Casts()) {
    result += cast.target_type_name.capacity();
  }
  for (const StringSetSpec& set : value->StringSets()) {
    result += set.arena.capacity() + VecCapBytes(set.table);
  }
  for (const auto& int_set : value->IntSets()) {
    if (int_set) {
      result += int_set->EstimatedBytes();
    }
  }
  for (const RowInMaskSpec& mask : value->RowInMasks()) {
    result += VecCapBytes(mask.chunks);
    for (const RowInMaskSpec::Chunk& chunk : mask.chunks) {
      result += VecCapBytes(chunk.columns);
    }
  }
  return result;
}

bool BatchCoalesceTypesSafe(  // NOLINT(misc-no-recursion)
    const Expression& node, const Schema& schema) {
  if (!node) {
    return true;
  }
  if (node->Type() == TT::kFunctionCallExp) {
    const auto& call = node->AsFunctionCallExpression();
    if (call.FuncName() == "coalesce" || call.FuncName() == "ifnull") {
      VT common = VT::kNull;
      for (const auto& arg : call.Args()) {
        if (!arg) {
          return false;
        }
        const VT type = NodeValueType(arg, schema);
        if (type == VT::kNull) {
          if (arg->Type() != TT::kConstantValue ||
              !arg->AsConstantValue().GetValue().IsNull()) {
            return false;
          }
          continue;
        }
        // CompileFunctionCallExp validates every arm and emits a shared
        // FLOAT64 cast after the jumps. NUMERIC casts can change scale, so
        // retain the uniform-type requirement for those results.
        if (common != VT::kNull && common != type &&
            NodeValueType(node, schema) != VT::kDouble) {
          return false;
        }
        common = type;
      }
    }
  }
  return std::ranges::all_of(ExpressionChildren(node), [&](const auto& child) {
    return BatchCoalesceTypesSafe(child, schema);
  });
}

}  // namespace

bool StringSetSpec::Contains(std::string_view sv) const noexcept {
  if (mask >= table.size()) {
    return false;
  }
  const uint64_t h = HashView(sv);
  uint32_t pos = static_cast<uint32_t>(h) & mask;
  for (size_t probes = 0; probes < table.size(); ++probes) {
    const Slot& s = table[pos];
    if (s.offset == std::numeric_limits<uint32_t>::max()) {
      return false;
    }
    if (s.hash == h && s.len == sv.size() && s.offset <= arena.size() &&
        s.len <= arena.size() - s.offset &&
        std::string_view(arena).substr(s.offset, s.len) == sv) {
      return true;
    }
    pos = (pos + 1U) & mask;
  }
  return false;
}

std::optional<std::string> ScalarExpressionCacheKey(
    const std::vector<Expression>& expressions, const Schema& schema) {
  std::string key;
  key.reserve(512);
  Encoder encoder(key);
  encoder << schema << GetDefaultTimeZone()
          << static_cast<uint64_t>(expressions.size());
  size_t nodes = 0;
  try {
    for (const auto& expression : expressions) {
      if (!EncodeCompileTree(expression, &encoder, &nodes)) {
        return std::nullopt;
      }
    }
  } catch (...) {
    return std::nullopt;
  }
  if (encoder.GetStatus() != Status::kSuccess || key.size() > 16384) {
    return std::nullopt;
  }
  return key;
}

Expression FreezeScalarBindings(const Expression& expression) {
  if (!expression) {
    return nullptr;
  }
  if (expression->Type() == TT::kConstantValue) {
    if (const std::optional<Value> constant = TryReadConstantValue(expression);
        constant.has_value()) {
      return ConstantValueExp(*constant);
    }
    return expression;
  }
  auto children = ExpressionChildren(expression);
  if (children.empty()) {
    return expression;
  }
  for (auto& child : children) {
    child = FreezeScalarBindings(child);
  }
  return WithExpressionChildren(expression, std::move(children));
}

std::optional<BytecodeProgram> BytecodeCompiler::CompileRowCached(
    const Expression& expression, const Schema& schema, Context context) {
  if (!expression) {
    return std::nullopt;
  }
  std::string key;
  key.reserve(512);
  Encoder encoder(key);
  encoder << static_cast<uint8_t>(context) << BytecodeOptToggleBits()
          << GetDefaultTimeZone() << schema;
  size_t nodes = 0;
  try {
    if (!EncodeCompileTree(expression, &encoder, &nodes)) {
      return Compile(expression, schema, context);
    }
  } catch (...) {
    return Compile(expression, schema, context);
  }
  if (encoder.GetStatus() != Status::kSuccess || key.size() > 16384) {
    return Compile(expression, schema, context);
  }
  struct CacheEntry {
    std::optional<BytecodeProgram> program;
    size_t bytes;
  };
  struct Cache {
    size_t bytes{0};
    std::unordered_map<std::string, CacheEntry> entries;
  };
  static thread_local Cache cache;
  if (auto found = cache.entries.find(key); found != cache.entries.end()) {
    return found->second.program;
  }
  auto program = Compile(expression, schema, context);
  if (!program && (expression->Type() == TT::kCaseExp ||
                   expression->Type() == TT::kFunctionCallExp)) {
    BytecodeProgram dynamic;
    try {
      if (CompileNode(expression, schema, &dynamic)) {
        dynamic.SetResultType(VT::kNull);
        dynamic.SetFastInterpretable(ProgramIsFastInterpretable(dynamic));
        program = std::move(dynamic);
      }
    } catch (...) {
      program = std::nullopt;
    }
  }
  const size_t bytes = EstimateBytecodeProgramBytes(key, program);
  constexpr size_t kLimit = size_t{2} * 1024 * 1024;
  if (bytes > kLimit) {
    return program;
  }
  while (!cache.entries.empty() &&
         (cache.entries.size() >= 256 || cache.bytes > kLimit - bytes)) {
    const auto victim = cache.entries.begin();
    cache.bytes -= victim->second.bytes;
    cache.entries.erase(victim);
  }
  cache.entries.emplace(std::move(key),
                        CacheEntry{.program = program, .bytes = bytes});
  cache.bytes += bytes;
  return program;
}

std::optional<BytecodeProgram> BytecodeCompiler::Compile(
    const Expression& expression, const Schema& schema, Context context) {
  (void)context;
  try {
    const ExpressionRuleSet& rules =
        ContainsNotOfOrderedDoubleComparison(expression, schema)
            ? NotComparisonValueRules()
            : DefaultValueRules();
    ExpressionRewriter rewriter(rules);
    rewriter.set_schema(&schema);
    StatusOr<Expression> folded_or = rewriter.TryRewrite(expression);
    if (!folded_or.HasValue()) {
      return std::nullopt;
    }
    const Expression folded = folded_or.MoveValue();
    BytecodeProgram program;
    if (!folded || !CompileNode(folded, schema, &program) ||
        !BatchCoalesceTypesSafe(folded, schema)) {
      return std::nullopt;
    }
    const VT result_type = NodeValueType(folded, schema);
    if (result_type == VT::kNull) {
      return std::nullopt;
    }
    program.SetResultType(result_type);
    program.SetFastInterpretable(ProgramIsFastInterpretable(program));
    return program;
  } catch (const std::exception&) {
    return std::nullopt;
  }
}

namespace {

inline bool IsAddSubMul(BO bop) noexcept {
  return bop == BO::kAdd || bop == BO::kSubtract || bop == BO::kMultiply;
}

inline bool IsArithOp(BO bop) noexcept {
  return IsAddSubMul(bop) || bop == BO::kDivide;
}

inline bool IsOrderedComparisonOp(BO bop) noexcept {
  switch (bop) {
    case BO::kEquals:
    case BO::kNotEquals:
    case BO::kLessThan:
    case BO::kLessThanEquals:
    case BO::kGreaterThan:
    case BO::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

template <typename Fn>
inline bool DispatchCmp(BO bop, Fn&& fn) noexcept {
  switch (bop) {
    case BO::kEquals:
      fn([](const auto& l, const auto& r) noexcept { return l == r; });
      return true;
    case BO::kNotEquals:
      fn([](const auto& l, const auto& r) noexcept { return l != r; });
      return true;
    case BO::kLessThan:
      fn([](const auto& l, const auto& r) noexcept { return l < r; });
      return true;
    case BO::kLessThanEquals:
      fn([](const auto& l, const auto& r) noexcept { return l <= r; });
      return true;
    case BO::kGreaterThan:
      fn([](const auto& l, const auto& r) noexcept { return l > r; });
      return true;
    case BO::kGreaterThanEquals:
      fn([](const auto& l, const auto& r) noexcept { return l >= r; });
      return true;
    default:
      return false;
  }
}

template <typename T>
inline bool EvalScalarCompare(BO bop, T l, T r, bool* ok) noexcept {
  bool result = false;
  *ok = DispatchCmp(bop, [&](auto cmp) { result = cmp(l, r); });
  return result;
}

template <typename GetL, typename GetR>
inline bool EvalVectorCompare(BO bop, size_t n, GetL get_l, GetR get_r,
                              int64_t* __restrict dst) noexcept {
  return DispatchCmp(bop, [&](auto cmp) {
    for (size_t i = 0; i < n; ++i) {
      dst[i] = static_cast<int64_t>(cmp(get_l(i), get_r(i)));
    }
  });
}

inline bool EvalInt64AddSubMul(BO op, int64_t l, int64_t r, int64_t* out,
                               const char** err_msg) noexcept {
  assert(IsAddSubMul(op));
  if (op == BO::kAdd) {
    if (__builtin_add_overflow(l, r, out)) [[unlikely]] {
      *err_msg = "integer overflow on '+'";
      return false;
    }
    return true;
  }
  if (op == BO::kSubtract) {
    if (__builtin_sub_overflow(l, r, out)) [[unlikely]] {
      *err_msg = "integer overflow on '-'";
      return false;
    }
    return true;
  }
  if (__builtin_mul_overflow(l, r, out)) [[unlikely]] {
    *err_msg = "integer overflow on '*'";
    return false;
  }
  return true;
}

inline bool EvalDoubleArithmetic(BO op, double l, double r, double* out,
                                 const char** err_msg) noexcept {
  switch (op) {
    case BO::kAdd:
      *out = l + r;
      break;
    case BO::kSubtract:
      *out = l - r;
      break;
    case BO::kMultiply:
      *out = l * r;
      break;
    case BO::kDivide:
      if (r == 0.0) [[unlikely]] {
        *err_msg = "division by zero";
        return false;
      }
      *out = l / r;
      break;
    default:
      *err_msg = "unsupported binary operation";
      return false;
  }
  if (std::isfinite(l) && std::isfinite(r) && std::isinf(*out)) [[unlikely]] {
    *err_msg = "double overflow";
    return false;
  }
  return true;
}

template <typename Fn>
inline void ForEachSelectedRow(const uint32_t* sel, size_t n, Fn&& fn) {
  if (sel != nullptr) {
    for (size_t i = 0; i < n; ++i) {
      fn(i, static_cast<size_t>(sel[i]));
    }
  } else {
    for (size_t i = 0; i < n; ++i) {
      fn(i, i);
    }
  }
}

template <typename GetL, typename GetR>
bool EvalSelectedInt64Arith(BO bop, const uint32_t* sel, size_t n, GetL get_l,
                            GetR get_r, const uint8_t* dn,
                            int64_t* __restrict dst, const char** err_msg) {
  auto run_op = [&](auto op, const char* msg) {
    uint8_t ovf = 0;
    ForEachSelectedRow(sel, n, [&](size_t i, size_t idx) {
      if (dn != nullptr && dn[i] != 0) {
        dst[i] = 0;
        return;
      }
      int64_t v = 0;
      ovf |= static_cast<uint8_t>(op(get_l(idx), get_r(idx), &v));
      dst[i] = v;
    });
    if (ovf != 0) {
      if (err_msg != nullptr) {
        *err_msg = msg;
      }
      return false;
    }
    return true;
  };
  if (bop == BO::kAdd) {
    return run_op(
        [](int64_t l, int64_t r, int64_t* o) noexcept {
          return __builtin_add_overflow(l, r, o);
        },
        "integer overflow on '+'");
  }
  if (bop == BO::kSubtract) {
    return run_op(
        [](int64_t l, int64_t r, int64_t* o) noexcept {
          return __builtin_sub_overflow(l, r, o);
        },
        "integer overflow on '-'");
  }
  return run_op(
      [](int64_t l, int64_t r, int64_t* o) noexcept {
        return __builtin_mul_overflow(l, r, o);
      },
      "integer overflow on '*'");
}

bool TrySimdDoubleArith(BO bop, size_t n, const double* __restrict lp,
                        double ls, const double* __restrict rp, double rs,
                        double* __restrict dst, bool* overflowed) noexcept {
  *overflowed = false;
  (void)bop;
  (void)n;
  (void)lp;
  (void)ls;
  (void)rp;
  (void)rs;
  (void)dst;
#if defined(__AVX2__)
  const __m256d abs_mask = _mm256_castsi256_pd(
      _mm256_set1_epi64x(static_cast<int64_t>(0x7FFFFFFFFFFFFFFFULL)));
  const __m256d vinf = _mm256_set1_pd(std::numeric_limits<double>::infinity());
  __m256d any_inf = _mm256_setzero_pd();
  const __m256d vls = _mm256_set1_pd(ls);
  const __m256d vrs = _mm256_set1_pd(rs);
  auto run = [&](auto vec_op, auto scalar_op) {
    size_t i = 0;
    if (lp != nullptr && rp != nullptr) {
      for (; i + 4 <= n; i += 4) {
        const __m256d d =
            vec_op(_mm256_loadu_pd(lp + i), _mm256_loadu_pd(rp + i));
        _mm256_storeu_pd(dst + i, d);
        any_inf = _mm256_or_pd(
            any_inf,
            _mm256_cmp_pd(_mm256_and_pd(d, abs_mask), vinf, _CMP_EQ_OQ));
      }
      for (; i < n; ++i) {
        const double d = scalar_op(lp[i], rp[i]);
        dst[i] = d;
        if (std::isinf(d) && std::isfinite(lp[i]) && std::isfinite(rp[i])) {
          *overflowed = true;
        }
      }
    } else if (lp != nullptr) {
      for (; i + 4 <= n; i += 4) {
        const __m256d d = vec_op(_mm256_loadu_pd(lp + i), vrs);
        _mm256_storeu_pd(dst + i, d);
        any_inf = _mm256_or_pd(
            any_inf,
            _mm256_cmp_pd(_mm256_and_pd(d, abs_mask), vinf, _CMP_EQ_OQ));
      }
      for (; i < n; ++i) {
        const double d = scalar_op(lp[i], rs);
        dst[i] = d;
        if (std::isinf(d) && std::isfinite(lp[i]) && std::isfinite(rs)) {
          *overflowed = true;
        }
      }
    } else if (rp != nullptr) {
      for (; i + 4 <= n; i += 4) {
        const __m256d d = vec_op(vls, _mm256_loadu_pd(rp + i));
        _mm256_storeu_pd(dst + i, d);
        any_inf = _mm256_or_pd(
            any_inf,
            _mm256_cmp_pd(_mm256_and_pd(d, abs_mask), vinf, _CMP_EQ_OQ));
      }
      for (; i < n; ++i) {
        const double d = scalar_op(ls, rp[i]);
        dst[i] = d;
        if (std::isinf(d) && std::isfinite(ls) && std::isfinite(rp[i])) {
          *overflowed = true;
        }
      }
    }
    if (!*overflowed && _mm256_movemask_pd(any_inf) != 0) [[unlikely]] {
      const size_t vec_end = (n / 4) * 4;
      for (size_t k = 0; k < vec_end; ++k) {
        const double l = lp != nullptr ? lp[k] : ls;
        const double r = rp != nullptr ? rp[k] : rs;
        if (std::isfinite(l) && std::isfinite(r) && std::isinf(dst[k])) {
          *overflowed = true;
          break;
        }
      }
    }
  };
  if (bop == BO::kAdd) {
    run([](__m256d a, __m256d b) { return _mm256_add_pd(a, b); },
        [](double a, double b) noexcept { return a + b; });
    return true;
  }
  if (bop == BO::kSubtract) {
    run([](__m256d a, __m256d b) { return _mm256_sub_pd(a, b); },
        [](double a, double b) noexcept { return a - b; });
    return true;
  }
  if (bop == BO::kMultiply) {
    run([](__m256d a, __m256d b) { return _mm256_mul_pd(a, b); },
        [](double a, double b) noexcept { return a * b; });
    return true;
  }
  return false;
#elif defined(__ARM_NEON)
  const float64x2_t vinf = vdupq_n_f64(std::numeric_limits<double>::infinity());
  uint64x2_t any_inf = vdupq_n_u64(0);
  const float64x2_t vls = vdupq_n_f64(ls);
  const float64x2_t vrs = vdupq_n_f64(rs);
  auto run = [&](auto vec_op, auto scalar_op) {
    size_t i = 0;
    if (lp != nullptr && rp != nullptr) {
      for (; i + 2 <= n; i += 2) {
        const float64x2_t d = vec_op(vld1q_f64(lp + i), vld1q_f64(rp + i));
        vst1q_f64(dst + i, d);
        any_inf = vorrq_u64(any_inf, vceqq_f64(vabsq_f64(d), vinf));
      }
      for (; i < n; ++i) {
        const double d = scalar_op(lp[i], rp[i]);
        dst[i] = d;
        if (std::isinf(d) && std::isfinite(lp[i]) && std::isfinite(rp[i])) {
          *overflowed = true;
        }
      }
    } else if (lp != nullptr) {
      for (; i + 2 <= n; i += 2) {
        const float64x2_t d = vec_op(vld1q_f64(lp + i), vrs);
        vst1q_f64(dst + i, d);
        any_inf = vorrq_u64(any_inf, vceqq_f64(vabsq_f64(d), vinf));
      }
      for (; i < n; ++i) {
        const double d = scalar_op(lp[i], rs);
        dst[i] = d;
        if (std::isinf(d) && std::isfinite(lp[i]) && std::isfinite(rs)) {
          *overflowed = true;
        }
      }
    } else if (rp != nullptr) {
      for (; i + 2 <= n; i += 2) {
        const float64x2_t d = vec_op(vls, vld1q_f64(rp + i));
        vst1q_f64(dst + i, d);
        any_inf = vorrq_u64(any_inf, vceqq_f64(vabsq_f64(d), vinf));
      }
      for (; i < n; ++i) {
        const double d = scalar_op(ls, rp[i]);
        dst[i] = d;
        if (std::isinf(d) && std::isfinite(ls) && std::isfinite(rp[i])) {
          *overflowed = true;
        }
      }
    }
    if (!*overflowed && (vgetq_lane_u64(any_inf, 0) |
                         vgetq_lane_u64(any_inf, 1)) != 0ULL) [[unlikely]] {
      const size_t vec_end = (n / 2) * 2;
      for (size_t k = 0; k < vec_end; ++k) {
        const double l = lp != nullptr ? lp[k] : ls;
        const double r = rp != nullptr ? rp[k] : rs;
        if (std::isfinite(l) && std::isfinite(r) && std::isinf(dst[k])) {
          *overflowed = true;
          break;
        }
      }
    }
  };
  if (bop == BO::kAdd) {
    run([](float64x2_t a, float64x2_t b) { return vaddq_f64(a, b); },
        [](double a, double b) noexcept { return a + b; });
    return true;
  }
  if (bop == BO::kSubtract) {
    run([](float64x2_t a, float64x2_t b) { return vsubq_f64(a, b); },
        [](double a, double b) noexcept { return a - b; });
    return true;
  }
  if (bop == BO::kMultiply) {
    run([](float64x2_t a, float64x2_t b) { return vmulq_f64(a, b); },
        [](double a, double b) noexcept { return a * b; });
    return true;
  }
  return false;
#else
  return false;
#endif
}

template <typename GetL, typename GetR>
bool EvalSelectedDoubleArith(BO bop, const uint32_t* sel, size_t n, GetL get_l,
                             GetR get_r, const uint8_t* dn,
                             double* __restrict dst, const char** err_msg) {
  auto run_checked = [&](auto op) {
    uint8_t ovf = 0;
    ForEachSelectedRow(sel, n, [&](size_t i, size_t idx) {
      const double l = get_l(idx), r = get_r(idx), d = op(l, r);
      dst[i] = d;
      if (dn == nullptr || dn[i] == 0) {
        ovf |= static_cast<uint8_t>(std::isfinite(l) && std::isfinite(r) &&
                                    std::isinf(d));
      }
    });
    if (ovf != 0 && err_msg != nullptr) {
      *err_msg = "double overflow";
    }
    return ovf == 0;
  };
  if (bop == BO::kAdd) {
    return run_checked([](double l, double r) noexcept { return l + r; });
  }
  if (bop == BO::kSubtract) {
    return run_checked([](double l, double r) noexcept { return l - r; });
  }
  if (bop == BO::kMultiply) {
    return run_checked([](double l, double r) noexcept { return l * r; });
  }
  uint8_t bad = 0;
  ForEachSelectedRow(sel, n, [&](size_t i, size_t idx) {
    const double l = get_l(idx), r = get_r(idx), d = l / r;
    dst[i] = d;
    if (dn == nullptr || dn[i] == 0) {
      bad |= static_cast<uint8_t>(
          r == 0.0 || (std::isfinite(l) && std::isfinite(r) && std::isinf(d)));
    }
  });
  if (bad != 0) [[unlikely]] {
    for (size_t i = 0; i < n; ++i) {
      if (dn != nullptr && dn[i] != 0) {
        continue;
      }
      const size_t idx = sel != nullptr ? sel[i] : i;
      const double l = get_l(idx), r = get_r(idx);
      if (r == 0.0) {
        if (err_msg != nullptr) {
          *err_msg = "division by zero";
        }
        return false;
      }
      if (std::isfinite(l) && std::isfinite(r) && std::isinf(dst[i])) {
        if (err_msg != nullptr) {
          *err_msg = "double overflow";
        }
        return false;
      }
    }
  }
  return true;
}

bool PrevalidateVectorized(const DataChunk& in_chunk,
                           std::span<const BytecodeInstruction> insns,
                           const std::vector<Value>& consts,
                           const std::vector<Int64RangeSpec>& ranges) {
  const size_t n = in_chunk.PhysicalSize();
  std::vector<size_t> db(insns.size() + 1, 0);
  size_t depth = 0;
  bool has_jumps = false;
  for (size_t pc = 0; pc < insns.size(); ++pc) {
    db[pc] = depth;
    const BytecodeInstruction& in = insns[pc];
    switch (in.opcode) {
      case Op::kLoadColumn: {
        if (in.operand >= in_chunk.ColumnCount()) {
          return false;
        }
        const ColumnVector& col = in_chunk.ColumnAt(in.operand);
        const VT vt = col.Type();
        if (col.IsHeterogeneous() || col.IsUnsigned() || col.Size() != n ||
            (vt != VT::kInt64 && vt != VT::kDouble && vt != VT::kDate &&
             vt != VT::kVarChar && vt != VT::kNull) ||
            (!col.IsConstant() && (vt == VT::kInt64 || vt == VT::kDate) &&
             col.IntegerData().size() < n) ||
            (vt == VT::kDouble && !col.IsConstant() &&
             col.DoubleData().size() < n) ||
            (vt == VT::kVarChar &&
             ((!col.IsConstant() && !col.HasDictCodes() &&
               col.StringSlices().size() < n) ||
              col.HasMixedCollation() ||
              col.ColumnCollation() != Collation::kNone))) {
          return false;
        }
        ++depth;
        break;
      }
      case Op::kLoadConstant: {
        if (in.operand >= consts.size()) {
          return false;
        }
        const Value& cv = consts[in.operand];
        if (!cv.IsNull() &&
            (cv.IsUnsigned() || cv.IsJson() || cv.IsInterval() ||
             cv.IsVector() ||
             (cv.type != VT::kInt64 && cv.type != VT::kDouble &&
              cv.type != VT::kDate &&
              (cv.type != VT::kVarChar || cv.IsCaseInsensitive())))) {
          return false;
        }
        ++depth;
        break;
      }
      case Op::kBinaryVarchar: {
        const bool ok = in.operand == 0 &&
                        (IsOrderedComparisonOp(in.binary) ||
                         in.binary == BO::kLike || in.binary == BO::kNotLike);
        if (depth < 2 || !ok) {
          return false;
        }
        --depth;
        break;
      }
      case Op::kBinaryInt64:
      case Op::kBinaryDouble:
      case Op::kBinaryDate: {
        const bool ok =
            IsOrderedComparisonOp(in.binary) ||
            (in.opcode != Op::kBinaryDate && IsAddSubMul(in.binary)) ||
            (in.opcode == Op::kBinaryInt64 &&
             (in.binary == BO::kAnd || in.binary == BO::kOr));
        if (depth < 2 || !ok) {
          return false;
        }
        --depth;
        break;
      }
      case Op::kUnaryInt64:
      case Op::kUnaryDouble:
      case Op::kUnaryNumeric:
        if (depth < 1 || (in.unary != UO::kNot && in.unary != UO::kIsNull &&
                          in.unary != UO::kIsNotNull)) {
          return false;
        }
        break;
      case Op::kDup:
        if (depth <= in.operand) return false;
        ++depth;
        break;
      case Op::kPop:
        if (depth <= in.operand) return false;
        --depth;
        break;
      case Op::kInStringSet:
      case Op::kInInt64Set:
        if (depth < 1) return false;
        break;
      case Op::kInt64InRange:
        if (depth < 1 || in.operand >= ranges.size()) {
          return false;
        }
        break;
      case Op::kExtractDatePart:
        if (depth < 1 || in.operand > 5) {
          return false;
        }
        break;
      case Op::kTimestampTrunc:
        if (depth < 1 || in.operand > 3) {
          return false;
        }
        break;
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue: {
        if (depth < 1 || in.jump_target <= 0) {
          return false;
        }
        const int64_t tgt =
            static_cast<int64_t>(pc) + static_cast<int64_t>(in.jump_target);
        if (tgt <= static_cast<int64_t>(pc) + 1 ||
            static_cast<size_t>(tgt) > insns.size()) {
          return false;
        }
        has_jumps = true;
        break;
      }
      default:
        return false;
    }
  }
  db[insns.size()] = depth;
  if (depth != 1) {
    return false;
  }
  if (!has_jumps) {
    return true;
  }
  for (size_t pc = 0; pc < insns.size(); ++pc) {
    const BytecodeInstruction& in = insns[pc];
    if (in.opcode != Op::kJumpIfFalse && in.opcode != Op::kJumpIfTrue) {
      continue;
    }
    const auto tgt = static_cast<size_t>(static_cast<int64_t>(pc) +
                                         static_cast<int64_t>(in.jump_target));
    const size_t d = db[pc];
    const BO exp = in.opcode == Op::kJumpIfFalse ? BO::kAnd : BO::kOr;
    if (db[tgt] != d || insns[tgt - 1].opcode != Op::kBinaryInt64 ||
        insns[tgt - 1].binary != exp) {
      return false;
    }
    for (size_t j = pc + 1; j < tgt; ++j) {
      const BytecodeInstruction& ji = insns[j];
      if (ji.opcode == Op::kBinaryInt64 || ji.opcode == Op::kBinaryDouble ||
          ji.opcode == Op::kBinaryDate || ji.opcode == Op::kBinaryVarchar) {
        if (db[j] - 2 < d && (db[j] != d + 1 || ji.opcode != Op::kBinaryInt64 ||
                              ji.binary != exp)) {
          return false;
        }
      } else if (ji.opcode == Op::kPop) {
        // Skipping a branch must leave all earlier stack slots untouched.
        if (db[j] - 1 - ji.operand < d) return false;
      } else if (ji.opcode == Op::kUnaryInt64 ||
                 ji.opcode == Op::kUnaryDouble ||
                 ji.opcode == Op::kInStringSet ||
                 ji.opcode == Op::kInInt64Set ||
                 ji.opcode == Op::kInt64InRange) {
        if (db[j] - 1 < d) {
          return false;
        }
      } else if ((ji.opcode == Op::kJumpIfFalse ||
                  ji.opcode == Op::kJumpIfTrue) &&
                 (db[j] < d || (db[j] == d && ji.opcode != in.opcode))) {
        return false;
      }
    }
  }
  return true;
}

struct VecSlot {
  VT type{VT::kNull};
  bool is_scalar{false};
  bool scalar_null{true};
  int64_t scalar_int{0};
  double scalar_double{0.0};
  std::string_view scalar_varchar{};
  const int64_t* borrowed_ints{nullptr};
  const double* borrowed_doubles{nullptr};
  const StringSlice* borrowed_strings{nullptr};
  bool has_null{false};
  std::vector<int64_t> owned_ints{};
  std::vector<double> owned_doubles{};
  std::vector<std::string> owned_strings{};
  std::vector<uint8_t> nulls{};

  [[nodiscard]] const int64_t* Ints() const noexcept {
    return borrowed_ints != nullptr ? borrowed_ints : owned_ints.data();
  }
  [[nodiscard]] const double* Doubles() const noexcept {
    return borrowed_doubles != nullptr ? borrowed_doubles
                                       : owned_doubles.data();
  }
  [[nodiscard]] bool HasStrings() const noexcept {
    return borrowed_strings != nullptr || !owned_strings.empty();
  }
  [[nodiscard]] std::string_view StringViewAt(size_t i) const noexcept {
    return borrowed_strings != nullptr ? borrowed_strings[i].View()
                                       : std::string_view(owned_strings[i]);
  }
  static VecSlot OwnedInts(size_t n) {
    VecSlot s;
    s.type = VT::kInt64;
    s.owned_ints.resize(n);
    return s;
  }
  static VecSlot ScalarNull() { return {.is_scalar = true}; }
  static VecSlot ScalarInt(int64_t v, VT t = VT::kInt64) {
    return {
        .type = t, .is_scalar = true, .scalar_null = false, .scalar_int = v};
  }
  static VecSlot ScalarDouble(double v) {
    return {.type = VT::kDouble,
            .is_scalar = true,
            .scalar_null = false,
            .scalar_double = v};
  }
  static VecSlot ScalarVarchar(std::string_view s) {
    return {.type = VT::kVarChar,
            .is_scalar = true,
            .scalar_null = false,
            .scalar_varchar = s};
  }
  [[nodiscard]] bool ScalarTruthy() const noexcept {
    if (scalar_null) {
      return false;
    }
    if (type == VT::kInt64) {
      return scalar_int != 0;
    }
    return type != VT::kDouble || scalar_double != 0.0;
  }
  [[nodiscard]] double AsScalarDouble() const noexcept {
    return type == VT::kDouble ? scalar_double
                               : static_cast<double>(scalar_int);
  }
};

const double* EnsureVecDoublePtr(const VecSlot& s, size_t n,
                                 std::vector<double>* scratch) {
  if (s.type == VT::kDouble) {
    return s.Doubles();
  }
  scratch->resize(n);
  const int64_t* __restrict ip = s.Ints();
  double* __restrict dp = scratch->data();
  for (size_t i = 0; i < n; ++i) {
    dp[i] = static_cast<double>(ip[i]);
  }
  return dp;
}

template <typename T, typename RunFn>
bool DispatchVecPair(const T* __restrict lp, T lv, const T* __restrict rp, T rv,
                     RunFn&& run_fn) {
  if (lp != nullptr && rp != nullptr) {
    return run_fn([lp](size_t i) noexcept { return lp[i]; },
                  [rp](size_t i) noexcept { return rp[i]; });
  }
  if (lp != nullptr) {
    return run_fn([lp](size_t i) noexcept { return lp[i]; },
                  [rv](size_t) noexcept { return rv; });
  }
  return run_fn([lv](size_t) noexcept { return lv; },
                [rp](size_t i) noexcept { return rp[i]; });
}

void CombineVecNulls(const VecSlot& l, const VecSlot& r, size_t n,
                     VecSlot* res) {
  if (!l.has_null && !r.has_null) {
    res->has_null = false;
    return;
  }
  res->has_null = true;
  res->nulls.resize(n);
  uint8_t* __restrict dn = res->nulls.data();
  if (l.has_null && r.has_null) {
    const uint8_t* __restrict ln = l.nulls.data();
    const uint8_t* __restrict rn = r.nulls.data();
    for (size_t i = 0; i < n; ++i) {
      dn[i] = static_cast<uint8_t>(ln[i] | rn[i]);
    }
  } else {
    std::memcpy(dn, (l.has_null ? l : r).nulls.data(), n);
  }
}

void UnpackBatchNulls(const std::vector<uint64_t>& bm, size_t n,
                      VecSlot* slot) {
  if (bm.empty()) {
    return;
  }
  slot->nulls.resize(n);
  uint8_t any_null = 0;
  for (size_t i = 0; i < n; ++i) {
    const uint8_t bit =
        (i / 64 < bm.size())
            ? static_cast<uint8_t>((bm[i / 64] >> (i & 63U)) & 1U)
            : 0;
    slot->nulls[i] = bit;
    any_null |= bit;
  }
  if (any_null != 0) {
    slot->has_null = true;
  } else {
    slot->nulls.clear();
  }
}

void FinalizeVecNulls(std::vector<uint8_t>* nulls, uint8_t any_null,
                      bool* has) {
  if (any_null != 0) {
    *has = true;
  } else {
    nulls->clear();
  }
}

bool ValidateVecBool(const VecSlot& s, size_t n) noexcept {
  if (s.is_scalar) {
    return s.scalar_null ||
           (s.type == VT::kInt64 && static_cast<uint64_t>(s.scalar_int) <= 1);
  }
  if (s.type != VT::kInt64) {
    return false;
  }
  const int64_t* __restrict p = s.Ints();
  uint8_t bad = 0;
  if (s.has_null) {
    const uint8_t* __restrict nulls = s.nulls.data();
    for (size_t i = 0; i < n; ++i) {
      bad |= static_cast<uint8_t>(nulls[i] == 0 &&
                                  static_cast<uint64_t>(p[i]) > 1);
    }
  } else {
    for (size_t i = 0; i < n; ++i) {
      bad |= static_cast<uint8_t>(static_cast<uint64_t>(p[i]) > 1);
    }
  }
  return bad == 0;
}

void FillVecTruthyAndNull(const VecSlot& s, size_t n,
                          std::vector<uint8_t>* truthy,
                          std::vector<uint8_t>* nulls) {
  truthy->resize(n);
  nulls->resize(n);
  uint8_t* __restrict tp = truthy->data();
  uint8_t* __restrict np = nulls->data();
  if (s.is_scalar) {
    std::memset(np, s.scalar_null ? 1 : 0, n);
    std::memset(tp, s.ScalarTruthy() ? 1 : 0, n);
    return;
  }
  if (s.has_null) {
    std::memcpy(np, s.nulls.data(), n);
  } else {
    std::memset(np, 0, n);
  }
  if (s.type == VT::kInt64) {
    const int64_t* __restrict ip = s.Ints();
    for (size_t i = 0; i < n; ++i) {
      tp[i] = static_cast<uint8_t>(ip[i] != 0);
    }
  } else if (s.type == VT::kDouble) {
    const double* __restrict dp = s.Doubles();
    for (size_t i = 0; i < n; ++i) {
      tp[i] = static_cast<uint8_t>(dp[i] != 0.0);
    }
  } else {
    std::memset(tp, 1, n);
  }
}

bool EmitVecSlotToColumn(const VecSlot& top, size_t n, ColumnVector* out) {
  if (top.is_scalar) {
    if (top.scalar_null) {
      out->SetConstant(Value(), n);
      return true;
    }
    if (top.type == VT::kInt64) {
      out->SetConstant(Value(top.scalar_int), n);
      return true;
    }
    if (top.type == VT::kDate) {
      out->SetConstant(Value::DateFromDays(top.scalar_int), n);
      return true;
    }
    if (top.type == VT::kDouble) {
      out->SetConstant(Value(top.scalar_double), n);
      return true;
    }
    if (top.type == VT::kVarChar) {
      out->SetConstant(Value(std::string(top.scalar_varchar)), n);
      return true;
    }
    return false;
  }
  if (top.has_null &&
      std::ranges::all_of(top.nulls, [](uint8_t v) { return v != 0; })) {
    out->AppendNullBatch(n);
    return true;
  }
  const uint8_t* null_ptr = top.has_null ? top.nulls.data() : nullptr;
  if (top.type == VT::kInt64 || top.type == VT::kDate) {
    out->AppendIntBatch(top.type, false, top.Ints(), null_ptr, n);
    return true;
  }
  if (top.type == VT::kDouble) {
    out->AppendDoubleBatch(top.Doubles(), null_ptr, n);
    return true;
  }
  if (top.type == VT::kVarChar) {
    if (!top.HasStrings()) {
      return false;
    }
    std::vector<std::string_view> views(n);
    for (size_t i = 0; i < n; ++i) {
      views[i] = top.StringViewAt(i);
    }
    out->AppendStringViewBatch(views.data(), null_ptr, n);
    return true;
  }
  return false;
}

// A terminal CASE with two load-only arms can use a vector select. Never
// speculate a computation from an inactive arm (it may raise an error).
bool EndsInSelect(std::span<const BytecodeInstruction> code) {
  if (code.size() < 8) return false;
  auto tail = code.last(7);
  auto load = [](Op op) {
    return op == Op::kLoadConstant || op == Op::kLoadColumn;
  };
  return tail[0].opcode == Op::kJumpIfTrue && tail[0].operand == 0 &&
         tail[0].jump_target == 4 && tail[1].opcode == Op::kPop &&
         tail[1].operand == 0 && load(tail[2].opcode) &&
         tail[3].opcode == Op::kJump && tail[3].jump_target == 4 &&
         tail[4].opcode == Op::kPop && tail[4].operand == 0 &&
         load(tail[5].opcode) && tail[6].opcode == Op::kJump &&
         tail[6].jump_target == 1;
}

// With no CASE predicate the first value is itself the non-NULL arm.
bool EmitSelect(const VecSlot* condition, const VecSlot& no, const VecSlot& yes,
                bool promote, size_t n, ColumnVector* out) {
  const VT type = promote                 ? VT::kDouble
                  : yes.type == VT::kNull ? no.type
                                          : yes.type;
  auto compatible = [&](VT t) {
    return t == VT::kNull || t == type || (promote && t == VT::kInt64);
  };
  if ((type != VT::kDouble && type != VT::kInt64 && type != VT::kDate) ||
      !compatible(no.type) || !compatible(yes.type) ||
      (condition && !condition->is_scalar && condition->type != VT::kInt64))
    return false;
  VecSlot result;
  result.type = type;
  result.nulls.resize(n);
  if (type == VT::kDouble)
    result.owned_doubles.resize(n);
  else
    result.owned_ints.resize(n);
  for (size_t i = 0; i < n; ++i) {
    const bool take =
        condition
            ? (condition->is_scalar
                   ? condition->ScalarTruthy()
                   : ((!condition->has_null || !condition->nulls[i]) &&
                      condition->Ints()[i] != 0))
            : !(yes.is_scalar ? yes.scalar_null : yes.has_null && yes.nulls[i]);
    const auto& arm = take ? yes : no;
    if (arm.is_scalar ? arm.scalar_null : arm.has_null && arm.nulls[i]) {
      result.has_null = true;
      result.nulls[i] = 1;
    } else if (type == VT::kDouble) {
      result.owned_doubles[i] = arm.is_scalar ? arm.AsScalarDouble()
                                : arm.type == VT::kDouble
                                    ? arm.Doubles()[i]
                                    : static_cast<double>(arm.Ints()[i]);
    } else {
      result.owned_ints[i] = arm.is_scalar ? arm.scalar_int : arm.Ints()[i];
    }
  }
  return EmitVecSlotToColumn(result, n, out);
}

}  // namespace

bool BytecodeProgram::TryEvaluateBatchVectorized(const DataChunk& input,
                                                 ColumnVector* out) const {
  const size_t n = input.Size();
  if (n == 0 || instructions_.empty()) return false;
  std::span<const BytecodeInstruction> code(instructions_);
  const auto& last = code.back();
  const bool promote = last.opcode == Op::kCast &&
                       last.operand < casts_.size() &&
                       casts_[last.operand].target_value_type == VT::kDouble &&
                       casts_[last.operand].target_type_name == "FLOAT64";
  if (promote) code = code.first(code.size() - 1);
  const bool select = EndsInSelect(code);
  // A COALESCE fallback may be loaded eagerly only if it is a leaf.
  // Computed fallbacks still run through the short-circuit interpreter.
  const bool coalesce = code.size() >= 4 &&
                        code[code.size() - 3].opcode == Op::kJumpIfNotNull &&
                        code[code.size() - 3].jump_target == 3 &&
                        code[code.size() - 2].opcode == Op::kPop &&
                        (code.back().opcode == Op::kLoadColumn ||
                         code.back().opcode == Op::kLoadConstant);
  if (promote && !select && !coalesce) return false;
  const size_t prefix = code.size() - (select ? 7 : coalesce ? 3 : 0);
  const size_t arms = select ? 2 : coalesce ? 1 : 0;
  if (!PrevalidateVectorized(input, code.first(prefix), constants_,
                             int64_ranges_))
    return false;
  for (size_t i = 0; i < arms; ++i)
    if (!PrevalidateVectorized(input, code.subspan(prefix + 2 + 3 * i, 1),
                               constants_, int64_ranges_))
      return false;
  std::vector<VecSlot> stack;
  stack.reserve(instructions_.size());
  auto pop_slot = [&]() {
    VecSlot s = std::move(stack.back());
    stack.pop_back();
    return s;
  };
  // Slice descriptors borrow bytes from the input for the duration of this
  // evaluation. A dictionary never has to build a flat string column.
  std::vector<std::vector<StringSlice>> gathered_strings;
  std::vector<double> l_dbl, r_dbl;
  std::vector<uint8_t> lt_buf, ln_buf, rt_buf, rn_buf;

  // Evaluate the prefix, then any load-only arms on the same stack.
  for (size_t pc = 0; pc < prefix + arms; ++pc) {
    const auto& inst = code[pc < prefix ? pc : prefix + 2 + 3 * (pc - prefix)];
    switch (inst.opcode) {
      case Op::kLoadColumn: {
        const ColumnVector& col = input.ColumnAt(inst.operand);
        if (col.Type() == VT::kNull) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        const auto view = col.ToUnifiedFormat(&input);
        if (col.IsConstant()) {
          if (view.IsNull(0))
            stack.push_back(VecSlot::ScalarNull());
          else if (col.Type() == VT::kDouble)
            stack.push_back(VecSlot::ScalarDouble(view.DoubleAt(0)));
          else if (col.Type() == VT::kVarChar)
            stack.push_back(VecSlot::ScalarVarchar(view.StringViewAt(0)));
          else
            stack.push_back(VecSlot::ScalarInt(view.IntAt(0), col.Type()));
          break;
        }
        VecSlot slot;
        slot.type = col.Type();
        if (input.HasSelection() || col.HasDictCodes()) {
          // Gather only loaded operands in logical order. In particular,
          // checked arithmetic must never visit a filtered-out row.
          slot.nulls.resize(n);
          for (size_t i = 0; i < n; ++i) {
            slot.nulls[i] = view.IsNull(i);
            slot.has_null |= slot.nulls[i] != 0;
          }
          if (slot.type == VT::kVarChar) {
            auto& slices = gathered_strings.emplace_back(n);
            for (size_t i = 0; i < n; ++i) {
              if (slot.nulls[i]) continue;
              const auto sv = view.StringViewAt(i);
              if (sv.size() > std::numeric_limits<uint32_t>::max())
                return false;
              slices[i] =
                  sv.size() <= StringSlice::kInlineLimit
                      ? StringSlice::MakeInline(sv)
                      : StringSlice::MakePointer(
                            sv.data(), static_cast<uint32_t>(sv.size()));
            }
            slot.borrowed_strings = slices.data();
          } else if (slot.type == VT::kDouble) {
            slot.owned_doubles.resize(n);
            for (size_t i = 0; i < n; ++i)
              slot.owned_doubles[i] = view.DoubleAt(i);
          } else {
            slot.owned_ints.resize(n);
            for (size_t i = 0; i < n; ++i) slot.owned_ints[i] = view.IntAt(i);
          }
          stack.push_back(std::move(slot));
          break;
        }
        if (col.Type() == VT::kInt64 || col.Type() == VT::kDate) {
          slot.borrowed_ints = col.IntegerData().data();
        } else if (col.Type() == VT::kDouble) {
          slot.borrowed_doubles = col.DoubleData().data();
        } else if (col.Type() == VT::kVarChar) {
          slot.borrowed_strings = col.StringSlices().data();
        }
        UnpackBatchNulls(col.NullBitmap(), n, &slot);
        stack.push_back(std::move(slot));
        break;
      }
      case Op::kLoadConstant: {
        const Value& cv = constants_[inst.operand];
        if (cv.IsNull()) {
          stack.push_back(VecSlot::ScalarNull());
        } else if (cv.type == VT::kDouble) {
          stack.push_back(VecSlot::ScalarDouble(cv.value.double_value));
        } else if (cv.type == VT::kVarChar) {
          stack.push_back(VecSlot::ScalarVarchar(cv.value.varchar_value));
        } else {
          stack.push_back(VecSlot::ScalarInt(
              cv.type == VT::kDate ? cv.DateDays() : cv.value.int_value,
              cv.type));
        }
        break;
      }
      case Op::kDup:
        stack.push_back(stack[stack.size() - 1 - inst.operand]);
        break;
      case Op::kPop:
        stack.erase(stack.end() - 1 - inst.operand);
        break;
      case Op::kBinaryVarchar: {
        VecSlot right = pop_slot(), left = pop_slot();
        const BO bop = inst.binary;
        if ((left.is_scalar && left.scalar_null) ||
            (right.is_scalar && right.scalar_null)) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        if (left.type != VT::kVarChar || right.type != VT::kVarChar) {
          return false;
        }
        if (bop == BO::kLike || bop == BO::kNotLike) {
          if (!right.is_scalar || left.is_scalar ||
              left.borrowed_strings == nullptr ||
              HasTrailingUnescapedBackslash(right.scalar_varchar)) {
            return false;
          }
          VecSlot res = VecSlot::OwnedInts(n);
          int64_t* __restrict dst = res.owned_ints.data();
          const StringSlice* __restrict ls = left.borrowed_strings;
          const bool want_match = (bop == BO::kLike);
          if (FastLikeDisabledFlag().load(std::memory_order_relaxed)) {
            for (size_t i = 0; i < n; ++i) {
              const bool m =
                  EscapedLikeMatchUtf8(ls[i].View(), right.scalar_varchar);
              dst[i] = static_cast<int64_t>(want_match ? m : !m);
            }
          } else {
            const CompiledLikePattern pat =
                CompiledLikePattern::Compile(right.scalar_varchar);
            for (size_t i = 0; i < n; ++i) {
              const bool m = pat.Matches(ls[i].View());
              dst[i] = static_cast<int64_t>(want_match ? m : !m);
            }
          }
          CombineVecNulls(left, right, n, &res);
          stack.push_back(std::move(res));
          break;
        }
        if (!IsOrderedComparisonOp(bop)) {
          return false;
        }
        // Prevalidation excludes intervals and collations. Only a pair of
        // timestamp-shaped strings still requires semantic comparison.
        if (left.is_scalar && right.is_scalar) {
          if (LooksLikeTimestampText(left.scalar_varchar) &&
              LooksLikeTimestampText(right.scalar_varchar)) {
            return false;
          }
          bool ok = false;
          stack.push_back(
              VecSlot::ScalarInt(static_cast<int64_t>(EvalScalarCompare(
                  bop, left.scalar_varchar, right.scalar_varchar, &ok))));
          break;
        }
        VecSlot res = VecSlot::OwnedInts(n);
        int64_t* __restrict dst = res.owned_ints.data();
        const StringSlice* __restrict ls = left.borrowed_strings;
        const StringSlice* __restrict rs = right.borrowed_strings;
        bool ok = false;
        if (ls != nullptr && rs != nullptr) {
          for (size_t i = 0; i < n; ++i) {
            const std::string_view lv = ls[i].View();
            const std::string_view rv = rs[i].View();
            if (LooksLikeTimestampText(lv) && LooksLikeTimestampText(rv)) {
              return false;
            }
            dst[i] = static_cast<int64_t>(EvalScalarCompare(bop, lv, rv, &ok));
          }
        } else if (ls != nullptr) {
          const std::string_view rv = right.scalar_varchar;
          const bool r_timestamp = LooksLikeTimestampText(rv);
          for (size_t i = 0; i < n; ++i) {
            const std::string_view lv = ls[i].View();
            if (r_timestamp && LooksLikeTimestampText(lv)) {
              return false;
            }
            dst[i] = static_cast<int64_t>(EvalScalarCompare(bop, lv, rv, &ok));
          }
        } else if (rs != nullptr) {
          const std::string_view lv = left.scalar_varchar;
          const bool l_timestamp = LooksLikeTimestampText(lv);
          for (size_t i = 0; i < n; ++i) {
            const std::string_view rv = rs[i].View();
            if (l_timestamp && LooksLikeTimestampText(rv)) {
              return false;
            }
            dst[i] = static_cast<int64_t>(EvalScalarCompare(bop, lv, rv, &ok));
          }
        } else {
          return false;
        }
        CombineVecNulls(left, right, n, &res);
        stack.push_back(std::move(res));
        break;
      }
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue:
        if (inst.operand != 0 && !stack.empty() &&
            !ValidateVecBool(stack.back(), n)) {
          return false;
        }
        break;
      case Op::kBinaryInt64:
      case Op::kBinaryDate: {
        VecSlot right = pop_slot(), left = pop_slot();
        const BO bop = inst.binary;
        if (bop == BO::kAnd || bop == BO::kOr) {
          if (!ValidateVecBool(left, n) || !ValidateVecBool(right, n)) {
            return false;
          }
          const bool absorbing = bop == BO::kOr;
          if (left.is_scalar && right.is_scalar) {
            const bool lt = left.ScalarTruthy(), rt = right.ScalarTruthy();
            if ((!left.scalar_null && lt == absorbing) ||
                (!right.scalar_null && rt == absorbing)) {
              stack.push_back(VecSlot::ScalarInt(absorbing ? 1 : 0));
            } else if (left.scalar_null || right.scalar_null) {
              stack.push_back(VecSlot::ScalarNull());
            } else {
              stack.push_back(VecSlot::ScalarInt(absorbing ? 0 : 1));
            }
            break;
          }
          if (!left.is_scalar && !right.is_scalar && !left.has_null &&
              !right.has_null && left.type == VT::kInt64 &&
              right.type == VT::kInt64) {
            VecSlot res = VecSlot::OwnedInts(n);
            const int64_t* __restrict lp = left.Ints();
            const int64_t* __restrict rp = right.Ints();
            int64_t* __restrict dst = res.owned_ints.data();
            for (size_t i = 0; i < n; ++i) {
              dst[i] = static_cast<int64_t>(
                  absorbing ? ((lp[i] != 0) || (rp[i] != 0))
                            : ((lp[i] != 0) && (rp[i] != 0)));
            }
            stack.push_back(std::move(res));
            break;
          }
          FillVecTruthyAndNull(left, n, &lt_buf, &ln_buf);
          FillVecTruthyAndNull(right, n, &rt_buf, &rn_buf);
          VecSlot res = VecSlot::OwnedInts(n);
          res.nulls.resize(n);
          uint8_t any_null = 0;
          const uint8_t target = absorbing ? 1 : 0;
          for (size_t i = 0; i < n; ++i) {
            const uint8_t ld = static_cast<uint8_t>(ln_buf[i] == 0) &
                               static_cast<uint8_t>(lt_buf[i] == target);
            const uint8_t rd = static_cast<uint8_t>(rn_buf[i] == 0) &
                               static_cast<uint8_t>(rt_buf[i] == target);
            const uint8_t decided = ld | rd;
            const uint8_t is_null =
                static_cast<uint8_t>(decided == 0) &
                static_cast<uint8_t>((ln_buf[i] | rn_buf[i]) != 0);
            res.nulls[i] = is_null;
            res.owned_ints[i] = static_cast<int64_t>(
                absorbing ? (decided != 0) : (decided == 0 && is_null == 0));
            any_null |= is_null;
          }
          FinalizeVecNulls(&res.nulls, any_null, &res.has_null);
          stack.push_back(std::move(res));
          break;
        }
        if ((left.is_scalar && left.scalar_null) ||
            (right.is_scalar && right.scalar_null)) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        const VT want = inst.opcode == Op::kBinaryDate ? VT::kDate : VT::kInt64;
        if (left.type != want || right.type != want) {
          return false;
        }
        if (left.is_scalar && right.is_scalar) {
          int64_t out_v = 0;
          if (IsOrderedComparisonOp(bop)) {
            bool ok = false;
            out_v = static_cast<int64_t>(
                EvalScalarCompare(bop, left.scalar_int, right.scalar_int, &ok));
            if (!ok) {
              return false;
            }
          } else if (const char* err = nullptr;
                     !EvalInt64AddSubMul(bop, left.scalar_int, right.scalar_int,
                                         &out_v, &err)) {
            return false;
          }
          stack.push_back(VecSlot::ScalarInt(out_v));
          break;
        }
        VecSlot res = VecSlot::OwnedInts(n);
        CombineVecNulls(left, right, n, &res);
        int64_t* __restrict dst = res.owned_ints.data();
        const uint8_t* __restrict dn =
            res.has_null ? res.nulls.data() : nullptr;
        const bool ok = DispatchVecPair<int64_t>(
            left.is_scalar ? nullptr : left.Ints(), left.scalar_int,
            right.is_scalar ? nullptr : right.Ints(), right.scalar_int,
            [&](auto gl, auto gr) {
              return IsOrderedComparisonOp(bop)
                         ? EvalVectorCompare(bop, n, gl, gr, dst)
                         : EvalSelectedInt64Arith(bop, nullptr, n, gl, gr, dn,
                                                  dst, nullptr);
            });
        if (!ok) {
          return false;
        }
        stack.push_back(std::move(res));
        break;
      }
      case Op::kBinaryDouble: {
        VecSlot right = pop_slot(), left = pop_slot();
        if ((left.is_scalar && left.scalar_null) ||
            (right.is_scalar && right.scalar_null)) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        if ((left.type != VT::kDouble && left.type != VT::kInt64) ||
            (right.type != VT::kDouble && right.type != VT::kInt64)) {
          return false;
        }
        const BO bop = inst.binary;
        const bool is_arith = IsAddSubMul(bop);
        if (left.is_scalar && right.is_scalar) {
          const double lv = left.AsScalarDouble(), rv = right.AsScalarDouble();
          if (is_arith) {
            double out_d = 0.0;
            const char* err = nullptr;
            if (!EvalDoubleArithmetic(bop, lv, rv, &out_d, &err)) {
              return false;
            }
            stack.push_back(VecSlot::ScalarDouble(out_d));
          } else {
            bool ok = false;
            const bool cmp = EvalScalarCompare(bop, lv, rv, &ok);
            if (!ok) {
              return false;
            }
            stack.push_back(VecSlot::ScalarInt(static_cast<int64_t>(cmp)));
          }
          break;
        }
        VecSlot res;
        CombineVecNulls(left, right, n, &res);
        const uint8_t* dn = res.has_null ? res.nulls.data() : nullptr;
        const double* lp_ptr =
            left.is_scalar ? nullptr : EnsureVecDoublePtr(left, n, &l_dbl);
        const double ls_val = left.is_scalar ? left.AsScalarDouble() : 0.0;
        const double* rp_ptr =
            right.is_scalar ? nullptr : EnsureVecDoublePtr(right, n, &r_dbl);
        const double rs_val = right.is_scalar ? right.AsScalarDouble() : 0.0;
        if (is_arith && dn == nullptr) {
          res.type = VT::kDouble;
          res.owned_doubles.resize(n);
          bool ovf = false;
          if (TrySimdDoubleArith(bop, n, lp_ptr, ls_val, rp_ptr, rs_val,
                                 res.owned_doubles.data(), &ovf)) {
            if (ovf) {
              return false;
            }
            stack.push_back(std::move(res));
            break;
          }
        }
        const bool ok = DispatchVecPair<double>(
            lp_ptr, ls_val, rp_ptr, rs_val, [&](auto gl, auto gr) {
              if (!is_arith) {
                res.type = VT::kInt64;
                res.owned_ints.resize(n);
                return EvalVectorCompare(bop, n, gl, gr, res.owned_ints.data());
              }
              res.type = VT::kDouble;
              res.owned_doubles.resize(n);
              return EvalSelectedDoubleArith(bop, nullptr, n, gl, gr, dn,
                                             res.owned_doubles.data(), nullptr);
            });
        if (!ok) {
          return false;
        }
        stack.push_back(std::move(res));
        break;
      }
      case Op::kUnaryInt64:
      case Op::kUnaryDouble:
      case Op::kUnaryNumeric: {
        VecSlot child = pop_slot();
        if (inst.unary == UO::kIsNull || inst.unary == UO::kIsNotNull) {
          const bool want_null = inst.unary == UO::kIsNull;
          if (child.is_scalar || !child.has_null) {
            stack.push_back(VecSlot::ScalarInt(static_cast<int64_t>(
                child.is_scalar ? (want_null == child.scalar_null)
                                : !want_null)));
            break;
          }
          VecSlot res = VecSlot::OwnedInts(n);
          for (size_t i = 0; i < n; ++i) {
            res.owned_ints[i] =
                static_cast<int64_t>(want_null == (child.nulls[i] != 0));
          }
          stack.push_back(std::move(res));
          break;
        }
        if (child.is_scalar && child.scalar_null) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        if (!ValidateVecBool(child, n)) {
          return false;
        }
        if (child.is_scalar) {
          stack.push_back(VecSlot::ScalarInt(child.scalar_int ^ 1));
          break;
        }
        VecSlot res = VecSlot::OwnedInts(n);
        if (child.has_null) {
          res.has_null = true;
          res.nulls = std::move(child.nulls);
        }
        const int64_t* __restrict cp = child.Ints();
        for (size_t i = 0; i < n; ++i) {
          res.owned_ints[i] = cp[i] ^ 1;
        }
        stack.push_back(std::move(res));
        break;
      }
      case Op::kInStringSet:
      case Op::kInInt64Set: {
        VecSlot child = pop_slot();
        const bool text = inst.opcode == Op::kInStringSet;
        const auto idx = inst.operand;
        if (text) {
          if (idx >= string_sets_.size()) return false;
          if (!string_sets_[idx].non_empty) {
            stack.push_back(VecSlot::ScalarInt(0));
            break;
          }
        } else if (idx >= int_sets_.size() || !int_sets_[idx] ||
                   int_sets_[idx]->domain_type != VT::kInt64) {
          return false;
        }
        if (child.is_scalar && child.scalar_null) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        if (child.type != (text ? VT::kVarChar : VT::kInt64)) return false;
        // Use the same tri-state result as the row VM. A miss may be
        // unknown even for a non-null input if the set contains NULL.
        const auto probe = [&](size_t i) -> int8_t {
          if (!text)
            return int_sets_[idx]->ProbeInt64(
                child.is_scalar ? child.scalar_int : child.Ints()[i]);
          const auto& set = string_sets_[idx];
          return set.Contains(child.is_scalar ? child.scalar_varchar
                                              : child.StringViewAt(i))
                     ? 1
                     : (set.has_null ? -1 : 0);
        };
        if (child.is_scalar) {
          const auto hit = probe(0);
          stack.push_back(hit < 0 ? VecSlot::ScalarNull()
                                  : VecSlot::ScalarInt(hit));
          break;
        }
        VecSlot result = VecSlot::OwnedInts(n);
        result.nulls = std::move(child.nulls);
        result.has_null = child.has_null;
        for (size_t i = 0; i < n; ++i) {
          if (child.has_null && result.nulls[i]) continue;
          const auto hit = probe(i);
          if (hit < 0) {
            if (!result.has_null) result.nulls.assign(n, 0);
            result.has_null = true;
            result.nulls[i] = 1;
          } else {
            result.owned_ints[i] = hit;
          }
        }
        stack.push_back(std::move(result));
        break;
      }
      case Op::kInt64InRange: {
        VecSlot child = pop_slot();
        if (child.is_scalar && child.scalar_null) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        const Int64RangeSpec& spec = int64_ranges_[inst.operand];
        if (child.type != spec.expected_type) {
          return false;
        }
        if (child.is_scalar) {
          stack.push_back(VecSlot::ScalarInt(
              static_cast<int64_t>(spec.Contains(child.scalar_int))));
          break;
        }
        VecSlot res = VecSlot::OwnedInts(n);
        res.has_null = child.has_null;
        if (child.has_null) {
          res.nulls = std::move(child.nulls);
        }
        const int64_t* __restrict cp = child.Ints();
        const auto ulo = static_cast<uint64_t>(spec.lo);
        const uint64_t uwidth = static_cast<uint64_t>(spec.hi) - ulo;
        for (size_t i = 0; i < n; ++i) {
          res.owned_ints[i] = static_cast<int64_t>(
              (static_cast<uint64_t>(cp[i]) - ulo) <= uwidth);
        }
        stack.push_back(std::move(res));
        break;
      }
      case Op::kExtractDatePart: {
        VecSlot child = pop_slot();
        if (child.is_scalar && child.scalar_null) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        if (child.type == VT::kDate && inst.operand <= 2) {
          if (child.is_scalar) {
            const auto part =
                ExtractDatePartDays(child.scalar_int, inst.operand);
            if (!part.has_value()) {
              return false;
            }
            stack.push_back(VecSlot::ScalarInt(*part));
            break;
          }
          VecSlot res = VecSlot::OwnedInts(n);
          res.has_null = child.has_null;
          if (child.has_null) {
            res.nulls = std::move(child.nulls);
          }
          const int64_t* __restrict cp = child.Ints();
          for (size_t i = 0; i < n; ++i) {
            if (res.has_null && res.nulls[i] != 0) {
              res.owned_ints[i] = 0;
              continue;
            }
            const auto part = ExtractDatePartDays(cp[i], inst.operand);
            if (!part.has_value()) {
              return false;
            }
            res.owned_ints[i] = *part;
          }
          stack.push_back(std::move(res));
          break;
        }
        if (child.type == VT::kVarChar) {
          if (child.is_scalar) {
            int64_t fast = 0;
            if (!TryFastExtractIsoTimestampPart(child.scalar_varchar,
                                                inst.operand, &fast)) {
              return false;
            }
            stack.push_back(VecSlot::ScalarInt(fast));
            break;
          }
          if (child.borrowed_strings == nullptr) {
            return false;
          }
          VecSlot res = VecSlot::OwnedInts(n);
          res.has_null = child.has_null;
          if (child.has_null) {
            res.nulls = std::move(child.nulls);
          }
          const StringSlice* __restrict ls = child.borrowed_strings;
          int64_t* __restrict dst = res.owned_ints.data();
          for (size_t i = 0; i < n; ++i) {
            if (res.has_null && res.nulls[i] != 0) {
              dst[i] = 0;
              continue;
            }
            if (!TryFastExtractIsoTimestampPart(ls[i].View(), inst.operand,
                                                &dst[i])) {
              return false;
            }
          }
          stack.push_back(std::move(res));
          break;
        }
        return false;
      }
      case Op::kTimestampTrunc: {
        if (GetDefaultTimeZone() != "UTC") {
          return false;
        }
        VecSlot child = pop_slot();
        if (child.is_scalar && child.scalar_null) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        if (child.type != VT::kVarChar || child.is_scalar ||
            !child.HasStrings()) {
          return false;
        }
        VecSlot res;
        res.type = VT::kVarChar;
        res.has_null = child.has_null;
        if (child.has_null) {
          res.nulls = std::move(child.nulls);
        }
        res.owned_strings.resize(n);
        std::string* __restrict dst = res.owned_strings.data();
        const uint16_t mode = inst.operand;
        for (size_t i = 0; i < n; ++i) {
          if (res.has_null && res.nulls[i] != 0) {
            continue;
          }
          const std::string_view sv = child.StringViewAt(i);
          int y = 0, mo = 0, d = 0, h = 0, mi = 0, s = 0;
          if (!TryParseIsoTimestamp19(sv, &y, &mo, &d, &h, &mi, &s)) {
            return false;
          }
          std::string& out_s = dst[i];
          out_s.resize(22);
          std::memcpy(out_s.data(), sv.data(), 19);
          out_s[10] = ' ';
          if (mode >= 1) {
            out_s[17] = '0';
            out_s[18] = '0';
          }
          if (mode >= 2) {
            out_s[14] = '0';
            out_s[15] = '0';
          }
          if (mode >= 3) {
            out_s[11] = '0';
            out_s[12] = '0';
          }
          out_s[19] = '+';
          out_s[20] = '0';
          out_s[21] = '0';
        }
        stack.push_back(std::move(res));
        break;
      }
      default:
        return false;
    }
  }
  if (select)
    return stack.size() == 3 &&
           EmitSelect(&stack[0], stack[1], stack[2], promote, n, out);
  if (coalesce)
    return stack.size() == 2 &&
           EmitSelect(nullptr, stack[1], stack[0], promote, n, out);
  return stack.size() == 1 && EmitVecSlotToColumn(stack.back(), n, out);
}

namespace {
inline bool ResolveJumpTarget(size_t* pc, int32_t offset,
                              size_t code_size) noexcept {
  const int64_t target =
      static_cast<int64_t>(*pc) + static_cast<int64_t>(offset);
  if (offset <= 0 || target < 1 || std::cmp_greater(target, code_size)) {
    return false;
  }
  *pc = static_cast<size_t>(target) - 1;
  return true;
}
}  // namespace

template <typename LoadColumnFn>
Status BytecodeProgram::EvaluateCanonicalRow(std::vector<Value>* stack_ptr,
                                             LoadColumnFn&& load_col) const {
  std::vector<Value>& stack = *stack_ptr;
  stack.clear();
  auto require = [&](size_t n) -> Status {
    return stack.size() < n
               ? StatusError(SC::kCorrupt, "bytecode stack underflow")
               : Status::kSuccess;
  };
  auto check_idx = [](size_t idx, size_t sz, const char* msg) -> Status {
    return idx >= sz ? StatusError(SC::kCorrupt, msg) : Status::kSuccess;
  };
  auto jump_to = [&](size_t* pc, int32_t target) -> Status {
    return ResolveJumpTarget(pc, target, instructions_.size())
               ? Status::kSuccess
               : StatusError(SC::kCorrupt, "invalid bytecode jump");
  };
  auto pop_one = [&]() {
    Value v = std::move(stack.back());
    stack.pop_back();
    return v;
  };
  auto apply_unary = [&](auto&& fn) -> Status {
    RETURN_IF_FAIL(require(1));
    ASSIGN_OR_RETURN(Value, r, fn(stack.back()));
    stack.back() = std::move(r);
    return Status::kSuccess;
  };
  auto apply_spec = [&](const auto& table, uint16_t idx, const char* msg,
                        auto&& fn) -> Status {
    RETURN_IF_FAIL(require(1));
    RETURN_IF_FAIL(check_idx(idx, table.size(), msg));
    ASSIGN_OR_RETURN(Value, r, fn(stack.back(), table[idx]));
    stack.back() = std::move(r);
    return Status::kSuccess;
  };
  for (size_t pc = 0; pc < instructions_.size(); ++pc) {
    const BytecodeInstruction& ins = instructions_[pc];
    switch (ins.opcode) {
      case Op::kLoadColumn: {
        ASSIGN_OR_RETURN(Value, loaded, load_col(ins.operand));
        stack.push_back(std::move(loaded));
        break;
      }
      case Op::kLoadConstant:
        RETURN_IF_FAIL(check_idx(ins.operand, constants_.size(),
                                 "bytecode constant operand out of range"));
        stack.push_back(constants_[ins.operand]);
        break;
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue: {
        RETURN_IF_FAIL(require(1));
        const Value& top = stack.back();
        const bool is_true = ins.opcode == Op::kJumpIfTrue;
        if (ins.operand != 0 && !top.IsNull() &&
            (top.type != VT::kInt64 || top.IsUnsigned() ||
             top.value.int_value < 0 || top.value.int_value > 1)) {
          return StatusError(SC::kInvalidArgument,
                             is_true ? "OR requires BOOL operands"
                                     : "AND requires BOOL operands");
        }
        if (!top.IsNull() && top.Truthy() == is_true) {
          stack.back() = Value(is_true);
          RETURN_IF_FAIL(jump_to(&pc, ins.jump_target));
        }
        break;
      }
      case Op::kJumpIfNotNull:
        RETURN_IF_FAIL(require(1));
        if (!stack.back().IsNull()) {
          RETURN_IF_FAIL(jump_to(&pc, ins.jump_target));
        }
        break;
      case Op::kJump:
        RETURN_IF_FAIL(jump_to(&pc, ins.jump_target));
        break;
      case Op::kBinaryInt64:
      case Op::kBinaryDouble:
      case Op::kBinaryVarchar:
      case Op::kBinaryDate:
      case Op::kBinaryNumeric: {
        RETURN_IF_FAIL(require(2));
        Value right = pop_one(), left = pop_one();
        if (ins.opcode == Op::kBinaryVarchar && ins.operand != 0) {
          ApplyBinaryCollationOverride(ins.operand, &left, &right);
        }
        ASSIGN_OR_RETURN(Value, combined,
                         TryEvaluateBinary(ins.binary, left, right));
        stack.push_back(std::move(combined));
        break;
      }
      case Op::kUnaryInt64:
      case Op::kUnaryDouble:
      case Op::kUnaryNumeric:
        RETURN_IF_FAIL(apply_unary(
            [&](const Value& v) { return TryEvaluateUnary(ins.unary, v); }));
        break;
      case Op::kExtractDatePart:
        RETURN_IF_FAIL(apply_unary([&](const Value& v) {
          return TryExtractDatePart(v, ins.operand);
        }));
        break;
      case Op::kTimestampTrunc:
        RETURN_IF_FAIL(apply_unary(
            [&](const Value& v) { return TryTimestampTrunc(v, ins.operand); }));
        break;
      case Op::kByteLength:
      case Op::kCharLength:
      case Op::kAbs:
        RETURN_IF_FAIL(apply_unary([&](const Value& v) {
          return ins.opcode == Op::kAbs
                     ? TryAbsValue(v)
                     : TryEvalTextLength(v, ins.opcode == Op::kCharLength);
        }));
        break;
      case Op::kPop:
      case Op::kDup:
        if (stack.size() <= ins.operand) {
          return StatusError(SC::kInvalidArgument,
                             "bytecode stack index out of range");
        }
        if (ins.opcode == Op::kPop) {
          stack.erase(stack.end() - 1 - ins.operand);
        } else {
          stack.push_back(stack[stack.size() - 1 - ins.operand]);
        }
        break;
      case Op::kCast:
        RETURN_IF_FAIL(apply_spec(
            casts_, ins.operand, "bytecode cast operand out of range",
            [](const Value& v, const CastSpec& s) {
              return TryCastValue(v, s.target_type_name, s.target_value_type,
                                  s.return_null_on_error);
            }));
        break;
      case Op::kInStringSet:
        RETURN_IF_FAIL(apply_spec(string_sets_, ins.operand,
                                  "bytecode string set operand out of range",
                                  TryEvalInStringSetCanonical));
        break;
      case Op::kInInt64Set:
        RETURN_IF_FAIL(require(1));
        if (ins.operand >= int_sets_.size() || !int_sets_[ins.operand]) {
          return StatusError(SC::kCorrupt,
                             "bytecode int set operand out of range");
        }
        RETURN_IF_FAIL(apply_unary([&](const Value& v) {
          return TryEvalInInt64SetCanonical(v, *int_sets_[ins.operand]);
        }));
        break;
      case Op::kSubstr: {
        const bool has_len = ins.operand == 3;
        RETURN_IF_FAIL(require(has_len ? 3 : 2));
        Value len_v = has_len ? pop_one() : Value();
        Value start_v = pop_one(), str_v = pop_one();
        ASSIGN_OR_RETURN(
            Value, sub_v,
            TryEvalSubstrCanonical(str_v, start_v, has_len ? &len_v : nullptr));
        stack.push_back(std::move(sub_v));
        break;
      }
      case Op::kInt64InRange:
        RETURN_IF_FAIL(apply_spec(int64_ranges_, ins.operand,
                                  "bytecode int64-range operand out of bounds",
                                  TryEvalInt64InRangeCanonical));
        break;
      case Op::kDivInt64Const:
      case Op::kModInt64Const:
        RETURN_IF_FAIL(
            apply_spec(reciprocals_, ins.operand,
                       "bytecode reciprocal operand out of bounds",
                       [&](const Value& v, const ReciprocalDivModSpec& s) {
                         return TryEvalReciprocalDivModCanonical(
                             v, s, ins.opcode == Op::kDivInt64Const);
                       }));
        break;
      case Op::kRowInMask: {
        RETURN_IF_FAIL(check_idx(ins.operand, row_in_masks_.size(),
                                 "bytecode row-in-mask operand out of bounds"));
        const RowInMaskSpec& spec = row_in_masks_[ins.operand];
        const uint32_t k = spec.num_fields;
        if (k == 0) {
          return StatusError(SC::kCorrupt, "bytecode stack underflow");
        }
        RETURN_IF_FAIL(require(k));
        const size_t base = stack.size() - k;
        ASSIGN_OR_RETURN(
            Value, res,
            TryEvalRowInMaskCanonical(
                std::span<const Value>(stack.data() + base, k), spec));
        stack.resize(base);
        stack.push_back(std::move(res));
        break;
      }
      case Op::kRound:
        RETURN_IF_FAIL(apply_spec(rounds_, ins.operand,
                                  "bytecode round operand out of bounds",
                                  TryEvalRoundCanonical));
        break;
    }
  }
  if (stack.size() != 1) {
    return StatusError(SC::kRuntimeError, "invalid bytecode stack");
  }
  return Status::kSuccess;
}

StatusOr<ColumnVector> BytecodeProgram::TryEvaluateBatch(
    const DataChunk& input) const {
  ColumnVector result(VT::kNull, input.Size());
  if (input.Size() == 0) {
    return result;
  }
  if (TryEvaluateBatchVectorized(input, &result)) {
    return result;
  }
  result.Reset();
  result.Reserve(input.Size());
  std::vector<Value> stack;
  stack.reserve(instructions_.size());
  for (size_t row = 0; row < input.Size(); ++row) {
    RETURN_IF_FAIL(
        EvaluateCanonicalRow(&stack, [&](uint16_t operand) -> StatusOr<Value> {
          if (operand >= input.ColumnCount()) {
            return StatusError(SC::kCorrupt,
                               "bytecode column operand out of range");
          }
          return input.ColumnAt(operand).ValueAt(input.MapRowIndex(row));
        }));
    result.Append(stack.back());
  }
  return result;
}

ColumnVector BytecodeProgram::EvaluateBatch(const DataChunk& input) const {
  return ExcShimUnwrap(TryEvaluateBatch(input),
                       "BytecodeProgram::EvaluateBatch");
}

StatusOr<Value> BytecodeProgram::TryEvaluateRow(const Row& row) const {
  static thread_local std::vector<Value> stack;
  stack.clear();
  const ScopeExit stack_guard([&] { stack.clear(); });
  stack.reserve(instructions_.size());
  RETURN_IF_FAIL(
      EvaluateCanonicalRow(&stack, [&](uint16_t operand) -> StatusOr<Value> {
        if (operand >= row.Count()) {
          return StatusError(SC::kInvalidArgument,
                             "bytecode kLoadColumn operand out of row range");
        }
        return row[operand];
      }));
  return std::move(stack.back());
}

Value BytecodeProgram::EvaluateRow(const Row& row) const {
  return ExcShimUnwrap(TryEvaluateRow(row), "BytecodeProgram::EvaluateRow");
}

namespace {

// One boxing-free stack slot: the raw payload plus the runtime type.  Doubles
// ride in the same int64 payload through memcpy on push/pop.  VARCHAR
// operands carry a view into the row cell (or program constant) so string
// compares avoid Value construction; collated strings are rejected by
// FastSlotFromValue and fall back to the AST path.
struct FastSlot {
  int64_t bits{};
  VT type{VT::kNull};
  bool is_null{};
  std::string_view text;
  bool is_substring{false};
};

inline FastSlot MakeFastNull() noexcept {
  return {.bits = 0, .type = VT::kNull, .is_null = true, .text = {}};
}
inline FastSlot MakeFastInt(int64_t v, VT t = VT::kInt64) noexcept {
  return {.bits = v, .type = t, .is_null = false, .text = {}};
}
inline FastSlot MakeFastDouble(double v) noexcept {
  return {.bits = std::bit_cast<int64_t>(v),
          .type = VT::kDouble,
          .is_null = false,
          .text = {}};
}
inline FastSlot MakeFastText(std::string_view s, bool substr = false) noexcept {
  return {.bits = 0,
          .type = VT::kVarChar,
          .is_null = false,
          .text = s,
          .is_substring = substr};
}

bool FastTruthy(const FastSlot& slot) noexcept {
  if (slot.is_null) {
    return false;
  }
  if (slot.type == VT::kInt64) {
    return slot.bits != 0;
  }
  return slot.type != VT::kDouble || std::bit_cast<double>(slot.bits) != 0.0;
}

void FastSlotToDouble(const FastSlot& slot, double* out) noexcept {
  *out = slot.type == VT::kDouble ? std::bit_cast<double>(slot.bits)
                                  : static_cast<double>(slot.bits);
}

FastSlot FastSlotFromValue(const Value& value, bool* unsupported) noexcept {
  if (value.IsNull()) {
    return {.bits = 0, .type = value.type, .is_null = true, .text = {}};
  }
  switch (value.type) {
    case VT::kInt64:
    case VT::kDate:
      if (value.IsUnsigned()) {
        *unsupported = true;
        return MakeFastNull();
      }
      return MakeFastInt(value.value.int_value, value.type);
    case VT::kDouble:
      return MakeFastDouble(value.value.double_value);
    case VT::kVarChar:
      if (value.Collation() != 0 || value.IsInterval()) {
        *unsupported = true;
        return MakeFastNull();
      }
      return MakeFastText(value.value.varchar_value);
    case VT::kNull:
      return MakeFastNull();
    default:
      *unsupported = true;
      return MakeFastNull();
  }
}

Value FastValueFromSlot(const FastSlot& slot) {
  if (slot.is_null) {
    return {};
  }
  switch (slot.type) {
    case VT::kInt64:
      return Value(slot.bits);  // NOLINT(modernize-return-braced-init-list)
    case VT::kDouble:
      return Value(std::bit_cast<double>(
          slot.bits));  // NOLINT(modernize-return-braced-init-list)
    case VT::kDate:
      return Value::DateFromDays(slot.bits);
    case VT::kVarChar: {
      Value string_value;
      string_value.type = VT::kVarChar;
      string_value.value.varchar_value = slot.text;
      return string_value;
    }
    default:
      return {};
  }
}

using FastEvalStatus = FE;

thread_local bool g_fast_eval_in_use = false;
thread_local std::vector<FastSlot> g_fast_eval_stack;

constexpr size_t kFastStackInlineCapacity = 16;

// Fixed-capacity stack for <=16-insn fast programs; FastSlot is trivially
// copyable so slots_ avoids zero-init per row.
class InlineFastStack {
 public:
  [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
  [[nodiscard]] size_t size() const noexcept { return size_; }
  FastSlot& back() noexcept {
    assert(size_ > 0);
    return slots_[size_ - 1];
  }
  [[nodiscard]] const FastSlot& back() const noexcept {
    assert(size_ > 0);
    return slots_[size_ - 1];
  }
  FastSlot& operator[](size_t index) noexcept {
    assert(index < size_);
    return slots_[index];
  }
  const FastSlot& operator[](size_t index) const noexcept {
    assert(index < size_);
    return slots_[index];
  }
  void push_back(const FastSlot& slot) noexcept {
    assert(size_ < kFastStackInlineCapacity);
    slots_[size_++] = slot;
  }
  void pop_back() noexcept {
    assert(size_ > 0);
    --size_;
  }
  void resize(size_t new_size) noexcept {
    assert(new_size <= size_);
    size_ = new_size;
  }
  void erase_at(size_t index) noexcept {
    assert(index < size_);
    for (size_t i = index; i + 1 < size_; ++i) {
      slots_[i] = slots_[i + 1];
    }
    --size_;
  }

 private:
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
  std::array<FastSlot, kFastStackInlineCapacity> slots_;
  size_t size_{0};
};

static_assert(std::is_trivially_copyable_v<FastSlot>);
static_assert(std::is_trivially_destructible_v<FastSlot>);

inline bool IsFastColumnarNumeric(const BytecodeColumnView& v,
                                  bool allow_double) noexcept {
  if (!v.is_uniform || v.is_unsigned || v.has_null) {
    return false;
  }
  if (v.type != VT::kInt64 && (!allow_double || v.type != VT::kDouble)) {
    return false;
  }
  switch (v.encoding) {
    case BytecodeColumnView::Encoding::kFlat:
      return v.type == VT::kInt64
                 ? v.ints != nullptr
                 : (v.doubles != nullptr || v.raw_double_bits != nullptr);
    case BytecodeColumnView::Encoding::kConstant:
      return !v.const_is_null;
    case BytecodeColumnView::Encoding::kFrameOfReference:
      return v.type == VT::kInt64 &&
             (v.for_width == 0 || v.for_bytes != nullptr);
    case BytecodeColumnView::Encoding::kDictionary:
      return false;
  }
  return false;
}

inline int64_t ReadFastColumnarInt(const BytecodeColumnView& v,
                                   size_t r) noexcept {
  switch (v.encoding) {
    case BytecodeColumnView::Encoding::kFlat:
      return v.ints[r];
    case BytecodeColumnView::Encoding::kConstant:
      return v.const_int;
    case BytecodeColumnView::Encoding::kFrameOfReference:
      return v.ForIntAt(r);
    case BytecodeColumnView::Encoding::kDictionary:
      return 0;
  }
  return 0;
}

inline double ReadFastColumnarDouble(const BytecodeColumnView& v,
                                     size_t r) noexcept {
  if (v.type == VT::kInt64) {
    return static_cast<double>(ReadFastColumnarInt(v, r));
  }
  if (v.encoding == BytecodeColumnView::Encoding::kConstant) {
    return v.const_double;
  }
  if (v.encoding == BytecodeColumnView::Encoding::kFlat) {
    return v.doubles != nullptr ? v.doubles[r]
                                : std::bit_cast<double>(v.raw_double_bits[r]);
  }
  return 0.0;
}

bool EvalFastLogicalBinary(BO op, const FastSlot& left, const FastSlot& right,
                           FastSlot* out, const char** err_msg) noexcept {
  auto bool_ok = [](const FastSlot& s) noexcept {
    return s.is_null ||
           (s.type == VT::kInt64 && static_cast<uint64_t>(s.bits) <= 1);
  };
  if (!bool_ok(left) || !bool_ok(right)) {
    *err_msg = op == BO::kAnd ? "AND requires BOOL operands"
                              : (op == BO::kOr ? "OR requires BOOL operands"
                                               : "XOR requires BOOL operands");
    return false;
  }
  const bool lt = FastTruthy(left), rt = FastTruthy(right);
  if (op == BO::kXor) {
    *out = (left.is_null || right.is_null) ? MakeFastNull()
                                           : MakeFastInt(lt != rt ? 1 : 0);
    return true;
  }
  const bool absorbing = op == BO::kOr;
  if ((!left.is_null && lt == absorbing) ||
      (!right.is_null && rt == absorbing)) {
    *out = MakeFastInt(static_cast<int64_t>(absorbing));
  } else if (left.is_null || right.is_null) {
    *out = MakeFastNull();
  } else {
    *out = MakeFastInt(static_cast<int64_t>(!absorbing));
  }
  return true;
}

FE EvalFastDistinctBinary(BO op, const FastSlot& left, const FastSlot& right,
                          FastSlot* out) {
  bool equal = false;
  if (left.is_null || right.is_null) {
    equal = left.is_null && right.is_null;
  } else if ((left.type != VT::kInt64 && left.type != VT::kDouble) ||
             (right.type != VT::kInt64 && right.type != VT::kDouble)) {
    return FE::kUnsupported;
  } else if (left.type == VT::kDouble || right.type == VT::kDouble) {
    double l = 0.0, r = 0.0;
    FastSlotToDouble(left, &l);
    FastSlotToDouble(right, &r);
    equal = l == r || (std::isnan(l) && std::isnan(r));
  } else {
    equal = left.bits == right.bits;
  }
  *out = MakeFastInt(
      static_cast<int64_t>(op == BO::kIsNotDistinctFrom ? equal : !equal));
  return FE::kDone;
}

inline FE FailFast(Status* error, SC code, const char* msg) {
  if (error != nullptr) {
    *error = StatusError(code, msg);
  }
  return FE::kError;
}

FE EvalFastTypedBinary(const BytecodeInstruction& ins, const FastSlot& left,
                       const FastSlot& right, FastSlot* out, Status* error) {
  const BO op = ins.binary;
  if (op == BO::kAnd || op == BO::kOr || op == BO::kXor) {
    const char* err = nullptr;
    return EvalFastLogicalBinary(op, left, right, out, &err)
               ? FE::kDone
               : FailFast(error, SC::kInvalidArgument, err);
  }
  if (op == BO::kIsDistinctFrom || op == BO::kIsNotDistinctFrom) {
    return EvalFastDistinctBinary(op, left, right, out);
  }
  if (left.is_null || right.is_null) {
    *out = MakeFastNull();
    return FE::kDone;
  }
  if (ins.opcode == Op::kBinaryInt64) {
    if (left.type != VT::kInt64 || right.type != VT::kInt64) {
      return FE::kUnsupported;
    }
    if (IsOrderedComparisonOp(op)) {
      bool ok = false;
      *out = MakeFastInt(static_cast<int64_t>(
          EvalScalarCompare(op, left.bits, right.bits, &ok)));
      return FE::kDone;
    }
    const char* err = nullptr;
    if (op == BO::kDivide) {
      double res = 0.0;
      if (!EvalDoubleArithmetic(BO::kDivide, static_cast<double>(left.bits),
                                static_cast<double>(right.bits), &res, &err)) {
        return FailFast(error, SC::kIsInfinity, err);
      }
      *out = MakeFastDouble(res);
      return FE::kDone;
    }
    if (op == BO::kModulo) {
      if (right.bits == 0) {
        return FailFast(error, SC::kIsInfinity, "modulo by zero");
      }
      if (left.bits == std::numeric_limits<int64_t>::min() &&
          right.bits == -1) {
        return FailFast(error, SC::kIsInfinity, "integer overflow on '%'");
      }
      *out = MakeFastInt(left.bits % right.bits);
      return FE::kDone;
    }
    if (IsAddSubMul(op)) {
      int64_t res = 0;
      if (!EvalInt64AddSubMul(op, left.bits, right.bits, &res, &err)) {
        return FailFast(error, SC::kIsInfinity, err);
      }
      *out = MakeFastInt(res);
      return FE::kDone;
    }
    return FE::kUnsupported;
  }
  if (ins.opcode == Op::kBinaryDate && left.type == VT::kDate &&
      right.type == VT::kDate && IsOrderedComparisonOp(op)) {
    bool ok = false;
    *out = MakeFastInt(static_cast<int64_t>(
        EvalScalarCompare(op, left.bits, right.bits, &ok)));
    return FE::kDone;
  }
  if (ins.opcode == Op::kBinaryVarchar && ins.operand == 0 &&
      left.type == VT::kVarChar && right.type == VT::kVarChar) {
    if (op == BO::kLike || op == BO::kNotLike) {
      if (HasTrailingUnescapedBackslash(right.text)) {
        return FailFast(
            error, SC::kInvalidArgument,
            "generic::out_of_range: LIKE pattern ends with a backslash");
      }
      const bool matched = EscapedLikeMatch(left.text, right.text);
      *out = MakeFastInt(
          static_cast<int64_t>(op == BO::kLike ? matched : !matched));
      return FE::kDone;
    }
    // Timestamp pairs need the same instant comparison as TryEvaluateBatch.
    if (IsOrderedComparisonOp(op) && !(LooksLikeTimestampText(right.text) &&
                                       LooksLikeTimestampText(left.text))) {
      bool ok = false;
      *out = MakeFastInt(static_cast<int64_t>(
          EvalScalarCompare(op, left.text, right.text, &ok)));
      return FE::kDone;
    }
  }
  if (ins.opcode == Op::kBinaryVarchar || ins.opcode == Op::kBinaryDate) {
    Value lv = FastValueFromSlot(left), rv = FastValueFromSlot(right);
    if (ins.opcode == Op::kBinaryVarchar && ins.operand != 0) {
      ApplyBinaryCollationOverride(ins.operand, &lv, &rv);
    }
    StatusOr<Value> combined = TryEvaluateBinary(op, lv, rv);
    if (!combined.HasValue()) {
      if (error != nullptr) {
        *error = combined.GetStatus();
      }
      return FE::kError;
    }
    bool unsupported = false;
    *out = FastSlotFromValue(combined.Value(), &unsupported);
    return (unsupported || out->type == VT::kVarChar) ? FE::kUnsupported
                                                      : FE::kDone;
  }
  if ((left.type != VT::kInt64 && left.type != VT::kDouble) ||
      (right.type != VT::kInt64 && right.type != VT::kDouble)) {
    return FE::kUnsupported;
  }
  double l = 0.0, r = 0.0;
  FastSlotToDouble(left, &l);
  FastSlotToDouble(right, &r);
  if (IsOrderedComparisonOp(op)) {
    bool ok = false;
    const bool res = (std::isnan(l) || std::isnan(r))
                         ? (op == BO::kNotEquals)
                         : EvalScalarCompare(op, l, r, &ok);
    *out = MakeFastInt(static_cast<int64_t>(res));
    return FE::kDone;
  }
  if (op == BO::kModulo) {
    if (left.type == VT::kDouble && right.type == VT::kDouble) {
      return FailFast(error, SC::kInvalidArgument,
                      "unsupported binary operation");
    }
    if (r == 0.0) {
      return FailFast(error, SC::kIsInfinity, "division by zero");
    }
    *out = MakeFastDouble(std::fmod(l, r));
    return FE::kDone;
  }
  if (!IsArithOp(op)) {
    return FE::kUnsupported;
  }
  double res = 0.0;
  const char* err = nullptr;
  if (!EvalDoubleArithmetic(op, l, r, &res, &err)) {
    return FailFast(error, SC::kIsInfinity, err);
  }
  *out = MakeFastDouble(res);
  return FE::kDone;
}

FE EvalFastUnary(UO op, const FastSlot& child, FastSlot* out, Status* error) {
  switch (op) {
    case UO::kIsNull:
    case UO::kIsNotNull:
      *out = MakeFastInt(
          static_cast<int64_t>(child.is_null == (op == UO::kIsNull)));
      return FE::kDone;
    case UO::kIsTrue:
    case UO::kIsNotTrue:
    case UO::kIsFalse:
    case UO::kIsNotFalse: {
      if (!child.is_null &&
          (child.type != VT::kInt64 || child.bits < 0 || child.bits > 1)) {
        return FailFast(error, SC::kInvalidArgument,
                        (op == UO::kIsTrue || op == UO::kIsNotTrue)
                            ? "IS TRUE requires a BOOL operand"
                            : "IS FALSE requires a BOOL operand");
      }
      const bool truthy = !child.is_null && FastTruthy(child);
      const bool res =
          op == UO::kIsTrue
              ? truthy
              : (op == UO::kIsNotTrue
                     ? !truthy
                     : (op == UO::kIsFalse ? (!child.is_null && !truthy)
                                           : (child.is_null || truthy)));
      *out = MakeFastInt(static_cast<int64_t>(res));
      return FE::kDone;
    }
    case UO::kNot:
      if (!child.is_null &&
          (child.type != VT::kInt64 || child.bits < 0 || child.bits > 1)) {
        return FailFast(error, SC::kInvalidArgument,
                        "NOT requires a BOOL operand");
      }
      *out = child.is_null
                 ? MakeFastNull()
                 : MakeFastInt(static_cast<int64_t>(!FastTruthy(child)));
      return FE::kDone;
    case UO::kMinus:
      if (child.is_null) {
        *out = MakeFastNull();
        return FE::kDone;
      }
      if (child.type == VT::kDouble) {
        *out = MakeFastDouble(-std::bit_cast<double>(child.bits));
        return FE::kDone;
      }
      if (child.type == VT::kInt64) {
        if (child.bits == std::numeric_limits<int64_t>::min()) {
          return FailFast(error, SC::kIsInfinity,
                          "integer overflow in unary minus");
        }
        *out = MakeFastInt(-child.bits);
        return FE::kDone;
      }
      return FailFast(error, SC::kInvalidArgument,
                      "unary minus requires a number");
    case UO::kBitwiseNot:
      if (child.is_null) {
        *out = MakeFastNull();
        return FE::kDone;
      }
      if (child.type != VT::kInt64) {
        return FailFast(error, SC::kInvalidArgument,
                        "bitwise not requires an integer");
      }
      *out =
          MakeFastInt(static_cast<int64_t>(~static_cast<uint64_t>(child.bits)));
      return FE::kDone;
    default:
      return FE::kUnsupported;
  }
}

template <typename Stack, typename LoadColFn>
FE ExecuteFastProgramImpl(Stack& stack, const BytecodeProgram& prog,
                          LoadColFn&& load_col, FastSlot* out_slot,
                          Status* error) {
  const auto& instructions = prog.Instructions();
  auto push_error = [error](SC code, const char* msg) {
    return FailFast(error, code, msg);
  };
  auto fail_status = [error](const Status& st) {
    if (error != nullptr) {
      *error = st;
    }
    return FE::kError;
  };
  auto pop_slot = [&]() {
    FastSlot s = stack.back();
    stack.pop_back();
    return s;
  };
  auto check_unary_idx = [&](uint16_t idx, size_t sz, const char* msg) {
    if (stack.empty()) {
      (void)push_error(SC::kCorrupt, "bytecode stack underflow");
      return false;
    }
    if (idx >= sz) {
      (void)push_error(SC::kCorrupt, msg);
      return false;
    }
    return true;
  };
  auto peek_spec = [&](uint16_t idx, size_t sz, const char* msg) -> FastSlot* {
    return check_unary_idx(idx, sz, msg) ? &stack.back() : nullptr;
  };
  for (size_t pc = 0; pc < instructions.size(); ++pc) {
    const BytecodeInstruction& ins = instructions[pc];
    switch (ins.opcode) {
      case Op::kJumpIfNotNull:
        if (stack.empty()) {
          return push_error(SC::kCorrupt, "bytecode stack underflow");
        }
        if (!stack.back().is_null &&
            !ResolveJumpTarget(&pc, ins.jump_target, instructions.size())) {
          return push_error(SC::kCorrupt, "invalid bytecode jump");
        }
        continue;
      case Op::kJump:
        if (!ResolveJumpTarget(&pc, ins.jump_target, instructions.size())) {
          return push_error(SC::kCorrupt, "invalid bytecode jump");
        }
        continue;
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue: {
        if (stack.empty()) {
          return push_error(SC::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot& top = stack.back();
        const bool is_true_jump = ins.opcode == Op::kJumpIfTrue;
        if (ins.operand != 0 && !top.is_null &&
            (top.type != VT::kInt64 || static_cast<uint64_t>(top.bits) > 1)) {
          return push_error(SC::kInvalidArgument,
                            is_true_jump ? "OR requires BOOL operands"
                                         : "AND requires BOOL operands");
        }
        if (!top.is_null && FastTruthy(top) == is_true_jump) {
          stack.back() = MakeFastInt(is_true_jump ? 1 : 0);
          if (!ResolveJumpTarget(&pc, ins.jump_target, instructions.size())) {
            return push_error(SC::kCorrupt, "invalid bytecode jump");
          }
        }
        continue;
      }
      case Op::kPop:
      case Op::kDup: {
        if (stack.size() <= ins.operand) {
          return push_error(SC::kInvalidArgument,
                            "bytecode stack index out of range");
        }
        const size_t idx = stack.size() - 1 - ins.operand;
        if (ins.opcode == Op::kDup) {
          stack.push_back(stack[idx]);
        } else if constexpr (std::is_same_v<Stack, InlineFastStack>) {
          stack.erase_at(idx);
        } else {
          stack.erase(stack.begin() + static_cast<std::ptrdiff_t>(idx));
        }
        continue;
      }
      case Op::kLoadColumn: {
        FastSlot loaded{};
        if (!load_col(ins.operand, &loaded)) {
          return FE::kUnsupported;
        }
        stack.push_back(loaded);
        continue;
      }
      case Op::kLoadConstant: {
        if (ins.operand >= prog.Constants().size()) {
          return push_error(SC::kCorrupt,
                            "bytecode constant operand out of range");
        }
        bool unsupported = false;
        stack.push_back(
            FastSlotFromValue(prog.Constants()[ins.operand], &unsupported));
        if (unsupported) {
          return FE::kUnsupported;
        }
        continue;
      }
      case Op::kBinaryInt64:
      case Op::kBinaryDouble:
      case Op::kBinaryVarchar:
      case Op::kBinaryDate:
      case Op::kBinaryNumeric: {
        if (stack.size() < 2) {
          return push_error(SC::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot right = pop_slot(), left = pop_slot();
        FastSlot res{};
        const FE st = EvalFastTypedBinary(ins, left, right, &res, error);
        if (st != FE::kDone) {
          return st;
        }
        stack.push_back(res);
        continue;
      }
      case Op::kUnaryInt64:
      case Op::kUnaryDouble:
      case Op::kUnaryNumeric: {
        if (stack.empty()) {
          return push_error(SC::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot child = pop_slot();
        FastSlot res{};
        const FE st = EvalFastUnary(ins.unary, child, &res, error);
        if (st != FE::kDone) {
          return st;
        }
        stack.push_back(res);
        continue;
      }
      case Op::kExtractDatePart: {
        if (stack.empty()) {
          return push_error(SC::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot child = pop_slot();
        if (child.is_null) {
          stack.push_back(MakeFastNull());
          continue;
        }
        if (child.type != VT::kDate || ins.operand >= 3) {
          return FE::kUnsupported;
        }
        const auto part = ExtractDatePartDays(child.bits, ins.operand);
        if (!part.has_value()) {
          return push_error(SC::kInvalidArgument, "DATE value out of range");
        }
        stack.push_back(MakeFastInt(*part));
        continue;
      }
      case Op::kTimestampTrunc:
        return FE::kUnsupported;
      case Op::kCast: {
        FastSlot* top = peek_spec(ins.operand, prog.Casts().size(),
                                  "bytecode cast operand out of range");
        if (top == nullptr) {
          return FE::kError;
        }
        const CastSpec& spec = prog.Casts()[ins.operand];
        if (top->is_null ||
            (spec.target_value_type == VT::kDate && top->type == VT::kDate)) {
          continue;
        }
        StatusOr<Value> casted =
            TryCastValue(FastValueFromSlot(*top), spec.target_type_name,
                         spec.target_value_type, spec.return_null_on_error);
        if (!casted.HasValue()) {
          return fail_status(casted.GetStatus());
        }
        if (casted.Value().type == VT::kVarChar) {
          return FE::kUnsupported;
        }
        bool unsupported = false;
        *top = FastSlotFromValue(casted.Value(), &unsupported);
        if (unsupported) {
          return FE::kUnsupported;
        }
        continue;
      }
      case Op::kAbs: {
        if (stack.empty()) {
          return push_error(SC::kCorrupt, "bytecode stack underflow");
        }
        FastSlot& top = stack.back();
        if (top.is_null) {
          continue;
        }
        if (top.type == VT::kInt64) {
          if (top.bits == std::numeric_limits<int64_t>::min()) {
            return push_error(SC::kIsInfinity, "integer overflow in ABS");
          }
          top.bits = std::abs(top.bits);
          continue;
        }
        if (top.type == VT::kDouble) {
          top = MakeFastDouble(std::fabs(std::bit_cast<double>(top.bits)));
          continue;
        }
        return push_error(SC::kInvalidArgument,
                          "ABS requires numeric argument");
      }
      case Op::kInStringSet: {
        FastSlot* top = peek_spec(ins.operand, prog.StringSets().size(),
                                  "bytecode string set operand out of range");
        if (top == nullptr) {
          return FE::kError;
        }
        const StringSetSpec& spec = prog.StringSets()[ins.operand];
        if (!spec.non_empty) {
          *top = MakeFastInt(0);
        } else if (!top->is_null) {
          if (top->type != VT::kVarChar) {
            return FE::kUnsupported;
          }
          *top = spec.Contains(top->text)
                     ? MakeFastInt(1)
                     : (spec.has_null ? MakeFastNull() : MakeFastInt(0));
        }
        continue;
      }
      case Op::kInInt64Set: {
        FastSlot* top = peek_spec(ins.operand, prog.IntSets().size(),
                                  "bytecode int set operand out of range");
        if (top == nullptr) {
          return FE::kError;
        }
        if (!prog.IntSets()[ins.operand]) {
          return push_error(SC::kCorrupt,
                            "bytecode int set operand out of range");
        }
        if (!top->is_null) {
          const CompiledInConstantSet& spec = *prog.IntSets()[ins.operand];
          if (top->type != spec.domain_type) {
            return FE::kUnsupported;
          }
          const int8_t hit = spec.ProbeInt64(top->bits);
          *top = hit < 0 ? MakeFastNull() : MakeFastInt(hit);
        }
        continue;
      }
      case Op::kSubstr: {
        const bool has_len = ins.operand == 3;
        if (stack.size() < (has_len ? 3 : 2)) {
          return push_error(SC::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot len_s = has_len ? pop_slot() : FastSlot{};
        const FastSlot start_s = pop_slot(), str_s = pop_slot();
        if (str_s.is_null || start_s.is_null || (has_len && len_s.is_null)) {
          stack.push_back(MakeFastNull());
          continue;
        }
        if (str_s.type != VT::kVarChar || start_s.type != VT::kInt64 ||
            (has_len && len_s.type != VT::kInt64)) {
          return FE::kUnsupported;
        }
        StatusOr<std::string_view> sub_or = TryEvalSubstrView(
            str_s.text, start_s.bits,
            has_len ? std::optional<int64_t>(len_s.bits) : std::nullopt);
        if (!sub_or.HasValue()) {
          return fail_status(sub_or.GetStatus());
        }
        stack.push_back(MakeFastText(sub_or.Value(), /*substr=*/true));
        continue;
      }
      case Op::kInt64InRange: {
        FastSlot* top = peek_spec(ins.operand, prog.Int64Ranges().size(),
                                  "bytecode int64-range operand out of bounds");
        if (top == nullptr) {
          return FE::kError;
        }
        if (!top->is_null) {
          const Int64RangeSpec& spec = prog.Int64Ranges()[ins.operand];
          if (top->type != spec.expected_type) {
            return FE::kUnsupported;
          }
          *top = MakeFastInt(static_cast<int64_t>(spec.Contains(top->bits)));
        }
        continue;
      }
      case Op::kDivInt64Const:
      case Op::kModInt64Const: {
        FastSlot* top = peek_spec(ins.operand, prog.Reciprocals().size(),
                                  "bytecode reciprocal operand out of bounds");
        if (top == nullptr) {
          return FE::kError;
        }
        if (!top->is_null) {
          if (top->type != VT::kInt64) {
            return FE::kUnsupported;
          }
          const ReciprocalDivModSpec& spec = prog.Reciprocals()[ins.operand];
          top->bits = ins.opcode == Op::kDivInt64Const ? spec.Div(top->bits)
                                                       : spec.Mod(top->bits);
        }
        continue;
      }
      case Op::kRowInMask: {
        if (ins.operand >= prog.RowInMasks().size()) {
          return push_error(SC::kCorrupt,
                            "bytecode row-in-mask operand out of bounds");
        }
        const RowInMaskSpec& spec = prog.RowInMasks()[ins.operand];
        const uint32_t k = spec.num_fields;
        if (k == 0 || stack.size() < k) {
          return push_error(SC::kCorrupt, "bytecode stack underflow");
        }
        const size_t base = stack.size() - k;
        for (uint32_t c = 0; c < k; ++c) {
          if (!stack[base + c].is_null && stack[base + c].type != VT::kInt64) {
            return FE::kUnsupported;
          }
        }
        const int8_t res = EvalRowInMaskBitset(
            spec, [&](uint32_t c) noexcept { return stack[base + c].is_null; },
            [&](uint32_t c) noexcept { return stack[base + c].bits; });
        stack.resize(base);
        stack.push_back(res > 0 ? MakeFastInt(1)
                                : (res < 0 ? MakeFastNull() : MakeFastInt(0)));
        continue;
      }
      case Op::kRound: {
        FastSlot* top = peek_spec(ins.operand, prog.Rounds().size(),
                                  "bytecode round operand out of bounds");
        if (top == nullptr) {
          return FE::kError;
        }
        if (top->is_null) {
          continue;
        }
        const RoundSpec& spec = prog.Rounds()[ins.operand];
        const bool trunc = spec.mode != RoundSpec::Mode::kRound;
        if (top->type == VT::kDouble) {
          const auto r = ScaleRoundDouble(std::bit_cast<double>(top->bits),
                                          spec.digits, trunc);
          if (!r.has_value()) {
            return push_error(SC::kIsInfinity, RoundOverflowMessage(spec.mode));
          }
          *top = MakeFastDouble(*r);
          continue;
        }
        if (top->type == VT::kInt64) {
          int64_t r = 0;
          if (!TryRoundSignedInt64(top->bits, spec.digits, trunc, &r)) {
            return push_error(SC::kIsInfinity, "integer overflow in ROUND");
          }
          top->bits = r;
          continue;
        }
        return FE::kUnsupported;
      }
      default:
        return FE::kUnsupported;
    }
  }
  if (stack.size() != 1) {
    return push_error(SC::kRuntimeError, "invalid bytecode stack");
  }
  *out_slot = stack.back();
  return FE::kDone;
}

template <typename LoadColFn>
FE ExecuteFastProgram(const BytecodeProgram& prog, LoadColFn&& load_col,
                      FastSlot* out_slot, Status* error) {
  const size_t n = prog.Instructions().size();
  if (n <= kFastStackInlineCapacity) {
    InlineFastStack stack;
    return ExecuteFastProgramImpl(
        stack, prog, std::forward<LoadColFn>(load_col), out_slot, error);
  }
  if (g_fast_eval_in_use) {
    return FE::kUnsupported;
  }
  g_fast_eval_in_use = true;
  const ScopeExit reentrancy_guard([] { g_fast_eval_in_use = false; });
  std::vector<FastSlot>& stack = g_fast_eval_stack;
  stack.clear();
  stack.reserve(n);
  return ExecuteFastProgramImpl(stack, prog, std::forward<LoadColFn>(load_col),
                                out_slot, error);
}

bool TryEval3InsnRowArith(const std::vector<BytecodeInstruction>& insns,
                          const std::vector<Value>& constants, const Row& row,
                          Value* out, Status* error, FE* ev_out) {
  if (insns.size() != 3) {
    return false;
  }
  const BytecodeInstruction &i0 = insns[0], &i1 = insns[1], &i2 = insns[2];
  if (!IsArithOp(i2.binary) ||
      (i2.opcode != Op::kBinaryDouble && i2.opcode != Op::kBinaryInt64)) {
    return false;
  }
  auto load_op = [&](const BytecodeInstruction& ins) -> const Value* {
    if (ins.opcode == Op::kLoadColumn) {
      return ins.operand < row.Count() ? &row[ins.operand] : nullptr;
    }
    if (ins.opcode == Op::kLoadConstant) {
      return ins.operand < constants.size() ? &constants[ins.operand] : nullptr;
    }
    return nullptr;
  };
  const Value *left = load_op(i0), *right = load_op(i1);
  if (left == nullptr || right == nullptr) {
    return false;
  }
  const bool dbl = i2.opcode == Op::kBinaryDouble;
  auto ok_t = [dbl](const Value& v) noexcept {
    return v.type == VT::kNull || (dbl && v.type == VT::kDouble) ||
           (v.type == VT::kInt64 && !v.IsUnsigned());
  };
  if (!ok_t(*left) || !ok_t(*right)) {
    return false;
  }
  if (left->IsNull() || right->IsNull()) {
    *out = Value();
    *ev_out = FE::kDone;
    return true;
  }
  const char* err_msg = nullptr;
  auto fail_inf = [&]() {
    if (error != nullptr) {
      *error = StatusError(SC::kIsInfinity, err_msg);
    }
    *ev_out = FE::kError;
    return true;
  };
  if (dbl || i2.binary == BO::kDivide) {
    auto to_d = [](const Value& v) noexcept {
      return v.type == VT::kDouble ? v.value.double_value
                                   : static_cast<double>(v.value.int_value);
    };
    double res = 0.0;
    if (!EvalDoubleArithmetic(i2.binary, to_d(*left), to_d(*right), &res,
                              &err_msg)) [[unlikely]] {
      return fail_inf();
    }
    *out = Value(res);
    *ev_out = FE::kDone;
    return true;
  }
  int64_t res = 0;
  if (!EvalInt64AddSubMul(i2.binary, left->value.int_value,
                          right->value.int_value, &res, &err_msg))
      [[unlikely]] {
    return fail_inf();
  }
  *out = Value(res);
  *ev_out = FE::kDone;
  return true;
}

}  // namespace

FE BytecodeProgram::TryEvaluateRowFast(const Row& row, Value* out,
                                       Status* error, const Row* tail) const {
  if (!fast_interpretable_) {
    return FE::kUnsupported;
  }
  if (!instructions_.empty() && instructions_.size() <= 3 &&
      instructions_[0].opcode == Op::kLoadColumn &&
      instructions_[0].operand < row.Count()) {
    const Value& value = row[instructions_[0].operand];
    if (instructions_.size() == 1) {
      *out = value;
      return FE::kDone;
    }
    const auto& test = instructions_[1];
    const bool negate = instructions_.size() == 3 &&
                        instructions_[2].opcode == Op::kUnaryInt64 &&
                        instructions_[2].unary == UO::kNot;
    if ((instructions_.size() == 2 || negate) &&
        test.opcode == Op::kUnaryInt64 &&
        (test.unary == UO::kIsNull || test.unary == UO::kIsNotNull)) {
      const bool result = (test.unary == UO::kIsNull) == value.IsNull();
      *out = Value(static_cast<int64_t>(result != negate));
      return FE::kDone;
    }
  }
  FE fast_3_ev = FE::kUnsupported;
  if (!tail && TryEval3InsnRowArith(instructions_, constants_, row, out, error,
                                    &fast_3_ev)) {
    return fast_3_ev;
  }
  FastSlot slot{};
  const auto load_col = [&](uint16_t operand, FastSlot* dst) {
    const Row* source = &row;
    size_t slot_index = operand;
    if (slot_index >= row.Count()) {
      slot_index -= row.Count();
      if (!tail || slot_index >= tail->Count()) return false;
      source = tail;
    }
    bool unsupported = false;
    *dst = FastSlotFromValue((*source)[slot_index], &unsupported);
    return !unsupported;
  };
  const FE status = ExecuteFastProgram(*this, load_col, &slot, error);
  if (status == FE::kDone) {
    *out = (slot.is_substring && !slot.is_null && slot.type == VT::kVarChar)
               ? Value(std::string(slot.text))
               : FastValueFromSlot(slot);
  }
  return status;
}

namespace {

bool SetTypedSlot(VT t, bool is_unsigned, bool is_interval, size_t idx,
                  const int64_t* iptr, const int64_t* raw_dptr,
                  const double* dptr, const std::string_view* sptr,
                  FastSlot* dst) noexcept {
  switch (t) {
    case VT::kInt64:
    case VT::kDate:
      if (is_unsigned || iptr == nullptr) {
        return false;
      }
      *dst = MakeFastInt(iptr[idx], t);
      return true;
    case VT::kDouble:
      if (raw_dptr != nullptr) {
        *dst = {.bits = raw_dptr[idx], .type = t, .is_null = false, .text = {}};
        return true;
      }
      if (dptr == nullptr) {
        return false;
      }
      *dst = MakeFastDouble(dptr[idx]);
      return true;
    case VT::kVarChar:
      if (is_interval || sptr == nullptr) {
        return false;
      }
      *dst = MakeFastText(sptr[idx]);
      return true;
    default:
      return false;
  }
}

bool LoadColumnarSlot(const BytecodeColumnView& view, size_t r, FastSlot* dst) {
  using Enc = BytecodeColumnView::Encoding;
  switch (view.encoding) {
    case Enc::kFlat: {
      if (!view.is_uniform) {
        if (view.fallback == nullptr) {
          return false;
        }
        bool unsupported = false;
        *dst = FastSlotFromValue(view.fallback[r], &unsupported);
        return !unsupported;
      }
      if (view.type == VT::kNull ||
          (view.has_null && view.nulls != nullptr && view.nulls[r] != 0)) {
        *dst = MakeFastNull();
        return true;
      }
      return SetTypedSlot(view.type, view.is_unsigned, view.is_interval, r,
                          view.ints, view.raw_double_bits, view.doubles,
                          view.strings, dst);
    }
    case Enc::kConstant:
      if (!view.is_uniform) {
        return false;
      }
      if (view.const_is_null || view.type == VT::kNull) {
        *dst = MakeFastNull();
        return true;
      }
      return SetTypedSlot(view.type, view.is_unsigned, view.is_interval, 0,
                          &view.const_int, nullptr, &view.const_double,
                          &view.const_string, dst);
    case Enc::kFrameOfReference:
      if (!view.is_uniform || view.is_unsigned ||
          (view.type != VT::kInt64 && view.type != VT::kDate)) {
        return false;
      }
      if (view.has_null && view.nulls != nullptr && view.nulls[r] != 0) {
        *dst = MakeFastNull();
        return true;
      }
      if (view.for_width != 0 && view.for_bytes == nullptr) {
        return false;
      }
      *dst = MakeFastInt(view.ForIntAt(r), view.type);
      return true;
    case Enc::kDictionary: {
      if (!view.is_uniform) {
        return false;
      }
      const uint32_t code = view.CheckedDictCodeAt(r);
      if (code == BytecodeColumnView::kNullDictCode) {
        *dst = MakeFastNull();
        return true;
      }
      if (view.type == VT::kVarChar) {
        if (view.is_interval || (view.dict_flat_str_offsets == nullptr &&
                                 view.dict_strings == nullptr)) {
          return false;
        }
        *dst = MakeFastText(view.DictStringAt(code));
        return true;
      }
      return SetTypedSlot(view.type, view.is_unsigned, view.is_interval, code,
                          view.dict_ints, nullptr, view.dict_doubles, nullptr,
                          dst);
    }
  }
  return false;
}

bool DemoteSinkToFallback(BytecodeColumnSink* sink, size_t n, size_t extra,
                          bool* demoted) {
  if (!sink->is_uniform || sink->fallback == nullptr) {
    return false;
  }
  std::vector<Value> out;
  out.reserve(n + extra);
  for (size_t k = 0; k < n; ++k) {
    if (sink->type == VT::kNull ||
        (sink->has_null && sink->nulls != nullptr && (*sink->nulls)[k] != 0)) {
      out.emplace_back();
      continue;
    }
    switch (sink->type) {
      case VT::kInt64:
        if (sink->ints == nullptr) {
          return false;
        }
        out.emplace_back((*sink->ints)[k]);
        if (sink->is_unsigned) {
          out.back().SetUnsigned();
        }
        break;
      case VT::kDate:
        if (sink->ints == nullptr) {
          return false;
        }
        out.push_back(Value::DateFromDays((*sink->ints)[k]));
        break;
      case VT::kDouble:
        if (sink->doubles == nullptr) {
          return false;
        }
        out.emplace_back((*sink->doubles)[k]);
        break;
      case VT::kVarChar: {
        if (sink->strings == nullptr) {
          return false;
        }
        Value sv;
        sv.CopyFromStringView((*sink->strings)[k]);
        if (sink->is_interval) {
          sv.SetInterval();
        }
        out.push_back(std::move(sv));
        break;
      }
      default:
        out.emplace_back();
        break;
    }
  }
  sink->is_uniform = false;
  sink->has_null = false;
  *demoted = true;
  *sink->fallback = std::move(out);
  return true;
}

bool AppendSinkUniformValues(BytecodeColumnSink* sink, VT type, size_t count,
                             int64_t bits, std::string_view text,
                             bool may_borrow_const, bool allow_default) {
  auto fill = [count](auto* vec, const auto& val) {
    if (vec == nullptr) {
      return false;
    }
    vec->insert(vec->end(), count, val);
    return true;
  };
  switch (type) {
    case VT::kInt64:
    case VT::kDate:
      return fill(sink->ints, bits);
    case VT::kDouble:
      return fill(sink->doubles, std::bit_cast<double>(bits));
    case VT::kVarChar:
      if (!fill(sink->strings, text)) {
        return false;
      }
      sink->may_borrow_constant_strings =
          sink->may_borrow_constant_strings || may_borrow_const;
      return true;
    default:
      return allow_default;
  }
}

bool AppendSinkSlotRepeated(BytecodeColumnSink* sink, const FastSlot& slot,
                            size_t count, bool may_borrow, size_t* sink_rows,
                            bool* demoted) {
  if (!sink->is_uniform) {
    if (sink->fallback == nullptr) {
      return false;
    }
    sink->fallback->insert(sink->fallback->end(), count,
                           FastValueFromSlot(slot));
    *sink_rows += count;
    return true;
  }
  if (slot.is_null) {
    if (sink->type != VT::kNull) {
      if (sink->nulls == nullptr) {
        return false;
      }
      if (!sink->has_null) {
        sink->has_null = true;
        sink->nulls->assign(*sink_rows, 0);
      }
      sink->nulls->insert(sink->nulls->end(), count, 1);
      if (!AppendSinkUniformValues(sink, sink->type, count, 0, {}, false,
                                   true)) {
        return false;
      }
    }
    *sink_rows += count;
    return true;
  }
  if (sink->type == VT::kNull) {
    if (slot.type == VT::kArray || slot.type == VT::kStruct ||
        slot.type == VT::kNumeric) {
      return false;
    }
    sink->type = slot.type;
    if (*sink_rows > 0) {
      if (sink->nulls == nullptr) {
        return false;
      }
      sink->has_null = true;
      sink->nulls->assign(*sink_rows, 1);
      if (!AppendSinkUniformValues(sink, sink->type, *sink_rows, 0, {}, false,
                                   true)) {
        return false;
      }
    }
  } else if (slot.type != sink->type ||
             (sink->is_unsigned && slot.type == VT::kInt64) ||
             (sink->is_interval && slot.type == VT::kVarChar)) {
    if (!DemoteSinkToFallback(sink, *sink_rows, count, demoted)) {
      return false;
    }
    sink->fallback->insert(sink->fallback->end(), count,
                           FastValueFromSlot(slot));
    *sink_rows += count;
    return true;
  }
  if (sink->has_null) {
    if (sink->nulls == nullptr) {
      return false;
    }
    sink->nulls->insert(sink->nulls->end(), count, 0);
  }
  if (!AppendSinkUniformValues(sink, slot.type, count, slot.bits, slot.text,
                               may_borrow, false)) {
    return false;
  }
  *sink_rows += count;
  return true;
}

template <bool kDouble, typename EvalFn>
std::optional<FE> TryDispatch3Insn(const BytecodeInstruction& i0,
                                   const BytecodeInstruction& i1,
                                   std::span<const BytecodeColumnView> cols,
                                   const std::vector<Value>& constants,
                                   EvalFn&& run) {
  if (i0.opcode == Op::kLoadConstant && i1.opcode == Op::kLoadConstant) {
    return std::nullopt;
  }
  auto with_op = [&](const BytecodeInstruction& ins,
                     auto&& cont) -> std::optional<FE> {
    if (ins.opcode == Op::kLoadColumn) {
      if (ins.operand >= cols.size()) {
        return std::nullopt;
      }
      const BytecodeColumnView& v = cols[ins.operand];
      if constexpr (!kDouble) {
        if (v.IsFlat() && v.is_uniform && !v.is_unsigned && !v.has_null &&
            v.type == VT::kInt64 && v.ints != nullptr) {
          const int64_t* p = v.ints;
          return cont([p](size_t idx) noexcept { return p[idx]; });
        }
      }
      if (!IsFastColumnarNumeric(v, kDouble)) {
        return std::nullopt;
      }
      const BytecodeColumnView copy = v;
      return cont([&copy](size_t idx) noexcept {
        if constexpr (kDouble) {
          return ReadFastColumnarDouble(copy, idx);
        } else {
          return ReadFastColumnarInt(copy, idx);
        }
      });
    }
    if (ins.opcode != Op::kLoadConstant || ins.operand >= constants.size()) {
      return std::nullopt;
    }
    const Value& cv = constants[ins.operand];
    if (cv.IsNull() || cv.IsUnsigned()) {
      return std::nullopt;
    }
    if constexpr (kDouble) {
      if (cv.type != VT::kDouble && cv.type != VT::kInt64) {
        return std::nullopt;
      }
      const double c = cv.type == VT::kDouble
                           ? cv.value.double_value
                           : static_cast<double>(cv.value.int_value);
      return cont([c](size_t) noexcept { return c; });
    } else {
      if (cv.type != VT::kInt64) {
        return std::nullopt;
      }
      const int64_t c = cv.value.int_value;
      return cont([c](size_t) noexcept { return c; });
    }
  };
  return with_op(i0, [&](auto gl) {
    return with_op(i1,
                   [&](auto gr) -> std::optional<FE> { return run(gl, gr); });
  });
}

struct SinkSnapshot {
  size_t nulls, ints, doubles, strings, fallback;
  VT type;
  bool is_uniform, has_null, borrowed;
  explicit SinkSnapshot(const BytecodeColumnSink* s)
      : nulls(s->nulls != nullptr ? s->nulls->size() : 0),
        ints(s->ints != nullptr ? s->ints->size() : 0),
        doubles(s->doubles != nullptr ? s->doubles->size() : 0),
        strings(s->strings != nullptr ? s->strings->size() : 0),
        fallback(s->fallback != nullptr ? s->fallback->size() : 0),
        type(s->type),
        is_uniform(s->is_uniform),
        has_null(s->has_null),
        borrowed(s->may_borrow_constant_strings) {}
  void Restore(BytecodeColumnSink* s) const {
    s->type = type;
    s->is_uniform = is_uniform;
    s->has_null = has_null;
    s->may_borrow_constant_strings = borrowed;
    auto trim = [](auto* vec, size_t sz) {
      if (vec != nullptr) {
        vec->resize(sz);
      }
    };
    trim(s->nulls, nulls);
    trim(s->ints, ints);
    trim(s->doubles, doubles);
    trim(s->strings, strings);
    trim(s->fallback, fallback);
  }
};

}  // namespace

std::optional<bool> BytecodeProgram::TryMatchPair(const DataChunk& left,
                                                  size_t left_row,
                                                  const DataChunk& right,
                                                  size_t right_row) const {
  if (!fast_interpretable_ || left_row >= left.Size() ||
      right_row >= right.Size())
    return {};
  const size_t l = left.MapRowIndex(left_row), r = right.MapRowIndex(right_row);
  auto load = [&](uint16_t operand, FastSlot* dst) {
    const bool first = operand < left.ColumnCount();
    const auto& chunk = first ? left : right;
    const size_t index = first ? operand : operand - left.ColumnCount();
    if (index >= chunk.ColumnCount()) return false;
    const auto& col = chunk.ColumnAt(index);
    const size_t row = first ? l : r;
    if (row >= col.Size() || col.IsHeterogeneous() || col.IsConstant())
      return false;
    if (col.IsNull(row)) {
      *dst = MakeFastNull();
      return true;
    }
    // Use the same typed loads as columnar execution. A null string
    // pointer defers string operations and their collation rules.
    return SetTypedSlot(col.Type(), col.IsUnsigned(), false, row,
                        col.IntegerData().data(), nullptr,
                        col.DoubleData().data(), nullptr, dst);
  };
  FastSlot result{};
  Status error;
  if (ExecuteFastProgram(*this, load, &result, &error) != FE::kDone) return {};
  if (result.is_null) return false;
  if (result.type != VT::kInt64) return {};
  return result.bits != 0;
}

FE BytecodeProgram::TryEvaluateColumnarBatch(
    std::span<const BytecodeColumnView> cols, const uint32_t* sel,
    size_t row_count, BytecodeColumnSink* sink, Status* error) const {
  if (row_count == 0) {
    return FE::kDone;
  }
  if (!fast_interpretable_ || sink == nullptr) {
    return FE::kUnsupported;
  }
  const SinkSnapshot snap(sink);
  size_t sink_rows = sink->initial_rows;
  bool demoted = false;
  auto fail_inf = [&](const char* msg) -> FE {
    snap.Restore(sink);
    return FailFast(error, SC::kIsInfinity, msg);
  };
  auto alloc_uniform_dst = [&](VT type, auto* vec) {
    sink->type = type;
    if (sink->has_null && sink->nulls != nullptr) {
      sink->nulls->resize(snap.nulls + row_count, 0);
    }
    const size_t base = vec->size();
    vec->resize(base + row_count);
    return vec->data() + base;
  };

  const bool empty_null_sink = sink->type == VT::kNull && sink_rows == 0;
  if (instructions_.size() == 3 &&
      instructions_[2].opcode == Op::kBinaryDouble &&
      IsArithOp(instructions_[2].binary) && sink->is_uniform &&
      sink->doubles != nullptr &&
      (sink->type == VT::kDouble || empty_null_sink)) {
    const BO bop = instructions_[2].binary;
    auto run_dbl = [&](auto get_l, auto get_r) -> FE {
      double* __restrict dst = alloc_uniform_dst(VT::kDouble, sink->doubles);
      const char* err = nullptr;
      return EvalSelectedDoubleArith(bop, sel, row_count, get_l, get_r, nullptr,
                                     dst, &err)
                 ? FE::kDone
                 : fail_inf(err);
    };
    if (const auto res = TryDispatch3Insn<true>(
            instructions_[0], instructions_[1], cols, constants_, run_dbl);
        res.has_value()) {
      return *res;
    }
  }

  const bool int_sink_ok = sink->is_uniform && sink->ints != nullptr &&
                           !sink->is_unsigned && !sink->is_interval &&
                           (sink->type == VT::kInt64 || empty_null_sink);
  if (int_sink_ok && instructions_.size() == 3 &&
      instructions_[2].opcode == Op::kBinaryInt64) {
    const BO bop = instructions_[2].binary;
    if (IsAddSubMul(bop) || IsOrderedComparisonOp(bop)) {
      auto run_int = [&](auto get_l, auto get_r) -> FE {
        int64_t* __restrict dst = alloc_uniform_dst(VT::kInt64, sink->ints);
        if (IsAddSubMul(bop)) {
          const char* err = nullptr;
          return EvalSelectedInt64Arith(bop, sel, row_count, get_l, get_r,
                                        nullptr, dst, &err)
                     ? FE::kDone
                     : fail_inf(err);
        }
        if (sel == nullptr) {
          EvalVectorCompare(bop, row_count, get_l, get_r, dst);
        } else {
          EvalVectorCompare(
              bop, row_count, [&](size_t i) noexcept { return get_l(sel[i]); },
              [&](size_t i) noexcept { return get_r(sel[i]); }, dst);
        }
        return FE::kDone;
      };
      if (const auto res = TryDispatch3Insn<false>(
              instructions_[0], instructions_[1], cols, constants_, run_int);
          res.has_value()) {
        return *res;
      }
    }
  }

  if (int_sink_ok && instructions_.size() == 2 &&
      instructions_[0].opcode == Op::kLoadColumn &&
      instructions_[0].operand < cols.size()) {
    const BytecodeColumnView& v = cols[instructions_[0].operand];
    const bool v_flat = v.IsFlat() && v.ints != nullptr;
    const bool v_for =
        v.encoding == BytecodeColumnView::Encoding::kFrameOfReference &&
        (v.for_width == 0 || v.for_bytes != nullptr);
    const BytecodeInstruction& i1 = instructions_[1];
    if (v.is_uniform && !v.is_unsigned && !v.has_null && (v_flat || v_for)) {
      auto dispatch_col = [&](auto run_fn) {
        if (v_flat) {
          const int64_t* __restrict src = v.ints;
          run_fn([src](size_t r) noexcept { return src[r]; });
        } else {
          run_fn([&](size_t r) noexcept { return v.ForIntAt(r); });
        }
      };
      if (i1.opcode == Op::kInt64InRange && i1.operand < int64_ranges_.size() &&
          v.type == int64_ranges_[i1.operand].expected_type) {
        const Int64RangeSpec& spec = int64_ranges_[i1.operand];
        int64_t* __restrict dst = alloc_uniform_dst(VT::kInt64, sink->ints);
        const auto ulo = static_cast<uint64_t>(spec.lo);
        const uint64_t uwidth = static_cast<uint64_t>(spec.hi) - ulo;
        dispatch_col([&](auto get_src) {
          ForEachSelectedRow(sel, row_count, [&](size_t i, size_t idx) {
            dst[i] = static_cast<int64_t>(
                (static_cast<uint64_t>(get_src(idx)) - ulo) <= uwidth);
          });
        });
        return FE::kDone;
      }
      if ((i1.opcode == Op::kDivInt64Const ||
           i1.opcode == Op::kModInt64Const) &&
          i1.operand < reciprocals_.size() && v.type == VT::kInt64) {
        const ReciprocalDivModSpec& spec = reciprocals_[i1.operand];
        const bool is_div = i1.opcode == Op::kDivInt64Const;
        int64_t* __restrict dst = alloc_uniform_dst(VT::kInt64, sink->ints);
        dispatch_col([&](auto get_src) {
          ForEachSelectedRow(sel, row_count, [&](size_t i, size_t idx) {
            dst[i] = is_div ? spec.Div(get_src(idx)) : spec.Mod(get_src(idx));
          });
        });
        return FE::kDone;
      }
    }
  }

  size_t current_row = 0;
  auto load_col = [&](uint16_t operand, FastSlot* dst) {
    return operand < cols.size() &&
           LoadColumnarSlot(cols[operand], current_row, dst);
  };
  const bool may_borrow = has_varchar_constant_ || has_substr_;
  auto append_slot = [&](const FastSlot& slot, size_t count = 1) -> bool {
    return AppendSinkSlotRepeated(sink, slot, count, may_borrow, &sink_rows,
                                  &demoted);
  };
  auto exec_current_row = [&](FastSlot* dst) -> FE {
    const FE st = ExecuteFastProgram(*this, load_col, dst, error);
    if (st != FE::kDone) {
      snap.Restore(sink);
    }
    return st;
  };

  bool all_constant_cols = true;
  int32_t single_non_const_col = -1;
  for (const BytecodeInstruction& ins : instructions_) {
    if (ins.opcode != Op::kLoadColumn) {
      continue;
    }
    if (ins.operand >= cols.size()) {
      all_constant_cols = false;
      single_non_const_col = -2;
      break;
    }
    if (cols[ins.operand].encoding != BytecodeColumnView::Encoding::kConstant) {
      all_constant_cols = false;
      if (single_non_const_col == -1) {
        single_non_const_col = static_cast<int32_t>(ins.operand);
      } else if (std::cmp_not_equal(single_non_const_col, ins.operand)) {
        single_non_const_col = -2;
      }
    }
  }

  auto emit_row = [&](size_t cnt = 1) -> FE {
    FastSlot slot{};
    if (const FE st = exec_current_row(&slot); st != FE::kDone) {
      return st;
    }
    if (!append_slot(slot, cnt)) {
      snap.Restore(sink);
      return FE::kUnsupported;
    }
    return FE::kDone;
  };
  if (all_constant_cols) {
    current_row = sel != nullptr ? sel[0] : 0;
    if (const FE st = emit_row(row_count); st != FE::kDone) {
      return st;
    }
  } else if (single_non_const_col >= 0 &&
             cols[static_cast<size_t>(single_non_const_col)].encoding ==
                 BytecodeColumnView::Encoding::kDictionary &&
             cols[static_cast<size_t>(single_non_const_col)].dict_entry_count <=
                 256 &&
             row_count >= 16 &&
             cols[static_cast<size_t>(single_non_const_col)].dict_entry_count <
                 row_count) {
    const BytecodeColumnView& dict_view =
        cols[static_cast<size_t>(single_non_const_col)];
    std::array<FastSlot, 257> slot_cache{};
    std::array<uint8_t, 257> slot_seen{};
    for (size_t i = 0; i < row_count; ++i) {
      current_row = sel != nullptr ? sel[i] : i;
      const uint32_t code = dict_view.CheckedDictCodeAt(current_row);
      const size_t key = code == BytecodeColumnView::kNullDictCode ? 256 : code;
      if (slot_seen[key] == 0) {
        if (const FE st = exec_current_row(&slot_cache[key]); st != FE::kDone) {
          return st;
        }
        slot_seen[key] = 1;
      }
      if (!append_slot(slot_cache[key])) {
        snap.Restore(sink);
        return FE::kUnsupported;
      }
    }
  } else {
    for (size_t i = 0; i < row_count; ++i) {
      current_row = sel != nullptr ? sel[i] : i;
      if (const FE st = emit_row(); st != FE::kDone) {
        return st;
      }
    }
  }
  if (demoted) {
    auto release = [](auto* vec) {
      if (vec != nullptr) {
        using Vec = std::remove_pointer_t<decltype(vec)>;
        Vec().swap(*vec);
      }
    };
    release(sink->nulls);
    release(sink->ints);
    release(sink->doubles);
    release(sink->strings);
  }
  return FE::kDone;
}

// In-process differential harnesses must be able to flip the bytecode switch
// between two executions of one statement. Mutating the environment with
// setenv/unsetenv while morsel workers call getenv is a data race (UB); this
// atomic override gives them a thread-safe channel. The environment variable
// remains the public, process-external switch.
namespace {
std::atomic<bool> g_bytecode_disabled_override{false};
}  // namespace

// Lean proof: lean/TinylambOpt/ResearchProofs/PlanCacheToggleInvalidation.lean
//   (sound)
uint8_t BytecodeOptToggleBits() noexcept {
  return CachedEnvDisableMask() & 0x0FU;
}

bool BytecodeEnabled() {
  if (g_bytecode_disabled_override.load(std::memory_order_acquire)) {
    return false;
  }
  // Uncached so single-threaded test harnesses can toggle via platform::SetEnv
  // between queries. Concurrent runtime toggling while queries are executing
  // MUST use SetBytecodeDisabledForProcess() instead of setenv/unsetenv.
  return !EnvDisabled("TINYLAMB_DISABLE_BYTECODE");
}

void SetBytecodeDisabledForProcess(bool disabled) {
  g_bytecode_disabled_override.store(disabled, std::memory_order_release);
}

StatusOr<Value> TryEvaluateRowAuto(const BytecodeProgram& program,
                                   const Row& row) {
  if (program.FastInterpretable()) {
    Value out;
    Status error{Status::kSuccess};
    switch (program.TryEvaluateRowFast(row, &out, &error)) {
      case BytecodeProgram::FastEval::kDone:
        return out;
      case BytecodeProgram::FastEval::kError:
        return error;
      case BytecodeProgram::FastEval::kUnsupported:
        break;
    }
  }
  return program.TryEvaluateRow(row);
}

}  // namespace tinylamb
