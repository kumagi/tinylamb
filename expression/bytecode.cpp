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

#include "common/constants.hpp"
#include "common/encoder.hpp"
#include "common/exc_shim.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/math_utils.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "executor/data_chunk.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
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
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

// Counts Unicode code points the same way the AST evaluator does: continuation
// bytes (0x80..0xBF) are skipped, so every well-formed sequence counts once.
int64_t Utf8CodePointCount(std::string_view s) {
  int64_t count = 0;
  for (const char ch : s) {
    if ((static_cast<unsigned char>(ch) & 0xC0U) != 0x80U) {
      ++count;
    }
  }
  return count;
}

ValueType ValueTypeFor(const Type& type) {
  switch (type.GetType()) {
    case TypeTag::kInteger:
    case TypeTag::kBigInt:
      return ValueType::kInt64;
    case TypeTag::kDouble:
      return ValueType::kDouble;
    case TypeTag::kNumeric:
      return ValueType::kNumeric;
    case TypeTag::kVarChar:
      return ValueType::kVarChar;
    case TypeTag::kBytes:
      return ValueType::kBytes;
    case TypeTag::kDate:
      return ValueType::kDate;
    case TypeTag::kArray:
      return ValueType::kArray;
    default:
      return ValueType::kNull;
  }
}

ExpressionRuleSet MakeValueRules(const ExpressionRuleSet& base_rules) {
  ExpressionRuleSet rules = base_rules;
  rules.Remove("inner_join_not_null_inference");
  // Truthiness-preserving collapses (x AND TRUE -> x, x OR x -> x,
  // NOT NOT x -> x, ...) are only sound where the result is consumed as a
  // predicate.  As a *value* the AST always normalizes these to
  // BOOLEAN (or NULL), while the collapsed operand may carry -1, "abc",
  // etc. (oracle-found: `(-1 OR -1)` -> AST TRUE, VM -1).
  for (const char* name :
       {"boolean_identity", "double_negation", "de_morgan",
        "xor_boolean_identity", "xor_to_or_and_not", "and_idempotent",
        "or_idempotent", "absorption_and", "absorption_or",
        "absorption_and_reversed", "absorption_or_reversed",
        "factor_or_common_and", "boolean_filter_pullup",
        // Neutral-constant identities drop the 0/1.0 operand, which
        // erases the INT64<->DOUBLE promotion the AST applies for
        // mixed-type arithmetic (`CASE..THEN 1.0..END * i` stays IEEE
        // double in the reference but becomes a checked INT64 kernel
        // after the fold).  Where both sides are statically INT64 the
        // kernel is identical anyway, so dropping the fold only gives
        // up work the VM can do at full speed.
        "identity_add_zero", "identity_subtract_zero", "identity_multiply_one",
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

std::optional<BytecodeOp> BinaryOpcode(ValueType type) {
  switch (type) {
    case ValueType::kInt64:
      return BytecodeOp::kBinaryInt64;
    case ValueType::kDouble:
      return BytecodeOp::kBinaryDouble;
    case ValueType::kVarChar:
      return BytecodeOp::kBinaryVarchar;
    case ValueType::kDate:
      return BytecodeOp::kBinaryDate;
    case ValueType::kNumeric:
      return BytecodeOp::kBinaryNumeric;
    case ValueType::kBytes:
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNull:
      return std::nullopt;
  }
  return std::nullopt;
}

StatusOr<Value> TryExtractDatePart(const Value& value, uint16_t part) {
  if (value.IsNull()) {
    return Value();
  }
  const auto forward_ast = [&]() {
    return ExecuteFunction(part == 0   ? "extract_year"
                           : part == 1 ? "extract_month"
                                       : "extract_day",
                           {value});
  };
  if (value.IsInterval() || value.type == ValueType::kVarChar) {
    return forward_ast();
  }
  if (value.type != ValueType::kDate) {
    return StatusError(StatusCode::kInvalidArgument,
                       "EXTRACT requires DATE or STRING");
  }
  if (value.value.int_value < kDateMinDays ||
      kDateMaxDays < value.value.int_value) {
    return StatusError(StatusCode::kInvalidArgument, "DATE value out of range");
  }
  const std::chrono::year_month_day ymd{std::chrono::sys_days{
      std::chrono::days{static_cast<int>(value.value.int_value)}}};
  if (part == 0) {
    return Value(static_cast<int64_t>(static_cast<int>(ymd.year())));
  }
  if (part == 1) {
    return Value(static_cast<int64_t>(static_cast<unsigned>(ymd.month())));
  }
  return Value(static_cast<int64_t>(static_cast<unsigned>(ymd.day())));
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
  if (expr->Type() == TypeTag::kFunctionCallExp &&
      expr->AsFunctionCallExpression().FuncName() == "collate") {
    return true;
  }
  return std::ranges::any_of(
      ExpressionChildren(expr),
      [](const Expression& ch) { return ContainsCollateCall(ch); });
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
    case TypeTag::kColumnValue: {
      const int offset = schema.Offset(expr->AsColumnValue().GetColumnName());
      if (offset < 0) {
        return true;
      }
      const Column& col = schema.GetColumn(offset);
      return col.Type() != ValueType::kInt64 || col.IsUnsigned();
    }
    case TypeTag::kConstantValue: {
      const Value& v = expr->AsConstantValue().GetValue();
      return !v.IsNull() && (v.type != ValueType::kInt64 || v.IsUnsigned());
    }
    case TypeTag::kCastExp: {
      const CastExpression& cast = expr->AsCastExpression();
      return cast.TargetValueType() != ValueType::kInt64 ||
             CaseInsensitiveContains(cast.TargetTypeName(), "uint");
    }
    case TypeTag::kUnaryExp:
    case TypeTag::kBinaryExp:
    case TypeTag::kFunctionCallExp:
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
      expr->Type() != TypeTag::kConstantValue) {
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
  if (!expression || expression->Type() != TypeTag::kConstantValue) {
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
    case TypeTag::kIntervalExp:
      return true;
    case TypeTag::kColumnValue: {
      const int offset = schema.Offset(expr->AsColumnValue().GetColumnName());
      return offset >= 0 &&
             schema.GetColumn(static_cast<size_t>(offset)).IsInterval();
    }
    case TypeTag::kConstantValue: {
      const auto value = TryReadConstantValue(expr);
      return !value.has_value() || value->IsInterval();
    }
    case TypeTag::kCastExp: {
      const std::string& target = expr->AsCastExpression().TargetTypeName();
      return target.size() == 8 && CaseInsensitiveContains(target, "interval");
    }
    case TypeTag::kFunctionCallExp: {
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
    case TypeTag::kBinaryExp:
    case TypeTag::kCaseExp:
      return std::ranges::any_of(ExpressionChildren(expr),
                                 [&](const Expression& child) {
                                   return StaticMayBeInterval(child, schema);
                                 });
    default:
      return false;
  }
}

bool IsStaticallyBoolForOrdering(const Expression& node) {
  if (!node) {
    return false;
  }
  if (node->Type() == TypeTag::kConstantValue) {
    const Value& v = node->AsConstantValue().GetValue();
    return v.IsNull() || (v.type == ValueType::kInt64 && !v.IsUnsigned() &&
                          (v.value.int_value == 0 || v.value.int_value == 1));
  }
  if (node->Type() == TypeTag::kUnaryExp) {
    switch (node->AsUnaryExpression().Op()) {
      case UnaryOperation::kNot:
      case UnaryOperation::kIsNull:
      case UnaryOperation::kIsNotNull:
      case UnaryOperation::kIsTrue:
      case UnaryOperation::kIsNotTrue:
      case UnaryOperation::kIsFalse:
      case UnaryOperation::kIsNotFalse:
        return true;
      default:
        return false;
    }
  }
  if (node->Type() == TypeTag::kBinaryExp) {
    switch (node->AsBinaryExpression().Op()) {
      case BinaryOperation::kEquals:
      case BinaryOperation::kNotEquals:
      case BinaryOperation::kLessThan:
      case BinaryOperation::kLessThanEquals:
      case BinaryOperation::kGreaterThan:
      case BinaryOperation::kGreaterThanEquals:
      case BinaryOperation::kIsDistinctFrom:
      case BinaryOperation::kIsNotDistinctFrom:
      case BinaryOperation::kAnd:
      case BinaryOperation::kOr:
      case BinaryOperation::kXor:
      case BinaryOperation::kLike:
      case BinaryOperation::kNotLike:
        return true;
      default:
        return false;
    }
  }
  return node->Type() == TypeTag::kInExp ||
         (node->Type() == TypeTag::kFunctionCallExp &&
          node->AsFunctionCallExpression().FuncName() == "regexp_contains");
}

// Lean proof: lean/TinylambOpt/FilterEvalOrder.lean (filter_eval_order_sound)
bool IsErrorFreePredicateForOrdering(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema, bool allow_volatile = true) {
  if (!expr) {
    return false;
  }
  const auto is_null_lit = [](const Expression& e) {
    return e && e->Type() == TypeTag::kConstantValue &&
           e->AsConstantValue().GetValue().IsNull();
  };
  switch (expr->Type()) {
    case TypeTag::kColumnValue:
      return schema.Offset(expr->AsColumnValue().GetColumnName()) >= 0;
    case TypeTag::kConstantValue:
      return true;
    case TypeTag::kUnaryExp: {
      const UnaryExpression& unary = expr->AsUnaryExpression();
      if (unary.Op() == UnaryOperation::kIsNull ||
          unary.Op() == UnaryOperation::kIsNotNull) {
        return IsErrorFreePredicateForOrdering(unary.Child(), schema,
                                               allow_volatile);
      }
      if (unary.Op() == UnaryOperation::kNot) {
        return IsStaticallyBoolForOrdering(unary.Child()) &&
               IsErrorFreePredicateForOrdering(unary.Child(), schema,
                                               allow_volatile);
      }
      return false;
    }
    case TypeTag::kBinaryExp: {
      const BinaryExpression& bin = expr->AsBinaryExpression();
      switch (bin.Op()) {
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
        case BinaryOperation::kIsDistinctFrom:
        case BinaryOperation::kIsNotDistinctFrom: {
          if (!IsErrorFreePredicateForOrdering(bin.Left(), schema,
                                               allow_volatile) ||
              !IsErrorFreePredicateForOrdering(bin.Right(), schema,
                                               allow_volatile)) {
            return false;
          }
          if (is_null_lit(bin.Left()) || is_null_lit(bin.Right())) {
            return true;
          }
          const ValueType lt = ValueTypeFor(bin.Left()->ResultType(schema));
          const ValueType rt = ValueTypeFor(bin.Right()->ResultType(schema));
          if (lt == ValueType::kArray || rt == ValueType::kArray ||
              lt == ValueType::kStruct || rt == ValueType::kStruct ||
              lt == ValueType::kNumeric || rt == ValueType::kNumeric ||
              lt == ValueType::kNull || rt == ValueType::kNull) {
            return false;
          }
          if (lt == ValueType::kVarChar && rt == ValueType::kVarChar) {
            if (StaticMayBeInterval(bin.Left(), schema) ||
                StaticMayBeInterval(bin.Right(), schema) ||
                !bin.Left()->TouchedColumns().empty() ||
                !bin.Right()->TouchedColumns().empty() ||
                HasStaticCollationConflict(bin.Left(), bin.Right())) {
              return false;
            }
          }
          return lt == rt ||
                 ((lt == ValueType::kInt64 || lt == ValueType::kDouble) &&
                  (rt == ValueType::kInt64 || rt == ValueType::kDouble));
        }
        case BinaryOperation::kAnd:
        case BinaryOperation::kOr:
        case BinaryOperation::kXor:
          return IsStaticallyBoolForOrdering(bin.Left()) &&
                 IsStaticallyBoolForOrdering(bin.Right()) &&
                 IsErrorFreePredicateForOrdering(bin.Left(), schema,
                                                 allow_volatile) &&
                 IsErrorFreePredicateForOrdering(bin.Right(), schema,
                                                 allow_volatile);
        case BinaryOperation::kLike:
        case BinaryOperation::kNotLike: {
          if (ContainsCollateCall(bin.Left()) ||
              ContainsCollateCall(bin.Right())) {
            return false;
          }
          if (!bin.Left() || !bin.Right() ||
              bin.Right()->Type() != TypeTag::kConstantValue ||
              ValueTypeFor(bin.Left()->ResultType(schema)) !=
                  ValueType::kVarChar ||
              ValueTypeFor(bin.Right()->ResultType(schema)) !=
                  ValueType::kVarChar) {
            return false;
          }
          const Value& pat = bin.Right()->AsConstantValue().GetValue();
          if (!pat.IsNull()) {
            if (pat.type != ValueType::kVarChar ||
                HasTrailingUnescapedBackslash(pat.value.varchar_value) ||
                HasStaticCollationConflict(bin.Left(), bin.Right())) {
              return false;
            }
            const bool left_has_cols = !bin.Left()->TouchedColumns().empty();
            const Collation lcol = StaticCollationOf(bin.Left());
            const Collation rcol = StaticCollationOf(bin.Right());
            if (left_has_cols && rcol != Collation::kNone) {
              return false;
            }
            if (HasUnescapedLikeUnderscore(pat.value.varchar_value) &&
                (left_has_cols || lcol != Collation::kNone ||
                 rcol != Collation::kNone)) {
              return false;
            }
          }
          return IsErrorFreePredicateForOrdering(bin.Left(), schema,
                                                 allow_volatile);
        }
        default:
          return false;
      }
    }
    case TypeTag::kInExp: {
      const InExpression& in = expr->AsInExpression();
      if (!IsErrorFreePredicateForOrdering(in.child_, schema, allow_volatile)) {
        return false;
      }
      const ValueType ct = ValueTypeFor(in.child_->ResultType(schema));
      if (ct == ValueType::kArray || ct == ValueType::kStruct ||
          ct == ValueType::kNumeric ||
          (ct == ValueType::kNull && !is_null_lit(in.child_))) {
        return false;
      }
      for (const Expression& cand : in.list_) {
        if (!cand || cand->Type() != TypeTag::kConstantValue) {
          return false;
        }
        const Value& cv = cand->AsConstantValue().GetValue();
        if (!cv.IsNull() && ValueTypeFor(cand->ResultType(schema)) != ct) {
          return false;
        }
      }
      if (ct == ValueType::kVarChar) {
        if (StaticMayBeInterval(in.child_, schema) ||
            std::ranges::any_of(in.list_,
                                [&](const Expression& item) {
                                  return StaticMayBeInterval(item, schema);
                                }) ||
            !in.child_->TouchedColumns().empty() ||
            std::ranges::any_of(in.list_, [&](const Expression& cand) {
              return HasStaticCollationConflict(in.child_, cand);
            })) {
          return false;
        }
      }
      return true;
    }
    case TypeTag::kFunctionCallExp: {
      const FunctionCallExpression& call = expr->AsFunctionCallExpression();
      if (call.FuncName() == "rand" && call.Args().empty()) {
        return allow_volatile;
      }
      if (call.FuncName() != "regexp_contains" || call.Args().size() != 2) {
        return false;
      }
      if (!IsErrorFreePredicateForOrdering(call.Args()[0], schema,
                                           allow_volatile) ||
          !call.Args()[1] ||
          call.Args()[1]->Type() != TypeTag::kConstantValue) {
        return false;
      }
      return call.Args()[1]->AsConstantValue().GetValue().IsNull();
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
    case TypeTag::kUnaryExp: {
      const UnaryExpression& u = expr->AsUnaryExpression();
      if (u.Op() == UnaryOperation::kIsNull ||
          u.Op() == UnaryOperation::kIsNotNull) {
        if (u.Child() && u.Child()->Type() == TypeTag::kColumnValue) {
          *tie_col_out =
              schema.Offset(u.Child()->AsColumnValue().GetColumnName());
        }
        return 1;
      }
      return PredicateOrderCost(u.Child(), schema, tie_col_out) + 1;
    }
    case TypeTag::kBinaryExp: {
      const BinaryExpression& bin = expr->AsBinaryExpression();
      if (bin.Op() == BinaryOperation::kLike ||
          bin.Op() == BinaryOperation::kNotLike) {
        return 25;
      }
      if (bin.Op() == BinaryOperation::kOr) {
        int dl = 0, dr = 0;
        return std::min(55, PredicateOrderCost(bin.Left(), schema, &dl) +
                                PredicateOrderCost(bin.Right(), schema, &dr));
      }
      const ValueType lt = ValueTypeFor(bin.Left()->ResultType(schema));
      const ValueType rt = ValueTypeFor(bin.Right()->ResultType(schema));
      if (lt == ValueType::kInt64 || lt == ValueType::kDate ||
          rt == ValueType::kInt64 || rt == ValueType::kDate) {
        if (bin.Left()->Type() == TypeTag::kColumnValue) {
          *tie_col_out =
              schema.Offset(bin.Left()->AsColumnValue().GetColumnName());
        } else if (bin.Right()->Type() == TypeTag::kColumnValue) {
          *tie_col_out =
              schema.Offset(bin.Right()->AsColumnValue().GetColumnName());
        }
        return 2;
      }
      return (lt == ValueType::kDouble || rt == ValueType::kDouble) ? 3 : 6;
    }
    case TypeTag::kInExp:
      return 8;
    case TypeTag::kFunctionCallExp:
      return expr->AsFunctionCallExpression().FuncName() == "regexp_contains"
                 ? 60
                 : 30;
    default:
      return 10;
  }
}

void FlattenAndConjuncts(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::vector<Expression>* out) {
  if (expr && expr->Type() == TypeTag::kBinaryExp &&
      expr->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
    FlattenAndConjuncts(expr->AsBinaryExpression().Left(), out);
    FlattenAndConjuncts(expr->AsBinaryExpression().Right(), out);
    return;
  }
  out->push_back(expr);
}

bool TryExtractInt64Bound(const Expression& expr, const Schema& schema,
                          uint16_t* col_out, ValueType* col_type_out,
                          int64_t* bound_out, bool* is_lower_out) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const BinaryExpression& bin = expr->AsBinaryExpression();
  Expression col_expr, const_expr;
  BinaryOperation op = bin.Op();
  if (bin.Left() && bin.Left()->Type() == TypeTag::kColumnValue &&
      bin.Right() && bin.Right()->Type() == TypeTag::kConstantValue) {
    col_expr = bin.Left();
    const_expr = bin.Right();
  } else if (bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue &&
             bin.Right() && bin.Right()->Type() == TypeTag::kColumnValue) {
    col_expr = bin.Right();
    const_expr = bin.Left();
    if (op == BinaryOperation::kLessThan) {
      op = BinaryOperation::kGreaterThan;
    } else if (op == BinaryOperation::kLessThanEquals) {
      op = BinaryOperation::kGreaterThanEquals;
    } else if (op == BinaryOperation::kGreaterThan) {
      op = BinaryOperation::kLessThan;
    } else if (op == BinaryOperation::kGreaterThanEquals) {
      op = BinaryOperation::kLessThanEquals;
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
  if ((col.Type() != ValueType::kInt64 && col.Type() != ValueType::kDate) ||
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
    case BinaryOperation::kGreaterThanEquals:
      is_lower = true;
      break;
    case BinaryOperation::kGreaterThan:
      if (val == std::numeric_limits<int64_t>::max()) {
        return false;
      }
      closed_bound = val + 1;
      is_lower = true;
      break;
    case BinaryOperation::kLessThanEquals:
      break;
    case BinaryOperation::kLessThan:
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
  if (!flag_arg || flag_arg->Type() != TypeTag::kConstantValue) {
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
                      cv.type == ValueType::kVarChar && cv.Collation() == 0 &&
                      !cv.IsInterval() && cv.value.varchar_value == "null")) {
    *out = std::nullopt;
    return true;
  }
  if (!is_quoted_text && cv.type == ValueType::kInt64 && !cv.IsUnsigned()) {
    *out = cv.value.int_value;
    return true;
  }
  return false;
}

bool TryExtractRowInMask(const InExpression& in, const Schema& schema,
                         std::vector<Expression>* field_exprs,
                         RowInMaskSpec* spec_out) {
  if (!in.child_ || in.list_.empty() || in.list_.size() > 256 ||
      in.child_->Type() != TypeTag::kFunctionCallExp) {
    return false;
  }
  const auto& child_call = in.child_->AsFunctionCallExpression();
  const size_t stride = StructJsonFieldWidth(child_call);
  if (stride == 0 || child_call.Args().size() < stride ||
      child_call.Args().size() % stride != 0) {
    return false;
  }
  const size_t k = child_call.Args().size() / stride;
  if (k == 0 || k > 64) {
    return false;
  }
  field_exprs->clear();
  field_exprs->reserve(k);
  for (size_t c = 0; c < k; ++c) {
    const Expression& name_arg = child_call.Args()[c * stride];
    if (!name_arg || name_arg->Type() != TypeTag::kConstantValue) {
      return false;
    }
    bool is_quoted_text = false;
    if (stride == 3 && (!TryReadStructJsonFlagTruthy(
                            child_call, (c * stride) + 2, &is_quoted_text) ||
                        is_quoted_text)) {
      return false;
    }
    Expression field_expr = child_call.Args()[(c * stride) + 1];
    if (!field_expr) {
      return false;
    }
    if (field_expr->Type() == TypeTag::kConstantValue) {
      std::optional<int64_t> parsed;
      if (!TryParseRowInMaskConstInt(field_expr->AsConstantValue().GetValue(),
                                     stride, /*is_quoted_text=*/false,
                                     &parsed)) {
        return false;
      }
      field_exprs->push_back(parsed.has_value() ? field_expr
                                                : ConstantValueExp(Value()));
      continue;
    }
    if (ValueTypeFor(field_expr->ResultType(schema)) != ValueType::kInt64 ||
        ExprMayBeUnsigned(field_expr, schema) ||
        ContainsCollateCall(field_expr)) {
      return false;
    }
    field_exprs->push_back(std::move(field_expr));
  }

  std::vector<std::vector<std::optional<int64_t>>> candidates;
  candidates.reserve(in.list_.size());
  std::vector<std::optional<int64_t>> parsed_row;
  for (const Expression& item : in.list_) {
    if (!item) {
      return false;
    }
    if (item->Type() == TypeTag::kConstantValue) {
      const Value& cv = item->AsConstantValue().GetValue();
      if (cv.IsNull()) {
        candidates.emplace_back(k, std::nullopt);
        continue;
      }
      if (cv.type != ValueType::kStruct || cv.StructFields().size() != k) {
        return false;
      }
      parsed_row.assign(k, std::nullopt);
      for (size_t c = 0; c < k; ++c) {
        if (!TryParseRowInMaskConstInt(cv.StructFields()[c].second, 2, false,
                                       &parsed_row[c])) {
          return false;
        }
      }
      candidates.push_back(parsed_row);
      continue;
    }
    if (item->Type() == TypeTag::kFunctionCallExp &&
        item->AsFunctionCallExpression().FuncName() == "__struct_json__") {
      const auto& cand_call = item->AsFunctionCallExpression();
      const size_t c_stride = StructJsonFieldWidth(cand_call);
      if (c_stride == 0 || cand_call.Args().size() != k * c_stride) {
        return false;
      }
      parsed_row.assign(k, std::nullopt);
      for (size_t c = 0; c < k; ++c) {
        const Expression& name_arg = cand_call.Args()[c * c_stride];
        const Expression& val_arg = cand_call.Args()[(c * c_stride) + 1];
        if (!name_arg || name_arg->Type() != TypeTag::kConstantValue ||
            !val_arg || val_arg->Type() != TypeTag::kConstantValue) {
          return false;
        }
        bool is_quoted_text = false;
        if (c_stride == 3 &&
            !TryReadStructJsonFlagTruthy(cand_call, (c * c_stride) + 2,
                                         &is_quoted_text)) {
          return false;
        }
        if (!TryParseRowInMaskConstInt(val_arg->AsConstantValue().GetValue(),
                                       c_stride, is_quoted_text,
                                       &parsed_row[c])) {
          return false;
        }
      }
      candidates.push_back(parsed_row);
      continue;
    }
    return false;
  }

  spec_out->num_fields = static_cast<uint32_t>(k);
  spec_out->chunks.clear();
  for (size_t offset = 0; offset < candidates.size(); offset += 64) {
    const size_t cnt = std::min<size_t>(64, candidates.size() - offset);
    RowInMaskSpec::Chunk chunk;
    chunk.count = static_cast<uint32_t>(cnt);
    chunk.enabled =
        (cnt == 64) ? ~uint64_t{0} : ((uint64_t{1} << cnt) - uint64_t{1});
    chunk.columns.resize(k);
    for (size_t slot = 0; slot < cnt; ++slot) {
      const uint64_t bit = uint64_t{1} << slot;
      for (size_t c = 0; c < k; ++c) {
        const auto& candidate = candidates[offset + slot][c];
        if (candidate.has_value()) {
          chunk.columns[c].non_null_mask |= bit;
          chunk.columns[c].values[slot] = *candidate;
        } else {
          chunk.columns[c].null_mask |= bit;
        }
      }
    }
    spec_out->chunks.push_back(std::move(chunk));
  }
  return true;
}

bool EmitConstantValue(Value val, BytecodeProgram* program) {
  uint16_t offset = 0;
  if (!program->AddConstant(std::move(val), &offset)) {
    return false;
  }
  program->AddInstruction(
      {.opcode = BytecodeOp::kLoadConstant, .operand = offset});
  return true;
}

void PatchJumpsToHere(std::span<const size_t> jump_indices,
                      BytecodeProgram* program) {
  const auto target = static_cast<int32_t>(program->Size());
  for (const size_t idx : jump_indices) {
    program->SetJumpTarget(idx, target - static_cast<int32_t>(idx));
  }
}

std::optional<BytecodeOp> PromotedBinaryOpcode(ValueType lhs,
                                               ValueType rhs) noexcept {
  if (lhs == ValueType::kDouble || rhs == ValueType::kDouble) {
    lhs = ValueType::kDouble;
  } else if (lhs == ValueType::kNumeric || rhs == ValueType::kNumeric) {
    lhs = ValueType::kNumeric;
  }
  return BinaryOpcode(lhs);
}

bool EmitNumericPromotionCast(bool target_is_double, BytecodeProgram* program) {
  uint16_t offset = 0;
  if (!program->AddCast(target_is_double
                            ? CastSpec{.target_type_name = "FLOAT64",
                                       .target_value_type = ValueType::kDouble,
                                       .return_null_on_error = false}
                            : CastSpec{.target_type_name = "NUMERIC",
                                       .target_value_type = ValueType::kNumeric,
                                       .return_null_on_error = false},
                        &offset)) {
    return false;
  }
  program->AddInstruction({.opcode = BytecodeOp::kCast, .operand = offset});
  return true;
}

bool IsUntypedNullLiteral(const Expression& expr, TypeTag tag) {
  return tag == TypeTag::kInvalid && expr->Type() == TypeTag::kConstantValue &&
         expr->AsConstantValue().GetValue().IsNull();
}

bool IsSafeLeafForCasePromotion(const Expression& branch, const Schema& schema,
                                bool date_only, bool target_is_double) {
  const TypeTag tag = branch->ResultType(schema).GetType();
  if (date_only) {
    return tag == TypeTag::kDate || IsUntypedNullLiteral(branch, tag);
  }
  if (tag == TypeTag::kInteger || tag == TypeTag::kBigInt ||
      tag == TypeTag::kNumeric ||
      (target_is_double && tag == TypeTag::kDouble)) {
    return true;
  }
  return IsUntypedNullLiteral(branch, tag);
}

// NOLINTNEXTLINE(misc-no-recursion)
bool CaseTreeBranchesSafe(const Expression& branch, const Schema& schema,
                          bool date_only, bool target_is_double) {
  if (!branch) {
    return true;
  }
  if (branch->Type() == TypeTag::kCaseExp) {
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
                           BytecodeOp opcode, const Schema& schema,
                           BytecodeProgram* program, bool* handled) {
  *handled = false;
  if (EnvDisabled("TINYLAMB_DISABLE_RECIPROCAL_DIVMOD") || !lhs || !rhs ||
      rhs->Type() != TypeTag::kConstantValue ||
      ValueTypeFor(lhs->ResultType(schema)) != ValueType::kInt64 ||
      ExprMayBeUnsigned(lhs, schema)) {
    return false;
  }
  const Value& dv = rhs->AsConstantValue().GetValue();
  if (dv.IsNull() || dv.IsUnsigned() || dv.type != ValueType::kInt64 ||
      dv.value.int_value == 0 || dv.value.int_value == 1 ||
      dv.value.int_value == -1) {
    return false;
  }
  *handled = true;
  if (!CompileNode(lhs, schema, program)) {
    return false;
  }
  uint16_t spec_idx = 0;
  if (!program->AddReciprocal(
          ReciprocalDivModSpec::FromDivisor(dv.value.int_value), &spec_idx)) {
    return false;
  }
  program->AddInstruction({.opcode = opcode, .operand = spec_idx});
  return true;
}

bool BuildStringSetSpec(const std::vector<Expression>& list,
                        StringSetSpec* spec_out) {
  StringSetSpec spec;
  spec.non_empty = true;
  std::vector<std::string_view> views;
  views.reserve(list.size());
  size_t total_bytes = 0;
  for (const Expression& item : list) {
    if (!item || item->Type() != TypeTag::kConstantValue) {
      return false;
    }
    const Value& v = item->AsConstantValue().GetValue();
    if (v.IsNull()) {
      spec.has_null = true;
      continue;
    }
    if (v.type != ValueType::kVarChar || v.Collation() != 0 || v.IsInterval()) {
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
        spec.table[pos] = StringSetSpec::Slot{
            .hash = h,
            .offset = off,
            .len = static_cast<uint32_t>(sv.size()),
        };
      }
    }
  }
  *spec_out = std::move(spec);
  return true;
}

bool CompileAndChain(const Expression& expression, const Schema& schema,
                     BytecodeProgram* program) {
  std::vector<Expression> conjuncts;
  FlattenAndConjuncts(expression, &conjuncts);
  if (!EnvDisabled("TINYLAMB_DISABLE_FILTER_ORDER") && conjuncts.size() >= 2 &&
      std::ranges::all_of(conjuncts, [&](const Expression& c) {
        return IsErrorFreePredicateForOrdering(c, schema,
                                               /*allow_volatile=*/false);
      })) {
    struct Ranked {
      int cost;
      int tie_col;
      size_t orig_idx;
      Expression expr;
    };
    std::vector<Ranked> ranked;
    ranked.reserve(conjuncts.size());
    for (size_t i = 0; i < conjuncts.size(); ++i) {
      int tie_col = std::numeric_limits<int>::max();
      const int cost = PredicateOrderCost(conjuncts[i], schema, &tie_col);
      ranked.push_back({cost, tie_col, i, conjuncts[i]});
    }
    std::stable_sort(ranked.begin(), ranked.end(),
                     [](const Ranked& a, const Ranked& b) {
                       return std::tie(a.cost, a.tie_col, a.orig_idx) <
                              std::tie(b.cost, b.tie_col, b.orig_idx);
                     });
    for (size_t i = 0; i < conjuncts.size(); ++i) {
      conjuncts[i] = std::move(ranked[i].expr);
    }
  }

  struct AndItem {
    bool is_range{false};
    uint16_t col_idx{0};
    uint16_t spec_idx{0};
    Expression expr;
  };
  std::vector<AndItem> items;
  items.reserve(conjuncts.size());
  const bool enable_range = !EnvDisabled("TINYLAMB_DISABLE_SIMD_IN_RANGE");
  for (size_t i = 0; i < conjuncts.size();) {
    uint16_t c1 = 0, c2 = 0;
    ValueType t1 = ValueType::kNull, t2 = ValueType::kNull;
    int64_t b1 = 0, b2 = 0;
    bool l1 = false, l2 = false;
    if (enable_range && i + 1 < conjuncts.size() &&
        TryExtractInt64Bound(conjuncts[i], schema, &c1, &t1, &b1, &l1) &&
        TryExtractInt64Bound(conjuncts[i + 1], schema, &c2, &t2, &b2, &l2) &&
        c1 == c2 && t1 == t2 && l1 != l2) {
      const int64_t lo = l1 ? b1 : b2;
      const int64_t hi = l1 ? b2 : b1;
      if (lo <= hi) {
        uint16_t spec_idx = 0;
        if (!program->AddInt64Range({.lo = lo, .hi = hi, .expected_type = t1},
                                    &spec_idx)) {
          return false;
        }
        items.push_back({true, c1, spec_idx, {}});
        i += 2;
        continue;
      }
    }
    items.push_back({false, 0, 0, conjuncts[i++]});
  }

  auto emit_item = [&](const AndItem& it) {
    if (it.is_range) {
      program->AddInstruction(
          {.opcode = BytecodeOp::kLoadColumn, .operand = it.col_idx});
      program->AddInstruction(
          {.opcode = BytecodeOp::kInt64InRange, .operand = it.spec_idx});
      return true;
    }
    return CompileNode(it.expr, schema, program);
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
      program->AddInstruction({.opcode = BytecodeOp::kBinaryInt64,
                               .operand = 0,
                               .binary = BinaryOperation::kAnd});
    }
    if (k + 1 < items.size()) {
      jumps.push_back(program->Size());
      program->AddInstruction(
          {.opcode = BytecodeOp::kJumpIfFalse, .operand = 1});
    }
  }
  PatchJumpsToHere(jumps, program);
  return true;
}

bool CompileBinaryExp(const BinaryExpression& binary, const Expression& expr,
                      const Schema& schema, BytecodeProgram* program) {
  if (binary.Op() == BinaryOperation::kAnd) {
    return CompileAndChain(expr, schema, program);
  }
  if (binary.Op() == BinaryOperation::kOr) {
    if (!CompileNode(binary.Left(), schema, program)) {
      return false;
    }
    const size_t jump_idx = program->Size();
    program->AddInstruction({.opcode = BytecodeOp::kJumpIfTrue, .operand = 1});
    if (!CompileNode(binary.Right(), schema, program)) {
      return false;
    }
    program->AddInstruction({.opcode = BytecodeOp::kBinaryInt64,
                             .operand = 0,
                             .binary = BinaryOperation::kOr});
    PatchJumpsToHere(std::array{jump_idx}, program);
    return true;
  }
  if (binary.Op() == BinaryOperation::kModulo) {
    bool handled = false;
    const bool ok = TryCompileConstDivMod(binary.Left(), binary.Right(),
                                          BytecodeOp::kModInt64Const, schema,
                                          program, &handled);
    if (handled) {
      return ok;
    }
  }
  if (!CompileNode(binary.Left(), schema, program) ||
      !CompileNode(binary.Right(), schema, program)) {
    return false;
  }
  const ValueType lt = ValueTypeFor(binary.Left()->ResultType(schema));
  const ValueType rt = ValueTypeFor(binary.Right()->ResultType(schema));
  if ((binary.Op() == BinaryOperation::kLike ||
       binary.Op() == BinaryOperation::kNotLike) &&
      (lt != ValueType::kVarChar || rt != ValueType::kVarChar)) {
    return false;
  }
  const bool arithmetic = binary.Op() == BinaryOperation::kAdd ||
                          binary.Op() == BinaryOperation::kSubtract ||
                          binary.Op() == BinaryOperation::kMultiply ||
                          binary.Op() == BinaryOperation::kDivide ||
                          binary.Op() == BinaryOperation::kModulo;
  if (arithmetic && (lt == ValueType::kVarChar || rt == ValueType::kVarChar ||
                     lt == ValueType::kNull || rt == ValueType::kNull)) {
    return false;
  }
  const std::optional<BytecodeOp> opcode = PromotedBinaryOpcode(lt, rt);
  if (!opcode.has_value()) {
    return false;
  }
  const uint16_t operand =
      (*opcode == BytecodeOp::kBinaryVarchar &&
       IsComparisonBinaryOp(binary.Op()))
          ? EncodeBinaryCollationOverride(binary.Left().get(),
                                          binary.Right().get(), schema)
          : 0;
  program->AddInstruction(
      {.opcode = *opcode, .operand = operand, .binary = binary.Op()});
  return true;
}

bool CompileInExp(const InExpression& in, const Schema& schema,
                  BytecodeProgram* program) {
  if (!in.child_) {
    return false;
  }
  if (in.list_.empty()) {
    if (!CompileNode(in.child_, schema, program)) {
      return false;
    }
    program->AddInstruction({.opcode = BytecodeOp::kPop});
    return EmitConstantValue(Value(false), program);
  }
  if (!EnvDisabled("TINYLAMB_DISABLE_ROW_IN_MASK")) {
    std::vector<Expression> field_exprs;
    RowInMaskSpec row_spec;
    if (TryExtractRowInMask(in, schema, &field_exprs, &row_spec)) {
      for (const Expression& fe : field_exprs) {
        if (!CompileNode(fe, schema, program)) {
          return false;
        }
      }
      uint16_t mask_offset = 0;
      if (!program->AddRowInMask(std::move(row_spec), &mask_offset)) {
        return false;
      }
      program->AddInstruction(
          {.opcode = BytecodeOp::kRowInMask, .operand = mask_offset});
      return true;
    }
  }
  const ValueType child_type = ValueTypeFor(in.child_->ResultType(schema));
  const bool uncollated_non_interval =
      StaticCollationOf(in.child_) == Collation::kNone &&
      !StaticMayBeInterval(in.child_, schema);
  if (child_type == ValueType::kVarChar && uncollated_non_interval) {
    StringSetSpec spec;
    if (BuildStringSetSpec(in.list_, &spec)) {
      if (!CompileNode(in.child_, schema, program)) {
        return false;
      }
      uint16_t set_offset = 0;
      if (!program->AddStringSet(std::move(spec), &set_offset)) {
        return false;
      }
      program->AddInstruction(
          {.opcode = BytecodeOp::kInStringSet, .operand = set_offset});
      return true;
    }
  }
  if (child_type == ValueType::kInt64 && uncollated_non_interval &&
      !ExprMayBeUnsigned(in.child_, schema)) {
    const std::shared_ptr<const CompiledInConstantSet>& int_set =
        in.CompiledSetPtr();
    if (int_set && int_set->ValidForSize(in.list_.size()) &&
        int_set->domain_type == ValueType::kInt64 &&
        (int_set->kind == CompiledInConstantSet::Kind::kIntBitset ||
         int_set->kind == CompiledInConstantSet::Kind::kIntHash)) {
      if (!CompileNode(in.child_, schema, program)) {
        return false;
      }
      uint16_t set_offset = 0;
      if (!program->AddIntSet(int_set, &set_offset)) {
        return false;
      }
      program->AddInstruction(
          {.opcode = BytecodeOp::kInInt64Set, .operand = set_offset});
      return true;
    }
  }
  auto is_num_or_date = [&](const Expression& op) {
    if (!op) {
      return false;
    }
    const ValueType t = ValueTypeFor(op->ResultType(schema));
    return t == ValueType::kInt64 || t == ValueType::kDouble ||
           t == ValueType::kNumeric || t == ValueType::kDate;
  };
  if (!is_num_or_date(in.child_) ||
      !std::ranges::all_of(in.list_, is_num_or_date)) {
    return false;
  }
  if (!CompileNode(in.child_, schema, program)) {
    return false;
  }
  std::vector<size_t> truthy_jumps;
  truthy_jumps.reserve(in.list_.size());
  for (size_t i = 0; i < in.list_.size(); ++i) {
    const std::optional<BytecodeOp> op = PromotedBinaryOpcode(
        child_type, ValueTypeFor(in.list_[i]->ResultType(schema)));
    if (!op.has_value()) {
      return false;
    }
    if (i != 0) {
      truthy_jumps.push_back(program->Size());
      program->AddInstruction({.opcode = BytecodeOp::kJumpIfTrue});
    }
    program->AddInstruction(
        {.opcode = BytecodeOp::kDup, .operand = static_cast<uint16_t>(i != 0)});
    if (!CompileNode(in.list_[i], schema, program)) {
      return false;
    }
    program->AddInstruction(
        {.opcode = *op, .operand = 0, .binary = BinaryOperation::kEquals});
    if (i != 0) {
      program->AddInstruction({.opcode = BytecodeOp::kBinaryInt64,
                               .operand = 0,
                               .binary = BinaryOperation::kOr});
    }
  }
  PatchJumpsToHere(truthy_jumps, program);
  program->AddInstruction({.opcode = BytecodeOp::kPop, .operand = 1});
  return true;
}

bool CompileCaseExp(const CaseExpression& case_exp, const Schema& schema,
                    BytecodeProgram* program) {
  if (case_exp.when_clauses_.empty()) {
    return false;
  }
  std::vector<size_t> then_jumps;
  then_jumps.reserve(case_exp.when_clauses_.size());
  std::vector<size_t> branch_ends;
  branch_ends.reserve(case_exp.when_clauses_.size());
  for (const auto& when : case_exp.when_clauses_) {
    if (!when.first || !when.second ||
        !CompileNode(when.first, schema, program)) {
      return false;
    }
    then_jumps.push_back(program->Size());
    program->AddInstruction({.opcode = BytecodeOp::kJumpIfTrue});
    program->AddInstruction({.opcode = BytecodeOp::kPop});
  }
  if (case_exp.else_clause_ != nullptr) {
    if (!CompileNode(case_exp.else_clause_, schema, program)) {
      return false;
    }
  } else if (!EmitConstantValue(Value(), program)) {
    return false;
  }
  branch_ends.push_back(program->Size());
  program->AddInstruction({.opcode = BytecodeOp::kJump});
  for (size_t i = 0; i < case_exp.when_clauses_.size(); ++i) {
    PatchJumpsToHere(std::array{then_jumps[i]}, program);
    program->AddInstruction({.opcode = BytecodeOp::kPop});
    if (!CompileNode(case_exp.when_clauses_[i].second, schema, program)) {
      return false;
    }
    branch_ends.push_back(program->Size());
    program->AddInstruction({.opcode = BytecodeOp::kJump});
  }
  PatchJumpsToHere(branch_ends, program);
  const TypeTag res_tag = case_exp.ResultType(schema).GetType();
  const bool check_date = (res_tag == TypeTag::kDate);
  const bool check_promo =
      (res_tag == TypeTag::kDouble || res_tag == TypeTag::kNumeric);
  if (check_date || check_promo) {
    const bool target_is_double = (res_tag == TypeTag::kDouble);
    const bool safe = std::ranges::all_of(case_exp.when_clauses_,
                                          [&](const auto& w) {
                                            return CaseTreeBranchesSafe(
                                                w.second, schema, check_date,
                                                target_is_double);
                                          }) &&
                      CaseTreeBranchesSafe(case_exp.else_clause_, schema,
                                           check_date, target_is_double);
    if (!safe) {
      return false;
    }
    if (check_promo && !EmitNumericPromotionCast(target_is_double, program)) {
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
    case UnaryOperation::kIsNull:
    case UnaryOperation::kIsNotNull:
    case UnaryOperation::kIsTrue:
    case UnaryOperation::kIsNotTrue:
    case UnaryOperation::kIsFalse:
    case UnaryOperation::kIsNotFalse:
      program->AddInstruction({.opcode = BytecodeOp::kUnaryInt64,
                               .operand = 0,
                               .binary = BinaryOperation::kAdd,
                               .unary = unary.Op()});
      return true;
    default:
      break;
  }
  const ValueType ot = ValueTypeFor(unary.Child()->ResultType(schema));
  if (ot != ValueType::kInt64 && ot != ValueType::kDouble &&
      ot != ValueType::kNumeric) {
    return false;
  }
  const BytecodeOp op =
      ot == ValueType::kDouble
          ? BytecodeOp::kUnaryDouble
          : (ot == ValueType::kNumeric ? BytecodeOp::kUnaryNumeric
                                       : BytecodeOp::kUnaryInt64);
  program->AddInstruction({.opcode = op,
                           .operand = 0,
                           .binary = BinaryOperation::kAdd,
                           .unary = unary.Op()});
  return true;
}

bool CompileFunctionCallExp(const FunctionCallExpression& call,
                            const Schema& schema, BytecodeProgram* program) {
  struct UnaryBuiltin {
    constexpr UnaryBuiltin(std::string_view n, BytecodeOp o, uint16_t arg)
        : name(n), op(o), operand(arg) {}
    std::string_view name;
    BytecodeOp op;
    uint16_t operand;
  };
  static constexpr std::array<UnaryBuiltin, 9> kUnaryBuiltins{{
      {"byte_length", BytecodeOp::kByteLength, 0},
      {"octet_length", BytecodeOp::kByteLength, 0},
      {"length", BytecodeOp::kCharLength, 0},
      {"char_length", BytecodeOp::kCharLength, 0},
      {"character_length", BytecodeOp::kCharLength, 0},
      {"abs", BytecodeOp::kAbs, 0},
      {"extract_year", BytecodeOp::kExtractDatePart, 0},
      {"extract_month", BytecodeOp::kExtractDatePart, 1},
      {"extract_day", BytecodeOp::kExtractDatePart, 2},
  }};
  const std::string_view name = call.FuncName();
  for (const auto& entry : kUnaryBuiltins) {
    if (name == entry.name) {
      if (call.Args().size() != 1 ||
          !CompileNode(call.Args()[0], schema, program)) {
        return false;
      }
      program->AddInstruction({.opcode = entry.op, .operand = entry.operand});
      return true;
    }
  }
  if ((name == "div" || name == "mod") && call.Args().size() == 2) {
    bool handled = false;
    const bool ok = TryCompileConstDivMod(
        call.Args()[0], call.Args()[1],
        name == "div" ? BytecodeOp::kDivInt64Const : BytecodeOp::kModInt64Const,
        schema, program, &handled);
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
    const ValueType arg_type = ValueTypeFor(val_arg->ResultType(schema));
    const std::optional<Value> val_const = TryReadConstantValue(val_arg);
    if (val_const.has_value() && val_const->IsUnsigned()) {
      return false;
    }
    const bool is_null_lit = arg_type == ValueType::kNull &&
                             val_const.has_value() && val_const->IsNull();
    if (arg_type != ValueType::kDouble &&
        (arg_type != ValueType::kInt64 || ExprMayBeUnsigned(val_arg, schema)) &&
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
      } else if (dv->type != ValueType::kInt64 || dv->IsUnsigned()) {
        return false;
      } else {
        digits = dv->value.int_value;
      }
    }
    if (!CompileNode(val_arg, schema, program)) {
      return false;
    }
    if (digits_is_null) {
      program->AddInstruction({.opcode = BytecodeOp::kPop});
      return EmitConstantValue(Value(), program);
    }
    RoundSpec::Mode mode = RoundSpec::Mode::kRound;
    if (name == "trunc") {
      mode = RoundSpec::Mode::kTrunc;
    } else if (name == "truncate") {
      mode = RoundSpec::Mode::kTruncate;
    }
    uint16_t spec_idx = 0;
    if (!program->AddRound({.digits = digits, .mode = mode}, &spec_idx)) {
      return false;
    }
    program->AddInstruction(
        {.opcode = BytecodeOp::kRound, .operand = spec_idx});
    return true;
  }
  if (name == "substr" || name == "substring") {
    if ((call.Args().size() != 2 && call.Args().size() != 3) ||
        !call.Args()[0] ||
        ValueTypeFor(call.Args()[0]->ResultType(schema)) !=
            ValueType::kVarChar) {
      return false;
    }
    for (size_t i = 1; i < call.Args().size(); ++i) {
      if (!call.Args()[i] || ValueTypeFor(call.Args()[i]->ResultType(schema)) !=
                                 ValueType::kInt64) {
        return false;
      }
    }
    for (const Expression& arg : call.Args()) {
      if (!CompileNode(arg, schema, program)) {
        return false;
      }
    }
    program->MarkHasSubstr();
    program->AddInstruction(
        {.opcode = BytecodeOp::kSubstr,
         .operand = static_cast<uint16_t>(call.Args().size())});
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
        program->AddInstruction({.opcode = BytecodeOp::kJumpIfNotNull});
        program->AddInstruction({.opcode = BytecodeOp::kPop});
      }
    }
    PatchJumpsToHere(exits, program);
    const auto common = call.CoalesceType(schema);
    if (!common.HasValue()) {
      return false;
    }
    if (common.Value() == TypeTag::kDouble ||
        common.Value() == TypeTag::kNumeric) {
      const bool target_is_double = (common.Value() == TypeTag::kDouble);
      for (const auto& arg : call.Args()) {
        if (!IsSafeLeafForCasePromotion(arg, schema, /*date_only=*/false,
                                        target_is_double)) {
          return false;
        }
      }
      if (!EmitNumericPromotionCast(target_is_double, program)) {
        return false;
      }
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
       (!child || child->Type() != TypeTag::kConstantValue ||
        (!child->AsConstantValue().GetValue().IsNull() &&
         child->AsConstantValue().GetValue().type != ValueType::kDate &&
         child->AsConstantValue().GetValue().type != ValueType::kInt64 &&
         (child->AsConstantValue().GetValue().type != ValueType::kVarChar ||
          child->AsConstantValue().GetValue().value.varchar_value.size() >
              10))));
  if (!tz_sensitive && child && child->Type() == TypeTag::kConstantValue) {
    StatusOr<Value> folded = cast.TryCast(child->AsConstantValue().GetValue());
    if (folded.HasValue()) {
      return EmitConstantValue(folded.MoveValue(), program);
    }
  }
  if (!child || !CompileNode(child, schema, program)) {
    return false;
  }
  if (cast.TargetValueType() == ValueType::kDouble &&
      (upper_target == "FLOAT64" || upper_target == "DOUBLE") &&
      !program->Instructions().empty()) {
    const BytecodeInstruction& last = program->Instructions().back();
    if (last.opcode == BytecodeOp::kBinaryDouble &&
        (last.binary == BinaryOperation::kAdd ||
         last.binary == BinaryOperation::kSubtract ||
         last.binary == BinaryOperation::kMultiply ||
         last.binary == BinaryOperation::kDivide)) {
      return true;
    }
  }
  uint16_t cast_offset = 0;
  if (!program->AddCast({.target_type_name = cast.TargetTypeName(),
                         .target_value_type = cast.TargetValueType(),
                         .return_null_on_error = cast.ReturnNullOnError()},
                        &cast_offset)) {
    return false;
  }
  program->AddInstruction(
      {.opcode = BytecodeOp::kCast, .operand = cast_offset});
  return true;
}

bool CompileNode(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema,
    BytecodeProgram* program) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const int offset =
          schema.Offset(expression->AsColumnValue().GetColumnName());
      if (offset < 0 ||
          std::cmp_greater(offset, std::numeric_limits<uint16_t>::max())) {
        return false;
      }
      program->AddInstruction({.opcode = BytecodeOp::kLoadColumn,
                               .operand = static_cast<uint16_t>(offset)});
      return true;
    }
    case TypeTag::kConstantValue: {
      const std::optional<Value> constant = TryReadConstantValue(expression);
      return constant.has_value() && EmitConstantValue(*constant, program);
    }
    case TypeTag::kBinaryExp:
      return CompileBinaryExp(expression->AsBinaryExpression(), expression,
                              schema, program);
    case TypeTag::kInExp:
      return CompileInExp(expression->AsInExpression(), schema, program);
    case TypeTag::kCaseExp:
      return CompileCaseExp(expression->AsCaseExpression(), schema, program);
    case TypeTag::kUnaryExp:
      return CompileUnaryExp(expression->AsUnaryExpression(), schema, program);
    case TypeTag::kFunctionCallExp:
      return CompileFunctionCallExp(expression->AsFunctionCallExpression(),
                                    schema, program);
    case TypeTag::kCastExp:
      return CompileCastExp(expression->AsCastExpression(), schema, program);
    default:
      return false;
  }
}

}  // namespace

bool AuditIsErrorFreePredicateForOrdering(const Expression& expr,
                                          const Schema& schema) {
  return IsErrorFreePredicateForOrdering(expr, schema);
}

namespace {

StatusOr<Value> TryAbsValue(const Value& value) {
  if (value.IsNull()) {
    return Value();
  }
  if (value.type == ValueType::kInt64) {
    if (value.IsUnsigned()) {
      return value;
    }
    if (value.value.int_value == std::numeric_limits<int64_t>::min()) {
      return StatusError(StatusCode::kIsInfinity, "integer overflow in ABS");
    }
    return Value(std::abs(value.value.int_value));
  }
  if (value.type == ValueType::kDouble) {
    return Value(std::fabs(value.value.double_value));
  }
  if (value.type == ValueType::kNumeric) {
    ASSIGN_OR_RETURN(Numeric128, abs_val, value.AsNumeric().Abs());
    return Value::Numeric(abs_val);
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "ABS requires numeric argument");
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

bool EvalRoundSignedInt64(int64_t v, int64_t digits, bool truncate,
                          int64_t* out) noexcept {
  if (digits >= 0) {
    *out = v;
    return true;
  }
  const uint64_t trunc_digits =
      digits == std::numeric_limits<int64_t>::min()
          ? static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
          : static_cast<uint64_t>(-digits);
  int64_t scale = 1;
  for (uint64_t i = 0; i < trunc_digits; ++i) {
    if (scale > std::numeric_limits<int64_t>::max() / 10) {
      if (!truncate && trunc_digits == 19) {
        const uint64_t mag = v < 0 ? static_cast<uint64_t>(-(v + 1)) + 1
                                   : static_cast<uint64_t>(v);
        if (mag >= 5'000'000'000'000'000'000ULL) {
          return false;
        }
      }
      *out = 0;
      return true;
    }
    scale *= 10;
  }
  int64_t q = v / scale;
  if (!truncate) {
    const int64_t rem = v % scale;
    const bool neg = v < 0;
    if ((neg ? -rem : rem) >= scale / 2) {
      q += neg ? -1 : 1;
    }
    return !__builtin_mul_overflow(q, scale, out);
  }
  *out = q * scale;
  return true;
}

StatusOr<Value> TryEvalRoundCanonical(const Value& value,
                                      const RoundSpec& spec) {
  if (value.IsNull()) {
    return Value();
  }
  const bool truncate = spec.mode != RoundSpec::Mode::kRound;
  if (value.type == ValueType::kDouble) {
    const std::optional<double> rounded =
        ScaleRoundDouble(value.value.double_value, spec.digits, truncate);
    if (!rounded.has_value()) {
      return StatusError(StatusCode::kIsInfinity,
                         RoundOverflowMessage(spec.mode));
    }
    return Value(*rounded);
  }
  if (value.type == ValueType::kInt64 && !value.IsUnsigned()) {
    int64_t rounded = 0;
    if (!EvalRoundSignedInt64(value.value.int_value, spec.digits, truncate,
                              &rounded)) {
      return StatusError(StatusCode::kIsInfinity, "integer overflow in ROUND");
    }
    return Value(rounded);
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
      return StatusError(StatusCode::kInvalidArgument,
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
  if (child.type == ValueType::kBytes) {
    return Value(static_cast<int64_t>(child.value.varchar_value.size()));
  }
  if (child.type == ValueType::kVarChar) {
    return measure(child.value.varchar_value);
  }
  if (child.type == ValueType::kDate) {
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
  if ((str_v.type != ValueType::kVarChar && str_v.type != ValueType::kBytes) ||
      start_v.type != ValueType::kInt64 ||
      (len_v != nullptr && len_v->type != ValueType::kInt64)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SUBSTR argument type mismatch");
  }
  const std::optional<int64_t> opt_len =
      len_v != nullptr
          ? std::optional<int64_t>(
                len_v->IsUnsigned()
                    ? SaturatingUnsignedToInt64(
                          static_cast<uint64_t>(len_v->value.int_value))
                    : len_v->value.int_value)
          : std::nullopt;
  const bool is_bytes = str_v.type == ValueType::kBytes;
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
  if (child.type != ValueType::kVarChar || child.IsInterval()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "IN string-set operand mismatch");
  }
  if (child.Collation() != 0) {
    for (const auto& slot : spec.table) {
      if (slot.offset == std::numeric_limits<uint32_t>::max()) {
        continue;
      }
      const Value candidate(
          std::string(spec.arena.data() + slot.offset, slot.len));
      ASSIGN_OR_RETURN(
          Value, match,
          TryEvaluateBinary(BinaryOperation::kEquals, child, candidate));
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
    return StatusError(StatusCode::kInvalidArgument,
                       "int64 range operand type mismatch");
  }
  return Value(spec.Contains(child.value.int_value));
}

StatusOr<Value> TryEvalReciprocalDivModCanonical(
    const Value& child, const ReciprocalDivModSpec& spec, bool is_div) {
  if (child.IsNull()) {
    return Value();
  }
  if (child.type != ValueType::kInt64) {
    return StatusError(StatusCode::kInvalidArgument,
                       "reciprocal div/mod operand type mismatch");
  }
  if (child.IsUnsigned()) {
    return child.TryArithmetic(
        Value(spec.divisor),
        is_div ? BinaryOperation::kDivide : BinaryOperation::kModulo);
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
    return StatusError(StatusCode::kCorrupt, "invalid RowInMask arity");
  }
  const bool all_int = std::ranges::all_of(fields, [](const Value& v) {
    return v.IsNull() || (v.type == ValueType::kInt64 && !v.IsUnsigned());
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
      ASSIGN_OR_RETURN(Value, eq,
                       TryEvaluateBinary(BinaryOperation::kEquals, lhs,
                                         Value::Struct(rhs_fields)));
      if (eq.IsNull()) {
        saw_null = true;
      } else if (eq.Truthy()) {
        return Value(true);
      }
    }
  }
  return saw_null ? Value() : Value(false);
}

bool FastOpcode(BytecodeOp opcode) {
  switch (opcode) {
    case BytecodeOp::kByteLength:
    case BytecodeOp::kCharLength:
    case BytecodeOp::kUnaryNumeric:
    case BytecodeOp::kBinaryNumeric:
      return false;
    default:
      return true;
  }
}

bool ProgramIsFastInterpretable(const BytecodeProgram& program) {
  return !program.Instructions().empty() &&
         std::ranges::all_of(
             program.Instructions(), [&](const BytecodeInstruction& ins) {
               if (!FastOpcode(ins.opcode)) {
                 return false;
               }
               if (ins.opcode == BytecodeOp::kRound &&
                   ins.operand >= program.Rounds().size()) {
                 return false;
               }
               if (ins.opcode == BytecodeOp::kCast) {
                 const ValueType vt =
                     program.Casts()[ins.operand].target_value_type;
                 if (vt != ValueType::kInt64 && vt != ValueType::kDouble &&
                     vt != ValueType::kDate) {
                   return false;
                 }
               }
               if (ins.opcode == BytecodeOp::kInInt64Set &&
                   (ins.operand >= program.IntSets().size() ||
                    !program.IntSets()[ins.operand])) {
                 return false;
               }
               if (ins.opcode == BytecodeOp::kLoadConstant) {
                 const Value& c = program.Constants()[ins.operand];
                 if (c.IsUnsigned() ||
                     (c.type == ValueType::kVarChar && c.Collation() != 0) ||
                     (c.type != ValueType::kNull &&
                      c.type != ValueType::kInt64 &&
                      c.type != ValueType::kDouble &&
                      c.type != ValueType::kDate &&
                      c.type != ValueType::kVarChar)) {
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
    case TypeTag::kColumnValue:
      *encoder << expression->AsColumnValue().GetColumnName();
      return true;
    case TypeTag::kConstantValue: {
      const Value& value = expression->AsConstantValue().GetValue();
      if (value.type == ValueType::kArray || value.type == ValueType::kStruct ||
          ((value.type == ValueType::kVarChar ||
            value.type == ValueType::kBytes) &&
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
      *encoder << value << value.Collation()
               << static_cast<uint8_t>(
                      expression->AsConstantValue().GetTextDomain());
      return true;
    }
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      *encoder << static_cast<uint32_t>(binary.Op());
      return child(binary.Left()) && child(binary.Right());
    }
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      *encoder << static_cast<uint32_t>(unary.Op());
      return child(unary.Child());
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      *encoder << static_cast<uint64_t>(in.list_.size());
      return child(in.child_) && std::ranges::all_of(in.list_, child);
    }
    case TypeTag::kCaseExp: {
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
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      if (!IsCacheableFunctionName(call.FuncName())) {
        return false;
      }
      *encoder << call.FuncName() << static_cast<uint64_t>(call.Args().size());
      return std::ranges::all_of(call.Args(), child);
    }
    case TypeTag::kCastExp: {
      const auto& cast = expression->AsCastExpression();
      std::string upper_target;
      if (IsTimezoneSensitiveCastType(cast.TargetTypeName(), &upper_target)) {
        return false;
      }
      if (upper_target == "DATE" && cast.Child() &&
          cast.Child()->Type() == TypeTag::kConstantValue &&
          cast.Child()->AsConstantValue().GetValue().type ==
              ValueType::kVarChar &&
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

size_t EstimateBytecodeProgramBytes(
    const std::string& key, const std::optional<BytecodeProgram>& value) {
  size_t result = key.capacity() + 128;
  if (!value) {
    return result;
  }
  result += (value->Instructions().capacity() * sizeof(BytecodeInstruction)) +
            (value->Constants().capacity() * sizeof(Value)) +
            (value->Casts().capacity() * sizeof(CastSpec)) +
            (value->StringSets().capacity() * sizeof(StringSetSpec)) +
            (value->IntSets().capacity() *
             sizeof(std::shared_ptr<const CompiledInConstantSet>)) +
            (value->Int64Ranges().capacity() * sizeof(Int64RangeSpec)) +
            (value->Reciprocals().capacity() * sizeof(ReciprocalDivModSpec)) +
            (value->RowInMasks().capacity() * sizeof(RowInMaskSpec)) +
            (value->Rounds().capacity() * sizeof(RoundSpec));
  for (const Value& constant : value->Constants()) {
    if (constant.type == ValueType::kVarChar ||
        constant.type == ValueType::kBytes) {
      result += (2 * constant.value.varchar_value.size()) + 32;
    }
  }
  for (const CastSpec& cast : value->Casts()) {
    result += cast.target_type_name.capacity();
  }
  for (const StringSetSpec& set : value->StringSets()) {
    result += set.arena.capacity() +
              (set.table.capacity() * sizeof(StringSetSpec::Slot));
  }
  for (const auto& int_set : value->IntSets()) {
    if (int_set) {
      result += int_set->EstimatedBytes();
    }
  }
  for (const RowInMaskSpec& mask : value->RowInMasks()) {
    result += mask.chunks.capacity() * sizeof(RowInMaskSpec::Chunk);
    for (const RowInMaskSpec::Chunk& chunk : mask.chunks) {
      result += chunk.columns.capacity() * sizeof(RowInMaskSpec::Column);
    }
  }
  return result;
}

bool UniformCoalesceTree(  // NOLINT(misc-no-recursion)
    const Expression& node, const Schema& schema) {
  if (!node) {
    return true;
  }
  if (node->Type() == TypeTag::kFunctionCallExp) {
    const auto& call = node->AsFunctionCallExpression();
    if (call.FuncName() == "coalesce" || call.FuncName() == "ifnull") {
      ValueType common = ValueType::kNull;
      for (const auto& arg : call.Args()) {
        if (!arg) {
          return false;
        }
        const ValueType type = ValueTypeFor(arg->ResultType(schema));
        if (type == ValueType::kNull) {
          if (arg->Type() != TypeTag::kConstantValue ||
              !arg->AsConstantValue().GetValue().IsNull()) {
            return false;
          }
          continue;
        }
        if (common != ValueType::kNull && common != type) {
          return false;
        }
        common = type;
      }
    }
  }
  return std::ranges::all_of(ExpressionChildren(node), [&](const auto& child) {
    return UniformCoalesceTree(child, schema);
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
  if (expression->Type() == TypeTag::kConstantValue) {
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
  if (!program && (expression->Type() == TypeTag::kCaseExp ||
                   expression->Type() == TypeTag::kFunctionCallExp)) {
    BytecodeProgram dynamic;
    try {
      if (CompileNode(expression, schema, &dynamic)) {
        dynamic.SetResultType(ValueType::kNull);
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
        !UniformCoalesceTree(folded, schema)) {
      return std::nullopt;
    }
    const ValueType result_type = ValueTypeFor(folded->ResultType(schema));
    if (result_type == ValueType::kNull) {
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

inline bool IsAddSubMul(BinaryOperation bop) noexcept {
  return bop == BinaryOperation::kAdd || bop == BinaryOperation::kSubtract ||
         bop == BinaryOperation::kMultiply;
}

inline bool IsArithOp(BinaryOperation bop) noexcept {
  return IsAddSubMul(bop) || bop == BinaryOperation::kDivide;
}

inline bool IsOrderedComparisonOp(BinaryOperation bop) noexcept {
  switch (bop) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

template <typename Fn>
inline bool DispatchCmp(BinaryOperation bop, Fn&& fn) noexcept {
  switch (bop) {
    case BinaryOperation::kEquals:
      fn([](const auto& l, const auto& r) noexcept { return l == r; });
      return true;
    case BinaryOperation::kNotEquals:
      fn([](const auto& l, const auto& r) noexcept { return l != r; });
      return true;
    case BinaryOperation::kLessThan:
      fn([](const auto& l, const auto& r) noexcept { return l < r; });
      return true;
    case BinaryOperation::kLessThanEquals:
      fn([](const auto& l, const auto& r) noexcept { return l <= r; });
      return true;
    case BinaryOperation::kGreaterThan:
      fn([](const auto& l, const auto& r) noexcept { return l > r; });
      return true;
    case BinaryOperation::kGreaterThanEquals:
      fn([](const auto& l, const auto& r) noexcept { return l >= r; });
      return true;
    default:
      return false;
  }
}

template <typename T>
inline bool EvalScalarCompare(BinaryOperation bop, T l, T r,
                              bool* ok) noexcept {
  bool result = false;
  *ok = DispatchCmp(bop, [&](auto cmp) { result = cmp(l, r); });
  return result;
}

template <typename GetL, typename GetR>
inline bool EvalVectorCompare(BinaryOperation bop, size_t n, GetL get_l,
                              GetR get_r, int64_t* __restrict dst) noexcept {
  return DispatchCmp(bop, [&](auto cmp) {
    for (size_t i = 0; i < n; ++i) {
      dst[i] = static_cast<int64_t>(cmp(get_l(i), get_r(i)));
    }
  });
}

inline bool EvalInt64AddSubMul(BinaryOperation op, int64_t l, int64_t r,
                               int64_t* out, const char** err_msg) noexcept {
  assert(op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
         op == BinaryOperation::kMultiply);
  if (op == BinaryOperation::kAdd) {
    if (__builtin_add_overflow(l, r, out)) [[unlikely]] {
      *err_msg = "integer overflow on '+'";
      return false;
    }
    return true;
  }
  if (op == BinaryOperation::kSubtract) {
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

inline bool EvalDoubleArithmetic(BinaryOperation op, double l, double r,
                                 double* out, const char** err_msg) noexcept {
  switch (op) {
    case BinaryOperation::kAdd:
      *out = l + r;
      break;
    case BinaryOperation::kSubtract:
      *out = l - r;
      break;
    case BinaryOperation::kMultiply:
      *out = l * r;
      break;
    case BinaryOperation::kDivide:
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
bool EvalSelectedInt64Arith(BinaryOperation bop, const uint32_t* sel, size_t n,
                            GetL get_l, GetR get_r, const uint8_t* dn,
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
  if (bop == BinaryOperation::kAdd) {
    return run_op(
        [](int64_t l, int64_t r, int64_t* o) noexcept {
          return __builtin_add_overflow(l, r, o);
        },
        "integer overflow on '+'");
  }
  if (bop == BinaryOperation::kSubtract) {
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

template <typename GetL, typename GetR>
bool EvalSelectedDoubleArith(BinaryOperation bop, const uint32_t* sel, size_t n,
                             GetL get_l, GetR get_r, const uint8_t* dn,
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
  if (bop == BinaryOperation::kAdd) {
    return run_checked([](double l, double r) noexcept { return l + r; });
  }
  if (bop == BinaryOperation::kSubtract) {
    return run_checked([](double l, double r) noexcept { return l - r; });
  }
  if (bop == BinaryOperation::kMultiply) {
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

bool PrevalidateVectorized(const DataChunk& input,
                           const std::vector<BytecodeInstruction>& instructions,
                           const std::vector<Value>& constants,
                           const std::vector<Int64RangeSpec>& int64_ranges) {
  const size_t n = input.Size();
  std::vector<size_t> depth_before(instructions.size() + 1, 0);
  size_t depth = 0;
  bool has_jumps = false;
  for (size_t pc = 0; pc < instructions.size(); ++pc) {
    depth_before[pc] = depth;
    const BytecodeInstruction& inst = instructions[pc];
    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn: {
        if (inst.operand >= input.ColumnCount()) {
          return false;
        }
        const ColumnVector& col = input.ColumnAt(inst.operand);
        const ValueType vt = col.Type();
        if (col.IsHeterogeneous() || col.IsUnsigned() || col.Size() != n ||
            (vt != ValueType::kInt64 && vt != ValueType::kDouble &&
             vt != ValueType::kDate && vt != ValueType::kNull) ||
            ((vt == ValueType::kInt64 || vt == ValueType::kDate) &&
             col.IntegerData().size() < n) ||
            (vt == ValueType::kDouble && col.DoubleData().size() < n)) {
          return false;
        }
        ++depth;
        break;
      }
      case BytecodeOp::kLoadConstant: {
        if (inst.operand >= constants.size()) {
          return false;
        }
        const Value& cv = constants[inst.operand];
        if (!cv.IsNull() &&
            (cv.IsUnsigned() ||
             (cv.type != ValueType::kInt64 && cv.type != ValueType::kDouble &&
              cv.type != ValueType::kDate))) {
          return false;
        }
        ++depth;
        break;
      }
      case BytecodeOp::kBinaryInt64:
      case BytecodeOp::kBinaryDouble:
      case BytecodeOp::kBinaryDate: {
        const bool ok = IsOrderedComparisonOp(inst.binary) ||
                        (inst.opcode != BytecodeOp::kBinaryDate &&
                         IsAddSubMul(inst.binary)) ||
                        (inst.opcode == BytecodeOp::kBinaryInt64 &&
                         (inst.binary == BinaryOperation::kAnd ||
                          inst.binary == BinaryOperation::kOr));
        if (depth < 2 || !ok) {
          return false;
        }
        --depth;
        break;
      }
      case BytecodeOp::kUnaryInt64:
      case BytecodeOp::kUnaryDouble:
      case BytecodeOp::kUnaryNumeric:
        if (depth < 1 || (inst.unary != UnaryOperation::kNot &&
                          inst.unary != UnaryOperation::kIsNull &&
                          inst.unary != UnaryOperation::kIsNotNull)) {
          return false;
        }
        break;
      case BytecodeOp::kInt64InRange:
        if (depth < 1 || inst.operand >= int64_ranges.size()) {
          return false;
        }
        break;
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue: {
        if (depth < 1 || inst.jump_target <= 0) {
          return false;
        }
        const int64_t target =
            static_cast<int64_t>(pc) + static_cast<int64_t>(inst.jump_target);
        if (target <= static_cast<int64_t>(pc) + 1 ||
            static_cast<size_t>(target) > instructions.size()) {
          return false;
        }
        has_jumps = true;
        break;
      }
      default:
        return false;
    }
  }
  depth_before[instructions.size()] = depth;
  if (depth != 1) {
    return false;
  }
  if (!has_jumps) {
    return true;
  }
  for (size_t pc = 0; pc < instructions.size(); ++pc) {
    const BytecodeInstruction& inst = instructions[pc];
    if (inst.opcode != BytecodeOp::kJumpIfFalse &&
        inst.opcode != BytecodeOp::kJumpIfTrue) {
      continue;
    }
    const auto target = static_cast<size_t>(
        static_cast<int64_t>(pc) + static_cast<int64_t>(inst.jump_target));
    const size_t d = depth_before[pc];
    if (depth_before[target] != d) {
      return false;
    }
    const BinaryOperation expected_op = inst.opcode == BytecodeOp::kJumpIfFalse
                                            ? BinaryOperation::kAnd
                                            : BinaryOperation::kOr;
    if (instructions[target - 1].opcode != BytecodeOp::kBinaryInt64 ||
        instructions[target - 1].binary != expected_op) {
      return false;
    }
    for (size_t j = pc + 1; j < target; ++j) {
      const BytecodeInstruction& ji = instructions[j];
      if (ji.opcode == BytecodeOp::kBinaryInt64 ||
          ji.opcode == BytecodeOp::kBinaryDouble ||
          ji.opcode == BytecodeOp::kBinaryDate) {
        if (depth_before[j] - 2 < d && (depth_before[j] != d + 1 ||
                                        ji.opcode != BytecodeOp::kBinaryInt64 ||
                                        ji.binary != expected_op)) {
          return false;
        }
      } else if (ji.opcode == BytecodeOp::kUnaryInt64 ||
                 ji.opcode == BytecodeOp::kUnaryDouble ||
                 ji.opcode == BytecodeOp::kInt64InRange) {
        if (depth_before[j] - 1 < d) {
          return false;
        }
      } else if (ji.opcode == BytecodeOp::kJumpIfFalse ||
                 ji.opcode == BytecodeOp::kJumpIfTrue) {
        if (depth_before[j] < d ||
            (depth_before[j] == d && ji.opcode != inst.opcode)) {
          return false;
        }
      }
    }
  }
  return true;
}

struct VecSlot {
  ValueType type{ValueType::kNull};
  bool is_scalar{false};
  bool scalar_null{true};
  int64_t scalar_int{0};
  double scalar_double{0.0};
  const int64_t* borrowed_ints{nullptr};
  const double* borrowed_doubles{nullptr};
  bool has_null{false};
  std::vector<int64_t> owned_ints{};
  std::vector<double> owned_doubles{};
  std::vector<uint8_t> nulls{};

  [[nodiscard]] const int64_t* Ints() const noexcept {
    return borrowed_ints != nullptr ? borrowed_ints : owned_ints.data();
  }
  [[nodiscard]] const double* Doubles() const noexcept {
    return borrowed_doubles != nullptr ? borrowed_doubles
                                       : owned_doubles.data();
  }
  static VecSlot OwnedInts(size_t n) {
    VecSlot s;
    s.type = ValueType::kInt64;
    s.owned_ints.resize(n);
    return s;
  }
  static VecSlot ScalarNull() { return {.is_scalar = true}; }
  static VecSlot ScalarInt(int64_t v, ValueType t = ValueType::kInt64) {
    return {
        .type = t, .is_scalar = true, .scalar_null = false, .scalar_int = v};
  }
  static VecSlot ScalarDouble(double v) {
    return {.type = ValueType::kDouble,
            .is_scalar = true,
            .scalar_null = false,
            .scalar_double = v};
  }
  [[nodiscard]] bool ScalarTruthy() const noexcept {
    if (scalar_null) {
      return false;
    }
    if (type == ValueType::kInt64) {
      return scalar_int != 0;
    }
    if (type == ValueType::kDouble) {
      return scalar_double != 0.0;
    }
    return true;
  }
  [[nodiscard]] double AsScalarDouble() const noexcept {
    return type == ValueType::kDouble ? scalar_double
                                      : static_cast<double>(scalar_int);
  }
};

const double* EnsureVecDoublePtr(const VecSlot& s, size_t n,
                                 std::vector<double>* scratch) {
  if (s.type == ValueType::kDouble) {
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

bool ValidateVecBool(const VecSlot& s, size_t n) noexcept {
  if (s.is_scalar) {
    return s.scalar_null || (s.type == ValueType::kInt64 &&
                             static_cast<uint64_t>(s.scalar_int) <= 1);
  }
  if (s.type != ValueType::kInt64) {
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
  if (s.type == ValueType::kInt64) {
    const int64_t* __restrict ip = s.Ints();
    for (size_t i = 0; i < n; ++i) {
      tp[i] = static_cast<uint8_t>(ip[i] != 0);
    }
  } else if (s.type == ValueType::kDouble) {
    const double* __restrict dp = s.Doubles();
    for (size_t i = 0; i < n; ++i) {
      tp[i] = static_cast<uint8_t>(dp[i] != 0.0);
    }
  } else {
    std::memset(tp, 1, n);
  }
}

}  // namespace

bool BytecodeProgram::TryEvaluateBatchVectorized(const DataChunk& input,
                                                 ColumnVector* out) const {
  const size_t n = input.Size();
  if (n == 0 || instructions_.empty() ||
      !PrevalidateVectorized(input, instructions_, constants_, int64_ranges_)) {
    return false;
  }
  std::vector<VecSlot> stack;
  stack.reserve(instructions_.size());
  auto pop_slot = [&]() {
    VecSlot s = std::move(stack.back());
    stack.pop_back();
    return s;
  };
  std::vector<double> l_dbl, r_dbl;
  std::vector<uint8_t> lt_buf, ln_buf, rt_buf, rn_buf;

  for (const BytecodeInstruction& inst : instructions_) {
    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn: {
        const ColumnVector& col = input.ColumnAt(inst.operand);
        if (col.Type() == ValueType::kNull) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        VecSlot slot;
        slot.type = col.Type();
        if (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate) {
          slot.borrowed_ints = col.IntegerData().data();
        } else {
          slot.borrowed_doubles = col.DoubleData().data();
        }
        const auto& bm = col.NullBitmap();
        if (!bm.empty()) {
          slot.nulls.resize(n);
          uint8_t any_null = 0;
          for (size_t i = 0; i < n; ++i) {
            const uint8_t bit =
                (i / 64 < bm.size())
                    ? static_cast<uint8_t>((bm[i / 64] >> (i & 63U)) & 1U)
                    : 0;
            slot.nulls[i] = bit;
            any_null |= bit;
          }
          if (any_null != 0) {
            slot.has_null = true;
          } else {
            slot.nulls.clear();
          }
        }
        stack.push_back(std::move(slot));
        break;
      }
      case BytecodeOp::kLoadConstant: {
        const Value& cv = constants_[inst.operand];
        if (cv.IsNull()) {
          stack.push_back(VecSlot::ScalarNull());
        } else if (cv.type == ValueType::kDouble) {
          stack.push_back(VecSlot::ScalarDouble(cv.value.double_value));
        } else {
          stack.push_back(VecSlot::ScalarInt(
              cv.type == ValueType::kDate ? cv.DateDays() : cv.value.int_value,
              cv.type));
        }
        break;
      }
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue:
        if (inst.operand != 0 && !stack.empty() &&
            !ValidateVecBool(stack.back(), n)) {
          return false;
        }
        break;
      case BytecodeOp::kBinaryInt64:
      case BytecodeOp::kBinaryDate: {
        VecSlot right = pop_slot(), left = pop_slot();
        const BinaryOperation bop = inst.binary;
        if (bop == BinaryOperation::kAnd || bop == BinaryOperation::kOr) {
          if (!ValidateVecBool(left, n) || !ValidateVecBool(right, n)) {
            return false;
          }
          const bool absorbing = bop == BinaryOperation::kOr;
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
              !right.has_null && left.type == ValueType::kInt64 &&
              right.type == ValueType::kInt64) {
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
          if (any_null != 0) {
            res.has_null = true;
          } else {
            res.nulls.clear();
          }
          stack.push_back(std::move(res));
          break;
        }
        if ((left.is_scalar && left.scalar_null) ||
            (right.is_scalar && right.scalar_null)) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        const ValueType want = inst.opcode == BytecodeOp::kBinaryDate
                                   ? ValueType::kDate
                                   : ValueType::kInt64;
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
      case BytecodeOp::kBinaryDouble: {
        VecSlot right = pop_slot(), left = pop_slot();
        if ((left.is_scalar && left.scalar_null) ||
            (right.is_scalar && right.scalar_null)) {
          stack.push_back(VecSlot::ScalarNull());
          break;
        }
        if ((left.type != ValueType::kDouble &&
             left.type != ValueType::kInt64) ||
            (right.type != ValueType::kDouble &&
             right.type != ValueType::kInt64)) {
          return false;
        }
        const BinaryOperation bop = inst.binary;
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
        const bool ok = DispatchVecPair<double>(
            left.is_scalar ? nullptr : EnsureVecDoublePtr(left, n, &l_dbl),
            left.is_scalar ? left.AsScalarDouble() : 0.0,
            right.is_scalar ? nullptr : EnsureVecDoublePtr(right, n, &r_dbl),
            right.is_scalar ? right.AsScalarDouble() : 0.0,
            [&](auto gl, auto gr) {
              if (!is_arith) {
                res.type = ValueType::kInt64;
                res.owned_ints.resize(n);
                return EvalVectorCompare(bop, n, gl, gr, res.owned_ints.data());
              }
              res.type = ValueType::kDouble;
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
      case BytecodeOp::kUnaryInt64:
      case BytecodeOp::kUnaryDouble:
      case BytecodeOp::kUnaryNumeric: {
        VecSlot child = pop_slot();
        if (inst.unary == UnaryOperation::kIsNull ||
            inst.unary == UnaryOperation::kIsNotNull) {
          const bool want_null = inst.unary == UnaryOperation::kIsNull;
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
      case BytecodeOp::kInt64InRange: {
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
      default:
        return false;
    }
  }
  if (stack.size() != 1) {
    return false;
  }
  const VecSlot& top = stack.back();
  if (top.is_scalar) {
    if (top.scalar_null) {
      out->AppendNullBatch(n);
    } else if (top.type == ValueType::kInt64 || top.type == ValueType::kDate) {
      std::vector<int64_t> vals(n, top.scalar_int);
      out->AppendIntBatch(top.type, false, vals.data(), nullptr, n);
    } else if (top.type == ValueType::kDouble) {
      std::vector<double> vals(n, top.scalar_double);
      out->AppendDoubleBatch(vals.data(), nullptr, n);
    } else {
      return false;
    }
    return true;
  }
  if (top.has_null &&
      std::ranges::all_of(top.nulls, [](uint8_t v) { return v != 0; })) {
    out->AppendNullBatch(n);
    return true;
  }
  const uint8_t* null_ptr = top.has_null ? top.nulls.data() : nullptr;
  if (top.type == ValueType::kInt64 || top.type == ValueType::kDate) {
    out->AppendIntBatch(top.type, false, top.Ints(), null_ptr, n);
    return true;
  }
  if (top.type == ValueType::kDouble) {
    out->AppendDoubleBatch(top.Doubles(), null_ptr, n);
    return true;
  }
  return false;
}

namespace {
inline bool ResolveJumpTarget(size_t* pc, int32_t offset,
                              size_t code_size) noexcept {
  const int64_t target =
      static_cast<int64_t>(*pc) + static_cast<int64_t>(offset);
  if (offset <= 0 || target < 1 || static_cast<size_t>(target) > code_size) {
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
               ? StatusError(StatusCode::kCorrupt, "bytecode stack underflow")
               : Status::kSuccess;
  };
  auto check_idx = [](size_t idx, size_t sz, const char* msg) -> Status {
    return idx >= sz ? StatusError(StatusCode::kCorrupt, msg)
                     : Status::kSuccess;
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
      case BytecodeOp::kLoadColumn: {
        ASSIGN_OR_RETURN(Value, loaded, load_col(ins.operand));
        stack.push_back(std::move(loaded));
        break;
      }
      case BytecodeOp::kLoadConstant:
        RETURN_IF_FAIL(check_idx(ins.operand, constants_.size(),
                                 "bytecode constant operand out of range"));
        stack.push_back(constants_[ins.operand]);
        break;
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue: {
        RETURN_IF_FAIL(require(1));
        const Value& top = stack.back();
        if (ins.operand != 0 && !top.IsNull() &&
            (top.type != ValueType::kInt64 || top.IsUnsigned() ||
             top.value.int_value < 0 || top.value.int_value > 1)) {
          return StatusError(StatusCode::kInvalidArgument,
                             ins.opcode == BytecodeOp::kJumpIfFalse
                                 ? "AND requires BOOL operands"
                                 : "OR requires BOOL operands");
        }
        const bool is_true_jump = ins.opcode == BytecodeOp::kJumpIfTrue;
        if (!top.IsNull() && top.Truthy() == is_true_jump) {
          stack.back() = Value(is_true_jump);
          if (!ResolveJumpTarget(&pc, ins.jump_target, instructions_.size())) {
            return StatusError(StatusCode::kCorrupt, "invalid bytecode jump");
          }
        }
        break;
      }
      case BytecodeOp::kJumpIfNotNull:
        RETURN_IF_FAIL(require(1));
        if (!stack.back().IsNull() &&
            !ResolveJumpTarget(&pc, ins.jump_target, instructions_.size())) {
          return StatusError(StatusCode::kCorrupt, "invalid bytecode jump");
        }
        break;
      case BytecodeOp::kJump:
        if (!ResolveJumpTarget(&pc, ins.jump_target, instructions_.size())) {
          return StatusError(StatusCode::kCorrupt, "invalid bytecode jump");
        }
        break;
      case BytecodeOp::kBinaryInt64:
      case BytecodeOp::kBinaryDouble:
      case BytecodeOp::kBinaryVarchar:
      case BytecodeOp::kBinaryDate:
      case BytecodeOp::kBinaryNumeric: {
        RETURN_IF_FAIL(require(2));
        Value right = pop_one();
        Value left = pop_one();
        if (ins.opcode == BytecodeOp::kBinaryVarchar && ins.operand != 0) {
          ApplyBinaryCollationOverride(ins.operand, &left, &right);
        }
        ASSIGN_OR_RETURN(Value, combined,
                         TryEvaluateBinary(ins.binary, left, right));
        stack.push_back(std::move(combined));
        break;
      }
      case BytecodeOp::kUnaryInt64:
      case BytecodeOp::kUnaryDouble:
      case BytecodeOp::kUnaryNumeric:
        RETURN_IF_FAIL(apply_unary(
            [&](const Value& v) { return TryEvaluateUnary(ins.unary, v); }));
        break;
      case BytecodeOp::kExtractDatePart:
        RETURN_IF_FAIL(apply_unary([&](const Value& v) {
          return TryExtractDatePart(v, ins.operand);
        }));
        break;
      case BytecodeOp::kByteLength:
      case BytecodeOp::kCharLength:
      case BytecodeOp::kAbs:
        RETURN_IF_FAIL(apply_unary([&](const Value& v) {
          return ins.opcode == BytecodeOp::kAbs
                     ? TryAbsValue(v)
                     : TryEvalTextLength(v,
                                         ins.opcode == BytecodeOp::kCharLength);
        }));
        break;
      case BytecodeOp::kPop:
      case BytecodeOp::kDup:
        if (stack.size() <= ins.operand) {
          return StatusError(StatusCode::kInvalidArgument,
                             "bytecode stack index out of range");
        }
        if (ins.opcode == BytecodeOp::kPop) {
          stack.erase(stack.end() - 1 - ins.operand);
        } else {
          stack.push_back(stack[stack.size() - 1 - ins.operand]);
        }
        break;
      case BytecodeOp::kCast:
        RETURN_IF_FAIL(apply_spec(
            casts_, ins.operand, "bytecode cast operand out of range",
            [](const Value& v, const CastSpec& s) {
              return TryCastValue(v, s.target_type_name, s.target_value_type,
                                  s.return_null_on_error);
            }));
        break;
      case BytecodeOp::kInStringSet:
        RETURN_IF_FAIL(apply_spec(string_sets_, ins.operand,
                                  "bytecode string set operand out of range",
                                  TryEvalInStringSetCanonical));
        break;
      case BytecodeOp::kInInt64Set:
        RETURN_IF_FAIL(require(1));
        if (ins.operand >= int_sets_.size() || !int_sets_[ins.operand]) {
          return StatusError(StatusCode::kCorrupt,
                             "bytecode int set operand out of range");
        }
        RETURN_IF_FAIL(apply_unary([&](const Value& v) {
          return TryEvalInInt64SetCanonical(v, *int_sets_[ins.operand]);
        }));
        break;
      case BytecodeOp::kSubstr: {
        const bool has_len = ins.operand == 3;
        RETURN_IF_FAIL(require(has_len ? 3 : 2));
        Value len_v = has_len ? pop_one() : Value();
        Value start_v = pop_one();
        Value str_v = pop_one();
        ASSIGN_OR_RETURN(
            Value, sub_v,
            TryEvalSubstrCanonical(str_v, start_v, has_len ? &len_v : nullptr));
        stack.push_back(std::move(sub_v));
        break;
      }
      case BytecodeOp::kInt64InRange:
        RETURN_IF_FAIL(apply_spec(int64_ranges_, ins.operand,
                                  "bytecode int64-range operand out of bounds",
                                  TryEvalInt64InRangeCanonical));
        break;
      case BytecodeOp::kDivInt64Const:
      case BytecodeOp::kModInt64Const:
        RETURN_IF_FAIL(
            apply_spec(reciprocals_, ins.operand,
                       "bytecode reciprocal operand out of bounds",
                       [&](const Value& v, const ReciprocalDivModSpec& s) {
                         return TryEvalReciprocalDivModCanonical(
                             v, s, ins.opcode == BytecodeOp::kDivInt64Const);
                       }));
        break;
      case BytecodeOp::kRowInMask: {
        RETURN_IF_FAIL(check_idx(ins.operand, row_in_masks_.size(),
                                 "bytecode row-in-mask operand out of bounds"));
        const RowInMaskSpec& spec = row_in_masks_[ins.operand];
        const uint32_t k = spec.num_fields;
        if (k == 0) {
          return StatusError(StatusCode::kCorrupt, "bytecode stack underflow");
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
      case BytecodeOp::kRound:
        RETURN_IF_FAIL(apply_spec(rounds_, ins.operand,
                                  "bytecode round operand out of bounds",
                                  TryEvalRoundCanonical));
        break;
    }
  }
  if (stack.size() != 1) {
    return StatusError(StatusCode::kRuntimeError, "invalid bytecode stack");
  }
  return Status::kSuccess;
}

StatusOr<ColumnVector> BytecodeProgram::TryEvaluateBatch(
    const DataChunk& input) const {
  // Infer the value domain as well as the physical type: the static result
  // type alone cannot distinguish UINT64 from INT64.
  ColumnVector result(ValueType::kNull, input.Size());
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
    const Status st =
        EvaluateCanonicalRow(&stack, [&](uint16_t operand) -> StatusOr<Value> {
          if (operand >= input.ColumnCount()) {
            return StatusError(StatusCode::kCorrupt,
                               "bytecode column operand out of range");
          }
          return input.ColumnAt(operand).ValueAt(row);
        });
    if (st != Status::kSuccess) {
      return st;
    }
    result.Append(stack.back());
  }
  return result;
}

ColumnVector BytecodeProgram::EvaluateBatch(const DataChunk& input) const {
  return ExcShimUnwrap(TryEvaluateBatch(input),
                       "BytecodeProgram::EvaluateBatch");
}

StatusOr<Value> BytecodeProgram::TryEvaluateRow(const Row& row) const {
  // The interpreter has no call instruction, so evaluation cannot re-enter
  // this function; reusing one stack per thread removes a heap allocation
  // per row on the hot aggregation/filter paths.
  static thread_local std::vector<Value> stack;
  stack.clear();
  const ScopeExit stack_guard([&] { stack.clear(); });
  stack.reserve(instructions_.size());
  const Status st =
      EvaluateCanonicalRow(&stack, [&](uint16_t operand) -> StatusOr<Value> {
        // T1950: the fast evaluator's load_col bounds-checks the operand on
        // every use; reject out-of-range columns like the AST evaluator.
        if (operand >= row.Count()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "bytecode kLoadColumn operand out of row range");
        }
        return row[operand];
      });
  if (st != Status::kSuccess) {
    return st;
  }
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
  ValueType type{ValueType::kNull};
  bool is_null{};
  std::string_view text;
  bool is_substring{false};
};

bool FastTruthy(const FastSlot& slot) {
  if (slot.is_null) {
    return false;
  }
  if (slot.type == ValueType::kInt64) {
    return slot.bits != 0;
  }
  if (slot.type == ValueType::kDouble) {
    double d = 0.0;
    std::memcpy(&d, &slot.bits, sizeof(d));
    return d != 0.0;
  }
  return true;
}

// Int64 operands promote to double on the double opcode (the compiler emits
// kBinaryDouble for mixed-operand shapes).
void FastSlotToDouble(const FastSlot& slot, double* out) {
  if (slot.type == ValueType::kDouble) {
    std::memcpy(out, &slot.bits, sizeof(double));
  } else {
    *out = static_cast<double>(slot.bits);
  }
}

FastSlot FastSlotFromValue(const Value& value, bool* unsupported) {
  FastSlot slot{
      .bits = 0, .type = value.type, .is_null = value.IsNull(), .text = {}};
  switch (value.type) {
    case ValueType::kInt64:
    case ValueType::kDate:
      if (value.IsUnsigned()) {
        *unsupported = true;
        break;
      }
      slot.bits = value.value.int_value;
      break;
    case ValueType::kDouble:
      std::memcpy(&slot.bits, &value.value.double_value, sizeof(double));
      break;
    case ValueType::kVarChar:
      // A collated (case-insensitive) or interval-tagged string compares under
      // rules the plain view cannot reproduce; keep those on the canonical VM.
      if (value.Collation() != 0 || value.IsInterval()) {
        *unsupported = true;
        break;
      }
      slot.text = value.value.varchar_value;
      break;
    case ValueType::kNull:
      break;
    default:
      *unsupported = true;
      break;
  }
  return slot;
}

Value FastValueFromSlot(const FastSlot& slot) {
  if (slot.is_null) {
    return {};
  }
  switch (slot.type) {
    case ValueType::kInt64:
      // Value's numeric constructors are explicit, so the braced form the
      // check prefers does not compile here.
      return Value(slot.bits);  // NOLINT(modernize-return-braced-init-list)
    case ValueType::kDouble: {
      double d = 0.0;
      std::memcpy(&d, &slot.bits, sizeof(d));
      return Value(d);  // NOLINT(modernize-return-braced-init-list)
    }
    case ValueType::kDate:
      return Value::DateFromDays(slot.bits);
    case ValueType::kVarChar: {
      // Plain view-carrying value (collation 0): no owned copy.
      Value string_value;
      string_value.type = ValueType::kVarChar;
      string_value.value.varchar_value = slot.text;
      return string_value;
    }
    default:
      return {};
  }
}

using FastEvalStatus = BytecodeProgram::FastEval;

thread_local bool g_fast_eval_in_use = false;
thread_local std::vector<FastSlot> g_fast_eval_stack;

constexpr size_t kFastStackInlineCapacity = 16;

// Fixed-capacity stack for short fast-interpreted programs (<= 16
// instructions). FastSlot is trivially copyable/destructible (no owned
// payloads), so slots_ stays uninitialized until written by push_back(),
// avoiding zero-initialization on every row evaluation.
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
  if (v.type != ValueType::kInt64 &&
      (!allow_double || v.type != ValueType::kDouble)) {
    return false;
  }
  switch (v.encoding) {
    case BytecodeColumnView::Encoding::kFlat:
      return v.type == ValueType::kInt64
                 ? v.ints != nullptr
                 : (v.doubles != nullptr || v.raw_double_bits != nullptr);
    case BytecodeColumnView::Encoding::kConstant:
      return !v.const_is_null;
    case BytecodeColumnView::Encoding::kFrameOfReference:
      return v.type == ValueType::kInt64 &&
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
  if (v.type == ValueType::kInt64) {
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

inline FastSlot MakeFastNull() noexcept {
  return FastSlot{
      .bits = 0, .type = ValueType::kNull, .is_null = true, .text = {}};
}
inline FastSlot MakeFastInt(int64_t v) noexcept {
  return FastSlot{
      .bits = v, .type = ValueType::kInt64, .is_null = false, .text = {}};
}
inline FastSlot MakeFastDouble(double v) noexcept {
  return FastSlot{.bits = std::bit_cast<int64_t>(v),
                  .type = ValueType::kDouble,
                  .is_null = false,
                  .text = {}};
}

bool EvalFastLogicalBinary(BinaryOperation op, const FastSlot& left,
                           const FastSlot& right, FastSlot* out,
                           const char** err_msg) noexcept {
  auto bool_ok = [](const FastSlot& s) noexcept {
    return s.is_null ||
           (s.type == ValueType::kInt64 && static_cast<uint64_t>(s.bits) <= 1);
  };
  if (!bool_ok(left) || !bool_ok(right)) {
    *err_msg =
        op == BinaryOperation::kAnd
            ? "AND requires BOOL operands"
            : (op == BinaryOperation::kOr ? "OR requires BOOL operands"
                                          : "XOR requires BOOL operands");
    return false;
  }
  const bool lt = FastTruthy(left), rt = FastTruthy(right);
  if (op == BinaryOperation::kXor) {
    *out = (left.is_null || right.is_null) ? MakeFastNull()
                                           : MakeFastInt(lt != rt ? 1 : 0);
    return true;
  }
  const bool absorbing = op == BinaryOperation::kOr;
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

FastEvalStatus EvalFastDistinctBinary(BinaryOperation op, const FastSlot& left,
                                      const FastSlot& right, FastSlot* out) {
  bool equal = false;
  if (left.is_null || right.is_null) {
    equal = left.is_null && right.is_null;
  } else if ((left.type != ValueType::kInt64 &&
              left.type != ValueType::kDouble) ||
             (right.type != ValueType::kInt64 &&
              right.type != ValueType::kDouble)) {
    return FastEvalStatus::kUnsupported;
  } else if (left.type == ValueType::kDouble ||
             right.type == ValueType::kDouble) {
    double l = 0.0, r = 0.0;
    FastSlotToDouble(left, &l);
    FastSlotToDouble(right, &r);
    equal = l == r || (std::isnan(l) && std::isnan(r));
  } else {
    equal = left.bits == right.bits;
  }
  *out = MakeFastInt(static_cast<int64_t>(
      op == BinaryOperation::kIsNotDistinctFrom ? equal : !equal));
  return FastEvalStatus::kDone;
}

inline FastEvalStatus FailFast(Status* error, StatusCode code,
                               const char* msg) {
  if (error != nullptr) {
    *error = StatusError(code, msg);
  }
  return FastEvalStatus::kError;
}

FastEvalStatus EvalFastTypedBinary(const BytecodeInstruction& ins,
                                   const FastSlot& left, const FastSlot& right,
                                   FastSlot* out, Status* error) {
  auto fail = [error](StatusCode code, const char* msg) {
    return FailFast(error, code, msg);
  };
  if (ins.binary == BinaryOperation::kAnd ||
      ins.binary == BinaryOperation::kOr ||
      ins.binary == BinaryOperation::kXor) {
    const char* err = nullptr;
    return EvalFastLogicalBinary(ins.binary, left, right, out, &err)
               ? FastEvalStatus::kDone
               : fail(StatusCode::kInvalidArgument, err);
  }
  if (ins.binary == BinaryOperation::kIsDistinctFrom ||
      ins.binary == BinaryOperation::kIsNotDistinctFrom) {
    return EvalFastDistinctBinary(ins.binary, left, right, out);
  }
  if (left.is_null || right.is_null) {
    *out = MakeFastNull();
    return FastEvalStatus::kDone;
  }
  if (ins.opcode == BytecodeOp::kBinaryInt64) {
    if (left.type != ValueType::kInt64 || right.type != ValueType::kInt64) {
      return FastEvalStatus::kUnsupported;
    }
    if (IsOrderedComparisonOp(ins.binary)) {
      bool ok = false;
      *out = MakeFastInt(static_cast<int64_t>(
          EvalScalarCompare(ins.binary, left.bits, right.bits, &ok)));
      return FastEvalStatus::kDone;
    }
    const char* err = nullptr;
    if (ins.binary == BinaryOperation::kDivide) {
      double res = 0.0;
      if (!EvalDoubleArithmetic(BinaryOperation::kDivide,
                                static_cast<double>(left.bits),
                                static_cast<double>(right.bits), &res, &err)) {
        return fail(StatusCode::kIsInfinity, err);
      }
      *out = MakeFastDouble(res);
      return FastEvalStatus::kDone;
    }
    if (ins.binary == BinaryOperation::kModulo) {
      if (right.bits == 0) {
        return fail(StatusCode::kIsInfinity, "modulo by zero");
      }
      if (left.bits == std::numeric_limits<int64_t>::min() &&
          right.bits == -1) {
        return fail(StatusCode::kIsInfinity, "integer overflow on '%'");
      }
      *out = MakeFastInt(left.bits % right.bits);
      return FastEvalStatus::kDone;
    }
    if (IsAddSubMul(ins.binary)) {
      int64_t res = 0;
      if (!EvalInt64AddSubMul(ins.binary, left.bits, right.bits, &res, &err)) {
        return fail(StatusCode::kIsInfinity, err);
      }
      *out = MakeFastInt(res);
      return FastEvalStatus::kDone;
    }
    return FastEvalStatus::kUnsupported;
  }
  if (ins.opcode == BytecodeOp::kBinaryVarchar ||
      ins.opcode == BytecodeOp::kBinaryDate) {
    Value lv = FastValueFromSlot(left), rv = FastValueFromSlot(right);
    if (ins.opcode == BytecodeOp::kBinaryVarchar && ins.operand != 0) {
      ApplyBinaryCollationOverride(ins.operand, &lv, &rv);
    }
    StatusOr<Value> combined = TryEvaluateBinary(ins.binary, lv, rv);
    if (!combined.HasValue()) {
      if (error != nullptr) {
        *error = combined.GetStatus();
      }
      return FastEvalStatus::kError;
    }
    bool unsupported = false;
    *out = FastSlotFromValue(combined.Value(), &unsupported);
    return (unsupported || out->type == ValueType::kVarChar)
               ? FastEvalStatus::kUnsupported
               : FastEvalStatus::kDone;
  }
  if ((left.type != ValueType::kInt64 && left.type != ValueType::kDouble) ||
      (right.type != ValueType::kInt64 && right.type != ValueType::kDouble)) {
    return FastEvalStatus::kUnsupported;
  }
  double l = 0.0, r = 0.0;
  FastSlotToDouble(left, &l);
  FastSlotToDouble(right, &r);
  if (IsOrderedComparisonOp(ins.binary)) {
    bool ok = false;
    const bool res = (std::isnan(l) || std::isnan(r))
                         ? (ins.binary == BinaryOperation::kNotEquals)
                         : EvalScalarCompare(ins.binary, l, r, &ok);
    *out = MakeFastInt(static_cast<int64_t>(res));
    return FastEvalStatus::kDone;
  }
  if (ins.binary == BinaryOperation::kModulo) {
    if (left.type == ValueType::kDouble && right.type == ValueType::kDouble) {
      return fail(StatusCode::kInvalidArgument, "unsupported binary operation");
    }
    if (r == 0.0) {
      return fail(StatusCode::kIsInfinity, "division by zero");
    }
    *out = MakeFastDouble(std::fmod(l, r));
    return FastEvalStatus::kDone;
  }
  if (!IsArithOp(ins.binary)) {
    return FastEvalStatus::kUnsupported;
  }
  double res = 0.0;
  const char* err = nullptr;
  if (!EvalDoubleArithmetic(ins.binary, l, r, &res, &err)) {
    return fail(StatusCode::kIsInfinity, err);
  }
  *out = MakeFastDouble(res);
  return FastEvalStatus::kDone;
}

FastEvalStatus EvalFastUnary(UnaryOperation op, const FastSlot& child,
                             FastSlot* out, Status* error) {
  auto fail = [error](StatusCode code, const char* msg) {
    return FailFast(error, code, msg);
  };
  switch (op) {
    case UnaryOperation::kIsNull:
      *out = MakeFastInt(static_cast<int64_t>(child.is_null));
      return FastEvalStatus::kDone;
    case UnaryOperation::kIsNotNull:
      *out = MakeFastInt(static_cast<int64_t>(!child.is_null));
      return FastEvalStatus::kDone;
    case UnaryOperation::kIsTrue:
    case UnaryOperation::kIsNotTrue:
    case UnaryOperation::kIsFalse:
    case UnaryOperation::kIsNotFalse: {
      if (!child.is_null && (child.type != ValueType::kInt64 ||
                             child.bits < 0 || child.bits > 1)) {
        return fail(
            StatusCode::kInvalidArgument,
            (op == UnaryOperation::kIsTrue || op == UnaryOperation::kIsNotTrue)
                ? "IS TRUE requires a BOOL operand"
                : "IS FALSE requires a BOOL operand");
      }
      const bool truthy = !child.is_null && FastTruthy(child);
      const bool res = op == UnaryOperation::kIsTrue      ? truthy
                       : op == UnaryOperation::kIsNotTrue ? !truthy
                       : op == UnaryOperation::kIsFalse
                           ? (!child.is_null && !truthy)
                           : (child.is_null || truthy);
      *out = MakeFastInt(static_cast<int64_t>(res));
      return FastEvalStatus::kDone;
    }
    case UnaryOperation::kNot:
      if (!child.is_null && (child.type != ValueType::kInt64 ||
                             child.bits < 0 || child.bits > 1)) {
        return fail(StatusCode::kInvalidArgument,
                    "NOT requires a BOOL operand");
      }
      *out = child.is_null
                 ? MakeFastNull()
                 : MakeFastInt(static_cast<int64_t>(!FastTruthy(child)));
      return FastEvalStatus::kDone;
    case UnaryOperation::kMinus:
      if (child.is_null) {
        *out = MakeFastNull();
        return FastEvalStatus::kDone;
      }
      if (child.type == ValueType::kDouble) {
        *out = MakeFastDouble(-std::bit_cast<double>(child.bits));
        return FastEvalStatus::kDone;
      }
      if (child.type == ValueType::kInt64) {
        if (child.bits == std::numeric_limits<int64_t>::min()) {
          return fail(StatusCode::kIsInfinity,
                      "integer overflow in unary minus");
        }
        *out = MakeFastInt(-child.bits);
        return FastEvalStatus::kDone;
      }
      return fail(StatusCode::kInvalidArgument,
                  "unary minus requires a number");
    case UnaryOperation::kBitwiseNot:
      if (child.is_null) {
        *out = MakeFastNull();
        return FastEvalStatus::kDone;
      }
      if (child.type != ValueType::kInt64) {
        return fail(StatusCode::kInvalidArgument,
                    "bitwise not requires an integer");
      }
      *out =
          MakeFastInt(static_cast<int64_t>(~static_cast<uint64_t>(child.bits)));
      return FastEvalStatus::kDone;
    default:
      return FastEvalStatus::kUnsupported;
  }
}

template <typename Stack, typename LoadColFn>
FastEvalStatus ExecuteFastProgramImpl(Stack& stack, const BytecodeProgram& prog,
                                      LoadColFn&& load_col, FastSlot* out_slot,
                                      Status* error) {
  const auto& instructions = prog.Instructions();
  auto push_error = [error](StatusCode code, const char* msg) {
    return FailFast(error, code, msg);
  };
  auto fail_status = [error](const Status& st) {
    if (error != nullptr) {
      *error = st;
    }
    return FastEvalStatus::kError;
  };
  auto pop_slot = [&]() {
    FastSlot s = stack.back();
    stack.pop_back();
    return s;
  };
  auto check_unary_idx = [&](uint16_t idx, size_t sz, const char* msg) {
    if (stack.empty()) {
      (void)push_error(StatusCode::kCorrupt, "bytecode stack underflow");
      return false;
    }
    if (idx >= sz) {
      (void)push_error(StatusCode::kCorrupt, msg);
      return false;
    }
    return true;
  };
  for (size_t pc = 0; pc < instructions.size(); ++pc) {
    const BytecodeInstruction& ins = instructions[pc];
    switch (ins.opcode) {
      case BytecodeOp::kJumpIfNotNull:
        if (stack.empty()) {
          return push_error(StatusCode::kCorrupt, "bytecode stack underflow");
        }
        if (!stack.back().is_null &&
            !ResolveJumpTarget(&pc, ins.jump_target, instructions.size())) {
          return push_error(StatusCode::kCorrupt, "invalid bytecode jump");
        }
        continue;
      case BytecodeOp::kJump:
        if (!ResolveJumpTarget(&pc, ins.jump_target, instructions.size())) {
          return push_error(StatusCode::kCorrupt, "invalid bytecode jump");
        }
        continue;
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue: {
        if (stack.empty()) {
          return push_error(StatusCode::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot& top = stack.back();
        const bool is_true_jump = ins.opcode == BytecodeOp::kJumpIfTrue;
        if (ins.operand != 0 && !top.is_null &&
            (top.type != ValueType::kInt64 ||
             static_cast<uint64_t>(top.bits) > 1)) {
          return push_error(StatusCode::kInvalidArgument,
                            is_true_jump ? "OR requires BOOL operands"
                                         : "AND requires BOOL operands");
        }
        if (!top.is_null && FastTruthy(top) == is_true_jump) {
          stack.back() = MakeFastInt(is_true_jump ? 1 : 0);
          if (!ResolveJumpTarget(&pc, ins.jump_target, instructions.size())) {
            return push_error(StatusCode::kCorrupt, "invalid bytecode jump");
          }
        }
        continue;
      }
      case BytecodeOp::kPop:
      case BytecodeOp::kDup: {
        if (stack.size() <= ins.operand) {
          return push_error(StatusCode::kInvalidArgument,
                            "bytecode stack index out of range");
        }
        const size_t idx = stack.size() - 1 - ins.operand;
        if (ins.opcode == BytecodeOp::kDup) {
          stack.push_back(stack[idx]);
        } else if constexpr (std::is_same_v<Stack, InlineFastStack>) {
          stack.erase_at(idx);
        } else {
          stack.erase(stack.begin() + static_cast<std::ptrdiff_t>(idx));
        }
        continue;
      }
      case BytecodeOp::kLoadColumn: {
        FastSlot loaded{};
        if (!load_col(ins.operand, &loaded)) {
          return FastEvalStatus::kUnsupported;
        }
        stack.push_back(loaded);
        continue;
      }
      case BytecodeOp::kLoadConstant: {
        if (ins.operand >= prog.Constants().size()) {
          return push_error(StatusCode::kCorrupt,
                            "bytecode constant operand out of range");
        }
        bool unsupported = false;
        stack.push_back(
            FastSlotFromValue(prog.Constants()[ins.operand], &unsupported));
        if (unsupported) {
          return FastEvalStatus::kUnsupported;
        }
        continue;
      }
      case BytecodeOp::kBinaryInt64:
      case BytecodeOp::kBinaryDouble:
      case BytecodeOp::kBinaryVarchar:
      case BytecodeOp::kBinaryDate:
      case BytecodeOp::kBinaryNumeric: {
        if (stack.size() < 2) {
          return push_error(StatusCode::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot right = pop_slot(), left = pop_slot();
        FastSlot res{};
        const FastEvalStatus st =
            EvalFastTypedBinary(ins, left, right, &res, error);
        if (st != FastEvalStatus::kDone) {
          return st;
        }
        stack.push_back(res);
        continue;
      }
      case BytecodeOp::kUnaryInt64:
      case BytecodeOp::kUnaryDouble:
      case BytecodeOp::kUnaryNumeric: {
        if (stack.empty()) {
          return push_error(StatusCode::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot child = pop_slot();
        FastSlot res{};
        const FastEvalStatus st = EvalFastUnary(ins.unary, child, &res, error);
        if (st != FastEvalStatus::kDone) {
          return st;
        }
        stack.push_back(res);
        continue;
      }
      case BytecodeOp::kExtractDatePart: {
        if (stack.empty()) {
          return push_error(StatusCode::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot child = pop_slot();
        if (child.is_null) {
          stack.push_back(MakeFastNull());
          continue;
        }
        if (child.type != ValueType::kDate) {
          return FastEvalStatus::kUnsupported;
        }
        if (child.bits < kDateMinDays || kDateMaxDays < child.bits) {
          return push_error(StatusCode::kInvalidArgument,
                            "DATE value out of range");
        }
        const std::chrono::year_month_day ymd{std::chrono::sys_days{
            std::chrono::days{static_cast<int>(child.bits)}}};
        stack.push_back(MakeFastInt(
            ins.operand == 0
                ? static_cast<int64_t>(static_cast<int>(ymd.year()))
                : (ins.operand == 1 ? static_cast<int64_t>(
                                          static_cast<unsigned>(ymd.month()))
                                    : static_cast<int64_t>(
                                          static_cast<unsigned>(ymd.day())))));
        continue;
      }
      case BytecodeOp::kCast: {
        if (!check_unary_idx(ins.operand, prog.Casts().size(),
                             "bytecode cast operand out of range")) {
          return FastEvalStatus::kError;
        }
        const CastSpec& spec = prog.Casts()[ins.operand];
        FastSlot& top = stack.back();
        if (top.is_null || (spec.target_value_type == ValueType::kDate &&
                            top.type == ValueType::kDate)) {
          continue;
        }
        StatusOr<Value> casted =
            TryCastValue(FastValueFromSlot(top), spec.target_type_name,
                         spec.target_value_type, spec.return_null_on_error);
        if (!casted.HasValue()) {
          return fail_status(casted.GetStatus());
        }
        if (casted.Value().type == ValueType::kVarChar) {
          return FastEvalStatus::kUnsupported;
        }
        bool unsupported = false;
        top = FastSlotFromValue(casted.Value(), &unsupported);
        if (unsupported) {
          return FastEvalStatus::kUnsupported;
        }
        continue;
      }
      case BytecodeOp::kAbs: {
        if (stack.empty()) {
          return push_error(StatusCode::kCorrupt, "bytecode stack underflow");
        }
        FastSlot& top = stack.back();
        if (top.is_null) {
          continue;
        }
        if (top.type == ValueType::kInt64) {
          if (top.bits == std::numeric_limits<int64_t>::min()) {
            return push_error(StatusCode::kIsInfinity,
                              "integer overflow in ABS");
          }
          top.bits = std::abs(top.bits);
          continue;
        }
        if (top.type == ValueType::kDouble) {
          top = MakeFastDouble(std::fabs(std::bit_cast<double>(top.bits)));
          continue;
        }
        return push_error(StatusCode::kInvalidArgument,
                          "ABS requires numeric argument");
      }
      case BytecodeOp::kInStringSet: {
        if (!check_unary_idx(ins.operand, prog.StringSets().size(),
                             "bytecode string set operand out of range")) {
          return FastEvalStatus::kError;
        }
        FastSlot& top = stack.back();
        const StringSetSpec& spec = prog.StringSets()[ins.operand];
        if (!spec.non_empty) {
          top = MakeFastInt(0);
        } else if (!top.is_null) {
          if (top.type != ValueType::kVarChar) {
            return FastEvalStatus::kUnsupported;
          }
          top = spec.Contains(top.text)
                    ? MakeFastInt(1)
                    : (spec.has_null ? MakeFastNull() : MakeFastInt(0));
        }
        continue;
      }
      case BytecodeOp::kInInt64Set: {
        if (!check_unary_idx(ins.operand, prog.IntSets().size(),
                             "bytecode int set operand out of range")) {
          return FastEvalStatus::kError;
        }
        if (!prog.IntSets()[ins.operand]) {
          return push_error(StatusCode::kCorrupt,
                            "bytecode int set operand out of range");
        }
        FastSlot& top = stack.back();
        const CompiledInConstantSet& spec = *prog.IntSets()[ins.operand];
        if (!top.is_null) {
          if (top.type != spec.domain_type) {
            return FastEvalStatus::kUnsupported;
          }
          const int8_t hit = spec.ProbeInt64(top.bits);
          top = hit < 0 ? MakeFastNull() : MakeFastInt(hit);
        }
        continue;
      }
      case BytecodeOp::kSubstr: {
        const bool has_len = ins.operand == 3;
        if (stack.size() < (has_len ? 3 : 2)) {
          return push_error(StatusCode::kCorrupt, "bytecode stack underflow");
        }
        const FastSlot len_s = has_len ? pop_slot() : FastSlot{};
        const FastSlot start_s = pop_slot(), str_s = pop_slot();
        if (str_s.is_null || start_s.is_null || (has_len && len_s.is_null)) {
          stack.push_back(MakeFastNull());
          continue;
        }
        if (str_s.type != ValueType::kVarChar ||
            start_s.type != ValueType::kInt64 ||
            (has_len && len_s.type != ValueType::kInt64)) {
          return FastEvalStatus::kUnsupported;
        }
        StatusOr<std::string_view> sub_or = TryEvalSubstrView(
            str_s.text, start_s.bits,
            has_len ? std::optional<int64_t>(len_s.bits) : std::nullopt);
        if (!sub_or.HasValue()) {
          return fail_status(sub_or.GetStatus());
        }
        stack.push_back(FastSlot{.bits = 0,
                                 .type = ValueType::kVarChar,
                                 .is_null = false,
                                 .text = sub_or.Value(),
                                 .is_substring = true});
        continue;
      }
      case BytecodeOp::kInt64InRange: {
        if (!check_unary_idx(ins.operand, prog.Int64Ranges().size(),
                             "bytecode int64-range operand out of bounds")) {
          return FastEvalStatus::kError;
        }
        FastSlot& top = stack.back();
        if (top.is_null) {
          continue;
        }
        const Int64RangeSpec& spec = prog.Int64Ranges()[ins.operand];
        if (top.type != spec.expected_type) {
          return FastEvalStatus::kUnsupported;
        }
        top = MakeFastInt(static_cast<int64_t>(spec.Contains(top.bits)));
        continue;
      }
      case BytecodeOp::kDivInt64Const:
      case BytecodeOp::kModInt64Const: {
        if (!check_unary_idx(ins.operand, prog.Reciprocals().size(),
                             "bytecode reciprocal operand out of bounds")) {
          return FastEvalStatus::kError;
        }
        FastSlot& top = stack.back();
        if (top.is_null) {
          continue;
        }
        if (top.type != ValueType::kInt64) {
          return FastEvalStatus::kUnsupported;
        }
        const ReciprocalDivModSpec& spec = prog.Reciprocals()[ins.operand];
        top.bits = ins.opcode == BytecodeOp::kDivInt64Const
                       ? spec.Div(top.bits)
                       : spec.Mod(top.bits);
        continue;
      }
      case BytecodeOp::kRowInMask: {
        if (ins.operand >= prog.RowInMasks().size()) {
          return push_error(StatusCode::kCorrupt,
                            "bytecode row-in-mask operand out of bounds");
        }
        const RowInMaskSpec& spec = prog.RowInMasks()[ins.operand];
        const uint32_t k = spec.num_fields;
        if (k == 0 || stack.size() < k) {
          return push_error(StatusCode::kCorrupt, "bytecode stack underflow");
        }
        const size_t base = stack.size() - k;
        for (uint32_t c = 0; c < k; ++c) {
          if (!stack[base + c].is_null &&
              stack[base + c].type != ValueType::kInt64) {
            return FastEvalStatus::kUnsupported;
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
      case BytecodeOp::kRound: {
        if (!check_unary_idx(ins.operand, prog.Rounds().size(),
                             "bytecode round operand out of bounds")) {
          return FastEvalStatus::kError;
        }
        FastSlot& top = stack.back();
        if (top.is_null) {
          continue;
        }
        const RoundSpec& spec = prog.Rounds()[ins.operand];
        const bool trunc = spec.mode != RoundSpec::Mode::kRound;
        if (top.type == ValueType::kDouble) {
          const std::optional<double> r = ScaleRoundDouble(
              std::bit_cast<double>(top.bits), spec.digits, trunc);
          if (!r.has_value()) {
            return push_error(StatusCode::kIsInfinity,
                              RoundOverflowMessage(spec.mode));
          }
          top = MakeFastDouble(*r);
          continue;
        }
        if (top.type == ValueType::kInt64) {
          int64_t r = 0;
          if (!EvalRoundSignedInt64(top.bits, spec.digits, trunc, &r)) {
            return push_error(StatusCode::kIsInfinity,
                              "integer overflow in ROUND");
          }
          top.bits = r;
          continue;
        }
        return FastEvalStatus::kUnsupported;
      }
      default:
        return FastEvalStatus::kUnsupported;
    }
  }
  if (stack.size() != 1) {
    return push_error(StatusCode::kRuntimeError, "invalid bytecode stack");
  }
  *out_slot = stack.back();
  return FastEvalStatus::kDone;
}

template <typename LoadColFn>
FastEvalStatus ExecuteFastProgram(const BytecodeProgram& prog,
                                  LoadColFn&& load_col, FastSlot* out_slot,
                                  Status* error) {
  const size_t n = prog.Instructions().size();
  if (n <= kFastStackInlineCapacity) {
    InlineFastStack stack;
    return ExecuteFastProgramImpl(
        stack, prog, std::forward<LoadColFn>(load_col), out_slot, error);
  }
  if (g_fast_eval_in_use) {
    return FastEvalStatus::kUnsupported;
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
                          Value* out, Status* error,
                          BytecodeProgram::FastEval* ev_out) {
  if (insns.size() != 3) {
    return false;
  }
  const BytecodeInstruction &i0 = insns[0], &i1 = insns[1], &i2 = insns[2];
  if (!IsArithOp(i2.binary) || (i2.opcode != BytecodeOp::kBinaryDouble &&
                                i2.opcode != BytecodeOp::kBinaryInt64)) {
    return false;
  }
  auto load_op = [&](const BytecodeInstruction& ins) -> const Value* {
    if (ins.opcode == BytecodeOp::kLoadColumn) {
      return ins.operand < row.Count() ? &row[ins.operand] : nullptr;
    }
    if (ins.opcode == BytecodeOp::kLoadConstant) {
      return ins.operand < constants.size() ? &constants[ins.operand] : nullptr;
    }
    return nullptr;
  };
  const Value *left = load_op(i0), *right = load_op(i1);
  if (left == nullptr || right == nullptr) {
    return false;
  }
  const bool dbl = i2.opcode == BytecodeOp::kBinaryDouble;
  auto ok_t = [dbl](const Value& v) noexcept {
    return v.type == ValueType::kNull ||
           (dbl && v.type == ValueType::kDouble) ||
           (v.type == ValueType::kInt64 && !v.IsUnsigned());
  };
  if (!ok_t(*left) || !ok_t(*right)) {
    return false;
  }
  if (left->IsNull() || right->IsNull()) {
    *out = Value();
    *ev_out = BytecodeProgram::FastEval::kDone;
    return true;
  }
  const char* err_msg = nullptr;
  auto fail_inf = [&]() {
    if (error != nullptr) {
      *error = StatusError(StatusCode::kIsInfinity, err_msg);
    }
    *ev_out = BytecodeProgram::FastEval::kError;
    return true;
  };
  if (dbl || i2.binary == BinaryOperation::kDivide) {
    auto to_d = [](const Value& v) noexcept {
      return v.type == ValueType::kDouble
                 ? v.value.double_value
                 : static_cast<double>(v.value.int_value);
    };
    double res = 0.0;
    if (!EvalDoubleArithmetic(i2.binary, to_d(*left), to_d(*right), &res,
                              &err_msg)) [[unlikely]] {
      return fail_inf();
    }
    *out = Value(res);
    *ev_out = BytecodeProgram::FastEval::kDone;
    return true;
  }
  int64_t res = 0;
  if (!EvalInt64AddSubMul(i2.binary, left->value.int_value,
                          right->value.int_value, &res, &err_msg))
      [[unlikely]] {
    return fail_inf();
  }
  *out = Value(res);
  *ev_out = BytecodeProgram::FastEval::kDone;
  return true;
}

}  // namespace

BytecodeProgram::FastEval BytecodeProgram::TryEvaluateRowFast(
    const Row& row, Value* out, Status* error) const {
  if (!fast_interpretable_) {
    return FastEval::kUnsupported;
  }
  if (!instructions_.empty() && instructions_.size() <= 3 &&
      instructions_[0].opcode == BytecodeOp::kLoadColumn &&
      instructions_[0].operand < row.Count()) {
    const Value& value = row[instructions_[0].operand];
    if (instructions_.size() == 1) {
      *out = value;
      return FastEval::kDone;
    }
    const auto& test = instructions_[1];
    const bool negate = instructions_.size() == 3 &&
                        instructions_[2].opcode == BytecodeOp::kUnaryInt64 &&
                        instructions_[2].unary == UnaryOperation::kNot;
    if ((instructions_.size() == 2 || negate) &&
        test.opcode == BytecodeOp::kUnaryInt64 &&
        (test.unary == UnaryOperation::kIsNull ||
         test.unary == UnaryOperation::kIsNotNull)) {
      const bool result =
          (test.unary == UnaryOperation::kIsNull) == value.IsNull();
      *out = Value(static_cast<int64_t>(result != negate));
      return FastEval::kDone;
    }
  }
  FastEval fast_3_ev = FastEval::kUnsupported;
  if (TryEval3InsnRowArith(instructions_, constants_, row, out, error,
                           &fast_3_ev)) {
    return fast_3_ev;
  }
  FastSlot slot{};
  const auto load_col = [&](uint16_t operand, FastSlot* dst) {
    if (operand >= row.Count()) {
      return false;
    }
    bool unsupported = false;
    *dst = FastSlotFromValue(row[operand], &unsupported);
    return !unsupported;
  };
  const FastEval status = ExecuteFastProgram(*this, load_col, &slot, error);
  if (status == FastEval::kDone) {
    *out =
        (slot.is_substring && !slot.is_null && slot.type == ValueType::kVarChar)
            ? Value(std::string(slot.text))
            : FastValueFromSlot(slot);
  }
  return status;
}

namespace {

bool SetTypedSlot(ValueType t, bool is_unsigned, bool is_interval, size_t idx,
                  const int64_t* iptr, const int64_t* raw_dptr,
                  const double* dptr, const std::string_view* sptr,
                  FastSlot* dst) noexcept {
  switch (t) {
    case ValueType::kInt64:
    case ValueType::kDate:
      if (is_unsigned || iptr == nullptr) {
        return false;
      }
      *dst =
          FastSlot{.bits = iptr[idx], .type = t, .is_null = false, .text = {}};
      return true;
    case ValueType::kDouble:
      if (raw_dptr != nullptr) {
        *dst = FastSlot{
            .bits = raw_dptr[idx], .type = t, .is_null = false, .text = {}};
        return true;
      }
      if (dptr == nullptr) {
        return false;
      }
      *dst = FastSlot{.bits = std::bit_cast<int64_t>(dptr[idx]),
                      .type = t,
                      .is_null = false,
                      .text = {}};
      return true;
    case ValueType::kVarChar:
      if (is_interval || sptr == nullptr) {
        return false;
      }
      *dst =
          FastSlot{.bits = 0, .type = t, .is_null = false, .text = sptr[idx]};
      return true;
    default:
      return false;
  }
}

bool LoadColumnarSlot(const BytecodeColumnView& view, size_t r, FastSlot* dst) {
  switch (view.encoding) {
    case BytecodeColumnView::Encoding::kFlat: {
      if (!view.is_uniform) {
        if (view.fallback == nullptr) {
          return false;
        }
        bool unsupported = false;
        *dst = FastSlotFromValue(view.fallback[r], &unsupported);
        return !unsupported;
      }
      if (view.type == ValueType::kNull ||
          (view.has_null && view.nulls != nullptr && view.nulls[r] != 0)) {
        *dst = MakeFastNull();
        return true;
      }
      return SetTypedSlot(view.type, view.is_unsigned, view.is_interval, r,
                          view.ints, view.raw_double_bits, view.doubles,
                          view.strings, dst);
    }
    case BytecodeColumnView::Encoding::kConstant:
      if (!view.is_uniform) {
        return false;
      }
      if (view.const_is_null || view.type == ValueType::kNull) {
        *dst = MakeFastNull();
        return true;
      }
      return SetTypedSlot(view.type, view.is_unsigned, view.is_interval, 0,
                          &view.const_int, nullptr, &view.const_double,
                          &view.const_string, dst);
    case BytecodeColumnView::Encoding::kFrameOfReference:
      if (!view.is_uniform || view.is_unsigned ||
          (view.type != ValueType::kInt64 && view.type != ValueType::kDate)) {
        return false;
      }
      if (view.has_null && view.nulls != nullptr && view.nulls[r] != 0) {
        *dst = MakeFastNull();
        return true;
      }
      if (view.for_width != 0 && view.for_bytes == nullptr) {
        return false;
      }
      *dst = FastSlot{.bits = view.ForIntAt(r),
                      .type = view.type,
                      .is_null = false,
                      .text = {}};
      return true;
    case BytecodeColumnView::Encoding::kDictionary: {
      if (!view.is_uniform) {
        return false;
      }
      const uint32_t code = view.CheckedDictCodeAt(r);
      if (code == BytecodeColumnView::kNullDictCode) {
        *dst = MakeFastNull();
        return true;
      }
      if (view.type == ValueType::kVarChar) {
        if (view.is_interval || (view.dict_flat_str_offsets == nullptr &&
                                 view.dict_strings == nullptr)) {
          return false;
        }
        *dst = FastSlot{.bits = 0,
                        .type = view.type,
                        .is_null = false,
                        .text = view.DictStringAt(code)};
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
    if (sink->type == ValueType::kNull ||
        (sink->has_null && sink->nulls != nullptr && (*sink->nulls)[k] != 0)) {
      out.emplace_back();
      continue;
    }
    switch (sink->type) {
      case ValueType::kInt64:
        if (sink->ints == nullptr) {
          return false;
        }
        out.emplace_back((*sink->ints)[k]);
        if (sink->is_unsigned) {
          out.back().SetUnsigned();
        }
        break;
      case ValueType::kDate:
        if (sink->ints == nullptr) {
          return false;
        }
        out.push_back(Value::DateFromDays((*sink->ints)[k]));
        break;
      case ValueType::kDouble:
        if (sink->doubles == nullptr) {
          return false;
        }
        out.emplace_back((*sink->doubles)[k]);
        break;
      case ValueType::kVarChar: {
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

bool AppendSinkUniformValues(BytecodeColumnSink* sink, ValueType type,
                             size_t count, int64_t bits, std::string_view text,
                             bool may_borrow_const, bool allow_default) {
  auto fill = [count](auto* vec, const auto& val) {
    if (vec == nullptr) {
      return false;
    }
    vec->insert(vec->end(), count, val);
    return true;
  };
  switch (type) {
    case ValueType::kInt64:
    case ValueType::kDate:
      return fill(sink->ints, bits);
    case ValueType::kDouble:
      return fill(sink->doubles, std::bit_cast<double>(bits));
    case ValueType::kVarChar:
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
    if (sink->type != ValueType::kNull) {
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
  if (sink->type == ValueType::kNull) {
    if (slot.type == ValueType::kArray || slot.type == ValueType::kStruct ||
        slot.type == ValueType::kNumeric) {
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
             (sink->is_unsigned && slot.type == ValueType::kInt64) ||
             (sink->is_interval && slot.type == ValueType::kVarChar)) {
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
std::optional<FastEvalStatus> TryDispatch3Insn(
    const BytecodeInstruction& i0, const BytecodeInstruction& i1,
    std::span<const BytecodeColumnView> cols,
    const std::vector<Value>& constants, EvalFn&& run) {
  if (i0.opcode == BytecodeOp::kLoadConstant &&
      i1.opcode == BytecodeOp::kLoadConstant) {
    return std::nullopt;
  }
  auto with_op = [&](const BytecodeInstruction& ins,
                     auto&& cont) -> std::optional<FastEvalStatus> {
    if (ins.opcode == BytecodeOp::kLoadColumn) {
      if (ins.operand >= cols.size()) {
        return std::nullopt;
      }
      const BytecodeColumnView& v = cols[ins.operand];
      if constexpr (!kDouble) {
        if (v.IsFlat() && v.is_uniform && !v.is_unsigned && !v.has_null &&
            v.type == ValueType::kInt64 && v.ints != nullptr) {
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
    if (ins.opcode != BytecodeOp::kLoadConstant ||
        ins.operand >= constants.size()) {
      return std::nullopt;
    }
    const Value& cv = constants[ins.operand];
    if (cv.IsNull() || cv.IsUnsigned()) {
      return std::nullopt;
    }
    if constexpr (kDouble) {
      if (cv.type != ValueType::kDouble && cv.type != ValueType::kInt64) {
        return std::nullopt;
      }
      const double c = cv.type == ValueType::kDouble
                           ? cv.value.double_value
                           : static_cast<double>(cv.value.int_value);
      return cont([c](size_t) noexcept { return c; });
    } else {
      if (cv.type != ValueType::kInt64) {
        return std::nullopt;
      }
      const int64_t c = cv.value.int_value;
      return cont([c](size_t) noexcept { return c; });
    }
  };
  return with_op(i0, [&](auto gl) {
    return with_op(i1, [&](auto gr) -> std::optional<FastEvalStatus> {
      return run(gl, gr);
    });
  });
}

}  // namespace

BytecodeProgram::FastEval BytecodeProgram::TryEvaluateColumnarBatch(
    std::span<const BytecodeColumnView> cols, const uint32_t* sel,
    size_t row_count, BytecodeColumnSink* sink, Status* error) const {
  if (row_count == 0) {
    return FastEval::kDone;
  }
  if (!fast_interpretable_ || sink == nullptr) {
    return FastEval::kUnsupported;
  }
  const auto vec_size = [](const auto* v) {
    return v != nullptr ? v->size() : 0;
  };
  const size_t orig_nulls = vec_size(sink->nulls);
  const size_t orig_ints = vec_size(sink->ints);
  const size_t orig_doubles = vec_size(sink->doubles);
  const size_t orig_strings = vec_size(sink->strings);
  const size_t orig_fallback = vec_size(sink->fallback);
  const ValueType orig_type = sink->type;
  const bool orig_uniform = sink->is_uniform, orig_has_null = sink->has_null;
  const bool orig_borrowed = sink->may_borrow_constant_strings;
  size_t sink_rows = sink->initial_rows;
  bool demoted = false;

  auto rollback = [&]() {
    sink->type = orig_type;
    sink->is_uniform = orig_uniform;
    sink->has_null = orig_has_null;
    sink->may_borrow_constant_strings = orig_borrowed;
    auto trim = [](auto* vec, size_t sz) {
      if (vec != nullptr) {
        vec->resize(sz);
      }
    };
    trim(sink->nulls, orig_nulls);
    trim(sink->ints, orig_ints);
    trim(sink->doubles, orig_doubles);
    trim(sink->strings, orig_strings);
    trim(sink->fallback, orig_fallback);
  };
  auto fail_inf = [&](const char* msg) -> FastEval {
    rollback();
    if (error != nullptr) {
      *error = StatusError(StatusCode::kIsInfinity, msg);
    }
    return FastEval::kError;
  };
  auto alloc_uniform_dst = [&](ValueType type, auto* vec) {
    sink->type = type;
    if (sink->has_null && sink->nulls != nullptr) {
      sink->nulls->resize(orig_nulls + row_count, 0);
    }
    const size_t base = vec->size();
    vec->resize(base + row_count);
    return vec->data() + base;
  };

  const bool empty_null_sink = sink->type == ValueType::kNull && sink_rows == 0;
  if (instructions_.size() == 3 &&
      instructions_[2].opcode == BytecodeOp::kBinaryDouble &&
      IsArithOp(instructions_[2].binary) && sink->is_uniform &&
      sink->doubles != nullptr &&
      (sink->type == ValueType::kDouble || empty_null_sink)) {
    const BinaryOperation bop = instructions_[2].binary;
    auto run_dbl = [&](auto get_l, auto get_r) -> FastEval {
      double* __restrict dst =
          alloc_uniform_dst(ValueType::kDouble, sink->doubles);
      const char* err = nullptr;
      return EvalSelectedDoubleArith(bop, sel, row_count, get_l, get_r, nullptr,
                                     dst, &err)
                 ? FastEval::kDone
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
                           (sink->type == ValueType::kInt64 || empty_null_sink);
  if (int_sink_ok && instructions_.size() == 3 &&
      instructions_[2].opcode == BytecodeOp::kBinaryInt64) {
    const BinaryOperation bop = instructions_[2].binary;
    if (IsAddSubMul(bop) || IsOrderedComparisonOp(bop)) {
      auto run_int = [&](auto get_l, auto get_r) -> FastEval {
        int64_t* __restrict dst =
            alloc_uniform_dst(ValueType::kInt64, sink->ints);
        if (IsAddSubMul(bop)) {
          const char* err = nullptr;
          return EvalSelectedInt64Arith(bop, sel, row_count, get_l, get_r,
                                        nullptr, dst, &err)
                     ? FastEval::kDone
                     : fail_inf(err);
        }
        if (sel == nullptr) {
          EvalVectorCompare(bop, row_count, get_l, get_r, dst);
        } else {
          EvalVectorCompare(
              bop, row_count, [&](size_t i) noexcept { return get_l(sel[i]); },
              [&](size_t i) noexcept { return get_r(sel[i]); }, dst);
        }
        return FastEval::kDone;
      };
      if (const auto res = TryDispatch3Insn<false>(
              instructions_[0], instructions_[1], cols, constants_, run_int);
          res.has_value()) {
        return *res;
      }
    }
  }

  if (int_sink_ok && instructions_.size() == 2 &&
      instructions_[0].opcode == BytecodeOp::kLoadColumn &&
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
      if (i1.opcode == BytecodeOp::kInt64InRange &&
          i1.operand < int64_ranges_.size() &&
          v.type == int64_ranges_[i1.operand].expected_type) {
        const Int64RangeSpec& spec = int64_ranges_[i1.operand];
        int64_t* __restrict dst =
            alloc_uniform_dst(ValueType::kInt64, sink->ints);
        const auto ulo = static_cast<uint64_t>(spec.lo);
        const uint64_t uwidth = static_cast<uint64_t>(spec.hi) - ulo;
        dispatch_col([&](auto get_src) {
          ForEachSelectedRow(sel, row_count, [&](size_t i, size_t idx) {
            dst[i] = static_cast<int64_t>(
                (static_cast<uint64_t>(get_src(idx)) - ulo) <= uwidth);
          });
        });
        return FastEval::kDone;
      }
      if ((i1.opcode == BytecodeOp::kDivInt64Const ||
           i1.opcode == BytecodeOp::kModInt64Const) &&
          i1.operand < reciprocals_.size() && v.type == ValueType::kInt64) {
        const ReciprocalDivModSpec& spec = reciprocals_[i1.operand];
        const bool is_div = i1.opcode == BytecodeOp::kDivInt64Const;
        int64_t* __restrict dst =
            alloc_uniform_dst(ValueType::kInt64, sink->ints);
        dispatch_col([&](auto get_src) {
          ForEachSelectedRow(sel, row_count, [&](size_t i, size_t idx) {
            dst[i] = is_div ? spec.Div(get_src(idx)) : spec.Mod(get_src(idx));
          });
        });
        return FastEval::kDone;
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
  auto exec_current_row = [&](FastSlot* dst) -> FastEval {
    const FastEval st = ExecuteFastProgram(*this, load_col, dst, error);
    if (st != FastEval::kDone) {
      rollback();
    }
    return st;
  };

  bool all_constant_cols = true;
  int32_t single_non_const_col = -1;
  for (const BytecodeInstruction& ins : instructions_) {
    if (ins.opcode != BytecodeOp::kLoadColumn) {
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

  if (all_constant_cols) {
    current_row = sel != nullptr ? sel[0] : 0;
    FastSlot slot{};
    if (const FastEval st = exec_current_row(&slot); st != FastEval::kDone) {
      return st;
    }
    if (!append_slot(slot, row_count)) {
      rollback();
      return FastEval::kUnsupported;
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
        if (const FastEval st = exec_current_row(&slot_cache[key]);
            st != FastEval::kDone) {
          return st;
        }
        slot_seen[key] = 1;
      }
      if (!append_slot(slot_cache[key])) {
        rollback();
        return FastEval::kUnsupported;
      }
    }
  } else {
    for (size_t i = 0; i < row_count; ++i) {
      current_row = sel != nullptr ? sel[i] : i;
      FastSlot slot{};
      if (const FastEval st = exec_current_row(&slot); st != FastEval::kDone) {
        return st;
      }
      if (!append_slot(slot)) {
        rollback();
        return FastEval::kUnsupported;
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
  return FastEval::kDone;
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
