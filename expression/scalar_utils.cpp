/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/scalar_utils.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <typeinfo>
#include <utility>
#include <vector>

#include "common/encoder.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/platform/process.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using VT = ValueType;
using TT = TypeTag;
using BO = BinaryOperation;
using UO = UnaryOperation;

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
    case TT::kTimestamp:
      return VT::kTimestamp;
    case TT::kDatetime:
      return VT::kDatetime;
    case TT::kTime:
      return VT::kTime;
    case TT::kInterval:
      return VT::kInterval;
    case TT::kArray:
      return VT::kArray;
    default:
      return VT::kNull;
  }
}

VT NodeValueType(const Expression& expr, const Schema& schema) {
  return ValueTypeFor(expr->ResultType(schema));
}

bool ContainsCollateCall(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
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
      if (offset < 0) {
        return false;
      }
      const Column& col = schema.GetColumn(static_cast<size_t>(offset));
      return col.Type() == VT::kInterval;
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

// Lean proof: lean/TinylambOpt/Optimizer/FilterEvalOrder.lean
// (filter_eval_order_sound)
bool ErrorFreePred(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& sc) {
  if (!expr) {
    return false;
  }
  auto rec = [&](const Expression& e) { return ErrorFreePred(e, sc); };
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
        return true;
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

bool IsCacheableFunctionName(std::string_view name) {
  return name == "coalesce" || name == "ifnull" || name == "byte_length" ||
         name == "octet_length" || name == "length" || name == "char_length" ||
         name == "character_length" || name == "abs" || name == "round" ||
         name == "trunc" || name == "truncate" || name == "substr" ||
         name == "substring" || name == "__struct_json__";
}

bool EncodeCompileTree(  // NOLINT(misc-no-recursion)
    const Expression& expression, Encoder* encoder, size_t* nodes,
    size_t depth = 0) {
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
      *encoder << value << value.Collation();
      return true;
    }
    case TT::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      if ((IsComparisonBinaryOp(binary.Op()) ||
           binary.Op() == BO::kIsDistinctFrom ||
           binary.Op() == BO::kIsNotDistinctFrom) &&
          binary.Left() && binary.Right() &&
          binary.Left()->Type() == TT::kConstantValue &&
          binary.Right()->Type() == TT::kConstantValue) {
        const VT lt = binary.Left()->AsConstantValue().GetValue().type;
        const VT rt = binary.Right()->AsConstantValue().GetValue().type;
        if ((lt == VT::kTimestamp && rt == VT::kVarChar) ||
            (lt == VT::kVarChar && rt == VT::kTimestamp)) {
          return false;
        }
      }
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
          cast.Child()->Type() == TT::kConstantValue) {
        const Value& cv = cast.Child()->AsConstantValue().GetValue();
        if (cv.type == VT::kTimestamp ||
            (cv.type == VT::kVarChar && cv.value.varchar_value.size() > 10)) {
          return false;
        }
      }
      *encoder << cast.TargetTypeName() << cast.ReturnNullOnError();
      return child(cast.Child());
    }
    default:
      return false;
  }
}

bool IsAstTierString(const char* raw) noexcept {
  if (raw == nullptr) {
    return false;
  }
  return (raw[0] == 'a' || raw[0] == 'A') && (raw[1] == 's' || raw[1] == 'S') &&
         (raw[2] == 't' || raw[2] == 'T') && raw[3] == '\0';
}

struct CachedStageEvalEnv {
  // Packed atomic state: ((observed_gen + 1) << 1) | disabled_bit.
  std::atomic<uint64_t> state{0};

  [[nodiscard]] bool Disabled() noexcept {
    uint64_t gen = ::tinylamb::platform::EnvGeneration();
    for (;;) {
      uint64_t snap = state.load(std::memory_order_acquire);
      const uint64_t tag = gen + 1ULL;
      if ((snap >> 1U) == tag) {
        return (snap & 1ULL) != 0ULL;
      }
      // Transition-only (W2.3 Step 1 -> Step 3): honor
      // TINYLAMB_DISABLE_BYTECODE alongside TINYLAMB_JIT_TIER=ast until all
      // callers migrate in Step 2.
      const bool disabled =
          IsAstTierString(::tinylamb::platform::GetEnv("TINYLAMB_JIT_TIER")) ||
          ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_BYTECODE");
      if (const uint64_t post = ::tinylamb::platform::EnvGeneration();
          post != gen) {
        gen = post;
        continue;
      }
      const uint64_t desired = (tag << 1U) | (disabled ? 1ULL : 0ULL);
      while ((snap >> 1U) < tag) {
        if (state.compare_exchange_weak(snap, desired,
                                        std::memory_order_release,
                                        std::memory_order_acquire)) {
          return disabled;
        }
      }
      if ((snap >> 1U) != tag) {
        gen = ::tinylamb::platform::EnvGeneration();
      }
    }
  }
};

std::atomic<bool> g_stage_eval_disabled_override{false};
CachedStageEvalEnv g_stage_eval_env;

}  // namespace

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

Expression FreezeScalarBindings(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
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

bool AuditIsErrorFreePredicateForOrdering(const Expression& expr,
                                          const Schema& schema) {
  return ErrorFreePred(expr, schema);
}

bool StageEvalEnabled() noexcept {
  if (g_stage_eval_disabled_override.load(std::memory_order_acquire)) {
    return false;
  }
  return !g_stage_eval_env.Disabled();
}

void SetStageEvalDisabledForProcess(bool disabled) noexcept {
  g_stage_eval_disabled_override.store(disabled, std::memory_order_release);
}

}  // namespace tinylamb
