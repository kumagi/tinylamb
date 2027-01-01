/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/collation.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/window_function_expression.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

const FunctionCallExpression* AsCollateCall(const Expression& expr) {
  if (expr == nullptr || expr->Type() != TypeTag::kFunctionCallExp) {
    return nullptr;
  }
  const auto& call = expr->AsFunctionCallExpression();
  return (call.FuncName() == "collate" && call.Args().size() == 2) ? &call
                                                                   : nullptr;
}

std::optional<std::string_view> LiteralCollationSpec(
    const Expression& collator) {
  if (collator == nullptr || collator->Type() != TypeTag::kConstantValue) {
    return std::nullopt;
  }
  const Value& value = collator->AsConstantValue().GetValue();
  if (value.type != ValueType::kVarChar) {
    return std::nullopt;
  }
  return std::string_view(value.value.varchar_value);
}

bool CollationIdentifierEquals(std::string_view left, std::string_view right) {
  auto lower = [](char c) {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
  };
  return std::ranges::equal(
      left, right, [&](char a, char b) { return lower(a) == lower(b); });
}

// Mirrors ColumnValue::ResolveOffset so projection schemas with empty table
// qualifiers resolve column schema collations identically to evaluation.
int ResolveCollationColumnOffset(const Schema& schema, const ColumnName& name) {
  if (const int exact = schema.Offset(name); exact >= 0) {
    return exact;
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& candidate = schema.GetColumn(i).Name();
    if (CollationIdentifierEquals(candidate.name, name.name) &&
        (name.schema.empty() ||
         CollationIdentifierEquals(candidate.schema, name.schema) ||
         CollationIdentifierEquals(schema.Name(), name.schema) ||
         (schema.Name().empty() && candidate.schema.empty()))) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

template <typename Fn>
bool AnyValueBranch(const ExpressionBase& expr, Fn&& fn) {
  if (expr.NodeKind() == TypeTag::kFunctionCallExp) {
    const auto& call = expr.AsFunctionCallExpression();
    const std::string& name = call.FuncName();
    const auto& args = call.Args();
    if (name == "coalesce" || name == "ifnull" || name == "iferror" ||
        name == "greatest" || name == "least") {
      return std::ranges::any_of(
          args, [&](const Expression& arg) { return fn(arg.get()); });
    }
    if (name == "if") {
      return args.size() >= 3 && (fn(args[1].get()) || fn(args[2].get()));
    }
    if (name == "nullif") {
      return !args.empty() && fn(args[0].get());
    }
    return false;
  }
  if (expr.NodeKind() == TypeTag::kCaseExp) {
    const auto& c = expr.AsCaseExpression();
    return std::ranges::any_of(
               c.when_clauses_,
               [&](const auto& w) { return fn(w.second.get()); }) ||
           fn(c.else_clause_.get());
  }
  return false;
}

bool HasExplicitCollationImpl(  // NOLINT(misc-no-recursion)
    const ExpressionBase* expression, size_t depth) {
  if (expression == nullptr || depth > 128) {
    return false;
  }
  if (expression->NodeKind() == TypeTag::kConstantValue) {
    const ConstantValue& constant = expression->AsConstantValue();
    return !constant.FromColumn() &&
           CollationOf(constant.GetValue()) != Collation::kNone;
  }
  if (expression->NodeKind() == TypeTag::kFunctionCallExp &&
      expression->AsFunctionCallExpression().FuncName() == "collate") {
    return true;
  }
  return AnyValueBranch(*expression, [&](const ExpressionBase* branch) {
    return HasExplicitCollationImpl(branch, depth + 1);
  });
}

bool ReadsBoundColumn(  // NOLINT(misc-no-recursion)
    const Expression& expression, size_t depth) {
  if (expression == nullptr || depth > 128) {
    return false;
  }
  if (expression->Type() == TypeTag::kConstantValue) {
    return expression->AsConstantValue().FromColumn();
  }
  return std::ranges::any_of(ExpressionChildren(expression),
                             [&](const Expression& child) {
                               return ReadsBoundColumn(child, depth + 1);
                             });
}

template <typename LookupCollationFn>
Collation ImplicitSchemaCollationImpl(  // NOLINT(misc-no-recursion)
    const ExpressionBase* expression, LookupCollationFn&& lookup,
    size_t depth) {
  if (expression == nullptr || depth > 128) {
    return Collation::kNone;
  }
  if (expression->NodeKind() == TypeTag::kColumnValue) {
    return lookup(expression->AsColumnValue().GetColumnName());
  }
  if (expression->NodeKind() == TypeTag::kConstantValue) {
    const ConstantValue& constant = expression->AsConstantValue();
    return constant.FromColumn() ? CollationOf(constant.GetValue())
                                 : Collation::kNone;
  }
  Collation acc = Collation::kNone;
  const bool conflict =
      AnyValueBranch(*expression, [&](const ExpressionBase* branch) {
        const Collation b =
            ImplicitSchemaCollationImpl(branch, lookup, depth + 1);
        if (b == Collation::kNone) {
          return false;
        }
        if (acc == Collation::kNone) {
          acc = b;
          return false;
        }
        return acc != b;
      });
  return conflict ? Collation::kNone : acc;
}

// Static collation of one value-producing branch. `neutral` marks NULL, which
// adopts whatever the other branches agree on.
struct BranchCollation {
  Collation collation{Collation::kNone};
  bool neutral{false};
};

// Collation every non-NULL value of `expression` is guaranteed to carry at
// runtime. Branches that disagree (und:ci vs binary, but also und:ci vs an
// uncollated column or an untagged literal, which evaluation leaves untagged)
// resolve to kNone, leaving the per-value tags to decide or to report the
// conflict.
template <typename LookupCollationFn>
BranchCollation StaticCollationImpl(  // NOLINT(misc-no-recursion)
    const ExpressionBase* expression, LookupCollationFn&& lookup,
    size_t depth) {
  if (expression == nullptr) {
    return {.neutral = true};
  }
  if (depth > 128) {
    return {};
  }
  switch (expression->NodeKind()) {
    case TypeTag::kColumnValue:
      return {.collation = lookup(expression->AsColumnValue().GetColumnName())};
    case TypeTag::kConstantValue: {
      const Value& value = expression->AsConstantValue().GetValue();
      if (value.IsNull()) {
        // A parameter's placeholder NULL need not survive binding.
        return {.neutral =
                    dynamic_cast<const ParameterSlot*>(expression) == nullptr};
      }
      return {.collation = value.type == ValueType::kVarChar
                               ? CollationOf(value)
                               : Collation::kNone};
    }
    case TypeTag::kCastExp: {
      // Every target propagates NULL. A non-NULL cast never inherits the
      // child's tag: even VARCHAR -> VARCHAR builds new, untagged text.
      const auto& child = expression->AsCastExpression().Child();
      return {.neutral =
                  child &&
                  StaticCollationImpl(child.get(), lookup, depth + 1).neutral};
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      if (call.FuncName() == "collate" && call.Args().size() == 2) {
        const std::optional<std::string_view> spec =
            LiteralCollationSpec(call.Args()[1]);
        return {.collation = spec.has_value() ? CollationOfSpec(*spec).value_or(
                                                    Collation::kNone)
                                              : Collation::kNone};
      }
      break;
    }
    default:
      break;
  }
  BranchCollation acc{.neutral = true};
  bool has_branch = false;
  const bool conflict =
      AnyValueBranch(*expression, [&](const ExpressionBase* branch) {
        has_branch = true;
        const BranchCollation b =
            StaticCollationImpl(branch, lookup, depth + 1);
        if (b.neutral) {
          return false;
        }
        if (acc.neutral) {
          acc = b;
        }
        return acc.collation != b.collation;
      });
  return (conflict || !has_branch) ? BranchCollation{} : acc;
}

// True when `value` is text carrying `collation` or a STRUCT / ARRAY holding
// some.
bool HoldsCollation(const Value& value,  // NOLINT(misc-no-recursion)
                    Collation collation) noexcept {
  if (value.type == ValueType::kArray) {
    return std::ranges::any_of(value.ArrayElements(), [&](const Value& elem) {
      return HoldsCollation(elem, collation);
    });
  }
  if (value.type == ValueType::kStruct) {
    return std::ranges::any_of(value.StructFields(), [&](const auto& field) {
      return HoldsCollation(field.second, collation);
    });
  }
  return value.type == ValueType::kVarChar && CollationOf(value) == collation;
}

// Text functions that build a new, untagged string whatever they are given.
// `concat` is intentionally excluded: it is overloaded for ARRAY (`CONCAT` and
// `||`), where `EvalConcat` preserves element collation tags verbatim.
bool BuildsUntaggedText(std::string_view name) {
  static constexpr std::array<std::string_view, 14> kNames = {
      "initcap", "left",  "lower", "lpad",  "ltrim",  "repeat", "replace",
      "reverse", "right", "rpad",  "rtrim", "substr", "trim",   "upper"};
  return std::ranges::find(kNames, name) != kNames.end();
}

bool MayProduceCollationImpl(  // NOLINT(misc-no-recursion)
    const ExpressionBase* expression, Collation collation,
    const std::function<bool(const ColumnName&)>& column_may_carry,
    size_t depth) {
  if (expression == nullptr) {
    return false;
  }
  if (depth > 128) {
    return true;
  }
  const auto may = [&](const ExpressionBase* branch) {
    return MayProduceCollationImpl(branch, collation, column_may_carry,
                                   depth + 1);
  };
  const auto any = [&](const std::vector<Expression>& children) {
    return std::ranges::any_of(
        children, [&](const Expression& child) { return may(child.get()); });
  };
  switch (expression->NodeKind()) {
    case TypeTag::kColumnValue:
      return column_may_carry(expression->AsColumnValue().GetColumnName());
    case TypeTag::kConstantValue:
      return HoldsCollation(expression->AsConstantValue().GetValue(),
                            collation);
    case TypeTag::kCaseExp:
      return AnyValueBranch(*expression, may);
    case TypeTag::kArrayExp:
      return any(expression->AsArrayExpression().Elements());
    case TypeTag::kCastExp:
      return may(expression->AsCastExpression().Child().get());
    case TypeTag::kAggregateExp: {
      const auto& agg = expression->AsAggregateExpression();
      return may(agg.Child().get()) || may(agg.SecondaryArg().get()) ||
             any(agg.TrailingArgs());
    }
    case TypeTag::kWindowFunctionExp:
      return any(expression->AsWindowFunctionCallExpression().args);
    case TypeTag::kBinaryExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kInExp:
    case TypeTag::kIntervalExp:
      return false;
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      const std::string& name = call.FuncName();
      if (name == "collate" && call.Args().size() == 2) {
        const std::optional<std::string_view> spec =
            LiteralCollationSpec(call.Args()[1]);
        if (!spec.has_value() || CollationOfSpec(*spec) == collation) {
          return true;
        }
        // `COLLATE(x, spec)` only retags scalar VARCHAR; ARRAY/STRUCT operands
        // retain their nested element collations verbatim.
        return may(call.Args()[0].get());
      }
      if (name == "if" || name == "nullif") {
        return AnyValueBranch(*expression, may);
      }
      // Field access, subscripts and STRUCT / ARRAY builders hand on the tags
      // of what they are given, as may any function not known to drop them.
      return !BuildsUntaggedText(name) && any(call.Args());
    }
    default:
      return true;
  }
}

}  // namespace

bool ExpressionMayProduceCollation(
    const Expression& expression, Collation collation,
    const std::function<bool(const ColumnName&)>& column_may_carry) {
  return MayProduceCollationImpl(expression.get(), collation, column_may_carry,
                                 0);
}

bool HoldsCaseInsensitiveText(const Value& value) noexcept {
  return HoldsCollation(value, Collation::kCaseInsensitive);
}

Collation CollationOfExpression(const Expression& expression) {
  return StaticCollationImpl(
             expression.get(),
             [](const ColumnName&) { return Collation::kNone; }, 0)
      .collation;
}

Collation CollationOfExpression(const Expression& expression,
                                const Schema& schema) {
  return StaticCollationImpl(
             expression.get(),
             [&schema](const ColumnName& name) {
               const int offset = schema.Offset(name);
               return offset < 0
                          ? Collation::kNone
                          : CollationOf(
                                schema.GetColumn(static_cast<size_t>(offset))
                                    .GetCollation());
             },
             0)
      .collation;
}

std::optional<CollatedOrdinal> AsCollatedOrdinal(const Expression& key) {
  const FunctionCallExpression* call = AsCollateCall(key);
  if (call == nullptr) {
    return std::nullopt;
  }
  const Expression& operand = call->Args()[0];
  const std::optional<std::string_view> spec =
      LiteralCollationSpec(call->Args()[1]);
  if (operand == nullptr || operand->Type() != TypeTag::kConstantValue ||
      !spec.has_value()) {
    return std::nullopt;
  }
  const Value& ordinal = operand->AsConstantValue().GetValue();
  if (ordinal.type != ValueType::kInt64 || ordinal.IsNull()) {
    return std::nullopt;
  }
  return CollatedOrdinal{.ordinal = ordinal.value.int_value,
                         .spec = std::string(*spec)};
}

Expression ApplyCollationSpec(Expression expression, std::string_view spec) {
  return FunctionCallExp(
      "collate",
      std::vector<Expression>{std::move(expression),
                              ConstantValueExp(Value(std::string(spec)))});
}

Expression ReapplyCollation(Expression resolved, const Expression& parsed_key) {
  const FunctionCallExpression* call =
      resolved != nullptr ? AsCollateCall(parsed_key) : nullptr;
  if (call == nullptr) {
    return resolved;
  }
  return FunctionCallExp(
      "collate", std::vector<Expression>{std::move(resolved), call->Args()[1]});
}

Collation CollationOfOrdering(const std::vector<Expression>& keys) {
  Collation resolved = Collation::kNone;
  for (const Expression& key : keys) {
    resolved = ResolveCollation(resolved, CollationOfExpression(key));
  }
  return resolved;
}

Collation CollationOfOrdering(const std::vector<Expression>& keys,
                              const Schema& schema) {
  Collation resolved = Collation::kNone;
  for (const Expression& key : keys) {
    resolved = ResolveCollation(resolved, CollationOfExpression(key, schema));
  }
  return resolved;
}

bool HasExplicitCollation(const ExpressionBase* expression) {
  return HasExplicitCollationImpl(expression, 0);
}

Expression BoundColumnExp(Value value) {
  return std::make_shared<ConstantValue>(std::move(value),
                                         /*from_column=*/true);
}

Expression FoldedConstantExp(const Expression& source, Value value) {
  const bool from_column =
      !HasExplicitCollation(source.get()) && ReadsBoundColumn(source, 0);
  const bool is_bool_literal = source &&
                               source->Type() == TypeTag::kConstantValue &&
                               source->AsConstantValue().IsBoolLiteral();
  return std::make_shared<ConstantValue>(std::move(value), from_column,
                                         is_bool_literal);
}

Collation ImplicitSchemaCollation(const ExpressionBase* expression,
                                  const Schema& schema) {
  return ImplicitSchemaCollation(expression, true, schema, false, schema);
}

Collation ImplicitSchemaCollation(const ExpressionBase* expression,
                                  bool use_left, const Schema& left_schema,
                                  bool use_right, const Schema& right_schema) {
  if (expression == nullptr || HasExplicitCollationImpl(expression, 0)) {
    return Collation::kNone;
  }
  const std::array<std::pair<bool, const Schema*>, 2> sides{
      {{use_left, &left_schema}, {use_right, &right_schema}}};
  return ImplicitSchemaCollationImpl(
      expression,
      [&sides](const ColumnName& col_name) {
        for (const auto& [use, s] : sides) {
          if (const int off =
                  use ? ResolveCollationColumnOffset(*s, col_name) : -1;
              off >= 0) {
            return CollationOf(
                s->GetColumn(static_cast<size_t>(off)).GetCollation());
          }
        }
        return Collation::kNone;
      },
      0);
}

uint16_t EncodeBinaryCollationOverride(const ExpressionBase* left,
                                       const ExpressionBase* right,
                                       const Schema& schema) {
  return EncodeBinaryCollationOverride(left, right, true, schema, false,
                                       schema);
}

uint16_t EncodeBinaryCollationOverride(const ExpressionBase* left,
                                       const ExpressionBase* right,
                                       bool use_left, const Schema& left_schema,
                                       bool use_right,
                                       const Schema& right_schema) {
  const Collation li = ImplicitSchemaCollation(left, use_left, left_schema,
                                               use_right, right_schema);
  if (li != Collation::kNone && HasExplicitCollation(right)) {
    return static_cast<uint16_t>(static_cast<uint16_t>(li) << 4U);
  }
  const Collation ri = ImplicitSchemaCollation(right, use_left, left_schema,
                                               use_right, right_schema);
  if (ri != Collation::kNone && HasExplicitCollation(left)) {
    return static_cast<uint16_t>(ri);
  }
  return 0;
}

void ApplyBinaryCollationOverride(uint16_t override_spec, Value* left,
                                  Value* right) {
  if (override_spec == 0 || left == nullptr || right == nullptr ||
      !HaveConflictingCollations(*left, *right)) {
    return;
  }
  const auto clear_left = static_cast<uint8_t>((override_spec >> 4U) & 0x0FU);
  const auto clear_right = static_cast<uint8_t>(override_spec & 0x0FU);
  if (clear_left != 0 && left->Collation() == clear_left) {
    left->SetCollation(0);
  } else if (clear_right != 0 && right->Collation() == clear_right) {
    right->SetCollation(0);
  }
}

void ResolveComparisonOperandCollations(const ExpressionBase* left_expr,
                                        const ExpressionBase* right_expr,
                                        const Schema& schema, Value* left,
                                        Value* right) {
  ResolveComparisonOperandCollations(left_expr, right_expr, true, schema, false,
                                     schema, left, right);
}

void ResolveComparisonOperandCollations(
    const ExpressionBase* left_expr, const ExpressionBase* right_expr,
    bool use_left, const Schema& left_schema, bool use_right,
    const Schema& right_schema, Value* left, Value* right) {
  if (left == nullptr || right == nullptr ||
      !HaveConflictingCollations(*left, *right)) {
    return;
  }
  ApplyBinaryCollationOverride(
      EncodeBinaryCollationOverride(left_expr, right_expr, use_left,
                                    left_schema, use_right, right_schema),
      left, right);
}

}  // namespace tinylamb
