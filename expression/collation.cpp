/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/collation.hpp"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

// The collator argument of a COLLATE call, when it is the string literal
// GoogleSQL requires. Anything else (a column, a parameter, a nested call) is
// resolved per row at evaluation time instead, so it contributes no static
// collation — which is why this is optional and not a plain string_view: an
// empty spec is NOT accepted (CollationOfSpec rejects it); only a
// non-empty literal such as "und:ci" is a static collation.
std::optional<std::string_view> LiteralCollationSpec(
    const Expression& collator) {
  if (collator == nullptr || collator->Type() != TypeTag::kConstantValue) {
    return std::nullopt;
  }
  const ConstantValue& constant = collator->AsConstantValue();
  const Value& value = constant.GetValue();
  if (value.type != ValueType::kVarChar) {
    return std::nullopt;
  }
  return std::string_view(value.value.varchar_value);
}

bool CollationIdentifierEquals(std::string_view left, std::string_view right) {
  if (left.size() != right.size()) {
    return false;
  }
  for (size_t i = 0; i < left.size(); ++i) {
    const char lc = (left[i] >= 'A' && left[i] <= 'Z')
                        ? static_cast<char>(left[i] + ('a' - 'A'))
                        : left[i];
    const char rc = (right[i] >= 'A' && right[i] <= 'Z')
                        ? static_cast<char>(right[i] + ('a' - 'A'))
                        : right[i];
    if (lc != rc) {
      return false;
    }
  }
  return true;
}

// Mirrors ColumnValue::ResolveOffset so projection schemas with empty table
// qualifiers resolve column schema collations identically to evaluation.
int ResolveCollationColumnOffset(const Schema& schema, const ColumnName& name) {
  const int exact = schema.Offset(name);
  if (exact >= 0) {
    return exact;
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& candidate = schema.GetColumn(i).Name();
    if (!CollationIdentifierEquals(candidate.name, name.name)) {
      continue;
    }
    if (name.schema.empty() ||
        CollationIdentifierEquals(candidate.schema, name.schema) ||
        CollationIdentifierEquals(schema.Name(), name.schema) ||
        (schema.Name().empty() && candidate.schema.empty())) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

bool HasExplicitCollationImpl(  // NOLINT(misc-no-recursion)
    const ExpressionBase* expression, size_t depth) {
  if (expression == nullptr || depth > 128) {
    return false;
  }
  switch (expression->NodeKind()) {
    case TypeTag::kConstantValue:
      return CollationOf(expression->AsConstantValue().GetValue()) !=
             Collation::kNone;
    case TypeTag::kFunctionCallExp: {
      const FunctionCallExpression& call =
          expression->AsFunctionCallExpression();
      const std::string& name = call.FuncName();
      if (name == "collate") {
        return true;
      }
      if (name == "coalesce" || name == "ifnull" || name == "iferror") {
        return std::ranges::any_of(call.Args(), [&](const Expression& arg) {
          return HasExplicitCollationImpl(arg.get(), depth + 1);
        });
      }
      if (name == "if") {
        return call.Args().size() >= 3 &&
               (HasExplicitCollationImpl(call.Args()[1].get(), depth + 1) ||
                HasExplicitCollationImpl(call.Args()[2].get(), depth + 1));
      }
      if (name == "nullif") {
        return !call.Args().empty() &&
               HasExplicitCollationImpl(call.Args()[0].get(), depth + 1);
      }
      return false;
    }
    case TypeTag::kCaseExp: {
      const CaseExpression& case_expr = expression->AsCaseExpression();
      for (const auto& when : case_expr.when_clauses_) {
        if (HasExplicitCollationImpl(when.second.get(), depth + 1)) {
          return true;
        }
      }
      return HasExplicitCollationImpl(case_expr.else_clause_.get(), depth + 1);
    }
    default:
      return false;
  }
}

bool CombineImplicitBranch(Collation branch, Collation* combined) {
  if (branch == Collation::kNone) {
    return true;
  }
  if (*combined == Collation::kNone) {
    *combined = branch;
    return true;
  }
  if (*combined != branch) {
    *combined = Collation::kNone;
    return false;
  }
  return true;
}

template <typename LookupCollationFn>
Collation ImplicitSchemaCollationImpl(  // NOLINT(misc-no-recursion)
    const ExpressionBase* expression, LookupCollationFn&& lookup,
    size_t depth) {
  if (expression == nullptr || depth > 128) {
    return Collation::kNone;
  }
  switch (expression->NodeKind()) {
    case TypeTag::kColumnValue:
      return lookup(expression->AsColumnValue().GetColumnName());
    case TypeTag::kFunctionCallExp: {
      const FunctionCallExpression& call =
          expression->AsFunctionCallExpression();
      const std::string& name = call.FuncName();
      if (name == "nullif") {
        return call.Args().empty()
                   ? Collation::kNone
                   : ImplicitSchemaCollationImpl(call.Args()[0].get(), lookup,
                                                 depth + 1);
      }
      if (name == "if") {
        if (call.Args().size() < 3) {
          return Collation::kNone;
        }
        Collation acc = Collation::kNone;
        if (!CombineImplicitBranch(ImplicitSchemaCollationImpl(
                                       call.Args()[1].get(), lookup, depth + 1),
                                   &acc) ||
            !CombineImplicitBranch(ImplicitSchemaCollationImpl(
                                       call.Args()[2].get(), lookup, depth + 1),
                                   &acc)) {
          return Collation::kNone;
        }
        return acc;
      }
      if (name == "coalesce" || name == "ifnull" || name == "iferror") {
        Collation acc = Collation::kNone;
        for (const Expression& arg : call.Args()) {
          if (!CombineImplicitBranch(
                  ImplicitSchemaCollationImpl(arg.get(), lookup, depth + 1),
                  &acc)) {
            return Collation::kNone;
          }
        }
        return acc;
      }
      return Collation::kNone;
    }
    case TypeTag::kCaseExp: {
      const CaseExpression& case_expr = expression->AsCaseExpression();
      Collation acc = Collation::kNone;
      for (const auto& when : case_expr.when_clauses_) {
        if (!CombineImplicitBranch(ImplicitSchemaCollationImpl(
                                       when.second.get(), lookup, depth + 1),
                                   &acc)) {
          return Collation::kNone;
        }
      }
      if (!CombineImplicitBranch(
              ImplicitSchemaCollationImpl(case_expr.else_clause_.get(), lookup,
                                          depth + 1),
              &acc)) {
        return Collation::kNone;
      }
      return acc;
    }
    default:
      return Collation::kNone;
  }
}

uint16_t EncodeOverrideSpec(Collation left_implicit, bool right_explicit,
                            Collation right_implicit, bool left_explicit) {
  if (left_implicit != Collation::kNone && right_explicit) {
    return static_cast<uint16_t>(static_cast<uint16_t>(left_implicit) << 4U);
  }
  if (right_implicit != Collation::kNone && left_explicit) {
    return static_cast<uint16_t>(right_implicit);
  }
  return 0;
}

}  // namespace

Collation CollationOfExpression(const Expression& expression) {
  if (expression == nullptr ||
      expression->Type() != TypeTag::kFunctionCallExp) {
    return Collation::kNone;
  }
  const FunctionCallExpression& call = expression->AsFunctionCallExpression();
  if (call.FuncName() != "collate" || call.Args().size() != 2) {
    return Collation::kNone;
  }
  const std::optional<std::string_view> spec =
      LiteralCollationSpec(call.Args()[1]);
  if (!spec.has_value()) {
    return Collation::kNone;
  }
  // The same resolution COLLATE() itself applies at evaluation time, so the
  // static answer and the tag a value carries never disagree. An unsupported
  // spec resolves to kNone here (no static collation); the runtime evaluator
  // still rejects it with an error when COLLATE() is actually invoked.
  const auto resolved = CollationOfSpec(*spec);
  return resolved ? *resolved : Collation::kNone;
}

Collation CollationOfExpression(const Expression& expression,
                                const Schema& schema) {
  if (expression == nullptr) {
    return Collation::kNone;
  }
  const Collation explicit_collation = CollationOfExpression(expression);
  if (explicit_collation != Collation::kNone) {
    return explicit_collation;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const int offset =
        schema.Offset(expression->AsColumnValue().GetColumnName());
    if (offset >= 0) {
      return static_cast<Collation>(
          schema.GetColumn(static_cast<size_t>(offset)).GetCollation());
    }
  }
  return Collation::kNone;
}

std::optional<CollatedOrdinal> AsCollatedOrdinal(const Expression& key) {
  if (key == nullptr || key->Type() != TypeTag::kFunctionCallExp) {
    return std::nullopt;
  }
  const FunctionCallExpression& call = key->AsFunctionCallExpression();
  if (call.FuncName() != "collate" || call.Args().size() != 2) {
    return std::nullopt;
  }
  const Expression& operand = call.Args()[0];
  const Expression& spec = call.Args()[1];
  if (operand == nullptr || operand->Type() != TypeTag::kConstantValue ||
      spec == nullptr || spec->Type() != TypeTag::kConstantValue) {
    return std::nullopt;
  }
  const Value& ordinal = operand->AsConstantValue().GetValue();
  const Value& collator = spec->AsConstantValue().GetValue();
  if (ordinal.type != ValueType::kInt64 || ordinal.IsNull() ||
      collator.type != ValueType::kVarChar) {
    return std::nullopt;
  }
  return CollatedOrdinal{.ordinal = ordinal.value.int_value,
                         .spec = std::string(collator.value.varchar_value)};
}

Expression ApplyCollationSpec(Expression expression, std::string_view spec) {
  return FunctionCallExp(
      "collate",
      std::vector<Expression>{std::move(expression),
                              ConstantValueExp(Value(std::string(spec)))});
}

Expression ReapplyCollation(Expression resolved, const Expression& parsed_key) {
  if (resolved == nullptr || parsed_key == nullptr ||
      parsed_key->Type() != TypeTag::kFunctionCallExp) {
    return resolved;
  }
  const FunctionCallExpression& call = parsed_key->AsFunctionCallExpression();
  if (call.FuncName() != "collate" || call.Args().size() != 2) {
    return resolved;
  }
  return FunctionCallExp(
      "collate", std::vector<Expression>{std::move(resolved), call.Args()[1]});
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

Collation ImplicitSchemaCollation(const ExpressionBase* expression,
                                  const Schema& schema) {
  if (expression == nullptr || HasExplicitCollationImpl(expression, 0)) {
    return Collation::kNone;
  }
  return ImplicitSchemaCollationImpl(
      expression,
      [&schema](const ColumnName& col_name) {
        const int off = ResolveCollationColumnOffset(schema, col_name);
        return off >= 0 ? CollationOf(schema.GetColumn(static_cast<size_t>(off))
                                          .GetCollation())
                        : Collation::kNone;
      },
      0);
}

Collation ImplicitSchemaCollation(const ExpressionBase* expression,
                                  bool use_left, const Schema& left_schema,
                                  bool use_right, const Schema& right_schema) {
  if (expression == nullptr || HasExplicitCollationImpl(expression, 0)) {
    return Collation::kNone;
  }
  return ImplicitSchemaCollationImpl(
      expression,
      [use_left, &left_schema, use_right,
       &right_schema](const ColumnName& col_name) {
        if (use_left) {
          const int off = ResolveCollationColumnOffset(left_schema, col_name);
          if (off >= 0) {
            return CollationOf(
                left_schema.GetColumn(static_cast<size_t>(off)).GetCollation());
          }
        }
        if (use_right) {
          const int off = ResolveCollationColumnOffset(right_schema, col_name);
          if (off >= 0) {
            return CollationOf(right_schema.GetColumn(static_cast<size_t>(off))
                                   .GetCollation());
          }
        }
        return Collation::kNone;
      },
      0);
}

uint16_t EncodeBinaryCollationOverride(const ExpressionBase* left,
                                       const ExpressionBase* right,
                                       const Schema& schema) {
  return EncodeOverrideSpec(
      ImplicitSchemaCollation(left, schema), HasExplicitCollation(right),
      ImplicitSchemaCollation(right, schema), HasExplicitCollation(left));
}

uint16_t EncodeBinaryCollationOverride(const ExpressionBase* left,
                                       const ExpressionBase* right,
                                       bool use_left, const Schema& left_schema,
                                       bool use_right,
                                       const Schema& right_schema) {
  return EncodeOverrideSpec(
      ImplicitSchemaCollation(left, use_left, left_schema, use_right,
                              right_schema),
      HasExplicitCollation(right),
      ImplicitSchemaCollation(right, use_left, left_schema, use_right,
                              right_schema),
      HasExplicitCollation(left));
}

void ApplyBinaryCollationOverride(uint16_t override_spec, Value* left,
                                  Value* right) {
  if (override_spec == 0 || left == nullptr || right == nullptr ||
      !HaveConflictingCollations(*left, *right)) {
    return;
  }
  const uint8_t clear_left =
      static_cast<uint8_t>((override_spec >> 4U) & 0x0FU);
  const uint8_t clear_right = static_cast<uint8_t>(override_spec & 0x0FU);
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
  if (left == nullptr || right == nullptr ||
      !HaveConflictingCollations(*left, *right)) {
    return;
  }
  ApplyBinaryCollationOverride(
      EncodeBinaryCollationOverride(left_expr, right_expr, schema), left,
      right);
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
