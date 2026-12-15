/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_COLLATION_HPP
#define TINYLAMB_EXPRESSION_COLLATION_HPP

#include <cstdint>
#include <optional>
#include <vector>

#include "expression/expression.hpp"
#include "type/collation.hpp"

namespace tinylamb {
class Schema;

// The collation an expression *statically* asks for: `COLLATE(x, 'und:ci')`
// is case-insensitive and `COLLATE(x, 'binary')` is binary. Any other spec
// (including the empty string and typos) resolves to kNone here — the static
// resolver cannot reject, but the runtime COLLATE() evaluator does.
//
// Every other shape is kNone, including a COLLATE whose collator is not a
// string literal (GoogleSQL rejects that at the frontend, but a hand-built
// expression can still reach here) and a COLLATE nested under an operator.
// kNone means "the engine default", so a caller that needs the resolved
// collation of a *value* must use CollationOf(value) instead: the tag on the
// evaluated value is what actually governs the comparison.
[[nodiscard]] Collation CollationOfExpression(const Expression& expression);

// Schema-aware overload: returns the explicit COLLATE() wrapper when present,
// and otherwise falls back to the referenced column's schema collation.
[[nodiscard]] Collation CollationOfExpression(const Expression& expression,
                                              const Schema& schema);

// A COLLATE clause over a SELECT-list ordinal: `ORDER BY 1 COLLATE 'und:ci'`
// parses into COLLATE(<integer>, 'spec'), and the ordinal is only resolved
// once the SELECT list is expanded. The two halves therefore have to travel
// together until then — resolving the ordinal alone would leave a constant sort
// key that silently orders nothing.
struct CollatedOrdinal {
  int64_t ordinal{0};
  std::string spec;
};

[[nodiscard]] std::optional<CollatedOrdinal> AsCollatedOrdinal(
    const Expression& key);

// Wraps `expression` in the COLLATE(expression, 'spec') call a collator spec
// means. The same spelling COLLATE() itself resolves, so the static and the
// evaluated answer agree.
[[nodiscard]] Expression ApplyCollationSpec(Expression expression,
                                            std::string_view spec);

// Re-applies the collator of an already-parsed key to a substituted
// expression. `ORDER BY 1 COLLATE 'und:ci'` collates the SELECT-list item the
// ordinal names, and the substitution happens after the COLLATE clause was
// parsed, so the wrapper has to move with the operand. A key that carries no
// collator is returned unchanged.
[[nodiscard]] Expression ReapplyCollation(Expression resolved,
                                          const Expression& parsed_key);

// The collation governing an ORDER BY term list. A sort compares its keys
// left to right and any key may carry the collator, so the whole ordering is
// case-insensitive as soon as one term asks for it.
[[nodiscard]] Collation CollationOfOrdering(
    const std::vector<Expression>& keys);

// Schema-aware overload: inspects both explicit COLLATE() wrappers and the
// schema collation of bare column references.
[[nodiscard]] Collation CollationOfOrdering(const std::vector<Expression>& keys,
                                            const Schema& schema);

// True when `expression` explicitly specifies a collation (a COLLATE(...) call,
// a constant folded from COLLATE(...), or a conditional wrapper over one).
[[nodiscard]] bool HasExplicitCollation(const ExpressionBase* expression);

// Returns the implicit schema collation carried by `expression` when it has
// no explicit COLLATE(...) override, or Collation::kNone otherwise.
[[nodiscard]] Collation ImplicitSchemaCollation(
    const ExpressionBase* expression, const Schema& schema);
[[nodiscard]] Collation ImplicitSchemaCollation(
    const ExpressionBase* expression, bool use_left, const Schema& left_schema,
    bool use_right, const Schema& right_schema);

// Encodes which operand's implicit schema collation (if any) must be cleared
// when the opposite comparison operand provides an explicit collation.
[[nodiscard]] uint16_t EncodeBinaryCollationOverride(
    const ExpressionBase* left, const ExpressionBase* right,
    const Schema& schema);
[[nodiscard]] uint16_t EncodeBinaryCollationOverride(
    const ExpressionBase* left, const ExpressionBase* right, bool use_left,
    const Schema& left_schema, bool use_right, const Schema& right_schema);

// Clears an implicit schema collation when `override_spec` identifies an
// implicit operand colliding with an explicit collation on the opposite side.
void ApplyBinaryCollationOverride(uint16_t override_spec, Value* left,
                                  Value* right);

// Applies implicit-vs-explicit collation resolution directly for AST
// comparison nodes (`BinaryExpression` / `InExpression`).
void ResolveComparisonOperandCollations(const ExpressionBase* left_expr,
                                        const ExpressionBase* right_expr,
                                        const Schema& schema, Value* left,
                                        Value* right);
void ResolveComparisonOperandCollations(
    const ExpressionBase* left_expr, const ExpressionBase* right_expr,
    bool use_left, const Schema& left_schema, bool use_right,
    const Schema& right_schema, Value* left, Value* right);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_COLLATION_HPP
