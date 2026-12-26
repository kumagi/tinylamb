/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_COLLATION_HPP
#define TINYLAMB_EXPRESSION_COLLATION_HPP

#include <cstdint>
#include <functional>
#include <optional>
#include <vector>

#include "expression/expression.hpp"
#include "type/collation.hpp"

namespace tinylamb {
class Schema;

// Static collation of an expression: COLLATE(...), a tagged literal, a schema
// column, or a conditional (CASE, IF, COALESCE, NULLIF, ...) whose branches all
// agree. NULL adopts the other branches' collation; any other disagreement,
// including with an untagged string literal, returns kNone rather than claiming
// a tag the values lack (use CollationOf(value) for the runtime tag). Without a
// schema columns are kNone.
[[nodiscard]] Collation CollationOfExpression(const Expression& expression);
[[nodiscard]] Collation CollationOfExpression(const Expression& expression,
                                              const Schema& schema);

// True when some value of `expression`, or text inside it, can carry
// `collation` at runtime, even where CollationOfExpression says kNone
// (COALESCE(ci_column, 'x')). Expressions it cannot see through count as able
// to. `column_may_carry` answers for the columns it reads.
[[nodiscard]] bool ExpressionMayProduceCollation(
    const Expression& expression, Collation collation,
    const std::function<bool(const ColumnName&)>& column_may_carry);

// True when `value` is und:ci text or a STRUCT / ARRAY holding some.
[[nodiscard]] bool HoldsCaseInsensitiveText(const Value& value) noexcept;

struct CollatedOrdinal {
  int64_t ordinal{0};
  std::string spec;
};

[[nodiscard]] std::optional<CollatedOrdinal> AsCollatedOrdinal(
    const Expression& key);
[[nodiscard]] Expression ApplyCollationSpec(Expression expression,
                                            std::string_view spec);
[[nodiscard]] Expression ReapplyCollation(Expression resolved,
                                          const Expression& parsed_key);

[[nodiscard]] Collation CollationOfOrdering(
    const std::vector<Expression>& keys);
[[nodiscard]] Collation CollationOfOrdering(const std::vector<Expression>& keys,
                                            const Schema& schema);

[[nodiscard]] bool HasExplicitCollation(const ExpressionBase* expression);
// The constant an outer column takes inside a correlated subquery. Its
// collation stays implicit, as the column's is, so an explicit COLLATE() on the
// other side of a comparison overrides it and a different implicit one
// conflicts.
[[nodiscard]] Expression BoundColumnExp(Value value);
// The constant `source` folds to, implicitly collated when `source` is.
[[nodiscard]] Expression FoldedConstantExp(const Expression& source,
                                           Value value);
[[nodiscard]] Collation ImplicitSchemaCollation(
    const ExpressionBase* expression, const Schema& schema);
[[nodiscard]] Collation ImplicitSchemaCollation(
    const ExpressionBase* expression, bool use_left, const Schema& left_schema,
    bool use_right, const Schema& right_schema);

// Encodes which side's implicit schema collation to clear against an explicit
// opposite operand.
[[nodiscard]] uint16_t EncodeBinaryCollationOverride(
    const ExpressionBase* left, const ExpressionBase* right,
    const Schema& schema);
[[nodiscard]] uint16_t EncodeBinaryCollationOverride(
    const ExpressionBase* left, const ExpressionBase* right, bool use_left,
    const Schema& left_schema, bool use_right, const Schema& right_schema);
void ApplyBinaryCollationOverride(uint16_t override_spec, Value* left,
                                  Value* right);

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
