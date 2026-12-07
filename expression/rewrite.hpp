/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_REWRITE_HPP
#define TINYLAMB_EXPRESSION_REWRITE_HPP

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "expression/expression.hpp"

namespace tinylamb {

using ExpressionBindings = std::unordered_map<std::string, Expression>;

// A small C++ pattern DSL used by scalar rewrite rules. Patterns are immutable
// values, so a rule has no dependency on the rewriter or on other rules.
class ExpressionPattern {
 public:
  static ExpressionPattern Any(std::string capture = {});
  static ExpressionPattern Type(TypeTag type, std::string capture = {});
  static ExpressionPattern Binary(std::optional<BinaryOperation> operation,
                                  ExpressionPattern left,
                                  ExpressionPattern right,
                                  std::string capture = {});
  static ExpressionPattern Unary(std::optional<UnaryOperation> operation,
                                 ExpressionPattern child,
                                 std::string capture = {});

  [[nodiscard]] bool Match(const Expression& expression,
                           ExpressionBindings* bindings) const;

 private:
  std::optional<TypeTag> type_;
  std::optional<BinaryOperation> binary_operation_;
  std::optional<UnaryOperation> unary_operation_;
  std::vector<ExpressionPattern> children_;
  std::string capture_;
};

namespace expression_dsl {
inline ExpressionPattern Any(std::string capture = {}) {
  return ExpressionPattern::Any(std::move(capture));
}
inline ExpressionPattern Is(TypeTag type, std::string capture = {}) {
  return ExpressionPattern::Type(type, std::move(capture));
}
inline ExpressionPattern Binary(BinaryOperation operation,
                                ExpressionPattern left, ExpressionPattern right,
                                std::string capture = {}) {
  return ExpressionPattern::Binary(operation, std::move(left), std::move(right),
                                   std::move(capture));
}
inline ExpressionPattern AnyBinary(ExpressionPattern left,
                                   ExpressionPattern right,
                                   std::string capture = {}) {
  return ExpressionPattern::Binary(std::nullopt, std::move(left),
                                   std::move(right), std::move(capture));
}
inline ExpressionPattern Unary(UnaryOperation operation,
                               ExpressionPattern child,
                               std::string capture = {}) {
  return ExpressionPattern::Unary(operation, std::move(child),
                                  std::move(capture));
}
inline ExpressionPattern AnyUnary(ExpressionPattern child,
                                  std::string capture = {}) {
  return ExpressionPattern::Unary(std::nullopt, std::move(child),
                                  std::move(capture));
}
}  // namespace expression_dsl

class ExpressionRule {
 public:
  using Rewrite =
      std::function<Expression(const Expression&, const ExpressionBindings&)>;

  ExpressionRule(std::string name, ExpressionPattern pattern, Rewrite rewrite)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        rewrite_(std::move(rewrite)) {}

  // D6 (docs/design.md): a predicate-ADDING rule applies to the ROOT
  // conjunct set only.  Firing on inner AND subtrees made such a rule
  // re-append the same predicate at every level, and the copies re-fed each
  // other until the pass cap (the "expression rewrite did not converge"
  // failure on legitimate 3-table joins).
  ExpressionRule(std::string name, ExpressionPattern pattern, Rewrite rewrite,
                 bool root_only)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        rewrite_(std::move(rewrite)),
        root_only_(root_only) {}

  [[nodiscard]] const std::string& Name() const { return name_; }
  [[nodiscard]] bool root_only() const { return root_only_; }
  [[nodiscard]] Expression Apply(const Expression& expression) const;

 private:
  std::string name_;
  ExpressionPattern pattern_;
  Rewrite rewrite_;
  bool root_only_ = false;
};

class ExpressionRuleSet {
 public:
  ExpressionRuleSet& Add(ExpressionRule rule);
  bool Remove(std::string_view name);
  [[nodiscard]] bool Contains(std::string_view name) const;
  [[nodiscard]] const std::vector<ExpressionRule>& Rules() const {
    return rules_;
  }

  static const ExpressionRuleSet& Default();

 private:
  std::vector<ExpressionRule> rules_;
};

// True when the tree contains NOT(ordered-comparison) whose schema-typed
// operands can be IEEE NaN.  NOT(x < y) only equals x >= y when NaN cannot
// occur: the AST reference evaluates every ordered NaN comparison to FALSE,
// so NOT(NaN < x) is TRUE while the negated form is FALSE.  The rewrite
// rules are type-blind, so callers (BytecodeCompiler, scan pre-filtering)
// use this check to swap in NotComparisonFreeRules().
bool ContainsNotOfOrderedDoubleComparison(const Expression& expression,
                                          const Schema& schema);
// Default() minus the NaN-unsound not_comparison rule.
const ExpressionRuleSet& NotComparisonFreeRules();

class ExpressionRewriter {
 public:
  explicit ExpressionRewriter(const ExpressionRuleSet& rules)
      : rules_(&rules) {}

  // D6 (docs/design.md): the pass cap is a safety net.  Tests may shrink it
  // to exercise the "cap reached -> return last stable form" path without
  // paying 32 full passes; 0 restores the default.
  void set_pass_limit(size_t passes) { pass_limit_ = passes; }

  // Optional schema context. While a rewrite runs, type-blind rules that
  // carry documented soundness assumptions (not_comparison's IEEE-NaN gap)
  // resolve column types against this schema and refuse the rewrite when it
  // would be unsound. Without a schema the rules behave exactly as before.
  void set_schema(const Schema* schema) { schema_ = schema; }

  // Core rewriting with StatusOr propagation. Rewrite/RewriteOnce are the
  // throwing wrappers.
  [[nodiscard]] StatusOr<Expression> TryRewrite(
      const Expression& expression) const;
  [[nodiscard]] StatusOr<Expression> TryRewriteOnce(
      const Expression& expression, size_t depth) const;
  [[nodiscard]] Expression Rewrite(const Expression& expression) const;

 private:
  [[nodiscard]] Expression RewriteOnce(const Expression& expression,
                                       size_t depth) const;
  const ExpressionRuleSet* rules_;
  size_t pass_limit_ = 0;
  const Schema* schema_ = nullptr;
};

[[nodiscard]] std::vector<Expression> ExpressionChildren(
    const Expression& expression);
[[nodiscard]] Expression WithExpressionChildren(
    const Expression& expression, std::vector<Expression> children);
// Applies arithmetic rewrites that require resolved input-column types.
// Keeping these separate from the schema-free rule set prevents type-changing
// rewrites such as DOUBLE-column multiplication by an integer zero.
[[nodiscard]] Expression RewriteTypedArithmetic(const Expression& expression,
                                                const Schema& input_schema);
[[nodiscard]] std::vector<Expression> SplitConjuncts(
    const Expression& expression);
[[nodiscard]] Expression CombineConjuncts(
    const std::vector<Expression>& expressions);
[[nodiscard]] bool ReferencesOnly(
    const Expression& expression,
    const std::unordered_set<std::string>& relation_names);

// True when evaluating `expression` is guaranteed to return NULL whenever
// every column matching `match_column` is NULL (used for outer-join -> inner
// reduction and IS NOT NULL inference).
[[nodiscard]] bool IsNullStrictWhere(
    const Expression& expression,
    const std::function<bool(const ColumnName&)>& match_column,
    bool in_exp_is_strict = true);

// True when `expression` cannot evaluate to TRUE if every column matching
// `match_column` is NULL. When `bare_column_rejects_null` is true, a bare
// `kColumnValue` (as a boolean predicate) also rejects NULL.
[[nodiscard]] bool ExpressionRejectsNullsWhere(
    const Expression& expression,
    const std::function<bool(const ColumnName&)>& match_column,
    bool bare_column_rejects_null = false);

// A window-function call extracted from a projection, with its assigned
// hidden output column. Window calls need whole-partition context, so
// planning hoists each call into a kWindow node emitting this column and
// rewrites the original site to reference it.
struct ExtractedWindow {
  Expression call;
  ColumnName output;
};
// Replaces every WindowFunctionCallExpression in `expression` with a
// reference to a fresh `$winN` output column (counter threaded by the
// caller across items so names stay unique), appending one ExtractedWindow
// per call in encounter order. Calls shared by structure (identical
// ToString) map to the same output through `dedup`. Subquery boundaries
// are never crossed: kQueryExp subtrees are left intact (their windows
// belong to another scope). Returns nullopt on nested window calls, which
// no valid query produces.
[[nodiscard]] std::optional<std::pair<Expression, std::vector<ExtractedWindow>>>
ExtractWindowCalls(const Expression& expression, size_t* counter,
                   std::unordered_map<std::string, size_t>* dedup);

enum class Volatility : uint8_t {
  kImmutable,  // same result for the same inputs across calls and statements
  kStable,     // fixed within one statement, may change between statements
  kVolatile,   // may change between evaluations within a statement
};

[[nodiscard]] Volatility GetFunctionVolatility(std::string_view func_name);

class ScopedActiveRewriteSchema {
 public:
  explicit ScopedActiveRewriteSchema(const Schema* schema);
  ~ScopedActiveRewriteSchema();
  ScopedActiveRewriteSchema(const ScopedActiveRewriteSchema&) = delete;
  ScopedActiveRewriteSchema& operator=(const ScopedActiveRewriteSchema&) =
      delete;
  ScopedActiveRewriteSchema(ScopedActiveRewriteSchema&&) = delete;
  ScopedActiveRewriteSchema& operator=(ScopedActiveRewriteSchema&&) = delete;

 private:
  const Schema* saved_;
};

// True when the expression can be evaluated more times without changing
// results: immutable, non-throwing scalar tree, no volatile functions, and no
// subquery or aggregate subtrees. A deterministic expression that can still
// raise (1/0, CAST('abc' AS INT64)) is NOT safe: duplicating or fanning it out
// changes which branch raises first. Rewrites that duplicate an expression
// (x + x -> x * 2, predicate fan-out into several FILTER clauses) must gate
// on this.
[[nodiscard]] bool SafeToReduceEvaluationCount(const Expression& expression);
[[nodiscard]] bool SafeToReduceEvaluationCountWithSchema(
    const Expression& expression, const Schema& schema);
// True when any reachable function call is volatile (rand / random / uuid /
// generate_uuid / newid): a rewrite that changes how often such a call runs
// also changes its result.  Stable calls (now / current_timestamp / ...) are
// NOT counted: their within-statement value is fixed once execution starts.
[[nodiscard]] bool ContainsVolatileCall(const Expression& expression);
[[nodiscard]] bool ExpressionCannotThrowForPlanner(
    const Expression& expression);

// Executes the JSON_EXTRACT / JSON_QUERY / JSON_VALUE / JSON_EXTRACT_SCALAR /
// JSON_EXTRACT_ARRAY / JSON_QUERY_ARRAY / JSON_VALUE_ARRAY /
// JSON_EXTRACT_STRING_ARRAY family on raw JSON text.  Shared by the
// json_path_constant_fold rule (compile-time fold) and the AST evaluator
// (row-wise execution) so both paths produce identical results.
StatusOr<Value> EvaluateJsonFunctionCall(std::string_view func_name,
                                         std::string_view json_str,
                                         std::string_view path_str,
                                         bool is_json_input = false);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_REWRITE_HPP
