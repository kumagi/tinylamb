/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_REWRITE_HPP
#define TINYLAMB_EXPRESSION_REWRITE_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "expression/expression.hpp"
#include "expression/op_traits.hpp"

namespace tinylamb {

class Column;

// Small-buffer capture map for ExpressionPattern::Match. Keeps up to 8
// captures inline with SSO-backed keys (zero heap allocations for typical
// rules and safe when matched against a temporary ExpressionPattern) and
// supports O(1) rollback via Truncate() instead of copying on recursion.
class ExpressionBindings {
 public:
  static constexpr size_t kInlineCapacity = 8;

  [[nodiscard]] size_t size() const noexcept { return size_; }
  [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
  void clear() noexcept { Truncate(0); }
  void Truncate(size_t new_size) noexcept;
  [[nodiscard]] const Expression* Find(std::string_view key) const noexcept;
  [[nodiscard]] bool contains(std::string_view key) const noexcept {
    return Find(key) != nullptr;
  }
  [[nodiscard]] const Expression& at(std::string_view key) const;
  std::pair<const Expression*, bool> TryInsert(std::string_view key,
                                               const Expression& value);

 private:
  struct Entry {
    std::string key;
    Expression value;
  };
  [[nodiscard]] const Entry& EntryAt(size_t i) const noexcept {
    return i < kInlineCapacity ? inline_[i] : overflow_[i - kInlineCapacity];
  }
  [[nodiscard]] Entry& EntryAt(size_t i) noexcept {
    return i < kInlineCapacity ? inline_[i] : overflow_[i - kInlineCapacity];
  }

  std::array<Entry, kInlineCapacity> inline_{};
  std::vector<Entry> overflow_;
  size_t size_ = 0;
};

// A small C++ pattern DSL used by scalar rewrite rules. Patterns are immutable
// values, so a rule has no dependency on the rewriter or on other rules.
class ExpressionPattern {
 public:
  static ExpressionPattern Any(std::string capture = {});
  static ExpressionPattern Type(TypeTag type, std::string capture = {});
  static ExpressionPattern AnyOfTypes(std::initializer_list<TypeTag> types,
                                      std::string capture = {});
  static ExpressionPattern Binary(std::optional<BinaryOperation> operation,
                                  ExpressionPattern left,
                                  ExpressionPattern right,
                                  std::string capture = {});
  static ExpressionPattern Unary(std::optional<UnaryOperation> operation,
                                 ExpressionPattern child,
                                 std::string capture = {});

  // Restricts matching (and ExpressionRuleSet sub-indexing) when the root node
  // is kBinaryExp / kUnaryExp.
  ExpressionPattern& WithBinaryOps(
      std::initializer_list<BinaryOperation> ops) noexcept;
  ExpressionPattern& WithUnaryOps(
      std::initializer_list<UnaryOperation> ops) noexcept;

  // `bindings` may be nullptr to skip recording captures.
  [[nodiscard]] bool Match(const Expression& expression,
                           ExpressionBindings* bindings) const;
  [[nodiscard]] std::optional<TypeTag> RootType() const noexcept {
    return type_;
  }
  // Bitmask over TypeTag / BinaryOperation / UnaryOperation (0 = unrestricted).
  [[nodiscard]] uint64_t RootTypeMask() const noexcept { return type_mask_; }
  [[nodiscard]] uint32_t RootBinaryOpMask() const noexcept {
    return binary_op_mask_;
  }
  [[nodiscard]] uint32_t RootUnaryOpMask() const noexcept {
    return unary_op_mask_;
  }
  [[nodiscard]] bool HasCaptures() const noexcept { return has_captures_; }

 private:
  std::optional<TypeTag> type_;
  uint64_t type_mask_ = 0;
  std::optional<BinaryOperation> binary_operation_;
  uint32_t binary_op_mask_ = 0;
  std::optional<UnaryOperation> unary_operation_;
  uint32_t unary_op_mask_ = 0;
  std::vector<ExpressionPattern> children_;
  std::string capture_;
  bool has_captures_ = false;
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

  // D6: root_only applies to the root conjunct set only (prevents divergence).
  // Phase 3B: predicate_only rules only fire in boolean filter context
  // (WHERE/HAVING/ON/CASE WHEN/FILTER), never in value/projection context.
  // allows_param opts strictly structural, value-independent rules into running
  // on subtrees containing ParameterSlot (which is never treated as constant).
  ExpressionRule(std::string name, ExpressionPattern pattern, Rewrite rewrite,
                 bool root_only, bool predicate_only = false,
                 bool allows_param = false)
      : name_(std::move(name)),
        pattern_(std::move(pattern)),
        rewrite_(std::move(rewrite)),
        root_only_(root_only),
        predicate_only_(predicate_only),
        allows_param_(allows_param) {}

  [[nodiscard]] const std::string& Name() const { return name_; }
  [[nodiscard]] bool root_only() const { return root_only_; }
  [[nodiscard]] bool predicate_only() const { return predicate_only_; }
  [[nodiscard]] bool allows_param() const { return allows_param_; }
  [[nodiscard]] std::optional<TypeTag> RootType() const noexcept {
    return pattern_.RootType();
  }
  [[nodiscard]] uint64_t RootTypeMask() const noexcept {
    return pattern_.RootTypeMask();
  }
  [[nodiscard]] uint32_t RootBinaryOpMask() const noexcept {
    return pattern_.RootBinaryOpMask();
  }
  [[nodiscard]] uint32_t RootUnaryOpMask() const noexcept {
    return pattern_.RootUnaryOpMask();
  }
  [[nodiscard]] Expression Apply(const Expression& expression) const;

 private:
  std::string name_;
  ExpressionPattern pattern_;
  Rewrite rewrite_;
  bool root_only_ = false;
  bool predicate_only_ = false;
  bool allows_param_ = false;
};

class ExpressionRuleSet {
 public:
  ExpressionRuleSet& Add(ExpressionRule rule);
  bool Remove(std::string_view name);
  [[nodiscard]] bool Contains(std::string_view name) const;
  [[nodiscard]] const std::vector<ExpressionRule>& Rules() const {
    return rules_;
  }
  [[nodiscard]] const std::vector<size_t>& CandidateIndices(
      TypeTag type) const noexcept;
  [[nodiscard]] const std::vector<size_t>& CandidateIndices(
      const Expression& expression) const noexcept;
  [[nodiscard]] ExpressionRuleSet FilterValueContext() const;

  static const ExpressionRuleSet& Default();
  static const ExpressionRuleSet& DefaultValueContext();

 private:
  static constexpr size_t kTypeBuckets = 64;
  static constexpr size_t kBinaryOpBuckets = 32;
  static constexpr size_t kUnaryOpBuckets = 16;
  static_assert(static_cast<size_t>(BinaryOperation::kXor) < kBinaryOpBuckets);
  static_assert(static_cast<size_t>(UnaryOperation::kBitwiseNot) <
                kUnaryOpBuckets);
  void RebuildIndex();

  std::vector<ExpressionRule> rules_;
  std::array<std::vector<size_t>, kTypeBuckets> by_type_{};
  std::array<std::vector<size_t>, kBinaryOpBuckets> by_binary_op_{};
  std::array<std::vector<size_t>, kUnaryOpBuckets> by_unary_op_{};
  std::vector<size_t> all_indices_;
};

// True when tree contains NOT(ordered-cmp) over columns that may be IEEE NaN.
bool ContainsNotOfOrderedDoubleComparison(const Expression& expression,
                                          const Schema& schema);
const ExpressionRuleSet& NotComparisonFreeRules();

// Controls whether predicate-only (TRUE-vs-{FALSE,NULL}) rules may fire.
enum class RewriteContext : uint8_t {
  kValue,      // SELECT / ORDER BY / GROUP BY / args: exact type & 3VL.
  kPredicate,  // WHERE / ON / HAVING / CASE WHEN / FILTER: only TRUE observed.
};

class ExpressionRewriter {
 public:
  explicit ExpressionRewriter(const ExpressionRuleSet& rules)
      : rules_(&rules) {}

  void set_pass_limit(size_t passes) { pass_limit_ = passes; }
  // Pass trust_not_null=true only when `schema` has already cleared NOT NULL /
  // PRIMARY KEY flags on null-supplying outer-join columns (e.g. via
  // Column::Projected); Schema::operator+ copies Column constraints verbatim.
  void set_schema(const Schema* schema, bool trust_not_null = false) {
    schema_ = schema;
    trust_not_null_ = trust_not_null;
  }

  // Core rewriting with StatusOr propagation. Rewrite/RewriteOnce are the
  // throwing wrappers. Defaults to kValue; filter callers pass kPredicate.
  [[nodiscard]] StatusOr<Expression> TryRewrite(
      const Expression& expression,
      RewriteContext context = RewriteContext::kValue) const;
  [[nodiscard]] StatusOr<Expression> TryRewriteOnce(
      const Expression& expression, size_t depth,
      RewriteContext context = RewriteContext::kValue) const;
  [[nodiscard]] Expression Rewrite(
      const Expression& expression,
      RewriteContext context = RewriteContext::kValue) const;

 private:
  [[nodiscard]] Expression RewriteOnce(const Expression& expression,
                                       size_t depth,
                                       RewriteContext context) const;
  const ExpressionRuleSet* rules_;
  size_t pass_limit_ = 0;
  const Schema* schema_ = nullptr;
  bool trust_not_null_ = false;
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
[[nodiscard]] std::vector<Expression> SplitDisjuncts(
    const Expression& expression);
// Combines `expressions` with OR; returns literal FALSE when empty (mirroring
// `CombineConjuncts({})` returning literal TRUE).
[[nodiscard]] Expression CombineDisjuncts(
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

struct ExtractedWindow {
  Expression call;
  ColumnName output;
};
// Hoists window calls out into `$winN` references, deduplicated by structure
// (leaving `kQueryExp` subtrees intact; nullopt on nested window calls).
[[nodiscard]] std::optional<std::pair<Expression, std::vector<ExtractedWindow>>>
ExtractWindowCalls(const Expression& expression, size_t* counter,
                   std::unordered_map<std::string, size_t>* dedup);

// `Volatility` is defined in `expression/op_traits.hpp` and re-exported here.
[[nodiscard]] Volatility GetFunctionVolatility(std::string_view func_name);

class ScopedActiveRewriteSchema {
 public:
  explicit ScopedActiveRewriteSchema(const Schema* schema,
                                     bool trust_not_null = false);
  ~ScopedActiveRewriteSchema();
  ScopedActiveRewriteSchema(const ScopedActiveRewriteSchema&) = delete;
  ScopedActiveRewriteSchema& operator=(const ScopedActiveRewriteSchema&) =
      delete;
  ScopedActiveRewriteSchema(ScopedActiveRewriteSchema&&) = delete;
  ScopedActiveRewriteSchema& operator=(ScopedActiveRewriteSchema&&) = delete;

 private:
  const Schema* saved_;
  bool saved_trust_not_null_;
};

// Thread-local observer recording names of ExpressionRules that rewrite a node
// while active (zero overhead when no scope is installed).
class ScopedExpressionRuleTrace {
 public:
  explicit ScopedExpressionRuleTrace(
      std::unordered_set<std::string>* out) noexcept;
  ~ScopedExpressionRuleTrace() noexcept;
  ScopedExpressionRuleTrace(const ScopedExpressionRuleTrace&) = delete;
  ScopedExpressionRuleTrace& operator=(const ScopedExpressionRuleTrace&) =
      delete;
  ScopedExpressionRuleTrace(ScopedExpressionRuleTrace&&) = delete;
  ScopedExpressionRuleTrace& operator=(ScopedExpressionRuleTrace&&) = delete;

 private:
  std::unordered_set<std::string>* saved_;
};

// Column-metadata resolver used by `SummarizeEffects` so callers with
// multi-table catalogs (e.g. Cascades `Memo::GetTableSchemas()`) avoid
// materializing a merged `Schema`. Return `nullptr` for unknown or ambiguous
// columns.
using ColumnLookupFn = std::function<const Column*(const ColumnName&)>;

// Single canonical AST effect/purity summary (1-S, G4/G6).
struct EffectSummary {
  Volatility volatility{Volatility::kImmutable};
  ErrorClass error_class{ErrorClass::kDataError};
  // False iff proven free of catchable SQL errors under the supplied
  // schema/lookup (or schema-free when none is supplied).
  bool may_throw{true};
  // True iff immutable and free of subqueries, aggregates, windows, and
  // lambdas.
  bool is_deterministic{false};
  bool has_query{false};
  bool has_aggregate{false};
  bool has_window{false};
  bool has_lambda{false};
  bool has_param_slot{false};

  [[nodiscard]] constexpr bool IsPure() const noexcept {
    return is_deterministic;
  }
  [[nodiscard]] constexpr bool IsVolatile() const noexcept {
    return volatility == Volatility::kVolatile;
  }
  [[nodiscard]] constexpr bool SafeToDuplicateOrDrop() const noexcept {
    return is_deterministic && !may_throw;
  }
  [[nodiscard]] constexpr bool SafeToPushDown() const noexcept {
    return is_deterministic && !may_throw && !has_query && !has_aggregate &&
           !has_window;
  }
  constexpr bool operator==(const EffectSummary&) const noexcept = default;
};

// When `schema == nullptr`, uses the active `ScopedActiveRewriteSchema` if one
// is installed on the current thread, otherwise performs schema-free analysis.
[[nodiscard]] EffectSummary SummarizeEffects(const Expression& expression,
                                             const Schema* schema = nullptr);
[[nodiscard]] EffectSummary SummarizeEffects(const Expression& expression,
                                             const ColumnLookupFn& lookup);

// True when `expression` contains a `kQueryExp` node (including inside lambda
// bodies).
[[nodiscard]] bool ExpressionContainsQuery(const Expression& expression);
// True when `expression` is non-null, immutable, and contains no subquery,
// aggregate, window, or lambda node (may still raise a SQL error).
[[nodiscard]] bool IsPureScalarExpression(const Expression& expression);

// True when deterministic and cannot raise (safe to duplicate/fan-out).
[[nodiscard]] bool SafeToReduceEvaluationCount(const Expression& expression);
[[nodiscard]] bool SafeToReduceEvaluationCountWithSchema(
    const Expression& expression, const Schema& schema);
[[nodiscard]] bool ContainsVolatileCall(const Expression& expression);
[[nodiscard]] bool ExpressionCannotThrowForPlanner(
    const Expression& expression);

// Shared by compile-time fold_function and row-wise AST evaluator.
StatusOr<Value> EvaluateJsonFunctionCall(std::string_view func_name,
                                         std::string_view json_str,
                                         std::string_view path_str,
                                         bool is_json_input = false);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_REWRITE_HPP
