/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_OPTIMIZER_HPP
#define TINYLAMB_OPTIMIZER_HPP

#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/status_or.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "expression/rewrite.hpp"
#include "plan/cascades.hpp"

namespace tinylamb {
class ExecutorBase;
class TransactionContext;
class PlanBase;
struct QueryData;
class SelectStatement;
using Plan = std::shared_ptr<PlanBase>;

struct OptimizerOptions {
  cascades::RuleSet relational_rules;
  ExpressionRuleSet expression_rules;
  std::vector<cascades::ImplementationRule> extra_implementation_rules;
  std::unordered_set<std::string> disabled_implementation_rules;
  std::unordered_set<std::string> disabled_rbo_passes;
  cascades::AccessMethod access_method{cascades::AccessMethod::kAny};
  bool dump_memo{false};
  size_t search_step_budget{0};  // 0 = unlimited (still bounded by cap)
  size_t max_memo_groups{0};     // 0 = unlimited (bounded by step/deadline)
  size_t max_memo_exprs{0};      // 0 = unlimited (bounded by expression_cap)
  size_t query_memory_budget_bytes{0};
  size_t operator_memory_budget_bytes{0};
  size_t effective_dop{0};  // 0 = auto via ParallelWorkerCount
  bool allow_snapshot_proof_scans{true};
  // Oracle-CE hook (Phase 1B): inject true cardinalities by relation set for
  // separating CE error from cost-model / search-space error.
  std::function<std::optional<double>(const std::vector<std::string>&)>
      cardinality_oracle;
  // Independent LayoutGeneration-scoped LRU cardinality feedback cache
  // (Phase 7B, docs/ir/74-lambir.md §4.12).
  const feedback::CeFeedbackCache* ce_feedback{nullptr};

  [[nodiscard]] static const OptimizerOptions& Default() {
    static const OptimizerOptions options = [] {
      OptimizerOptions built;
      built.relational_rules = cascades::RuleSet::Default();
      built.expression_rules = ExpressionRuleSet::Default();
      return built;
    }();
    return options;
  }
};

struct GroupingTailSpec {
  Expression having{nullptr};
  std::vector<Expression> order_expressions{};
  std::vector<bool> order_ascending{};
  std::vector<std::optional<bool>> order_nulls_first{};
  size_t limit_count{0};
  size_t limit_offset{0};
  bool has_limit{false};
  bool with_ties{false};
  bool distinct{false};
};

class Optimizer {
 public:
  explicit Optimizer() = default;

  static StatusOr<Plan> Optimize(const QueryData& query,
                                 TransactionContext& ctx);
  static StatusOr<Plan> Optimize(const QueryData& input_query,
                                 TransactionContext& ctx,
                                 const OptimizerOptions& opts);
  // Syntactic admission shared by SQL routing and the grouped memo bridge.
  static bool SupportsGrouping(const std::vector<Expression>& keys,
                               const std::vector<NamedExpression>& outputs);
  // Plan grouped SQL (including global agg, expression keys, HAVING, ORDER BY,
  // LIMIT/OFFSET, WITH TIES, and DISTINCT) with scan and aggregation in one
  // Cascades Memo.
  static StatusOr<Plan> OptimizeGrouping(
      const QueryData& core, const Plan& input,
      const std::vector<Expression>& keys,
      const std::vector<NamedExpression>& outputs, TransactionContext& ctx,
      const OptimizerOptions& options = OptimizerOptions::Default(),
      const Expression& having = nullptr, const GroupingTailSpec& tail = {});
  // Plan UNION ALL with ORDER BY / LIMIT / OFFSET / WITH TIES in a Cascades
  // Memo (comparing MergeAppend against Sort/TopN with per-key collations).
  static StatusOr<Plan> OptimizeUnionAllOrdering(
      const std::vector<Plan>& children,
      const std::vector<Expression>& order_expressions,
      const std::vector<bool>& order_ascending,
      const std::vector<std::optional<bool>>& order_nulls_first,
      const std::vector<std::string>& order_collations, size_t limit_count,
      size_t limit_offset, bool with_ties, TransactionContext& ctx,
      const OptimizerOptions& options = OptimizerOptions::Default());
};

}  // namespace tinylamb

#endif  // TINYLAMB_OPTIMIZER_HPP
