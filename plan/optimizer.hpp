/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_OPTIMIZER_HPP
#define TINYLAMB_OPTIMIZER_HPP

#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/status_or.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "expression/rewrite.hpp"
#include "plan/cascades.hpp"
#include "plan/ir/matview_candidate.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/query_data.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"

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
  // Pre-normalized SPJG signatures for fresh materialized views (Goldstein &
  // Larson 2001). Empty when the DB has no fresh candidate MVs.
  std::vector<plan_ir::MatViewCandidate> matview_candidates{};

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

// Single-Memo logical query entrypoint consumed by Optimizer::OptimizeLogical.
// Accepts an arbitrary nested normalize::LogicalTree directly (e.g.
// kWindow -> kSelection(having) -> kAggregation, kSetOp, kApply, kSample,
// kRecursiveCte, kValues, kDerivedPlan) without applying QueryData's legacy
// fixed operator ordering.
struct LogicalQuery {
  normalize::LogicalTree tree{};
  // Optional pre-populated ColumnRegistry merged into Memo::MutableColumns().
  plan_ir::ColumnRegistry columns{};
  // Optional CTE metadata registry for kCteAnchor/kCteProducer/kCteConsumer
  // nodes in `tree` (missing entries are auto-inferred from producer subtrees).
  plan_ir::CteRegistry ctes{};
  // Base-table occurrences as (relation_alias, physical_table_name).
  std::vector<std::pair<std::string, std::string>> base_tables{};
  // External derived boundaries (VECTOR_SEARCH, MERGE, cloud/flock, or
  // temporary CTE bridges) keyed by relation alias.
  std::unordered_map<std::string, Plan> derived_plans{};
  // Recursive CTE leaves keyed by relation alias.
  std::unordered_map<std::string, RecursiveCteRef> recursive_ctes{};
  // Table sample specs keyed by relation alias.
  std::unordered_map<std::string, TableSampleSpec> samples{};
  // Auxiliary relation schemas (VALUES / synthetic / CTE) keyed by alias.
  std::unordered_map<std::string, Schema> aux_relations{};
  // Root physical requirements (ordering, ordering_required, limit_hint,
  // access_method, require_row_position, wait_for_write_intent).
  cascades::PhysicalProperties root_required{};
  // Allow ImportLogicalTreeIntoMemo to strengthen single-use base scan groups
  // with newly pushed scan_filter conjuncts.
  bool allow_strengthen_base_scans{true};
};

struct LogicalOptimizeResult {
  Plan plan{};
  bool depends_on_snapshot_proof{false};
  bool depends_on_clustered_order{false};
  bool order_is_measured{false};
  bool search_incomplete{false};
  // Sorted, deduplicated physical table names touched across base_tables.
  std::vector<std::string> physical_tables_touched{};
  PlanExplainInfo explain_info{};
};

class Optimizer {
 public:
  explicit Optimizer() = default;

  static StatusOr<LogicalOptimizeResult> OptimizeLogical(
      LogicalQuery query, TransactionContext& ctx,
      const OptimizerOptions& opts = OptimizerOptions::Default());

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
};

// Returns true when `a` and `b` share the exact physical join-key encoding
// (type, signedness, bool, vector, recursive STRUCT/ARRAY structure, and nested
// widths/collations). Nested collations and top-level collations on composite
// columns are always rejected because join-key normalization only covers
// top-level scalars. Pass `require_equal_top_collation = false` for hash-join
// key matching where top-level scalar collation coercion is handled separately.
[[nodiscard]] bool SamePhysicalJoinColumn(
    const Column& a, const Column& b, int depth = 0, bool nested = false,
    bool require_equal_top_collation = true);

}  // namespace tinylamb

#endif  // TINYLAMB_OPTIMIZER_HPP
