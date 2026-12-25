/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_QUERY_LOGICAL_PLAN_BUILDER_HPP
#define TINYLAMB_QUERY_LOGICAL_PLAN_BUILDER_HPP

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/statement.hpp"
#include "plan/cascades.hpp"
#include "plan/ir/cte_registry.hpp"
#include "plan/normalize/logical_tree.hpp"
#include "plan/optimizer.hpp"
#include "plan/plan.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class Database;

using LogicalNodePtr = std::unique_ptr<normalize::LogicalNode>;

// Incremental builder assembling a normalize::LogicalTree and its companion
// LogicalQuery metadata for Optimizer::OptimizeLogical.
class LogicalPlanBuilder {
 public:
  LogicalPlanBuilder() = default;

  [[nodiscard]] const std::vector<std::pair<std::string, std::string>>&
  BaseTables() const noexcept {
    return query_.base_tables;
  }

  [[nodiscard]] LogicalNodePtr Scan(std::string alias, std::string physical);

  [[nodiscard]] LogicalNodePtr VectorSearch(
      std::string alias, std::string physical,
      std::shared_ptr<const cascades::VectorSearchLogicalSpec> spec,
      Schema output_schema);

  // Registers an external derived Plan boundary (or lifts a
  // non-snapshot-dependent ValuesPlan into a kValues leaf so Stage 1b RBO
  // passes can inspect it directly).
  [[nodiscard]] LogicalNodePtr Derived(std::string alias, Plan plan,
                                       std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr DummyScan();

  [[nodiscard]] LogicalNodePtr RecursiveCte(
      std::string alias, std::string cte_name,
      std::shared_ptr<const SelectStatement> body, Schema output_schema,
      std::optional<RecursiveDepthSpec> depth_spec, std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Unnest(LogicalNodePtr child,
                                      Expression array_expr, bool left_outer,
                                      std::string alias,
                                      std::string offset_alias,
                                      Schema output_schema,
                                      std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Apply(
      LogicalNodePtr left, std::string alias, JoinKind kind,
      Expression predicate, std::shared_ptr<const SelectStatement> statement,
      Schema output_schema, std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Apply(LogicalNodePtr left, LogicalNodePtr right,
                                     JoinKind kind, Expression predicate,
                                     std::string mark_col = {},
                                     bool mark_null_aware = false,
                                     Expression demand_guard = {},
                                     std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr CrossJoin(LogicalNodePtr left,
                                         LogicalNodePtr right);

  [[nodiscard]] LogicalNodePtr Join(LogicalNodePtr left, LogicalNodePtr right,
                                    cascades::LogicalOperator op,
                                    uint8_t join_type, Expression predicate);

  [[nodiscard]] LogicalNodePtr Select(LogicalNodePtr child,
                                      Expression predicate,
                                      std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Project(LogicalNodePtr child,
                                       std::vector<NamedExpression> targets,
                                       std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Aggregate(LogicalNodePtr child,
                                         std::vector<Expression> group_keys,
                                         std::vector<NamedExpression> targets,
                                         std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Window(LogicalNodePtr child,
                                      std::vector<NamedExpression> targets,
                                      std::vector<Expression> partition_by,
                                      std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Distinct(LogicalNodePtr child,
                                        std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Sort(
      LogicalNodePtr child, std::vector<NamedExpression> keys,
      std::vector<bool> ascending, std::vector<std::optional<bool>> nulls_first,
      std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr TopN(
      LogicalNodePtr child, std::vector<NamedExpression> keys,
      std::vector<bool> ascending, std::vector<std::optional<bool>> nulls_first,
      size_t limit_count, size_t limit_offset, bool with_ties,
      std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr Limit(LogicalNodePtr child,
                                     std::optional<size_t> limit_count,
                                     size_t limit_offset,
                                     std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr SetOp(SetOperationKind kind,
                                     std::vector<LogicalNodePtr> children,
                                     std::string tag_hint = {});

  [[nodiscard]] plan_ir::CteId RegisterCte(plan_ir::CteMeta meta);

  void SetCteMayThrowMustPreserve(plan_ir::CteId id, bool may_throw) noexcept;

  [[nodiscard]] LogicalNodePtr CteAnchor(plan_ir::CteId id,
                                         std::string cte_name,
                                         LogicalNodePtr producer_body,
                                         LogicalNodePtr scope,
                                         std::string tag_hint = {});

  [[nodiscard]] LogicalNodePtr CteConsumer(plan_ir::CteId id,
                                           std::string cte_name,
                                           std::string alias,
                                           std::string tag_hint = {});

  [[nodiscard]] cascades::PhysicalProperties& MutableRootRequired() noexcept {
    return query_.root_required;
  }

  [[nodiscard]] LogicalQuery Finish(LogicalNodePtr root);

 private:
  LogicalQuery query_{};
};

struct SetOpTailSpec {
  std::vector<Expression> order_expressions{};
  std::vector<bool> order_ascending{};
  std::vector<std::optional<bool>> order_nulls_first{};
  std::vector<std::string> order_collations{};
  std::optional<size_t> limit_count{std::nullopt};
  size_t limit_offset{0};
  bool with_ties{false};
};

// Routes a SetOperationPlan tree (with optional ORDER BY / LIMIT / OFFSET /
// WITH TIES) through Optimizer::OptimizeLogical. Returns kNotImplemented when
// the tree contains mixed-domain non-UNION-ALL operands, unresolvable/collation
// -mismatched ORDER BY keys, LIMIT 0, or unbounded WITH TIES so callers can
// keep the pre-built SetOperationPlan.
[[nodiscard]] StatusOr<Plan> TryOptimizeSetOperationPlan(
    const Plan& root_plan, const SetOpTailSpec& tail, TransactionContext& ctx,
    const OptimizerOptions& opts);

// Lightweight syntactic check used to bypass the AST-level __tinylamb_wg split
// so eligible GROUP BY + WINDOW queries reach TryOptimizeGroupedWindowSelect.
[[nodiscard]] bool ShouldDeferGroupedWindowAstSplit(
    const SelectStatement& select);

// Plans a GROUP BY (+ optional HAVING) + WINDOW (+ optional QUALIFY, DISTINCT,
// ORDER BY, LIMIT/OFFSET/WITH TIES) statement inside a single Cascades Memo via
// Optimizer::OptimizeLogical without spawning a child SqlEngine. Returns
// kNotImplemented for shapes that must fall back to the legacy split path.
[[nodiscard]] StatusOr<Plan> TryOptimizeGroupedWindowSelect(
    const SelectStatement& select,
    const std::unordered_map<std::string, Plan>& derived_plans,
    const Database* database, feedback::CeFeedbackCache* ce_feedback,
    TransactionContext& ctx, const OptimizerOptions& opts);

// Plans an eligible SELECT statement (including non-recursive WITH CTEs, plain/
// grouped/DISTINCT-aggregate/partial-agg/window SELECTs, inline derived
// subqueries, and canonical same-domain set operations across UNION/INTERSECT/
// EXCEPT) inside a single Cascades Memo via LogicalQuery::ctes and
// Optimizer::OptimizeLogical without spawning child SqlEngines. Returns
// kNotImplemented for shapes that must fall back to the legacy route.
[[nodiscard]] StatusOr<Plan> TryOptimizeLogicalSelect(
    const SelectStatement& select, const Database* database,
    feedback::CeFeedbackCache* ce_feedback, TransactionContext& ctx,
    const OptimizerOptions& opts);

}  // namespace tinylamb

#endif  // TINYLAMB_QUERY_LOGICAL_PLAN_BUILDER_HPP
