/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/logical_plan_builder.hpp"

#include <utility>
#include <vector>

#include "plan/values_plan.hpp"

namespace tinylamb {
namespace {

using LE = cascades::LogicalExpression;
using LO = cascades::LogicalOperator;

std::vector<std::string> ConcatRelations(const normalize::LogicalNode& a,
                                         const normalize::LogicalNode& b) {
  std::vector<std::string> rels;
  rels.reserve(a.relations.size() + b.relations.size());
  rels.insert(rels.end(), a.relations.begin(), a.relations.end());
  rels.insert(rels.end(), b.relations.begin(), b.relations.end());
  return rels;
}

}  // namespace

LogicalNodePtr LogicalPlanBuilder::Scan(std::string alias,
                                        std::string physical) {
  query_.base_tables.emplace_back(alias, std::move(physical));
  std::string table = alias;
  return normalize::MakeLogicalNode(
      LE{.operation = LO::kScan, .table = std::move(table)}, {},
      {std::move(alias)});
}

LogicalNodePtr LogicalPlanBuilder::Derived(std::string alias, Plan plan,
                                           std::string tag_hint) {
  Schema schema = plan != nullptr ? plan->GetSchema() : Schema{};
  if (schema.ColumnCount() > 0) {
    query_.aux_relations.emplace(alias, schema);
  }
  if (plan != nullptr && plan->NodeKind() == PlanKind::kValues &&
      !plan->DependsOnSnapshotProof()) {
    const auto& vp = static_cast<const ValuesPlan&>(*plan);
    return normalize::MakeLogicalNode(LE{.operation = LO::kValues,
                                         .shared_values = vp.SharedRows(),
                                         .output_schema = std::move(schema)},
                                      {}, {std::move(alias)},
                                      std::move(tag_hint));
  }
  query_.derived_plans.emplace(alias, plan);
  std::string table = alias;
  return normalize::MakeLogicalNode(LE{.operation = LO::kDerivedPlan,
                                       .table = std::move(table),
                                       .derived_plan = std::move(plan),
                                       .output_schema = std::move(schema)},
                                    {}, {std::move(alias)},
                                    std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::DummyScan() {
  return normalize::MakeLogicalNode(LE{.operation = LO::kDummyScan}, {}, {},
                                    "dummy");
}

LogicalNodePtr LogicalPlanBuilder::RecursiveCte(
    std::string alias, std::string cte_name,
    std::shared_ptr<const SelectStatement> body, Schema output_schema,
    std::optional<RecursiveDepthSpec> depth_spec, std::string tag_hint) {
  const size_t depth_limit = (depth_spec.has_value() && depth_spec->upper > 0)
                                 ? static_cast<size_t>(depth_spec->upper)
                                 : 0;
  query_.recursive_ctes.emplace(alias,
                                RecursiveCteRef{.body = body,
                                                .output_schema = output_schema,
                                                .depth_spec = depth_spec});
  std::string table = alias;
  return normalize::MakeLogicalNode(
      LE{.operation = LO::kRecursiveCte,
         .table = std::move(table),
         .relational_statement = std::move(body),
         .output_schema = std::move(output_schema),
         .cte_name = std::move(cte_name),
         .depth_limit = depth_limit,
         .depth_spec = std::move(depth_spec)},
      {}, {std::move(alias)}, std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::Unnest(LogicalNodePtr child,
                                          Expression array_expr,
                                          bool left_outer, std::string alias,
                                          std::string offset_alias,
                                          Schema output_schema,
                                          std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(
      LE{.operation = LO::kUnnest,
         .predicate = std::move(array_expr),
         .join_type = static_cast<uint8_t>(left_outer ? JoinKind::kLeftOuter
                                                      : JoinKind::kInner),
         .output_schema = std::move(output_schema),
         .unnest_alias = std::move(alias),
         .offset_alias = std::move(offset_alias)},
      std::move(child), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::Apply(
    LogicalNodePtr left, std::string alias, JoinKind kind, Expression predicate,
    std::shared_ptr<const SelectStatement> statement, Schema output_schema,
    std::string tag_hint) {
  std::vector<std::string> rels = left->relations;
  std::vector<LogicalNodePtr> kids;
  kids.reserve(1);
  kids.push_back(std::move(left));
  return normalize::MakeLogicalNode(
      LE{.operation = LO::kApply,
         .table = std::move(alias),
         .predicate = predicate
                          ? std::optional<Expression>(std::move(predicate))
                          : std::nullopt,
         .join_type = static_cast<uint8_t>(kind),
         .relational_statement = std::move(statement),
         .output_schema = std::move(output_schema)},
      std::move(kids), std::move(rels), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::CrossJoin(LogicalNodePtr left,
                                             LogicalNodePtr right) {
  std::vector<std::string> rels = ConcatRelations(*left, *right);
  std::vector<LogicalNodePtr> kids;
  kids.reserve(2);
  kids.push_back(std::move(left));
  kids.push_back(std::move(right));
  return normalize::MakeLogicalNode(LE{.operation = LO::kCrossJoin},
                                    std::move(kids), std::move(rels));
}

LogicalNodePtr LogicalPlanBuilder::Select(LogicalNodePtr child,
                                          Expression predicate,
                                          std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(
      LE{.operation = LO::kSelection, .predicate = std::move(predicate)},
      std::move(child), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::Project(LogicalNodePtr child,
                                           std::vector<NamedExpression> targets,
                                           std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(
      LE{.operation = LO::kProjection, .target_list = std::move(targets)},
      std::move(child), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::Distinct(LogicalNodePtr child,
                                            std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(LE{.operation = LO::kDistinct},
                                         std::move(child), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::Sort(
    LogicalNodePtr child, std::vector<NamedExpression> keys,
    std::vector<bool> ascending, std::vector<std::optional<bool>> nulls_first,
    std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(
      LE{.operation = LO::kSort,
         .target_list = std::move(keys),
         .sort_ascending = std::move(ascending),
         .sort_nulls_first = std::move(nulls_first)},
      std::move(child), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::TopN(
    LogicalNodePtr child, std::vector<NamedExpression> keys,
    std::vector<bool> ascending, std::vector<std::optional<bool>> nulls_first,
    size_t limit_count, size_t limit_offset, bool with_ties,
    std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(
      LE{.operation = LO::kTopN,
         .target_list = std::move(keys),
         .sort_ascending = std::move(ascending),
         .sort_nulls_first = std::move(nulls_first),
         .limit_count = limit_count,
         .limit_offset = limit_offset,
         .with_ties = with_ties},
      std::move(child), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::Limit(LogicalNodePtr child,
                                         std::optional<size_t> limit_count,
                                         size_t limit_offset,
                                         std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(LE{.operation = LO::kLimit,
                                            .limit_count = limit_count,
                                            .limit_offset = limit_offset},
                                         std::move(child), std::move(tag_hint));
}

LogicalQuery LogicalPlanBuilder::Finish(LogicalNodePtr root) {
  query_.tree.root = std::move(root);
  return std::move(query_);
}

}  // namespace tinylamb
