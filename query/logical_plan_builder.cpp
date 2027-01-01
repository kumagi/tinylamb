/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/logical_plan_builder.hpp"

#include <algorithm>
#include <limits>
#include <memory>
#include <ranges>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/ir/column_id.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "query/sql_normalizer.hpp"
#include "table/table.hpp"
#include "type/vector.hpp"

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

// Pre-decorrelation predicate rules for LowerSelectToLogicalNode: omits
// `inner_join_not_null_inference` so redundant `col IS NOT NULL` conjuncts are
// not injected before decorrelation (where an inferred `outer_col IS NOT NULL`
// turns a correlated equi-filter into a non-equi outer predicate and defeats
// direct LeftHashJoin unnesting), before FactorCommonFilteredScans (where it
// turns unfiltered self-join scans into filtered CSE producers), or onto every
// equi-join (whose equality already rejects NULL keys).
const ExpressionRuleSet& LogicalPredicateRules() {
  static const ExpressionRuleSet rules = [] {
    ExpressionRuleSet copy = ExpressionRuleSet::Default();
    copy.Remove("inner_join_not_null_inference");
    return copy;
  }();
  return rules;
}

bool MatchesDefaultExpressionRules(const ExpressionRuleSet& rules) {
  return std::ranges::equal(
      rules.Rules(), ExpressionRuleSet::Default().Rules(),
      [](const ExpressionRule& a, const ExpressionRule& b) {
        return a.Name() == b.Name();
      });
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

LogicalNodePtr LogicalPlanBuilder::VectorSearch(
    std::string alias, std::string physical,
    std::shared_ptr<const cascades::VectorSearchLogicalSpec> spec,
    Schema output_schema) {
  query_.base_tables.emplace_back(alias, std::move(physical));
  if (output_schema.ColumnCount() > 0) {
    query_.aux_relations.insert_or_assign(alias, output_schema);
  }
  std::string table = alias;
  return normalize::MakeLogicalNode(
      LE{.operation = LO::kVectorSearch,
         .table = std::move(table),
         .vector_search = std::move(spec),
         .output_schema = std::move(output_schema)},
      {}, {std::move(alias)});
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

LogicalNodePtr LogicalPlanBuilder::Apply(
    LogicalNodePtr left, LogicalNodePtr right, JoinKind kind,
    Expression predicate, std::string mark_col, bool mark_null_aware,
    Expression demand_guard, std::string tag_hint) {
  std::vector<std::string> rels = ConcatRelations(*left, *right);
  std::ranges::sort(rels);
  std::vector<LogicalNodePtr> kids;
  kids.reserve(2);
  kids.push_back(std::move(left));
  kids.push_back(std::move(right));
  return normalize::MakeLogicalNode(
      LE{.operation = LO::kApply,
         .predicate = predicate
                          ? std::optional<Expression>(std::move(predicate))
                          : std::nullopt,
         .join_type = static_cast<uint8_t>(kind),
         .demand_guard =
             demand_guard ? std::optional<Expression>(std::move(demand_guard))
                          : std::nullopt,
         .mark_column = !mark_col.empty() ? ColumnName("", std::move(mark_col))
                                          : ColumnName{},
         .mark_null_aware = mark_null_aware},
      std::move(kids), std::move(rels), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::CrossJoin(LogicalNodePtr left,
                                             LogicalNodePtr right) {
  return Join(std::move(left), std::move(right), LO::kCrossJoin, 0, nullptr);
}

LogicalNodePtr LogicalPlanBuilder::Join(LogicalNodePtr left,
                                        LogicalNodePtr right, LO op,
                                        uint8_t join_type,
                                        Expression predicate) {
  std::vector<std::string> rels = ConcatRelations(*left, *right);
  std::vector<LogicalNodePtr> kids;
  kids.reserve(2);
  kids.push_back(std::move(left));
  kids.push_back(std::move(right));
  return normalize::MakeLogicalNode(
      LE{.operation = op,
         .predicate = predicate
                          ? std::optional<Expression>(std::move(predicate))
                          : std::nullopt,
         .join_type = join_type},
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

LogicalNodePtr LogicalPlanBuilder::Aggregate(
    LogicalNodePtr child, std::vector<Expression> group_keys,
    std::vector<NamedExpression> targets, std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(
      LE{.operation = LO::kAggregation,
         .target_list = std::move(targets),
         .grouping_sets = std::move(group_keys)},
      std::move(child), std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::Window(LogicalNodePtr child,
                                          std::vector<NamedExpression> targets,
                                          std::vector<Expression> partition_by,
                                          std::string tag_hint) {
  return normalize::MakeUnaryLogicalNode(
      LE{.operation = LO::kWindow,
         .target_list = std::move(targets),
         .partition_by = std::move(partition_by)},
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

LogicalNodePtr LogicalPlanBuilder::SetOp(SetOperationKind kind,
                                         std::vector<LogicalNodePtr> children,
                                         std::string tag_hint) {
  LO op = LO::kUnionAll;
  switch (kind) {
    case SetOperationKind::kUnion:
      op = LO::kUnion;
      break;
    case SetOperationKind::kUnionAll:
      op = LO::kUnionAll;
      break;
    case SetOperationKind::kIntersect:
      op = LO::kIntersect;
      break;
    case SetOperationKind::kIntersectAll:
      op = LO::kIntersectAll;
      break;
    case SetOperationKind::kExcept:
      op = LO::kExcept;
      break;
    case SetOperationKind::kExceptAll:
      op = LO::kExceptAll;
      break;
  }
  size_t total_rels = 0;
  for (const auto& ch : children) {
    total_rels += ch->relations.size();
  }
  std::vector<std::string> rels;
  rels.reserve(total_rels);
  for (const auto& ch : children) {
    rels.insert(rels.end(), ch->relations.begin(), ch->relations.end());
  }
  return normalize::MakeLogicalNode(LE{.operation = op}, std::move(children),
                                    std::move(rels), std::move(tag_hint));
}

plan_ir::CteId LogicalPlanBuilder::RegisterCte(plan_ir::CteMeta meta) {
  return query_.ctes.Register(std::move(meta));
}

void LogicalPlanBuilder::SetCteMayThrowMustPreserve(plan_ir::CteId id,
                                                    bool may_throw) noexcept {
  if (plan_ir::CteMeta* meta = query_.ctes.MutableFind(id)) {
    meta->may_throw_must_preserve = may_throw;
  }
}

LogicalNodePtr LogicalPlanBuilder::CteAnchor(plan_ir::CteId id,
                                             std::string cte_name,
                                             LogicalNodePtr producer_body,
                                             LogicalNodePtr scope,
                                             std::string tag_hint) {
  auto prod = normalize::MakeUnaryLogicalNode(
      LE{.operation = LO::kCteProducer, .cte_name = cte_name, .cte_id = id},
      std::move(producer_body),
      tag_hint.empty() ? std::string{} : (tag_hint + "_prod"));
  std::vector<std::string> rels = scope->relations;
  std::vector<LogicalNodePtr> kids;
  kids.push_back(std::move(prod));
  kids.push_back(std::move(scope));
  return normalize::MakeLogicalNode(LE{.operation = LO::kCteAnchor,
                                       .cte_name = std::move(cte_name),
                                       .cte_id = id},
                                    std::move(kids), std::move(rels),
                                    std::move(tag_hint));
}

LogicalNodePtr LogicalPlanBuilder::CteConsumer(plan_ir::CteId id,
                                               std::string cte_name,
                                               std::string alias,
                                               std::string tag_hint) {
  std::string rel = alias;
  return normalize::MakeLogicalNode(LE{.operation = LO::kCteConsumer,
                                       .table = std::move(alias),
                                       .cte_name = std::move(cte_name),
                                       .cte_id = id},
                                    {}, {std::move(rel)}, std::move(tag_hint));
}

namespace {

bool IsCanonicalSetOpScalar(const Column& c) {
  if (c.Type() == ValueType::kNull || c.Type() == ValueType::kStruct ||
      c.Type() == ValueType::kArray || c.IsBool()) {
    return false;
  }
  if (c.Type() == ValueType::kInt64 && c.IntegerBits() != 0 &&
      c.IntegerBits() != 64) {
    return false;
  }
  const DeclaredNumericKind nk = c.GetDeclaredNumericKind();
  if (c.Type() == ValueType::kDouble && nk != DeclaredNumericKind::kNone) {
    return false;
  }
  if (c.Type() == ValueType::kNumeric &&
      (nk == DeclaredNumericKind::kBigNumeric || c.NumericPrecision() != 0 ||
       c.HasNumericScale())) {
    return false;
  }
  return true;
}

bool SameSetOpScalarDomain(const Schema& left, const Schema& right) {
  if (left.ColumnCount() == 0 || left.ColumnCount() != right.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < left.ColumnCount(); ++i) {
    const Column& a = left.GetColumn(i);
    const Column& b = right.GetColumn(i);
    if (!IsCanonicalSetOpScalar(a) || a.Projected({}) != b.Projected({})) {
      return false;
    }
  }
  return true;
}

bool MergeSetOpScalarDomain(std::vector<Column>* merged, const Schema& branch,
                            bool allow_null_branch) {
  if (merged->empty() || merged->size() != branch.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < merged->size(); ++i) {
    Column& a = (*merged)[i];
    const Column& b = branch.GetColumn(i);
    if (b.Type() == ValueType::kNull) {
      if (!allow_null_branch) {
        return false;
      }
      if (a.Type() != ValueType::kNull && !IsCanonicalSetOpScalar(a)) {
        return false;
      }
      continue;
    }
    if (a.Type() == ValueType::kNull) {
      if (!allow_null_branch || !IsCanonicalSetOpScalar(b)) {
        return false;
      }
      const ColumnName keep_name = a.Name();
      a = b.Projected(keep_name);
      continue;
    }
    if (!IsCanonicalSetOpScalar(a) || a.Projected({}) != b.Projected({})) {
      return false;
    }
  }
  return true;
}

std::string SetOpTag(SetOperationKind kind) {
  switch (kind) {
    case SetOperationKind::kUnionAll:
      return "union_all";
    case SetOperationKind::kUnion:
      return "union";
    case SetOperationKind::kIntersect:
      return "intersect";
    case SetOperationKind::kIntersectAll:
      return "intersect_all";
    case SetOperationKind::kExcept:
      return "except";
    case SetOperationKind::kExceptAll:
      return "except_all";
  }
  return "setop";
}

// `COUNT/SUM/AVG/MIN/MAX([DISTINCT] x) FILTER (WHERE p)` ->
// `AGG([DISTINCT] CASE WHEN p THEN x END)` (`COUNT(*)` counts `CASE WHEN p
// THEN 1 END`). The CASE arm evaluates `x` only for rows where `p` is TRUE and
// yields NULL otherwise, which these NULL-ignoring aggregates skip exactly
// like the filter does, so values, empty-group results and error behavior
// match. Every other aggregate (COUNTIF, ARRAY_AGG, STRING_AGG, statistics,
// modifiers, partial modes) keeps its FILTER.
Expression NormalizeAggregateFilterToCase(const Expression& expr) {
  const auto& agg = expr->AsAggregateExpression();
  const AggregationType t = agg.GetType();
  if (!agg.HasWhereFilter() ||
      (t != AggregationType::kCount && t != AggregationType::kSum &&
       t != AggregationType::kAvg && t != AggregationType::kMin &&
       t != AggregationType::kMax) ||
      agg.NeedsGroupContext() || !agg.InnerGroupBy().empty() ||
      agg.SecondaryArg() != nullptr || !agg.TrailingArgs().empty() ||
      agg.GetNullHandling() != NullHandling::kDefault ||
      agg.GetPartialMode() != PartialAggMode::kNone ||
      !agg.ArrayElementSqlType().empty()) {
    return expr;
  }
  const bool star = agg.Child() == nullptr ||
                    (agg.Child()->Type() == TypeTag::kColumnValue &&
                     agg.Child()->AsColumnValue().GetColumnName().name == "*");
  if (star && (t != AggregationType::kCount || agg.Distinct())) {
    return expr;
  }
  Expression arm = star ? ConstantValueExp(Value(int64_t{1})) : agg.Child();
  std::vector<std::pair<Expression, Expression>> whens;
  whens.emplace_back(agg.WhereFilter(), std::move(arm));
  auto out = std::make_shared<AggregateExpression>(
      t, std::make_shared<CaseExpression>(std::move(whens), Expression{}),
      agg.Distinct());
  return out;
}

bool IsSupportedLogicalDistinctAgg(const AggregateExpression& agg) {
  const AggregationType t = agg.GetType();
  if (!agg.Distinct() || agg.Child() == nullptr || agg.NeedsGroupContext() ||
      agg.HasWhereFilter() || !agg.InnerGroupBy().empty() ||
      !agg.InnerOrderBy().empty() || agg.InnerLimit().has_value() ||
      agg.Having() != AggregateHavingModifier::kNone ||
      !agg.TrailingArgs().empty() || agg.SecondaryArg() != nullptr ||
      agg.GetNullHandling() != NullHandling::kDefault ||
      agg.GetPartialMode() != PartialAggMode::kNone ||
      !agg.ArrayElementSqlType().empty()) {
    return false;
  }
  return t == AggregationType::kCount || t == AggregationType::kSum ||
         t == AggregationType::kAvg || t == AggregationType::kMin ||
         t == AggregationType::kMax;
}

bool SupportsLogicalAggTargets(const std::vector<Expression>& group_keys,
                               const std::vector<NamedExpression>& agg_targets,
                               bool allow_distinct_agg) {
  if (agg_targets.empty()) {
    return false;
  }
  if (!allow_distinct_agg) {
    return Optimizer::SupportsGrouping(group_keys, agg_targets);
  }
  std::vector<NamedExpression> non_distinct;
  non_distinct.reserve(agg_targets.size());
  for (const NamedExpression& t : agg_targets) {
    if (!t.expression) {
      return false;
    }
    if (t.expression->Type() == TypeTag::kAggregateExp &&
        t.expression->AsAggregateExpression().Distinct()) {
      if (!IsSupportedLogicalDistinctAgg(
              t.expression->AsAggregateExpression())) {
        return false;
      }
      continue;
    }
    non_distinct.push_back(t);
  }
  return non_distinct.empty() ||
         Optimizer::SupportsGrouping(group_keys, non_distinct);
}

bool HasUniqueNonEmptyColumnNames(const Schema& sc) {
  std::unordered_set<std::string> seen;
  seen.reserve(sc.ColumnCount());
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const std::string& name = sc.GetColumn(i).Name().name;
    if (name.empty() || !seen.insert(AsciiToLower(name)).second) {
      return false;
    }
  }
  return true;
}

std::string CommonPhysicalQualifier(const Schema& sc) {
  if (sc.ColumnCount() == 0) {
    return {};
  }
  const std::string& first = sc.GetColumn(0).Name().schema;
  if (first.empty()) {
    return {};
  }
  for (size_t i = 1; i < sc.ColumnCount(); ++i) {
    if (sc.GetColumn(i).Name().schema != first) {
      return {};
    }
  }
  return first;
}

bool CollectSetOpLogicalNode(  // NOLINT(misc-no-recursion)
    const Plan& plan, size_t expected_width,
    const std::vector<size_t>& req_slots,
    const std::vector<std::string>& order_collations, bool rename_leaf,
    LogicalPlanBuilder* builder, size_t* leaf_seq, LogicalNodePtr* out,
    bool* renamed_any) {
  if (plan == nullptr) {
    return false;
  }
  if (plan->NodeKind() == PlanKind::kSetOperation) {
    const auto& sop = static_cast<const SetOperationPlan&>(*plan);
    const auto& kids = sop.Children();
    if (kids.size() < 2) {
      return false;
    }
    const SetOperationKind kind = sop.Operation();
    const bool check_domain = kind != SetOperationKind::kUnionAll;
    const bool child_rename = rename_leaf ||
                              kind == SetOperationKind::kIntersect ||
                              kind == SetOperationKind::kExcept;
    const Schema* first_sc = nullptr;
    std::vector<LogicalNodePtr> nodes;
    nodes.reserve(kids.size());
    for (const Plan& kid : kids) {
      if (kid == nullptr) {
        return false;
      }
      const Schema& ksc = kid->GetSchema();
      if (ksc.ColumnCount() != expected_width) {
        return false;
      }
      if (check_domain) {
        if (first_sc == nullptr) {
          first_sc = &ksc;
        } else if (!SameSetOpScalarDomain(*first_sc, ksc)) {
          return false;
        }
      }
      LogicalNodePtr node;
      if (!CollectSetOpLogicalNode(kid, expected_width, req_slots,
                                   order_collations, child_rename, builder,
                                   leaf_seq, &node, renamed_any)) {
        return false;
      }
      nodes.push_back(std::move(node));
    }
    *out = builder->SetOp(kind, std::move(nodes), "setop");
    return true;
  }
  const Schema& csc = plan->GetSchema();
  if (csc.ColumnCount() != expected_width) {
    return false;
  }
  for (size_t ki = 0; ki < req_slots.size(); ++ki) {
    const Collation want = CollationFromName(order_collations[ki]);
    const auto have =
        static_cast<Collation>(csc.GetColumn(req_slots[ki]).GetCollation());
    if (want != have) {
      return false;
    }
  }
  const size_t idx = (*leaf_seq)++;
  const std::string alias = "$setop_" + std::to_string(idx);
  const std::string tag = "setop_leaf:" + std::to_string(idx);
  Plan leaf = plan;
  if (rename_leaf) {
    if (!HasUniqueNonEmptyColumnNames(csc)) {
      return false;
    }
    leaf = std::make_shared<RelationRenamePlan>(plan, alias,
                                                CommonPhysicalQualifier(csc));
    *renamed_any = true;
  }
  *out = builder->Derived(alias, std::move(leaf), tag);
  return true;
}

}  // namespace

StatusOr<Plan> TryOptimizeSetOperationPlan(const Plan& root_plan,
                                           const SetOpTailSpec& tail,
                                           TransactionContext& ctx,
                                           const OptimizerOptions& opts) {
  if (root_plan == nullptr ||
      root_plan->NodeKind() != PlanKind::kSetOperation) {
    return Status::kNotImplemented;
  }
  if (tail.limit_count.has_value() && *tail.limit_count == 0) {
    return Status::kNotImplemented;
  }
  const bool has_order = !tail.order_expressions.empty();
  if (tail.with_ties && (!has_order || !tail.limit_count.has_value())) {
    return Status::kNotImplemented;
  }
  if (has_order &&
      (tail.order_expressions.size() != tail.order_ascending.size() ||
       tail.order_expressions.size() != tail.order_nulls_first.size() ||
       tail.order_expressions.size() != tail.order_collations.size())) {
    return Status::kNotImplemented;
  }
  const Schema& root_sc = root_plan->GetSchema();
  if (root_sc.ColumnCount() == 0) {
    return Status::kNotImplemented;
  }
  std::vector<ColumnName> req_cols;
  std::vector<size_t> req_slots;
  if (has_order) {
    req_cols.reserve(tail.order_expressions.size());
    req_slots.reserve(tail.order_expressions.size());
    for (const Expression& e : tail.order_expressions) {
      if (!e || e->Type() != TypeTag::kColumnValue) {
        return Status::kNotImplemented;
      }
      const ColumnName& cn = e->AsColumnValue().GetColumnName();
      const int off = root_sc.Offset(cn);
      if (off < 0) {
        return Status::kNotImplemented;
      }
      req_cols.push_back(cn);
      req_slots.push_back(static_cast<size_t>(off));
    }
  }

  LogicalPlanBuilder builder;
  size_t leaf_seq = 0;
  bool renamed_any = false;
  LogicalNodePtr top;
  if (!CollectSetOpLogicalNode(root_plan, root_sc.ColumnCount(), req_slots,
                               tail.order_collations, /*rename_leaf=*/false,
                               &builder, &leaf_seq, &top, &renamed_any)) {
    return Status::kNotImplemented;
  }
  if (renamed_any && has_order) {
    // RelationRenamePlan re-qualifies leaf columns under $setop_<i>; strip the
    // qualifier only when the bare name still resolves to the exact slot.
    for (size_t ki = 0; ki < req_cols.size(); ++ki) {
      ColumnName& cn = req_cols[ki];
      if (!cn.schema.empty()) {
        if (root_sc.Offset(ColumnName("", cn.name)) !=
            static_cast<int>(req_slots[ki])) {
          return Status::kNotImplemented;
        }
        cn.schema.clear();
      }
    }
  }

  const bool use_topn = has_order && tail.limit_count.has_value();
  if (has_order) {
    std::vector<NamedExpression> ord_targets;
    ord_targets.reserve(req_cols.size());
    for (const ColumnName& cn : req_cols) {
      ord_targets.emplace_back("", ColumnValueExp(cn));
    }
    if (use_topn) {
      top = builder.TopN(std::move(top), std::move(ord_targets),
                         tail.order_ascending, tail.order_nulls_first,
                         *tail.limit_count, tail.limit_offset, tail.with_ties,
                         "setop_topn");
    } else {
      top = builder.Sort(std::move(top), std::move(ord_targets),
                         tail.order_ascending, tail.order_nulls_first,
                         "setop_sort");
    }
  }
  if (!use_topn && (tail.limit_count.has_value() || tail.limit_offset != 0)) {
    top = builder.Limit(std::move(top), tail.limit_count, tail.limit_offset,
                        "setop_limit");
  }

  auto& req = builder.MutableRootRequired();
  if (has_order) {
    req.ordering = std::move(req_cols);
    req.sort_ascending = tail.order_ascending;
    req.sort_nulls_first = tail.order_nulls_first;
    req.sort_collations = tail.order_collations;
    req.ordering_required = !use_topn;
  }
  if (tail.limit_count.has_value()) {
    constexpr size_t kMax = std::numeric_limits<size_t>::max();
    req.limit_hint = tail.limit_offset > kMax - *tail.limit_count
                         ? kMax
                         : tail.limit_offset + *tail.limit_count;
  }
  ASSIGN_OR_RETURN(
      LogicalOptimizeResult, res,
      Optimizer::OptimizeLogical(builder.Finish(std::move(top)), ctx, opts));
  return std::move(res.plan);
}

namespace {

bool ExprContainsWindow(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    return false;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr), ExprContainsWindow);
}

bool ExprContainsAggregate(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr || expr->Type() == TypeTag::kQueryExp) {
    return false;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr), ExprContainsAggregate);
}

bool IsSupportedGwSource(const SelectSource& src, bool allow_derived,
                         bool allow_nested = false, bool allow_using = false,
                         bool allow_unnest = false) {
  if (src.unnest) {
    if (!allow_unnest || src.query != nullptr || !src.table.empty() ||
        src.sample.has_value() || src.vector_search.has_value() ||
        !src.nested_sources.empty() || !src.using_columns.empty() ||
        src.join_type == JoinType::kRight || src.join_type == JoinType::kFull) {
      return false;
    }
    return src.join_type == JoinType::kInner ||
           src.join_type == JoinType::kCross ||
           src.join_type == JoinType::kLeft;
  }
  if (src.is_lateral || src.sample.has_value()) {
    return false;
  }
  const bool has_using = !src.using_columns.empty();
  if (has_using && (!allow_using || src.join_type == JoinType::kCross)) {
    return false;
  }
  if (!allow_nested && (src.from_nested_join || !src.nested_sources.empty())) {
    return false;
  }
  const bool has_pred = src.join_condition != nullptr || has_using;
  if (!src.nested_sources.empty()) {
    return src.query == nullptr && src.table.empty() &&
           !src.vector_search.has_value() &&
           (src.join_type == JoinType::kInner ||
            src.join_type == JoinType::kCross ||
            ((src.join_type == JoinType::kLeft ||
              src.join_type == JoinType::kRight ||
              src.join_type == JoinType::kFull) &&
             has_pred));
  }
  if (src.vector_search.has_value()) {
    return src.join_type == JoinType::kInner ||
           src.join_type == JoinType::kCross ||
           ((src.join_type == JoinType::kLeft ||
             src.join_type == JoinType::kRight ||
             src.join_type == JoinType::kFull) &&
            has_pred);
  }
  if (src.query != nullptr && !allow_derived) {
    return false;
  }
  if (src.query == nullptr && src.table.empty()) {
    return false;
  }
  if (src.join_type == JoinType::kLeft || src.join_type == JoinType::kRight ||
      src.join_type == JoinType::kFull) {
    return has_pred;
  }
  return src.join_type == JoinType::kInner || src.join_type == JoinType::kCross;
}

template <class Fn>
Expression RewriteWindowChildren(const WindowFunctionCallExpression& orig,
                                 Fn&& fn, bool* ok) {
  auto copy = std::make_shared<WindowFunctionCallExpression>();
  copy->function = orig.function;
  copy->args = orig.args;
  copy->where_filter = orig.where_filter;
  copy->distinct = orig.distinct;
  copy->inner_order_by = orig.inner_order_by;
  copy->inner_limit = orig.inner_limit;
  copy->partition_by = orig.partition_by;
  copy->order_by = orig.order_by;
  copy->frame_unit = orig.frame_unit;
  copy->frame_start = orig.frame_start;
  copy->frame_end = orig.frame_end;
  copy->has_frame = orig.has_frame;
  copy->exclusion = orig.exclusion;
  copy->respect_nulls = orig.respect_nulls;
  copy->ignore_nulls = orig.ignore_nulls;
  auto rw = [&](Expression& e) {
    if (!*ok || !e) {
      return;
    }
    e = fn(e);
  };
  for (Expression& a : copy->args) {
    rw(a);
  }
  rw(copy->where_filter);
  for (WindowOrderTerm& t : copy->inner_order_by) {
    rw(t.expression);
  }
  for (Expression& p : copy->partition_by) {
    rw(p);
  }
  for (WindowOrderTerm& t : copy->order_by) {
    rw(t.expression);
  }
  rw(copy->frame_start.offset);
  rw(copy->frame_end.offset);
  return *ok ? Expression(std::move(copy)) : Expression{};
}

std::string CanonicalColKey(const ColumnName& cn) {
  return AsciiToLower(cn.schema) + '\0' + AsciiToLower(cn.name);
}

// In increasing strength: a comparison can use a proven scalar domain,
// while moving ON ahead of UNNEST requires unchanged stored inputs.
enum class DomainProof : uint8_t { kUnknown, kComparison, kStored };
using DomainProofs = std::vector<DomainProof>;

struct GwSourceSchema {
  std::string user_alias;
  std::string internal_alias;
  Schema schema;
  bool nullable_side{false};
  bool is_base_table{false};
  // Per-slot proofs forwarded by projections and grouping keys. Missing
  // entries (including all set-op, UNNEST and lateral outputs) are unknown.
  DomainProofs domains{};
  // When non-empty (LATERAL sources), column `ci` is exposed under the bare
  // synthetic name `bare_names[ci]` instead of `internal_alias.<name>`: a
  // lateral body is a correlated subtree, not a relation with its own alias.
  std::vector<std::string> bare_names{};
  // When non-empty (UNNEST sources whose internal_alias differs from
  // user_alias), column `ci` maps directly to `physical_names[ci]`.
  std::vector<ColumnName> physical_names{};
};

ColumnName SourceColumnName(const GwSourceSchema& src, size_t ci) {
  if (!src.bare_names.empty()) {
    return ColumnName("", src.bare_names[ci]);
  }
  if (!src.physical_names.empty()) {
    return src.physical_names[ci];
  }
  return ColumnName(src.internal_alias, src.schema.GetColumn(ci).Name().name);
}

struct UsingBindings {
  // Maps lowercase bare USING column name to its internal-aliased expression
  // (`l.k` for INNER/LEFT, `r.k` for RIGHT, `COALESCE(l.k, r.k)` for FULL).
  std::unordered_map<std::string, Expression> coalesced;
  // Maps lowercase "<using_alias>.<col>" from ISO SQL `USING (...) AS alias`
  // to its internal-aliased coalesced expression.
  std::unordered_map<std::string, Expression> qualified_coalesced;
  // Lowercase USING column names made ambiguous by a later non-USING source.
  std::unordered_set<std::string> ambiguous;
};

struct GwScopeFrame {
  std::vector<GwSourceSchema> sources;
  // Pre-aggregation FROM sources kept as a shadow frame so post-agg subqueries
  // reject non-grouped local columns instead of leaking to outer scopes (R7).
  std::vector<GwSourceSchema> shadow_sources;
  UsingBindings using_bindings{};
};

using OuterScopeFrames = std::vector<GwScopeFrame>;

Expression LookupUsingBinding(const UsingBindings* ub, const ColumnName& col,
                              bool* blocked_ambiguous = nullptr) {
  if (ub == nullptr || col.name.empty()) {
    return {};
  }
  if (!col.schema.empty()) {
    if (!ub->qualified_coalesced.empty()) {
      const std::string qk =
          AsciiToLower(col.schema) + "." + AsciiToLower(col.name);
      if (const auto it = ub->qualified_coalesced.find(qk);
          it != ub->qualified_coalesced.end()) {
        return it->second;
      }
    }
    return {};
  }
  const std::string low = AsciiToLower(col.name);
  if (ub->ambiguous.contains(low)) {
    if (blocked_ambiguous != nullptr) {
      *blocked_ambiguous = true;
    }
    return {};
  }
  if (const auto it = ub->coalesced.find(low); it != ub->coalesced.end()) {
    return it->second;
  }
  return {};
}

bool ResolveInSourceList(std::span<const GwSourceSchema> sources,
                         const ColumnName& col, ColumnName* out,
                         bool* ambiguous) {
  size_t matches = 0;
  ColumnName found;
  for (const GwSourceSchema& src : sources) {
    if (!col.schema.empty() && !IdentifierEquals(col.schema, src.user_alias)) {
      continue;
    }
    const int off = src.schema.Offset(ColumnName("", col.name));
    if (off >= 0) {
      found = SourceColumnName(src, static_cast<size_t>(off));
      ++matches;
    }
  }
  if (matches > 1) {
    *ambiguous = true;
    return false;
  }
  if (matches == 1) {
    *out = std::move(found);
    return true;
  }
  return false;
}

Expression ResolveInputColumnExpr(
    std::span<const GwSourceSchema> sources, const ColumnName& col,
    const OuterScopeFrames* outer_frames = nullptr,
    const std::unordered_set<std::string>* synth_cols = nullptr,
    bool* used_outer = nullptr, const UsingBindings* using_bindings = nullptr) {
  if (col.name.empty() || col.name == "*") {
    return {};
  }
  if (col.schema.empty() && synth_cols != nullptr &&
      synth_cols->contains(AsciiToLower(col.name))) {
    return ColumnValueExp(col);
  }
  bool using_ambig = false;
  if (Expression uexpr =
          LookupUsingBinding(using_bindings, col, &using_ambig)) {
    return uexpr;
  }
  if (using_ambig) {
    return {};
  }
  ColumnName out;
  bool ambiguous = false;
  if (ResolveInSourceList(sources, col, &out, &ambiguous)) {
    return ColumnValueExp(std::move(out));
  }
  if (ambiguous) {
    return {};
  }
  if (outer_frames != nullptr) {
    for (auto it = outer_frames->rbegin(); it != outer_frames->rend(); ++it) {
      bool outer_using_ambig = false;
      if (Expression ouexpr = LookupUsingBinding(&it->using_bindings, col,
                                                 &outer_using_ambig)) {
        if (used_outer != nullptr) {
          *used_outer = true;
        }
        return ouexpr;
      }
      if (outer_using_ambig) {
        return {};
      }
      if (ResolveInSourceList(it->sources, col, &out, &ambiguous)) {
        if (used_outer != nullptr) {
          *used_outer = true;
        }
        return ColumnValueExp(std::move(out));
      }
      if (ambiguous) {
        return {};
      }
      if (!it->shadow_sources.empty()) {
        ColumnName shadowed;
        bool shadow_ambig = false;
        if (ResolveInSourceList(it->shadow_sources, col, &shadowed,
                                &shadow_ambig) ||
            shadow_ambig) {
          return {};
        }
      }
    }
  }
  return {};
}

bool IsProvenAtMostOneRow(
    const normalize::LogicalNode& node) {  // NOLINT(misc-no-recursion)
  const auto& e = node.expr;
  switch (e.operation) {
    case cascades::LogicalOperator::kDummyScan:
      return true;
    case cascades::LogicalOperator::kAggregation:
      return e.grouping_sets.empty();
    case cascades::LogicalOperator::kLimit:
    case cascades::LogicalOperator::kTopN:
      if (e.limit_count.has_value() && *e.limit_count <= 1 && !e.with_ties) {
        return true;
      }
      return node.kids.size() == 1 && node.kids[0] &&
             IsProvenAtMostOneRow(*node.kids[0]);
    case cascades::LogicalOperator::kCteAnchor:
      return node.kids.size() == 2 && node.kids[1] &&
             IsProvenAtMostOneRow(*node.kids[1]);
    case cascades::LogicalOperator::kProjection:
    case cascades::LogicalOperator::kSelection:
    case cascades::LogicalOperator::kSort:
    case cascades::LogicalOperator::kDistinct:
    case cascades::LogicalOperator::kWindow:
      return node.kids.size() == 1 && node.kids[0] &&
             IsProvenAtMostOneRow(*node.kids[0]);
    default:
      return false;
  }
}

bool IsLikelyAtMostOneRowScalarQuery(const SelectStatement& q) {
  if (!q.UnionAll().empty()) {
    return false;
  }
  if (q.HasLimit() && q.Limit() <= 1 && !q.WithTies()) {
    return true;
  }
  if (!q.GroupBy().empty() || q.IsGroupByAll()) {
    return false;
  }
  return std::ranges::any_of(q.SelectList(),
                             [](const NamedExpression& ne) {
                               return ExprContainsAggregate(ne.expression);
                             }) ||
         ExprContainsAggregate(q.Having());
}

Expression QualifyInputExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::span<const GwSourceSchema> sources,
    bool allow_star, bool* ok, const OuterScopeFrames* outer_frames = nullptr,
    const std::unordered_set<std::string>* synth_cols = nullptr,
    bool* used_outer = nullptr, const UsingBindings* using_bindings = nullptr) {
  if (!*ok || !expr) {
    return expr;
  }
  const TypeTag tt = expr->Type();
  if (tt == TypeTag::kQueryExp || tt == TypeTag::kWindowFunctionExp ||
      tt == TypeTag::kAggregateExp) {
    *ok = false;
    return {};
  }
  if (tt == TypeTag::kColumnValue) {
    const ColumnName& cn = expr->AsColumnValue().GetColumnName();
    if (cn.name == "*") {
      if (!allow_star) {
        *ok = false;
        return {};
      }
      return expr;
    }
    Expression resolved = ResolveInputColumnExpr(
        sources, cn, outer_frames, synth_cols, used_outer, using_bindings);
    if (!resolved) {
      *ok = false;
      return {};
    }
    return resolved;
  }
  std::vector<Expression> kids = ExpressionChildren(expr);
  bool changed = false;
  for (Expression& k : kids) {
    Expression nk = QualifyInputExpr(k, sources, allow_star, ok, outer_frames,
                                     synth_cols, used_outer, using_bindings);
    if (!*ok) {
      return {};
    }
    if (nk != k) {
      k = std::move(nk);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(kids)) : expr;
}

bool IsValueTableCallId(ScalarFunctionId id) {
  switch (id) {
    case ScalarFunctionId::kInternalValueTableValue:
    case ScalarFunctionId::kInternalProtoNew:
    case ScalarFunctionId::kInternalValueTableProto:
    case ScalarFunctionId::kInternalValueTableProtoExisting:
      return true;
    default:
      return false;
  }
}

bool SelectHasValueTableCall(const SelectStatement& select) {
  return std::ranges::any_of(
      select.SelectList(), [](const NamedExpression& ne) {
        return ne.expression != nullptr &&
               select_rewrite_detail::AnyExpressionNode(
                   ne.expression,
                   [](const Expression& n) {
                     return n->Type() == TypeTag::kFunctionCallExp &&
                            IsValueTableCallId(
                                n->AsFunctionCallExpression().FuncId());
                   },
                   /*descend_query=*/false);
      });
}

// Mirrors the explicit branches of FunctionCallExpression's ResolveType
// (expression/function_call_expression.cpp), excluding dynamic field accessors
// and the default TT::kVarChar fallthrough (which mis-types e.g. DATE(...)).
bool HasTrustworthyCustomResolveType(ScalarFunctionId id,
                                     std::string_view func_name) {
  switch (id) {
    case ScalarFunctionId::kDiv:
    case ScalarFunctionId::kAbs:
    case ScalarFunctionId::kSign:
    case ScalarFunctionId::kRound:
    case ScalarFunctionId::kTrunc:
    case ScalarFunctionId::kTruncate:
    case ScalarFunctionId::kCeil:
    case ScalarFunctionId::kCeiling:
    case ScalarFunctionId::kFloor:
    case ScalarFunctionId::kSafeNegate:
    case ScalarFunctionId::kGreatest:
    case ScalarFunctionId::kLeast:
    case ScalarFunctionId::kSafeAdd:
    case ScalarFunctionId::kSafeSubtract:
    case ScalarFunctionId::kSafeMultiply:
    case ScalarFunctionId::kMod:
    case ScalarFunctionId::kSafeDivide:
    case ScalarFunctionId::kInternalQuantified:
    case ScalarFunctionId::kCoalesce:
    case ScalarFunctionId::kIfnull:
    case ScalarFunctionId::kNullif:
    case ScalarFunctionId::kIf:
    case ScalarFunctionId::kIferror:
    case ScalarFunctionId::kNulliferror:
    case ScalarFunctionId::kDateAdd:
    case ScalarFunctionId::kDateSub:
    case ScalarFunctionId::kAddMonths:
    case ScalarFunctionId::kDateTrunc:
    case ScalarFunctionId::kDateBucket:
    case ScalarFunctionId::kRegexpExtract:
    case ScalarFunctionId::kRegexpSubstr:
    case ScalarFunctionId::kRegexpReplace:
    case ScalarFunctionId::kReverse:
    case ScalarFunctionId::kRepeat:
    case ScalarFunctionId::kReplace:
    case ScalarFunctionId::kLpad:
    case ScalarFunctionId::kRpad:
    case ScalarFunctionId::kSubstr:
    case ScalarFunctionId::kSubstring:
    case ScalarFunctionId::kLeft:
    case ScalarFunctionId::kRight:
    case ScalarFunctionId::kTrim:
    case ScalarFunctionId::kLtrim:
    case ScalarFunctionId::kRtrim:
    case ScalarFunctionId::kUpper:
    case ScalarFunctionId::kLower:
    case ScalarFunctionId::kConcat:
      return true;
    default:
      return func_name.starts_with("unix_");
  }
}

// ScalarFunctionEntry::result_kind (expression/function_registry.hpp) defaults
// to ScalarResultKind::kVarChar when omitted, which mis-types non-string
// builtins such as DATE, PARSE_DATE, DATETIME_DIFF, MD5, BIT_CAST_TO_INT64,
// ARRAY_*, JSON_*, and COLLATE. Only functions guaranteed to yield plain
// STRING (never BYTES/JSON/DATE/INT64/ARRAY/STRUCT/collated) are trusted here.
bool IsGuaranteedStringScalarFunction(ScalarFunctionId id) {
  switch (id) {
    case ScalarFunctionId::kChr:
    case ScalarFunctionId::kCodePointsToString:
    case ScalarFunctionId::kCurrentUser:
    case ScalarFunctionId::kFormat:
    case ScalarFunctionId::kFormatDate:
    case ScalarFunctionId::kFormatDatetime:
    case ScalarFunctionId::kFormatTime:
    case ScalarFunctionId::kFormatTimestamp:
    case ScalarFunctionId::kGenerateUuid:
    case ScalarFunctionId::kInitcap:
    case ScalarFunctionId::kJsonExtractScalar:
    case ScalarFunctionId::kJsonType:
    case ScalarFunctionId::kJsonValue:
    case ScalarFunctionId::kLaxString:
    case ScalarFunctionId::kNormalize:
    case ScalarFunctionId::kNormalizeAndCasefold:
    case ScalarFunctionId::kSafeConvertBytesToString:
    case ScalarFunctionId::kSessionUser:
    case ScalarFunctionId::kSoundex:
    case ScalarFunctionId::kSplitSubstr:
    case ScalarFunctionId::kString:
    case ScalarFunctionId::kToBase32:
    case ScalarFunctionId::kToBase64:
    case ScalarFunctionId::kToHex:
    case ScalarFunctionId::kToJsonString:
    case ScalarFunctionId::kUser:
    case ScalarFunctionId::kUtf8Left:
    case ScalarFunctionId::kUtf8Right:
      return true;
    default:
      return false;
  }
}

bool HasUntrustedResolveType(const Expression& expr) {
  if (!expr) {
    return false;
  }
  return select_rewrite_detail::AnyExpressionNode(
      expr,
      [](const Expression& n) {
        const TypeTag nt = n->Type();
        if (nt == TypeTag::kCastExp) {
          return !Column::OfRuntimeSqlTypeName(
                      n->AsCastExpression().TargetTypeName())
                      .has_value();
        }
        if (nt != TypeTag::kFunctionCallExp) {
          return false;
        }
        const auto& fc = n->AsFunctionCallExpression();
        const ScalarFunctionId id = fc.FuncId();
        if (IsValueTableCallId(id) || id == ScalarFunctionId::kUnknown ||
            id == ScalarFunctionId::kGetField ||
            id == ScalarFunctionId::kInternalGetFieldSafe) {
          return true;
        }
        const ScalarResultKind sk = ScalarFunctionStaticResult(id);
        if (sk == ScalarResultKind::kVarChar) {
          return !IsGuaranteedStringScalarFunction(id);
        }
        return sk == ScalarResultKind::kCustom &&
               !HasTrustworthyCustomResolveType(id, fc.FuncName());
      },
      /*descend_query=*/false);
}

// Mirrors EnrichColumnFromExpr (query/sql_engine.cpp) for casts whose declared
// width/signedness/bool/numeric-kind metadata ProjectionPlan drops. Needed on
// root FROM-less SELECTs while SqlEngine's derived_plan_out early return
// (CTAS) skips EnrichColumnFromExpr.
bool SelectNeedsColumnEnrichment(const SelectStatement& select) {
  return std::ranges::any_of(
      select.SelectList(), [](const NamedExpression& ne) {
        const Expression& expr = ne.expression;
        if (!expr) {
          return false;
        }
        if (expr->Type() == TypeTag::kFunctionCallExp) {
          const ScalarFunctionId id = expr->AsFunctionCallExpression().FuncId();
          return id == ScalarFunctionId::kInternalCastVector ||
                 id == ScalarFunctionId::kInternalSafeCastVector;
        }
        if (expr->Type() != TypeTag::kCastExp) {
          return false;
        }
        const std::string target =
            AsciiToUpper(expr->AsCastExpression().TargetTypeName());
        return target == "INT8" || target == "TINYINT" || target == "INT16" ||
               target == "SMALLINT" || target == "INT32" || target == "UINT8" ||
               target == "UINT16" || target == "UINT32" || target == "UINT64" ||
               target == "BOOL" || target == "BOOLEAN" ||
               target == "BIGNUMERIC" || target == "NUMERIC";
      });
}

bool IsPlainScalarUnnestColumn(const Column& c) {
  if (c.HasNestedType() || c.IsVector()) {
    return false;
  }
  switch (c.Type()) {
    case ValueType::kInt64:
    case ValueType::kDouble:
    case ValueType::kVarChar:
    case ValueType::kDate:
    case ValueType::kBytes:
    case ValueType::kNumeric:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kTime:
    case ValueType::kInterval:
      return true;
    default:
      return false;
  }
}

std::optional<Column> ParseScalarUnnestTypeName(std::string_view type_name) {
  if (type_name.empty()) {
    return std::nullopt;
  }
  auto parsed = Column::OfRuntimeSqlTypeName(type_name);
  if (!parsed.has_value() || !IsPlainScalarUnnestColumn(*parsed)) {
    return std::nullopt;
  }
  return plan_ir::ColumnMeta::FromColumn(*parsed).ToColumn(ColumnName("", ""));
}

std::optional<Column> ColumnFromScalarRuntimeValue(const Value& v) {
  if (v.IsNull()) {
    return Column(ColumnName("", ""), ValueType::kNull);
  }
  if (v.IsArray() || v.type == ValueType::kStruct || v.IsVector()) {
    return std::nullopt;
  }
  if (v.type == ValueType::kVarChar) {
    const std::string_view s(v.value.varchar_value);
    // Match UnnestExecutor::IsStructUnnestValue's legacy `{...}` struct text
    // heuristic by failing closed when an untyped array holds brace-wrapped
    // strings.
    if (s.size() >= 2 && s.front() == '{' && s.back() == '}') {
      return std::nullopt;
    }
  }
  if (v.type == ValueType::kInt64 && v.IsUnsigned()) {
    return ParseScalarUnnestTypeName("UINT64");
  }
  Column col(ColumnName("", ""), v.type);
  return IsPlainScalarUnnestColumn(col) ? std::optional<Column>(std::move(col))
                                        : std::nullopt;
}

bool MergeScalarUnnestColumn(std::optional<Column>* acc, Column cand) {
  if (!acc->has_value()) {
    *acc = std::move(cand);
    return true;
  }
  if (cand.Type() == ValueType::kNull) {
    return true;
  }
  if ((*acc)->Type() == ValueType::kNull) {
    *acc = std::move(cand);
    return true;
  }
  return (*acc)->Projected({}) == cand.Projected({});
}

std::optional<Column> LookupScopeColumnDef(
    std::span<const GwSourceSchema> sources, const ColumnName& col,
    const OuterScopeFrames* outer_frames, const UsingBindings* using_bindings) {
  if (col.name.empty() || col.name == "*") {
    return std::nullopt;
  }
  bool using_ambig = false;
  if (LookupUsingBinding(using_bindings, col, &using_ambig) != nullptr ||
      using_ambig) {
    return std::nullopt;
  }
  auto find_in = [&](std::span<const GwSourceSchema> list,
                     bool* ambig) -> std::optional<Column> {
    size_t matches = 0;
    std::optional<Column> found;
    for (const GwSourceSchema& src : list) {
      if (!col.schema.empty() &&
          !IdentifierEquals(col.schema, src.user_alias)) {
        continue;
      }
      const int off = src.schema.Offset(ColumnName("", col.name));
      if (off >= 0) {
        found = src.schema.GetColumn(static_cast<size_t>(off));
        ++matches;
      }
    }
    if (matches > 1) {
      *ambig = true;
      return std::nullopt;
    }
    return found;
  };
  bool ambig = false;
  if (auto hit = find_in(sources, &ambig); hit.has_value()) {
    return hit;
  }
  if (ambig || outer_frames == nullptr) {
    return std::nullopt;
  }
  for (auto it = outer_frames->rbegin(); it != outer_frames->rend(); ++it) {
    if (LookupUsingBinding(&it->using_bindings, col, &using_ambig) != nullptr ||
        using_ambig) {
      return std::nullopt;
    }
    if (auto hit = find_in(it->sources, &ambig); hit.has_value()) {
      return hit;
    }
    if (ambig) {
      return std::nullopt;
    }
    bool shadow_ambig = false;
    if (find_in(it->shadow_sources, &shadow_ambig).has_value() ||
        shadow_ambig) {
      return std::nullopt;
    }
  }
  return std::nullopt;
}

// Inferred output types and collations are estimates, not guarantees about
// every value. Only catalog scans enforce the declared domain on write.
// QualifyInputExpr uses unique internal aliases, including in outer frames.
DomainProof InputDomain(const ColumnName& cn,
                        std::span<const GwSourceSchema> sources) {
  if (cn.schema.empty()) {
    return DomainProof::kUnknown;
  }
  const auto src =
      std::ranges::find(sources, cn.schema, &GwSourceSchema::internal_alias);
  if (src == sources.end()) {
    return DomainProof::kUnknown;
  }
  const int off = src->schema.Offset(ColumnName("", cn.name));
  if (off < 0) {
    return DomainProof::kUnknown;
  }
  if (src->is_base_table) {
    return DomainProof::kStored;
  }
  const auto slot = static_cast<size_t>(off);
  return slot < src->domains.size() ? src->domains[slot]
                                    : DomainProof::kUnknown;
}

bool ReadsProvenColumns(const Expression& qualified,
                        std::span<const GwSourceSchema> sources,
                        const OuterScopeFrames* outer_frames,
                        DomainProof required) {
  return std::ranges::all_of(
      qualified->TouchedColumns(), [&](const ColumnName& cn) {
        return InputDomain(cn, sources) >= required ||
               (outer_frames &&
                std::ranges::any_of(
                    *outer_frames, [&](const GwScopeFrame& frame) {
                      return InputDomain(cn, frame.sources) >= required;
                    }));
      });
}

Schema BuildUnnestProbeSchema(std::span<const GwSourceSchema> sources,
                              const OuterScopeFrames* outer_frames) {
  Schema out;
  auto append_src = [&](const GwSourceSchema& src) {
    std::vector<Column> qcols;
    qcols.reserve(src.schema.ColumnCount());
    for (size_t ci = 0; ci < src.schema.ColumnCount(); ++ci) {
      Column c = plan_ir::ColumnMeta::FromColumn(src.schema.GetColumn(ci))
                     .ToColumn(SourceColumnName(src, ci));
      qcols.push_back(std::move(c));
    }
    Schema part("", std::move(qcols));
    out = out.ColumnCount() == 0 ? std::move(part) : (out + part);
  };
  for (const GwSourceSchema& src : sources) {
    append_src(src);
  }
  if (outer_frames != nullptr) {
    for (const GwScopeFrame& frame : *outer_frames) {
      for (const GwSourceSchema& src : frame.sources) {
        append_src(src);
      }
    }
  }
  return out;
}

std::optional<Column> InferScalarExprColumn(
    const Expression& expr, std::span<const GwSourceSchema> sources,
    const OuterScopeFrames* outer_frames, const UsingBindings* using_bindings,
    std::optional<Schema>* probe_schema) {
  if (!expr) {
    return std::nullopt;
  }
  const TypeTag tt = expr->Type();
  if (tt == TypeTag::kConstantValue) {
    if (ContainsParameterSlot(expr)) {
      return std::nullopt;
    }
    return ColumnFromScalarRuntimeValue(expr->AsConstantValue().GetValue());
  }
  if (tt == TypeTag::kColumnValue) {
    const auto def =
        LookupScopeColumnDef(sources, expr->AsColumnValue().GetColumnName(),
                             outer_frames, using_bindings);
    if (!def.has_value()) {
      return std::nullopt;
    }
    if (def->Type() == ValueType::kNull) {
      return Column(ColumnName("", ""), ValueType::kNull);
    }
    return IsPlainScalarUnnestColumn(*def)
               ? std::optional<Column>(
                     plan_ir::ColumnMeta::FromColumn(*def).ToColumn(
                         ColumnName("", "")))
               : std::nullopt;
  }
  if (select_rewrite_detail::AnyExpressionNode(
          expr,
          [](const Expression& n) {
            const TypeTag nt = n->Type();
            if (nt == TypeTag::kQueryExp || nt == TypeTag::kAggregateExp ||
                nt == TypeTag::kWindowFunctionExp ||
                nt == TypeTag::kLambdaExp || nt == TypeTag::kArrayExp) {
              return true;
            }
            if (nt == TypeTag::kColumnValue &&
                n->AsColumnValue().GetColumnName().name == "*") {
              return true;
            }
            if (nt == TypeTag::kFunctionCallExp) {
              const std::string low =
                  AsciiToLower(n->AsFunctionCallExpression().FuncName());
              return low == "struct" || low.starts_with("__struct") ||
                     low.starts_with("__proto");
            }
            return false;
          },
          /*descend_query=*/false) ||
      HasUntrustedResolveType(expr)) {
    return std::nullopt;
  }
  bool ok = true;
  Expression q = QualifyInputExpr(expr, sources, /*allow_star=*/false, &ok,
                                  outer_frames, /*synth_cols=*/nullptr,
                                  /*used_outer=*/nullptr, using_bindings);
  if (!ok || !q) {
    return std::nullopt;
  }
  if (!probe_schema->has_value()) {
    *probe_schema = BuildUnnestProbeSchema(sources, outer_frames);
  }
  Plan probe = std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(**probe_schema, std::vector<Row>{}),
      std::vector<NamedExpression>{NamedExpression("e", std::move(q))});
  if (probe->GetSchema().ColumnCount() != 1) {
    return std::nullopt;
  }
  const Column& col = probe->GetSchema().GetColumn(0);
  if (col.Type() == ValueType::kNull) {
    return Column(ColumnName("", ""), ValueType::kNull);
  }
  return IsPlainScalarUnnestColumn(col)
             ? std::optional<Column>(
                   plan_ir::ColumnMeta::FromColumn(col).ToColumn(
                       ColumnName("", "")))
             : std::nullopt;
}

// Infers the single nullable scalar element column of an UNNEST array
// expression; returns std::nullopt for STRUCT/PROTO/nested-ARRAY/untyped or
// unknown-shape expressions so LowerSelectToLogicalNode fails closed.
std::optional<Column>
InferScalarUnnestElementColumn(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::span<const GwSourceSchema> sources,
    const OuterScopeFrames* outer_frames, const UsingBindings* using_bindings,
    std::optional<Schema>* probe_schema, size_t depth = 0) {
  constexpr size_t kMaxInferDepth = 16;
  constexpr size_t kMaxConstArrayInspect = 4096;
  if (!expr || depth > kMaxInferDepth) {
    return std::nullopt;
  }
  const TypeTag tt = expr->Type();
  if (tt == TypeTag::kConstantValue) {
    if (ContainsParameterSlot(expr)) {
      return std::nullopt;
    }
    const Value& v = expr->AsConstantValue().GetValue();
    if (v.IsNull()) {
      return Column(ColumnName("", ""), ValueType::kNull);
    }
    if (!v.IsArray()) {
      return std::nullopt;
    }
    if (!v.ArrayElementSqlType().empty()) {
      return ParseScalarUnnestTypeName(v.ArrayElementSqlType());
    }
    const auto& elems = v.ArrayElements();
    if (elems.size() > kMaxConstArrayInspect) {
      return std::nullopt;
    }
    std::optional<Column> acc;
    for (const Value& elem : elems) {
      auto ec = ColumnFromScalarRuntimeValue(elem);
      if (!ec.has_value() || !MergeScalarUnnestColumn(&acc, std::move(*ec))) {
        return std::nullopt;
      }
    }
    return acc.has_value() ? acc : Column(ColumnName("", ""), ValueType::kNull);
  }
  if (tt == TypeTag::kCastExp) {
    auto parsed =
        Column::OfRuntimeSqlTypeName(expr->AsCastExpression().TargetTypeName());
    if (!parsed.has_value() || parsed->Type() != ValueType::kArray ||
        !parsed->HasNestedType() || parsed->NestedColumns().size() != 1) {
      return std::nullopt;
    }
    const Column& elem = parsed->NestedColumns()[0];
    return IsPlainScalarUnnestColumn(elem)
               ? std::optional<Column>(
                     plan_ir::ColumnMeta::FromColumn(elem).ToColumn(
                         ColumnName("", "")))
               : std::nullopt;
  }
  if (tt == TypeTag::kArrayExp) {
    const auto& ae = expr->AsArrayExpression();
    if (!ae.ElementSqlType().empty()) {
      return ParseScalarUnnestTypeName(ae.ElementSqlType());
    }
    std::optional<Column> acc;
    for (const Expression& elem : ae.Elements()) {
      auto ec = InferScalarExprColumn(elem, sources, outer_frames,
                                      using_bindings, probe_schema);
      if (!ec.has_value() || !MergeScalarUnnestColumn(&acc, std::move(*ec))) {
        return std::nullopt;
      }
    }
    return acc.has_value() ? acc : Column(ColumnName("", ""), ValueType::kNull);
  }
  if (tt == TypeTag::kColumnValue) {
    const auto def =
        LookupScopeColumnDef(sources, expr->AsColumnValue().GetColumnName(),
                             outer_frames, using_bindings);
    if (!def.has_value() || def->Type() != ValueType::kArray ||
        !def->HasNestedType() || def->NestedColumns().size() != 1) {
      return std::nullopt;
    }
    const Column& elem = def->NestedColumns()[0];
    return IsPlainScalarUnnestColumn(elem)
               ? std::optional<Column>(
                     plan_ir::ColumnMeta::FromColumn(elem).ToColumn(
                         ColumnName("", "")))
               : std::nullopt;
  }
  if (tt == TypeTag::kCaseExp) {
    const auto& ce = expr->AsCaseExpression();
    std::optional<Column> acc;
    for (const auto& [cond, result] : ce.when_clauses_) {
      (void)cond;
      auto bc = InferScalarUnnestElementColumn(result, sources, outer_frames,
                                               using_bindings, probe_schema,
                                               depth + 1);
      if (!bc.has_value() || !MergeScalarUnnestColumn(&acc, std::move(*bc))) {
        return std::nullopt;
      }
    }
    if (ce.else_clause_ != nullptr) {
      auto ec = InferScalarUnnestElementColumn(ce.else_clause_, sources,
                                               outer_frames, using_bindings,
                                               probe_schema, depth + 1);
      if (!ec.has_value() || !MergeScalarUnnestColumn(&acc, std::move(*ec))) {
        return std::nullopt;
      }
    }
    return acc;
  }
  if (tt == TypeTag::kFunctionCallExp) {
    const auto& fc = expr->AsFunctionCallExpression();
    const std::string low = AsciiToLower(fc.FuncName());
    const auto& args = fc.Args();
    auto merge_args = [&](size_t start) -> std::optional<Column> {
      std::optional<Column> acc;
      for (size_t i = start; i < args.size(); ++i) {
        auto ac = InferScalarUnnestElementColumn(args[i], sources, outer_frames,
                                                 using_bindings, probe_schema,
                                                 depth + 1);
        if (!ac.has_value() || !MergeScalarUnnestColumn(&acc, std::move(*ac))) {
          return std::nullopt;
        }
      }
      return acc;
    };
    if (low == "if" && args.size() == 3) {
      return merge_args(1);
    }
    if ((low == "ifnull" && args.size() == 2) ||
        ((low == "coalesce" || low == "array_concat") && !args.empty())) {
      return merge_args(0);
    }
    if ((low == "array_reverse" && args.size() == 1) ||
        (low == "array_slice" && args.size() >= 2)) {
      return InferScalarUnnestElementColumn(args[0], sources, outer_frames,
                                            using_bindings, probe_schema,
                                            depth + 1);
    }
    if ((low == "generate_series" || low == "generate_array") &&
        args.size() >= 2 && args.size() <= 3) {
      bool has_double = false;
      bool has_non_null = false;
      for (const Expression& a : args) {
        auto ac = InferScalarExprColumn(a, sources, outer_frames,
                                        using_bindings, probe_schema);
        if (!ac.has_value()) {
          return std::nullopt;
        }
        if (ac->Type() == ValueType::kNull) {
          continue;
        }
        has_non_null = true;
        if (ac->Type() == ValueType::kDouble && low == "generate_array") {
          has_double = true;
        } else if (ac->Type() != ValueType::kInt64 || ac->IsUnsigned() ||
                   ac->IsBool()) {
          return std::nullopt;
        }
      }
      if (!has_non_null) {
        return std::nullopt;
      }
      return Column(ColumnName("", ""),
                    has_double ? ValueType::kDouble : ValueType::kInt64);
    }
    if (low == "generate_date_array" && args.size() >= 2) {
      return Column(ColumnName("", ""), ValueType::kDate);
    }
    if (low == "split" && args.size() >= 1) {
      auto ac = InferScalarExprColumn(args[0], sources, outer_frames,
                                      using_bindings, probe_schema);
      if (ac.has_value() && ac->Type() == ValueType::kVarChar) {
        return Column(ColumnName("", ""), ValueType::kVarChar);
      }
      return std::nullopt;
    }
  }
  return std::nullopt;
}

bool PureExistsProjection(const normalize::LogicalNode& node) {
  if (node.sample_barrier || node.kids.size() != 1) {
    return false;
  }
  if (node.expr.operation == LO::kDistinct) {
    return true;
  }
  if (node.expr.operation != LO::kProjection) {
    return false;
  }
  return std::ranges::all_of(
      node.expr.target_list, [](const NamedExpression& ne) {
        if (!ne.expression) {
          return false;
        }
        const TypeTag tt = ne.expression->Type();
        return (tt == TypeTag::kConstantValue &&
                dynamic_cast<const ParameterSlot*>(ne.expression.get()) ==
                    nullptr) ||
               tt == TypeTag::kColumnValue;
      });
}

// Stops at kAggregateExp because aggregate arguments bind to input FROM
// columns rather than SELECT-list aliases. Outside aggregates, bare aliases
// match legacy subst_having (query/sql_engine.cpp) precedence.
// With `keep_queries`, subqueries are kept verbatim (their bare names bind in
// their own scope or to outer FROM columns, never to SELECT-list aliases).
Expression ExpandBareAliases(  // NOLINT(misc-no-recursion)
    const Expression& expr,
    const std::unordered_map<std::string, Expression>& aliases, bool* ok,
    bool keep_queries = false) {
  if (!*ok || !expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    if (keep_queries) {
      return expr;
    }
    *ok = false;
    return {};
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    return expr;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp) {
    return RewriteWindowChildren(
        expr->AsWindowFunctionCallExpression(),
        [&](const Expression& sub) {
          return ExpandBareAliases(sub, aliases, ok, keep_queries);
        },
        ok);
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& cn = expr->AsColumnValue().GetColumnName();
    if (cn.schema.empty() && cn.name != "*") {
      if (const auto it = aliases.find(AsciiToLower(cn.name));
          it != aliases.end()) {
        return it->second;
      }
    }
    return expr;
  }
  std::vector<Expression> kids = ExpressionChildren(expr);
  bool changed = false;
  for (Expression& k : kids) {
    Expression nk = ExpandBareAliases(k, aliases, ok, keep_queries);
    if (!*ok) {
      return {};
    }
    if (nk != k) {
      k = std::move(nk);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(kids)) : expr;
}

}  // namespace

bool ShouldDeferGroupedWindowAstSplit(const SelectStatement& select) {
  if (!select.WithQueries().empty() || select.GroupBy().empty() ||
      select.Sources().empty() || !select.UnionAll().empty() ||
      select.GetSetOperationTree() != nullptr ||
      !select.GroupingSets().empty() || !select.GroupingSetKeys().empty() ||
      select.Qualify() != nullptr || select.HasDistinctOn() ||
      select.AsStruct() || select.IsGroupByAll() || select.Distinct()) {
    return false;
  }
  if (!std::ranges::all_of(select.GroupBy(), [](const Expression& k) {
        return k && k->Type() == TypeTag::kColumnValue;
      })) {
    return false;
  }
  if (!std::ranges::all_of(select.Sources(), [](const SelectSource& s) {
        return IsSupportedGwSource(s, /*allow_derived=*/false);
      })) {
    return false;
  }
  if (select_rewrite_detail::ContainsQueryExpression(select.WhereClause()) ||
      select_rewrite_detail::ContainsQueryExpression(select.Having())) {
    return false;
  }
  for (const NamedExpression& ne : select.SelectList()) {
    // Keep star_modifiers deferred here: TryOptimizeGroupedWindowSelect runs
    // with allow_star=false and sql_engine.cpp gates it on !has_star_modifiers
    // (TryOptimizeLogicalSelect lowers * EXCEPT/REPLACE earlier).
    if (!ne.expression || ne.star_modifiers != nullptr ||
        select_rewrite_detail::ContainsQueryExpression(ne.expression)) {
      return false;
    }
  }
  for (const SelectStatement::OrderByTerm& t : select.OrderBy()) {
    if (!t.expression ||
        select_rewrite_detail::ContainsQueryExpression(t.expression)) {
      return false;
    }
  }
  return true;
}

namespace {

struct VisibleCte {
  plan_ir::CteId id{plan_ir::kInvalidCteId};
  std::string name;
  Schema schema;
  DomainProofs domains;
  bool may_throw{false};
};

struct LowerSelectOptions {
  bool allow_with{false};
  bool allow_inline_derived{false};
  bool allow_star{false};
  bool allow_setop{false};
  bool allow_distinct_agg{false};
  bool allow_subquery{false};
  bool require_agg_and_window{false};
  bool is_root{false};
  bool compute_output_schema{false};
  bool in_setop_branch{false};
  const std::unordered_map<std::string, Plan>* derived_plans{nullptr};
  const OuterScopeFrames* outer_frames{nullptr};
};

struct LowerSelectState {
  LogicalPlanBuilder* builder{nullptr};
  TransactionContext* ctx{nullptr};
  const OptimizerOptions* opts{nullptr};
  std::unordered_set<std::string> used_internal_rels{};
  std::unordered_map<plan_ir::CteId, size_t> cte_ref_counts{};
  size_t rel_seq{0};
  size_t cte_seq{0};
  size_t sq_seq{0};

  std::string AllocateInternalRel(const std::string& preferred) {
    const std::string low = AsciiToLower(preferred);
    const bool reserved =
        low.find("$lq") != std::string::npos || low.starts_with("$cte_") ||
        low.starts_with("$sub_") || low.starts_with("$setop_");
    if (!reserved && used_internal_rels.insert(low).second) {
      return preferred;
    }
    while (true) {
      std::string cand = preferred + "$lq" + std::to_string(rel_seq++);
      if (used_internal_rels.insert(AsciiToLower(cand)).second) {
        return cand;
      }
    }
  }
};

// A quantified comparison can rely on a projected column's domain only
// when its provenance proves it. In particular, kNone on computed text
// can mean conflicting branches, not necessarily untagged text.
DomainProof ProjectedDomain(const Expression& projected,
                            std::span<const GwSourceSchema> sources,
                            std::span<const NamedExpression> aggregates) {
  if (select_rewrite_detail::IsNonParamConstant(projected) &&
      projected->AsConstantValue().GetValue().type != ValueType::kVarChar) {
    return DomainProof::kComparison;
  }
  if (!projected || projected->Type() != TypeTag::kColumnValue) {
    return DomainProof::kUnknown;
  }
  const auto& col = projected->AsColumnValue().GetColumnName();
  if (!col.schema.empty()) {
    return InputDomain(col, sources);
  }
  // Aggregate references have already been rewritten to bare internal names.
  const auto it =
      std::ranges::find(aggregates, col.name, &NamedExpression::name);
  if (it == aggregates.end()) {
    return DomainProof::kUnknown;
  }
  const auto& agg = it->expression->AsAggregateExpression();
  if (agg.GetType() == AggregationType::kCount &&
      (!agg.Child() || select_rewrite_detail::IsStarColumn(agg.Child()))) {
    return DomainProof::kComparison;
  }
  if ((agg.GetType() == AggregationType::kMin ||
       agg.GetType() == AggregationType::kMax) &&
      agg.Child() && agg.Child()->Type() == TypeTag::kColumnValue &&
      InputDomain(agg.Child()->AsColumnValue().GetColumnName(), sources) >=
          DomainProof::kComparison) {
    return DomainProof::kComparison;
  }
  return DomainProof::kUnknown;
}

struct LoweredSelect {
  LogicalNodePtr node;
  Schema output_schema;
  DomainProofs domains;
  std::vector<std::string> orig_out_names;
  std::vector<std::string> internal_vis_names;
  bool needs_trim{false};
  bool may_throw{false};
  bool pre_proj_may_throw{true};
  bool used_outer{false};
  Schema proj_input_schema;
};

bool HasUniqueNonEmptyNames(const std::vector<std::string>& names) {
  std::unordered_set<std::string> seen;
  seen.reserve(names.size());
  for (const std::string& nm : names) {
    if (nm.empty() || !seen.insert(AsciiToLower(nm)).second) {
      return false;
    }
  }
  return true;
}

LogicalNodePtr TrimLoweredSelectNode(LogicalPlanBuilder& builder,
                                     LoweredSelect* lowered,
                                     std::string tag_hint) {
  if (!lowered->needs_trim) {
    return std::move(lowered->node);
  }
  std::vector<NamedExpression> trim;
  trim.reserve(lowered->orig_out_names.size());
  for (size_t i = 0; i < lowered->orig_out_names.size(); ++i) {
    trim.emplace_back(
        lowered->orig_out_names[i],
        ColumnValueExp(ColumnName("", lowered->internal_vis_names[i])));
  }
  lowered->needs_trim = false;
  lowered->internal_vis_names = lowered->orig_out_names;
  return builder.Project(std::move(lowered->node), std::move(trim),
                         std::move(tag_hint));
}

Schema StripSchemaQualifiers(const Schema& raw,
                             const std::vector<std::string>& names,
                             const std::string& schema_name = {}) {
  std::vector<Column> cols;
  cols.reserve(names.size());
  for (size_t i = 0; i < names.size(); ++i) {
    cols.push_back(plan_ir::ColumnMeta::FromColumn(raw.GetColumn(i))
                       .ToColumn(ColumnName("", names[i])));
  }
  return Schema(schema_name, std::move(cols));
}

StatusOr<LoweredSelect> LowerSelectToLogicalNode(  // NOLINT(misc-no-recursion)
    const SelectStatement& select,
    const std::unordered_map<std::string, VisibleCte>& visible_ctes,
    const LowerSelectOptions& lopts, LowerSelectState* state, size_t depth) {
  constexpr size_t kMaxDepth = 16;
  if (depth > kMaxDepth) {
    return Status::kNotImplemented;
  }
  if (select.HasDistinctOn() || select.AsStruct() || select.IsGroupByAll() ||
      select.ForUpdate() || !select.GroupingSets().empty() ||
      !select.GroupingSetKeys().empty()) {
    return Status::kNotImplemented;
  }
  if (!lopts.allow_with && !select.WithQueries().empty()) {
    return Status::kNotImplemented;
  }
  if (select.WithQueries().size() > 32) {
    return Status::kNotImplemented;
  }
  if (select.HasLimit() && select.Limit() == 0 && !lopts.is_root) {
    return Status::kNotImplemented;
  }
  if (select.WithTies() &&
      (!select.HasLimit() || select.Limit() == 0 || select.OrderBy().empty())) {
    return Status::kNotImplemented;
  }

  LogicalPlanBuilder& builder = *state->builder;
  TransactionContext& ctx = *state->ctx;
  const OptimizerOptions& opts = *state->opts;

  struct PendingAnchor {
    plan_ir::CteId id;
    std::string name;
    LogicalNodePtr body;
    bool may_throw{false};
  };
  std::vector<PendingAnchor> local_anchors;
  std::unordered_map<std::string, VisibleCte> inner_ctes = visible_ctes;
  if (!select.WithQueries().empty()) {
    std::vector<std::string> ordered;
    std::unordered_set<std::string> seen;
    std::unordered_set<std::string> seen_lower;
    ordered.reserve(select.WithQueries().size());
    seen.reserve(select.WithQueries().size());
    seen_lower.reserve(select.WithQueries().size());
    for (const std::string& nm : select.WithQueryOrder()) {
      if (select.WithQueries().contains(nm) && seen.insert(nm).second) {
        if (!seen_lower.insert(AsciiToLower(nm)).second) {
          return Status::kNotImplemented;
        }
        ordered.push_back(nm);
      }
    }
    std::vector<std::string> extra;
    for (const auto& [nm, ptr] : select.WithQueries()) {
      (void)ptr;
      if (!seen.contains(nm)) {
        if (!seen_lower.insert(AsciiToLower(nm)).second) {
          return Status::kNotImplemented;
        }
        extra.push_back(nm);
      }
    }
    std::ranges::sort(extra);
    ordered.insert(ordered.end(), extra.begin(), extra.end());

    LowerSelectOptions cte_opts;
    cte_opts.allow_with = true;
    cte_opts.allow_inline_derived = lopts.allow_inline_derived;
    cte_opts.allow_star = lopts.allow_star;
    cte_opts.allow_setop = lopts.allow_setop;
    cte_opts.allow_distinct_agg = lopts.allow_distinct_agg;
    cte_opts.allow_subquery = lopts.allow_subquery;
    cte_opts.compute_output_schema = true;

    for (const std::string& nm : ordered) {
      const auto it = select.WithQueries().find(nm);
      if (it == select.WithQueries().end() || it->second == nullptr ||
          select.IsRecursiveWith(nm)) {
        return Status::kNotImplemented;
      }
      ASSIGN_OR_RETURN(LoweredSelect, lowered_cte,
                       LowerSelectToLogicalNode(*it->second, inner_ctes,
                                                cte_opts, state, depth + 1));
      if (!lowered_cte.node ||
          lowered_cte.output_schema.ColumnCount() !=
              lowered_cte.orig_out_names.size() ||
          lowered_cte.orig_out_names.empty() ||
          !HasUniqueNonEmptyNames(lowered_cte.orig_out_names)) {
        return Status::kNotImplemented;
      }
      for (const std::string& cn : lowered_cte.orig_out_names) {
        if (AsciiToLower(cn).starts_with("__gw_")) {
          return Status::kNotImplemented;
        }
      }
      LogicalNodePtr prod_body = TrimLoweredSelectNode(
          builder, &lowered_cte, "cte_trim_" + std::to_string(state->cte_seq));
      Schema bare_sc = StripSchemaQualifiers(lowered_cte.output_schema,
                                             lowered_cte.orig_out_names, nm);
      plan_ir::CteMeta meta;
      meta.name = nm;
      meta.output_schema = bare_sc;
      const plan_ir::CteId cid = builder.RegisterCte(std::move(meta));
      inner_ctes.insert_or_assign(
          AsciiToLower(nm),
          VisibleCte{.id = cid,
                     .name = nm,
                     .schema = std::move(bare_sc),
                     .domains = std::move(lowered_cte.domains),
                     .may_throw = lowered_cte.may_throw});
      local_anchors.push_back(
          PendingAnchor{.id = cid,
                        .name = nm,
                        .body = std::move(prod_body),
                        .may_throw = lowered_cte.may_throw});
      ++state->cte_seq;
    }
  }

  auto wrap_anchors = [&](LogicalNodePtr scope) {
    for (auto it = local_anchors.rbegin(); it != local_anchors.rend(); ++it) {
      if (it->may_throw && state->cte_ref_counts[it->id] >= 2U) {
        builder.SetCteMayThrowMustPreserve(it->id, true);
      }
      scope =
          builder.CteAnchor(it->id, it->name, std::move(it->body),
                            std::move(scope), "cte_" + std::to_string(it->id));
    }
    return scope;
  };

  const SetOperationTree* setop_tree = select.GetSetOperationTree().get();
  const bool has_setop = !select.UnionAll().empty() || setop_tree != nullptr;
  if (has_setop) {
    if (!lopts.allow_setop || select.UnionByName()) {
      return Status::kNotImplemented;
    }
    std::vector<const SelectStatement*> terms;
    std::vector<SelectStatement> owned_head;
    std::vector<SetOperationKind> pair_kinds;
    if (setop_tree != nullptr && setop_tree->disjoint_ordered_by_head) {
      return Status::kNotImplemented;
    }
    if (setop_tree != nullptr && setop_tree->grouped) {
      if (!setop_tree->first) {
        return Status::kNotImplemented;
      }
      terms.push_back(setop_tree->first.get());
      for (size_t i = 0; i < setop_tree->branches.size(); ++i) {
        if (!setop_tree->branches[i]) {
          return Status::kNotImplemented;
        }
        terms.push_back(setop_tree->branches[i].get());
        pair_kinds.push_back(i < setop_tree->kinds.size()
                                 ? setop_tree->kinds[i]
                                 : SetOperationKind::kUnionAll);
      }
    } else {
      owned_head.push_back(select);
      owned_head.back().ClearWithQueries();
      owned_head.back().ClearUnionAll();
      owned_head.back().SetOrderBy({});
      owned_head.back().SetLimit(std::nullopt);
      owned_head.back().SetOffset(0);
      owned_head.back().SetWithTies(false);
      terms.push_back(&owned_head.back());
      const auto& kinds = select.SetOperationKinds();
      for (size_t i = 0; i < select.UnionAll().size(); ++i) {
        if (!select.UnionAll()[i]) {
          return Status::kNotImplemented;
        }
        terms.push_back(select.UnionAll()[i].get());
        SetOperationKind k = select.UnionDistinct()
                                 ? SetOperationKind::kUnion
                                 : SetOperationKind::kUnionAll;
        if (i < kinds.size()) {
          k = kinds[i];
        }
        pair_kinds.push_back(k);
      }
    }
    if (terms.size() < 2 || pair_kinds.size() + 1 != terms.size()) {
      return Status::kNotImplemented;
    }
    if (lopts.is_root) {
      const auto has_enriched_fromless =
          [](auto&& self, const SelectStatement* stmt) -> bool {
        if (stmt == nullptr) {
          return false;
        }
        if (const SetOperationTree* t = stmt->GetSetOperationTree().get();
            t != nullptr && t->grouped) {
          if (self(self, t->first.get())) {
            return true;
          }
          for (const auto& br : t->branches) {
            if (self(self, br.get())) {
              return true;
            }
          }
          return false;
        }
        if (stmt->Sources().empty() && SelectNeedsColumnEnrichment(*stmt)) {
          return true;
        }
        for (const auto& br : stmt->UnionAll()) {
          if (self(self, br.get())) {
            return true;
          }
        }
        return false;
      };
      if (std::ranges::any_of(terms, [&](const SelectStatement* term) {
            return has_enriched_fromless(has_enriched_fromless, term);
          })) {
        return Status::kNotImplemented;
      }
    }
    bool all_union = true;
    for (size_t i = 0; i < pair_kinds.size(); ++i) {
      if (pair_kinds[i] != SetOperationKind::kUnionAll &&
          pair_kinds[i] != SetOperationKind::kUnion) {
        all_union = false;
      }
      const SetOperationMatch m =
          (setop_tree != nullptr && setop_tree->grouped &&
           i < setop_tree->matches.size())
              ? setop_tree->matches[i]
              : select.MatchFor(i);
      if (m.by_name || m.corresponding || !m.columns.empty()) {
        return Status::kNotImplemented;
      }
    }
    LowerSelectOptions br_opts;
    br_opts.allow_with = true;
    br_opts.allow_inline_derived = lopts.allow_inline_derived;
    br_opts.allow_star = lopts.allow_star;
    br_opts.allow_setop = true;
    br_opts.allow_distinct_agg = lopts.allow_distinct_agg;
    br_opts.allow_subquery = lopts.allow_subquery;
    br_opts.compute_output_schema = true;
    br_opts.in_setop_branch = true;

    std::vector<LoweredSelect> branches;
    branches.reserve(terms.size());
    bool any_may_throw = false;
    for (const SelectStatement* term : terms) {
      ASSIGN_OR_RETURN(LoweredSelect, br,
                       LowerSelectToLogicalNode(*term, inner_ctes, br_opts,
                                                state, depth + 1));
      if (!br.node || br.output_schema.ColumnCount() == 0) {
        return Status::kNotImplemented;
      }
      any_may_throw = any_may_throw || br.may_throw;
      branches.push_back(std::move(br));
    }
    std::vector<Column> merged_cols;
    merged_cols.reserve(branches[0].output_schema.ColumnCount());
    for (size_t ci = 0; ci < branches[0].output_schema.ColumnCount(); ++ci) {
      const Column& c = branches[0].output_schema.GetColumn(ci);
      if (c.Type() == ValueType::kNull) {
        if (!all_union) {
          return Status::kNotImplemented;
        }
        merged_cols.push_back(c);
      } else if (!IsCanonicalSetOpScalar(c)) {
        return Status::kNotImplemented;
      } else {
        merged_cols.push_back(c);
      }
    }
    for (size_t i = 1; i < branches.size(); ++i) {
      if (!MergeSetOpScalarDomain(&merged_cols, branches[i].output_schema,
                                  /*allow_null_branch=*/all_union)) {
        return Status::kNotImplemented;
      }
    }
    if (std::ranges::any_of(merged_cols, [](const Column& c) {
          return c.Type() == ValueType::kNull;
        })) {
      return Status::kNotImplemented;
    }
    Schema merged_sc(branches[0].output_schema.Name(), std::move(merged_cols));
    const Schema& first_sc = merged_sc;
    std::vector<NamedExpression> sort_keys;
    std::vector<bool> sort_asc;
    std::vector<std::optional<bool>> sort_nf;
    if (!select.OrderBy().empty()) {
      const size_t width = branches[0].orig_out_names.size();
      std::unordered_map<std::string, size_t> name_counts;
      for (const std::string& nm : branches[0].orig_out_names) {
        if (!nm.empty()) {
          ++name_counts[AsciiToLower(nm)];
        }
      }
      sort_keys.reserve(select.OrderBy().size());
      sort_asc.reserve(select.OrderBy().size());
      sort_nf.reserve(select.OrderBy().size());
      for (const SelectStatement::OrderByTerm& term : select.OrderBy()) {
        if (!term.expression) {
          return Status::kNotImplemented;
        }
        size_t slot = width;
        if (term.ordinal_resolved) {
          if (term.resolved_ordinal < 1 || term.resolved_ordinal > width) {
            return Status::kNotImplemented;
          }
          slot = term.resolved_ordinal - 1;
        } else if (term.expression->Type() == TypeTag::kConstantValue &&
                   dynamic_cast<const ParameterSlot*>(term.expression.get()) ==
                       nullptr &&
                   term.expression->AsConstantValue().GetValue().type ==
                       ValueType::kInt64 &&
                   !term.expression->AsConstantValue().GetValue().IsNull()) {
          const int64_t ord =
              term.expression->AsConstantValue().GetValue().value.int_value;
          if (ord < 1 || static_cast<size_t>(ord) > width) {
            return Status::kNotImplemented;
          }
          slot = static_cast<size_t>(ord - 1);
        } else if (term.expression->Type() == TypeTag::kColumnValue) {
          const ColumnName& cn =
              term.expression->AsColumnValue().GetColumnName();
          if (!cn.schema.empty() || cn.name.empty()) {
            return Status::kNotImplemented;
          }
          const int off = first_sc.Offset(ColumnName("", cn.name));
          if (off < 0) {
            return Status::kNotImplemented;
          }
          slot = static_cast<size_t>(off);
        } else {
          return Status::kNotImplemented;
        }
        const std::string& nm = branches[0].orig_out_names[slot];
        if (nm.empty() || name_counts[AsciiToLower(nm)] != 1 ||
            first_sc.Offset(ColumnName("", nm)) != static_cast<int>(slot)) {
          return Status::kNotImplemented;
        }
        sort_keys.emplace_back("", ColumnValueExp(ColumnName("", nm)));
        sort_asc.push_back(term.ascending);
        sort_nf.push_back(term.nulls_first);
      }
    }

    // INTERSECT binds tighter than UNION / EXCEPT (matching
    // ExecuteSetOperation). Contiguous UNION / UNION ALL / EXCEPT runs combine
    // into n-ary nodes once MergeSetOpScalarDomain proves a single static
    // canonical scalar domain (so (A - B) - C == A - (B U C)).
    std::vector<LogicalNodePtr> folded_nodes;
    std::vector<SetOperationKind> low_ops;
    folded_nodes.reserve(branches.size());
    low_ops.reserve(pair_kinds.size());
    folded_nodes.push_back(
        TrimLoweredSelectNode(builder, &branches[0], "setop0"));
    for (size_t i = 0; i < pair_kinds.size(); ++i) {
      const SetOperationKind kind = pair_kinds[i];
      LogicalNodePtr rhs = TrimLoweredSelectNode(
          builder, &branches[i + 1], "setop" + std::to_string(i + 1));
      if (kind == SetOperationKind::kIntersect ||
          kind == SetOperationKind::kIntersectAll) {
        std::vector<LogicalNodePtr> kids;
        kids.push_back(std::move(folded_nodes.back()));
        kids.push_back(std::move(rhs));
        folded_nodes.back() =
            builder.SetOp(kind, std::move(kids), SetOpTag(kind));
      } else {
        low_ops.push_back(kind);
        folded_nodes.push_back(std::move(rhs));
      }
    }
    LogicalNodePtr acc = std::move(folded_nodes[0]);
    for (size_t i = 1; i < folded_nodes.size();) {
      const SetOperationKind kind = low_ops[i - 1];
      std::vector<LogicalNodePtr> kids;
      kids.push_back(std::move(acc));
      if (kind == SetOperationKind::kUnionAll ||
          kind == SetOperationKind::kUnion ||
          kind == SetOperationKind::kExcept) {
        while (i < folded_nodes.size() && low_ops[i - 1] == kind) {
          kids.push_back(std::move(folded_nodes[i]));
          ++i;
        }
      } else {
        kids.push_back(std::move(folded_nodes[i]));
        ++i;
      }
      acc = builder.SetOp(kind, std::move(kids), SetOpTag(kind));
    }
    const bool use_topn =
        !sort_keys.empty() && select.HasLimit() && select.Limit() > 0;
    if (!sort_keys.empty()) {
      acc = use_topn ? builder.TopN(std::move(acc), std::move(sort_keys),
                                    std::move(sort_asc), std::move(sort_nf),
                                    select.Limit(), select.Offset(),
                                    select.WithTies(), "setop_topn")
                     : builder.Sort(std::move(acc), std::move(sort_keys),
                                    std::move(sort_asc), std::move(sort_nf),
                                    "setop_sort");
    }
    if (!use_topn &&
        ((select.HasLimit() && select.Limit() > 0) || select.Offset() > 0)) {
      acc = builder.Limit(std::move(acc),
                          select.HasLimit()
                              ? std::optional<size_t>(select.Limit())
                              : std::nullopt,
                          select.Offset(), "setop_limit");
    }
    LoweredSelect out;
    out.node = wrap_anchors(std::move(acc));
    out.output_schema = std::move(merged_sc);
    out.orig_out_names = std::move(branches[0].orig_out_names);
    out.internal_vis_names = out.orig_out_names;
    out.may_throw = any_may_throw;
    return out;
  }

  if (select.SelectList().empty()) {
    return Status::kNotImplemented;
  }
  if (SelectHasValueTableCall(select)) {
    return Status::kNotImplemented;
  }
  if (lopts.is_root && select.Sources().empty() &&
      (SelectNeedsColumnEnrichment(select) ||
       std::ranges::any_of(select.SelectList(), [](const NamedExpression& ne) {
         return HasUntrustedResolveType(ne.expression);
       }))) {
    return Status::kNotImplemented;
  }
  if (select.Having() && ExprContainsWindow(select.Having())) {
    return Status::kNotImplemented;
  }
  if (!select.IsGroupAll()) {
    for (const Expression& k : select.GroupBy()) {
      if (!k ||
          (k->Type() == TypeTag::kConstantValue && ContainsParameterSlot(k)) ||
          select_rewrite_detail::ContainsQueryExpression(k) ||
          ExprContainsAggregate(k) || ExprContainsWindow(k) ||
          ContainsVolatileCall(k)) {
        return Status::kNotImplemented;
      }
    }
  }

  struct PreparedGwSource {
    std::string alias;
    std::string lower_alias;
    std::vector<std::string> lower_aliases;
    JoinType join_type{JoinType::kInner};
    Expression qualified_on;
    LogicalNodePtr leaf;
    std::vector<PreparedGwSource> nested_prepared;
    bool lateral{false};
    bool is_unnest{false};
    bool unnest_left_outer{false};
    Expression unnest_expr;
    std::string unnest_alias;
    std::string unnest_offset_alias;
    Schema unnest_schema;
    bool nullable_side{false};
    std::shared_ptr<cascades::VectorSearchLogicalSpec> vector_search_spec;
    std::string vector_search_phys_table;
  };
  std::vector<GwSourceSchema> sources;
  std::vector<PreparedGwSource> prepared;
  sources.reserve(select.Sources().size());
  std::unordered_set<std::string> seen_aliases;
  bool has_outer_join = false;
  bool has_unnest_with_prior = false;
  bool has_lateral = false;
  bool may_throw = false;
  bool used_outer = false;
  bool ok = true;
  std::vector<Expression> on_subq_conjs;
  struct UsingExprPair {
    Expression user_expr;
    Expression internal_expr;
  };
  struct UsingSubtree {
    std::unordered_map<std::string, UsingExprPair> coalesced;
    std::unordered_map<std::string, UsingExprPair> qualified_coalesced;
    // Ordered columns for unqualified `*` (USING columns first, then remaining
    // left columns, then remaining right columns), using user-aliased
    // expressions so downstream rewriting resolves them like explicit items.
    std::vector<NamedExpression> star;
    std::unordered_set<std::string> ambiguous;
    size_t src_begin{0};
    size_t src_end{0};
  };
  bool has_using = false;
  auto has_duplicate_col_in_part = [&](const UsingSubtree& p,
                                       std::string_view ucol) -> bool {
    for (size_t k = p.src_begin; k < p.src_end; ++k) {
      size_t count = 0;
      for (size_t c = 0; c < sources[k].schema.ColumnCount(); ++c) {
        if (IdentifierEquals(sources[k].schema.GetColumn(c).Name().name,
                             ucol) &&
            ++count > 1) {
          return true;
        }
      }
    }
    return false;
  };
  auto find_in_using_part =
      [&](const UsingSubtree& p, std::string_view ucol,
          bool* ambiguous_out) -> std::optional<UsingExprPair> {
    const std::string key = AsciiToLower(ucol);
    if (p.ambiguous.contains(key)) {
      *ambiguous_out = true;
      return std::nullopt;
    }
    if (const auto it = p.coalesced.find(key); it != p.coalesced.end()) {
      return it->second;
    }
    size_t matches = 0;
    std::optional<UsingExprPair> found;
    for (size_t k = p.src_begin; k < p.src_end; ++k) {
      const GwSourceSchema& src = sources[k];
      for (size_t c = 0; c < src.schema.ColumnCount(); ++c) {
        const std::string& cn = src.schema.GetColumn(c).Name().name;
        if (IdentifierEquals(cn, ucol)) {
          found = UsingExprPair{
              .user_expr = ColumnValueExp(ColumnName(src.user_alias, cn)),
              .internal_expr = ColumnValueExp(SourceColumnName(src, c))};
          ++matches;
        }
      }
    }
    if (matches > 1) {
      *ambiguous_out = true;
      return std::nullopt;
    }
    return found;
  };
  auto part_has_using_col = [&](const UsingSubtree& p,
                                std::string_view ucol) -> bool {
    bool amb = false;
    return find_in_using_part(p, ucol, &amb).has_value() || amb;
  };
  auto build_active_using_bindings =
      [&](const UsingSubtree& acc_u,
          const std::unordered_map<std::string, std::unordered_set<size_t>>&
              key_srcs,
          const std::vector<UsingSubtree>& parts_u) -> UsingBindings {
    UsingBindings out;
    out.ambiguous = acc_u.ambiguous;
    for (const auto& [qk, pair] : acc_u.qualified_coalesced) {
      out.qualified_coalesced.emplace(qk, pair.internal_expr);
    }
    for (const UsingSubtree& p : parts_u) {
      out.ambiguous.insert(p.ambiguous.begin(), p.ambiguous.end());
      for (const auto& [qk, pair] : p.qualified_coalesced) {
        out.qualified_coalesced.emplace(qk, pair.internal_expr);
      }
    }
    for (const auto& [k, pair] : acc_u.coalesced) {
      if (out.ambiguous.contains(k)) {
        continue;
      }
      const auto kit = key_srcs.find(k);
      bool collides = false;
      for (size_t j = 0; j < parts_u.size(); ++j) {
        if ((kit == key_srcs.end() || !kit->second.contains(j)) &&
            part_has_using_col(parts_u[j], k)) {
          collides = true;
          break;
        }
      }
      if (collides) {
        out.ambiguous.insert(k);
      } else {
        out.coalesced.emplace(k, pair.internal_expr);
      }
    }
    return out;
  };
  auto prepare_on_condition =
      [&](const SelectSource& src, size_t si, size_t nested_depth,
          size_t list_src_begin,
          std::optional<size_t> list_last_right_or_full_src,
          const UsingBindings* on_using,
          Expression* out_qualified_on) -> Status {
    Expression on_cond = src.join_condition;
    if (on_cond != nullptr && src.join_type == JoinType::kInner &&
        nested_depth == 0 && lopts.allow_subquery &&
        select_rewrite_detail::ContainsQueryExpression(on_cond)) {
      // An INNER join's ON conjuncts filter like WHERE conjuncts as long as
      // no later RIGHT/FULL join can re-introduce the rows they reject, so
      // subquery conjuncts join the WHERE subquery (kApply) pipeline below.
      if (list_last_right_or_full_src.has_value() &&
          *list_last_right_or_full_src > si) {
        return Status::kNotImplemented;
      }
      std::vector<Expression> plain_on;
      std::vector<Expression> stack{on_cond};
      while (!stack.empty()) {
        Expression e = std::move(stack.back());
        stack.pop_back();
        if (e->Type() == TypeTag::kBinaryExp &&
            e->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
          stack.push_back(e->AsBinaryExpression().Right());
          stack.push_back(e->AsBinaryExpression().Left());
          continue;
        }
        if (select_rewrite_detail::ContainsQueryExpression(e)) {
          on_subq_conjs.push_back(std::move(e));
        } else {
          plain_on.push_back(std::move(e));
        }
      }
      on_cond.reset();
      for (Expression& p : plain_on) {
        on_cond = on_cond
                      ? BinaryExpressionExp(std::move(on_cond),
                                            BinaryOperation::kAnd, std::move(p))
                      : std::move(p);
      }
    }
    if (on_cond != nullptr) {
      if (src.join_type == JoinType::kLeft ||
          src.join_type == JoinType::kRight ||
          src.join_type == JoinType::kFull) {
        has_outer_join = true;
      }
      const std::span<const GwSourceSchema> scope_slice(
          sources.data() + list_src_begin, sources.size() - list_src_begin);
      Expression qualified =
          QualifyInputExpr(on_cond, scope_slice, /*allow_star=*/false, &ok,
                           /*outer_frames=*/nullptr, /*synth_cols=*/nullptr,
                           /*used_outer=*/nullptr, on_using);
      if (!ok || !qualified) {
        return Status::kNotImplemented;
      }
      *out_qualified_on = std::move(qualified);
    }
    return Status::kSuccess;
  };
  auto prepare_source_list =
      [&](auto&& self, const std::vector<SelectSource>& src_list,
          size_t nested_depth, std::vector<PreparedGwSource>* out_prepared,
          UsingSubtree* out_using) -> Status {
    if (nested_depth > kMaxDepth || src_list.empty()) {
      return Status::kNotImplemented;
    }
    out_prepared->reserve(src_list.size());
    const size_t list_src_begin = sources.size();
    // Block hoisting an INNER JOIN ON subquery past a later RIGHT/FULL join or
    // potentially-throwing LATERAL source (and only hoist at the top level).
    std::optional<size_t> list_last_right_or_full_src;
    if (nested_depth == 0) {
      for (size_t si = 0; si < src_list.size(); ++si) {
        const SelectSource& src = src_list[si];
        if (src.join_type == JoinType::kRight ||
            src.join_type == JoinType::kFull || src.is_lateral ||
            src.unnest != nullptr) {
          list_last_right_or_full_src = si;
        }
      }
    }
    std::vector<UsingSubtree> parts;
    parts.reserve(src_list.size());
    UsingSubtree acc_using;
    std::unordered_map<std::string, std::unordered_set<size_t>> key_sources;
    auto finalize_join_part = [&](const SelectSource& src, size_t si,
                                  UsingSubtree&& part,
                                  Expression* out_qualified_on) -> Status {
      if (si == 0) {
        if (!src.using_columns.empty()) {
          return Status::kNotImplemented;
        }
        acc_using = part;
        for (const auto& [k, _] : part.coalesced) {
          key_sources[k].insert(0);
        }
        parts.push_back(std::move(part));
        return Status::kSuccess;
      }
      if (!src.using_columns.empty()) {
        has_using = true;
        if (src.join_type == JoinType::kLeft ||
            src.join_type == JoinType::kRight ||
            src.join_type == JoinType::kFull) {
          has_outer_join = true;
        }
        std::unordered_set<std::string> seen_ucols;
        Expression new_cond;
        for (const std::string& ucol : src.using_columns) {
          const std::string key = AsciiToLower(ucol);
          if (!seen_ucols.insert(key).second) {
            return Status::kNotImplemented;
          }
          if (has_duplicate_col_in_part(part, ucol) ||
              std::ranges::any_of(parts, [&](const UsingSubtree& p) {
                return has_duplicate_col_in_part(p, ucol);
              })) {
            return StatusError(StatusCode::kAmbiguousQuery,
                               "ambiguous column " + ucol);
          }
          bool rhs_amb = false;
          const std::optional<UsingExprPair> rhs =
              find_in_using_part(part, ucol, &rhs_amb);
          if (rhs_amb) {
            return Status::kNotImplemented;
          }
          if (!rhs.has_value()) {
            return StatusError(StatusCode::kInvalidArgument,
                               "column " + ucol +
                                   " in USING clause not found on the right "
                                   "side of the join");
          }
          if (acc_using.ambiguous.contains(key)) {
            return Status::kNotImplemented;
          }
          std::optional<UsingExprPair> lhs;
          if (const auto it = acc_using.coalesced.find(key);
              it != acc_using.coalesced.end()) {
            const auto kit = key_sources.find(key);
            for (size_t j = 0; j < parts.size(); ++j) {
              if ((kit == key_sources.end() || !kit->second.contains(j)) &&
                  part_has_using_col(parts[j], ucol)) {
                return Status::kNotImplemented;
              }
            }
            lhs = it->second;
          } else {
            size_t lhs_matches = 0;
            size_t matched_j = 0;
            for (size_t j = 0; j < parts.size(); ++j) {
              bool amb = false;
              auto cand = find_in_using_part(parts[j], ucol, &amb);
              if (amb) {
                return Status::kNotImplemented;
              }
              if (cand.has_value()) {
                lhs = std::move(cand);
                matched_j = j;
                ++lhs_matches;
              }
            }
            if (lhs_matches > 1) {
              return Status::kNotImplemented;
            }
            if (lhs_matches == 1) {
              key_sources[key].insert(matched_j);
            }
          }
          if (!lhs.has_value()) {
            return StatusError(StatusCode::kInvalidArgument,
                               "column " + ucol +
                                   " in USING clause not found on the left "
                                   "side of the join");
          }
          key_sources[key].insert(si);
          Expression eq = BinaryExpressionExp(
              lhs->internal_expr, BinaryOperation::kEquals, rhs->internal_expr);
          new_cond = new_cond ? BinaryExpressionExp(std::move(new_cond),
                                                    BinaryOperation::kAnd,
                                                    std::move(eq))
                              : std::move(eq);
          UsingExprPair merged = *lhs;
          if (src.join_type == JoinType::kRight) {
            merged = *rhs;
          } else if (src.join_type == JoinType::kFull) {
            merged = UsingExprPair{
                .user_expr = FunctionCallExp("COALESCE",
                                             {lhs->user_expr, rhs->user_expr}),
                .internal_expr = FunctionCallExp(
                    "COALESCE", {lhs->internal_expr, rhs->internal_expr})};
          }
          if (!src.using_alias.empty()) {
            acc_using.qualified_coalesced.insert_or_assign(
                AsciiToLower(src.using_alias) + "." + key, merged);
          }
          acc_using.coalesced.insert_or_assign(key, std::move(merged));
        }
        auto take_star = [](std::vector<NamedExpression>* from,
                            std::string_view name) -> bool {
          const auto it =
              std::ranges::find_if(*from, [&](const NamedExpression& c) {
                return IdentifierEquals(c.name, name);
              });
          if (it == from->end()) {
            return false;
          }
          from->erase(it);
          return true;
        };
        std::vector<NamedExpression> rhs_star = part.star;
        std::vector<NamedExpression> merged_star;
        merged_star.reserve(acc_using.star.size() + rhs_star.size());
        for (const std::string& ucol : src.using_columns) {
          if (!take_star(&acc_using.star, ucol) ||
              !take_star(&rhs_star, ucol)) {
            return Status::kNotImplemented;
          }
          merged_star.emplace_back(
              ucol, acc_using.coalesced.at(AsciiToLower(ucol)).user_expr);
        }
        merged_star.insert(merged_star.end(),
                           std::make_move_iterator(acc_using.star.begin()),
                           std::make_move_iterator(acc_using.star.end()));
        merged_star.insert(merged_star.end(),
                           std::make_move_iterator(rhs_star.begin()),
                           std::make_move_iterator(rhs_star.end()));
        acc_using.star = std::move(merged_star);
        *out_qualified_on = std::move(new_cond);
        parts.push_back(std::move(part));
        return Status::kSuccess;
      }
      acc_using.star.insert(acc_using.star.end(), part.star.begin(),
                            part.star.end());
      for (const auto& [k, pair] : part.coalesced) {
        if (!acc_using.coalesced.contains(k)) {
          acc_using.coalesced.emplace(k, pair);
          key_sources[k].insert(si);
        }
      }
      for (const auto& [qk, pair] : part.qualified_coalesced) {
        acc_using.qualified_coalesced.insert_or_assign(qk, pair);
      }
      parts.push_back(std::move(part));
      const UsingBindings on_using =
          build_active_using_bindings(acc_using, key_sources, parts);
      const UsingBindings* on_using_ptr =
          (on_using.coalesced.empty() && on_using.ambiguous.empty())
              ? nullptr
              : &on_using;
      return prepare_on_condition(src, si, nested_depth, list_src_begin,
                                  list_last_right_or_full_src, on_using_ptr,
                                  out_qualified_on);
    };
    for (size_t si = 0; si < src_list.size(); ++si) {
      const SelectSource& src = src_list[si];
      if (!src.nested_sources.empty()) {
        if (!IsSupportedGwSource(src, /*allow_derived=*/true,
                                 /*allow_nested=*/true,
                                 /*allow_using=*/true) ||
            (si == 0 &&
             (src.join_condition != nullptr || !src.using_columns.empty()))) {
          return Status::kNotImplemented;
        }
        const size_t part_src_begin = sources.size();
        std::vector<PreparedGwSource> child_prepared;
        UsingSubtree child_using;
        RETURN_IF_FAIL(self(self, src.nested_sources, nested_depth + 1,
                            &child_prepared, &child_using));
        const size_t part_src_end = sources.size();
        if (src.join_type == JoinType::kRight ||
            src.join_type == JoinType::kFull) {
          for (size_t k = list_src_begin; k < part_src_begin; ++k) {
            sources[k].nullable_side = true;
          }
        }
        if (src.join_type == JoinType::kLeft ||
            src.join_type == JoinType::kFull) {
          for (size_t k = part_src_begin; k < part_src_end; ++k) {
            sources[k].nullable_side = true;
          }
        }
        std::vector<std::string> sub_aliases;
        sub_aliases.reserve(part_src_end - part_src_begin);
        for (size_t k = part_src_begin; k < part_src_end; ++k) {
          sub_aliases.push_back(AsciiToLower(sources[k].internal_alias));
        }
        Expression qualified_on;
        RETURN_IF_FAIL(
            finalize_join_part(src, si, std::move(child_using), &qualified_on));
        PreparedGwSource nested_ps;
        nested_ps.lower_aliases = std::move(sub_aliases);
        nested_ps.join_type = src.join_type;
        nested_ps.qualified_on = std::move(qualified_on);
        nested_ps.nested_prepared = std::move(child_prepared);
        nested_ps.nullable_side = src.join_type == JoinType::kLeft ||
                                  src.join_type == JoinType::kFull;
        out_prepared->push_back(std::move(nested_ps));
        continue;
      }
      const bool is_unnest = nested_depth == 0 && src.unnest != nullptr &&
                             lopts.derived_plans == nullptr;
      if (is_unnest) {
        if (!IsSupportedGwSource(src, /*allow_derived=*/true,
                                 /*allow_nested=*/true, /*allow_using=*/true,
                                 /*allow_unnest=*/true) ||
            (si == 0 && src.join_condition != nullptr) ||
            select_rewrite_detail::ContainsQueryExpression(src.unnest) ||
            select_rewrite_detail::ContainsQueryExpression(
                src.join_condition)) {
          return Status::kNotImplemented;
        }
        const std::string alias = src.alias.empty() ? "unnest" : src.alias;
        const std::string lower_alias = AsciiToLower(alias);
        if (lower_alias.starts_with("__gw_") ||
            !seen_aliases.insert(lower_alias).second) {
          return Status::kNotImplemented;
        }
        if (!src.offset_alias.empty()) {
          const std::string low_off = AsciiToLower(src.offset_alias);
          if (low_off == lower_alias || low_off.starts_with("__gw_")) {
            return Status::kNotImplemented;
          }
        }
        const UsingBindings prior_using =
            build_active_using_bindings(acc_using, key_sources, parts);
        const UsingBindings* prior_using_ptr =
            (prior_using.coalesced.empty() && prior_using.ambiguous.empty())
                ? nullptr
                : &prior_using;
        std::optional<Schema> probe_schema;
        auto elem_col = InferScalarUnnestElementColumn(
            src.unnest, sources, lopts.outer_frames, prior_using_ptr,
            &probe_schema);
        if (!elem_col.has_value()) {
          return Status::kNotImplemented;
        }
        Expression qualified_unnest = QualifyInputExpr(
            src.unnest, sources, /*allow_star=*/false, &ok, lopts.outer_frames,
            /*synth_cols=*/nullptr, &used_outer, prior_using_ptr);
        if (!ok || !qualified_unnest) {
          return Status::kNotImplemented;
        }
        const bool left_outer = src.join_type == JoinType::kLeft;
        Expression raw_on = src.join_condition;
        if (left_outer && raw_on != nullptr) {
          if (select_rewrite_detail::IsNonParamConstant(raw_on) &&
              raw_on->AsConstantValue().GetValue().Truthy()) {
            raw_on.reset();
          } else {
            // Only an outer-only LEFT JOIN UNNEST ... ON predicate can be
            // folded into CASE WHEN on THEN arr ELSE NULL END; an ON predicate
            // referencing the unnest element/offset fails closed to
            // ExecuteUnnestSelect's kApply lowering.
            const bool refs_unnest = std::ranges::any_of(
                raw_on->TouchedColumns(), [&](const ColumnName& cn) {
                  if (cn.name == "*" || IdentifierEquals(cn.name, alias) ||
                      (!cn.schema.empty() &&
                       IdentifierEquals(cn.schema, alias))) {
                    return true;
                  }
                  return !src.offset_alias.empty() &&
                         IdentifierEquals(cn.name, src.offset_alias);
                });
            if (refs_unnest) {
              return Status::kNotImplemented;
            }
            Expression q_outer_on = QualifyInputExpr(
                raw_on, sources, /*allow_star=*/false, &ok, lopts.outer_frames,
                /*synth_cols=*/nullptr, &used_outer, prior_using_ptr);
            if (!ok || !q_outer_on) {
              return Status::kNotImplemented;
            }
            // CASE evaluates ON once before the array (even for empty
            // arrays), and skips the array on FALSE/NULL. Otherwise keep
            // Apply's array-first, per-element evaluation.
            if (!probe_schema) {
              probe_schema =
                  BuildUnnestProbeSchema(sources, lopts.outer_frames);
            }
            if (ContainsVolatileCall(q_outer_on) ||
                ContainsVolatileCall(qualified_unnest) ||
                !ReadsProvenColumns(q_outer_on, sources, lopts.outer_frames,
                                    DomainProof::kStored) ||
                !ReadsProvenColumns(qualified_unnest, sources,
                                    lopts.outer_frames, DomainProof::kStored) ||
                !SafeToReduceEvaluationCountWithSchema(q_outer_on,
                                                       *probe_schema) ||
                !SafeToReduceEvaluationCountWithSchema(qualified_unnest,
                                                       *probe_schema)) {
              return Status::kNotImplemented;
            }
            qualified_unnest = Expression(std::make_shared<CaseExpression>(
                std::vector<std::pair<Expression, Expression>>{
                    {std::move(q_outer_on), std::move(qualified_unnest)}},
                ConstantValueExp(Value())));
            raw_on.reset();
          }
        }
        const std::string internal_alias = state->AllocateInternalRel(alias);
        if (!sources.empty()) {
          has_unnest_with_prior = true;
        }
        if (left_outer) {
          has_outer_join = true;
        }
        std::vector<Column> user_cols;
        std::vector<Column> sec_cols;
        std::vector<ColumnName> phys_names;
        user_cols.push_back(plan_ir::ColumnMeta::FromColumn(*elem_col).ToColumn(
            ColumnName("", alias)));
        sec_cols.push_back(plan_ir::ColumnMeta::FromColumn(*elem_col).ToColumn(
            ColumnName(internal_alias, internal_alias)));
        if (internal_alias != alias) {
          phys_names.emplace_back(internal_alias, internal_alias);
        }
        if (!src.offset_alias.empty()) {
          user_cols.emplace_back(ColumnName("", src.offset_alias),
                                 ValueType::kInt64);
          sec_cols.emplace_back(ColumnName(internal_alias, src.offset_alias),
                                ValueType::kInt64);
          if (internal_alias != alias) {
            phys_names.emplace_back(internal_alias, src.offset_alias);
          }
        }
        const size_t leaf_idx = sources.size();
        sources.push_back(
            GwSourceSchema{.user_alias = alias,
                           .internal_alias = internal_alias,
                           .schema = Schema(alias, user_cols),
                           .nullable_side = left_outer,
                           .bare_names = {},
                           .physical_names = std::move(phys_names)});
        UsingSubtree leaf_using;
        leaf_using.src_begin = leaf_idx;
        leaf_using.src_end = leaf_idx + 1;
        for (const Column& c : user_cols) {
          leaf_using.star.emplace_back(
              c.Name().name, ColumnValueExp(ColumnName(alias, c.Name().name)));
        }
        SelectSource eff_src = src;
        eff_src.join_condition = std::move(raw_on);
        Expression qualified_on;
        RETURN_IF_FAIL(finalize_join_part(eff_src, si, std::move(leaf_using),
                                          &qualified_on));
        const std::string lower_internal = AsciiToLower(internal_alias);
        PreparedGwSource unnest_ps;
        unnest_ps.alias = internal_alias;
        unnest_ps.lower_alias = lower_internal;
        unnest_ps.lower_aliases = {lower_internal};
        unnest_ps.join_type = src.join_type;
        unnest_ps.qualified_on = std::move(qualified_on);
        unnest_ps.is_unnest = true;
        unnest_ps.unnest_left_outer = left_outer;
        unnest_ps.unnest_expr = std::move(qualified_unnest);
        unnest_ps.unnest_alias = internal_alias;
        unnest_ps.unnest_offset_alias = src.offset_alias;
        unnest_ps.unnest_schema = Schema(internal_alias, std::move(sec_cols));
        unnest_ps.nullable_side = left_outer;
        out_prepared->push_back(std::move(unnest_ps));
        continue;
      }
      // A LATERAL derived table (explicit, or a derived table the frontend
      // flagged because it references enclosing columns) lowers to a correlated
      // subtree: at position 0 it only sees enclosing scopes, otherwise it is
      // joined through a kApply (INNER / LEFT) that decorrelate.cpp unnests.
      const bool lateral = nested_depth == 0 && src.is_lateral &&
                           src.query != nullptr && lopts.allow_subquery &&
                           lopts.derived_plans == nullptr;
      if (lateral) {
        has_lateral = true;
        SelectSource as_derived = src;
        as_derived.is_lateral = false;
        if (!IsSupportedGwSource(as_derived, /*allow_derived=*/true,
                                 /*allow_nested=*/true,
                                 /*allow_using=*/true) ||
            src.join_type == JoinType::kRight ||
            src.join_type == JoinType::kFull ||
            relational_detail::StatementContainsVolatileFunction(*src.query)) {
          return Status::kNotImplemented;
        }
      } else if (!IsSupportedGwSource(src, /*allow_derived=*/true,
                                      /*allow_nested=*/true,
                                      /*allow_using=*/true)) {
        return Status::kNotImplemented;
      }
      std::string alias = select_rewrite_detail::SourceEffectiveName(src);
      if (alias.empty() && src.query != nullptr) {
        alias = "$derived_" + std::to_string(state->cte_seq++);
      }
      const std::string lower_alias = AsciiToLower(alias);
      if (alias.empty() || !seen_aliases.insert(lower_alias).second) {
        return Status::kNotImplemented;
      }
      if (si == 0 && src.join_condition != nullptr) {
        return Status::kNotImplemented;
      }
      const std::string internal_alias = state->AllocateInternalRel(alias);
      LogicalNodePtr leaf;
      Schema leaf_schema;
      DomainProofs domains;
      std::vector<std::string> bare_names;
      std::shared_ptr<cascades::VectorSearchLogicalSpec> prepared_vs_spec;
      std::string prepared_vs_phys;
      if (lateral) {
        OuterScopeFrames lateral_frames;
        if (lopts.outer_frames != nullptr) {
          lateral_frames = *lopts.outer_frames;
        }
        if (!sources.empty()) {
          lateral_frames.push_back(GwScopeFrame{
              .sources = sources,
              .shadow_sources = {},
              .using_bindings =
                  build_active_using_bindings(acc_using, key_sources, parts)});
        }
        LowerSelectOptions lat_opts;
        lat_opts.allow_with = true;
        lat_opts.allow_inline_derived = true;
        lat_opts.allow_star = lopts.allow_star;
        lat_opts.allow_setop = lopts.allow_setop;
        lat_opts.allow_distinct_agg = lopts.allow_distinct_agg;
        lat_opts.allow_subquery = true;
        lat_opts.compute_output_schema = true;
        lat_opts.outer_frames =
            lateral_frames.empty() ? nullptr : &lateral_frames;
        ASSIGN_OR_RETURN(LoweredSelect, sub,
                         LowerSelectToLogicalNode(*src.query, inner_ctes,
                                                  lat_opts, state, depth + 1));
        if (!sub.node ||
            sub.output_schema.ColumnCount() != sub.orig_out_names.size() ||
            sub.orig_out_names.empty() ||
            !HasUniqueNonEmptyNames(sub.orig_out_names)) {
          return Status::kNotImplemented;
        }
        may_throw = may_throw || sub.may_throw;
        used_outer = used_outer || sub.used_outer;
        const std::string lat_tag = std::to_string(state->sq_seq++);
        LogicalNodePtr body =
            TrimLoweredSelectNode(builder, &sub, "lateral_trim_" + lat_tag);
        std::vector<NamedExpression> rename;
        rename.reserve(sub.orig_out_names.size());
        bare_names.reserve(sub.orig_out_names.size());
        for (size_t j = 0; j < sub.orig_out_names.size(); ++j) {
          bare_names.push_back("__lat" + lat_tag + "_" + std::to_string(j));
          rename.emplace_back(
              bare_names.back(),
              ColumnValueExp(ColumnName("", sub.orig_out_names[j])));
        }
        leaf_schema =
            StripSchemaQualifiers(sub.output_schema, sub.orig_out_names, alias);
        leaf = builder.Project(std::move(body), std::move(rename),
                               "lateral_" + lat_tag);
      } else if (src.query != nullptr) {
        if (lopts.derived_plans != nullptr) {
          const auto dit = lopts.derived_plans->find(alias);
          if (internal_alias != alias || dit == lopts.derived_plans->end() ||
              dit->second == nullptr ||
              dit->second->GetSchema().ColumnCount() == 0) {
            return Status::kNotImplemented;
          }
          Plan dp = dit->second;
          leaf_schema = dp->GetSchema();
          leaf = builder.Derived(internal_alias, std::move(dp));
        } else if (lopts.allow_inline_derived) {
          LowerSelectOptions sub_opts;
          sub_opts.allow_with = true;
          sub_opts.allow_inline_derived = true;
          sub_opts.allow_star = lopts.allow_star;
          sub_opts.allow_setop = lopts.allow_setop;
          sub_opts.allow_distinct_agg = lopts.allow_distinct_agg;
          sub_opts.allow_subquery = lopts.allow_subquery;
          sub_opts.compute_output_schema = true;
          ASSIGN_OR_RETURN(
              LoweredSelect, sub,
              LowerSelectToLogicalNode(*src.query, inner_ctes, sub_opts, state,
                                       depth + 1));
          if (!sub.node ||
              sub.output_schema.ColumnCount() != sub.orig_out_names.size() ||
              sub.orig_out_names.empty() ||
              !HasUniqueNonEmptyNames(sub.orig_out_names)) {
            return Status::kNotImplemented;
          }
          for (const std::string& cn : sub.orig_out_names) {
            if (AsciiToLower(cn).starts_with("__gw_")) {
              return Status::kNotImplemented;
            }
          }
          LogicalNodePtr sub_body = TrimLoweredSelectNode(
              builder, &sub, "sub_trim_" + std::to_string(state->cte_seq));
          leaf_schema = StripSchemaQualifiers(sub.output_schema,
                                              sub.orig_out_names, alias);
          domains = std::move(sub.domains);
          const std::string sub_name =
              "$sub_" + std::to_string(state->cte_seq++) + "_" + alias;
          plan_ir::CteMeta meta;
          meta.name = sub_name;
          meta.output_schema = leaf_schema;
          const plan_ir::CteId sid = builder.RegisterCte(std::move(meta));
          ++state->cte_ref_counts[sid];
          may_throw = may_throw || sub.may_throw;
          local_anchors.push_back(PendingAnchor{.id = sid,
                                                .name = sub_name,
                                                .body = std::move(sub_body),
                                                .may_throw = sub.may_throw});
          leaf = builder.CteConsumer(sid, sub_name, internal_alias,
                                     "sub_" + std::to_string(sid));
        } else {
          return Status::kNotImplemented;
        }
      } else if (src.vector_search.has_value()) {
        const VectorSearchSpec& spec = *src.vector_search;
        ASSIGN_OR_RETURN(std::shared_ptr<Table>, tbl_ptr,
                         ctx.GetTable(spec.table));
        const Table& tbl = *tbl_ptr;
        const Schema& base_sc = tbl.GetSchema();
        std::optional<size_t> col_idx;
        for (size_t ci = 0; ci < base_sc.ColumnCount(); ++ci) {
          if (IdentifierEquals(base_sc.GetColumn(ci).Name().name,
                               spec.column)) {
            col_idx = ci;
            break;
          }
        }
        if (!col_idx.has_value()) {
          return StatusError(StatusCode::kNotExists,
                             "VECTOR_SEARCH: column not found: " + spec.column);
        }
        const Column& vec_col = base_sc.GetColumn(*col_idx);
        if (!vec_col.IsVector()) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "VECTOR_SEARCH: column is not VECTOR: " + spec.column);
        }
        std::string index_name = spec.index_name;
        if (index_name.empty()) {
          const auto* found = tbl.FindVectorIndexForColumn(*col_idx);
          if (found == nullptr) {
            return StatusError(StatusCode::kNotExists,
                               "VECTOR_SEARCH: no vector index found on " +
                                   spec.table + "(" + spec.column + ")");
          }
          index_name = found->sc.name_;
        } else {
          const auto* found = tbl.FindVectorIndex(index_name);
          if (found == nullptr) {
            return StatusError(
                StatusCode::kNotExists,
                "VECTOR_SEARCH: vector index not found: " + index_name);
          }
          if (found->sc.key_.size() != 1 ||
              found->sc.key_[0] != static_cast<slot_t>(*col_idx)) {
            return StatusError(StatusCode::kInvalidArgument,
                               "VECTOR_SEARCH: vector index " + index_name +
                                   " does not index column " + spec.column);
          }
        }
        auto eval_vs_const = [&](const Expression& e,
                                 const char* label) -> StatusOr<Value> {
          try {
            return e->Evaluate(Row{}, Schema("", {}));
          } catch (const std::exception& ex) {
            return StatusError(
                StatusCode::kInvalidArgument,
                std::string("VECTOR_SEARCH ") + label + " error: " + ex.what());
          }
        };
        ASSIGN_OR_RETURN(Value, q_val, eval_vs_const(spec.query, "query"));
        if (q_val.IsNull() || !q_val.IsVector()) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "VECTOR_SEARCH query must evaluate to a non-NULL VECTOR");
        }
        uint16_t q_dim = 0;
        RETURN_IF_FAIL(PeekVectorDimension(q_val.value.varchar_value, &q_dim));
        if (q_dim != vec_col.VectorDimension()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "VECTOR_SEARCH query dimension mismatch");
        }
        auto eval_vs_int = [&](const Expression& e, const char* label,
                               int64_t min_val,
                               const char* msg) -> StatusOr<size_t> {
          ASSIGN_OR_RETURN(Value, v, eval_vs_const(e, label));
          if (v.IsNull() || v.type != ValueType::kInt64 ||
              v.value.int_value < min_val) {
            return StatusError(StatusCode::kInvalidArgument, msg);
          }
          return static_cast<size_t>(v.value.int_value);
        };
        ASSIGN_OR_RETURN(
            size_t, top_k,
            eval_vs_int(spec.top_k, "top_k", 1,
                        "VECTOR_SEARCH top_k must be a positive integer"));
        ASSIGN_OR_RETURN(
            size_t, ef_search,
            eval_vs_int(
                spec.ef_search, "ef_search", 0,
                "VECTOR_SEARCH ef_search must be a non-negative integer"));
        std::vector<Column> vs_cols;
        vs_cols.reserve(base_sc.ColumnCount() + 1);
        for (size_t ci = 0; ci < base_sc.ColumnCount(); ++ci) {
          Column col = base_sc.GetColumn(ci);
          col.Name() = ColumnName(internal_alias, col.Name().name);
          vs_cols.push_back(std::move(col));
        }
        vs_cols.emplace_back(ColumnName(internal_alias, "distance"),
                             ValueType::kDouble,
                             Constraint(Constraint::kNotNull));
        leaf_schema = Schema(internal_alias, std::move(vs_cols));
        auto vs_spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
            cascades::VectorSearchLogicalSpec{
                .table = std::string(base_sc.Name()),
                .index_name = std::move(index_name),
                .vector_column = vec_col.Name().name,
                .vector_col_idx = *col_idx,
                .query_vector = std::move(q_val),
                .top_k = top_k,
                .ef_search = ef_search,
                .pushed_where = nullptr,
            });
        leaf = builder.VectorSearch(internal_alias, spec.table, vs_spec,
                                    leaf_schema);
        prepared_vs_spec = std::move(vs_spec);
        prepared_vs_phys = std::string(base_sc.Name());
      } else if (const auto cit = inner_ctes.find(AsciiToLower(src.table));
                 cit != inner_ctes.end()) {
        leaf_schema = cit->second.schema;
        domains = cit->second.domains;
        ++state->cte_ref_counts[cit->second.id];
        may_throw = may_throw || cit->second.may_throw;
        leaf = builder.CteConsumer(cit->second.id, cit->second.name,
                                   internal_alias,
                                   "cte_use_" + std::to_string(cit->second.id));
      } else {
        auto tbl_or = ctx.GetTable(src.table);
        if (!tbl_or.HasValue() || tbl_or.Value() == nullptr) {
          return Status::kNotImplemented;
        }
        leaf_schema = tbl_or.Value()->GetSchema();
        leaf = builder.Scan(internal_alias, src.table);
      }
      for (size_t ci = 0; ci < leaf_schema.ColumnCount(); ++ci) {
        if (AsciiToLower(leaf_schema.GetColumn(ci).Name().name)
                .starts_with("__gw_")) {
          return Status::kNotImplemented;
        }
      }
      if (src.join_type == JoinType::kRight ||
          src.join_type == JoinType::kFull) {
        for (size_t k = list_src_begin; k < sources.size(); ++k) {
          sources[k].nullable_side = true;
        }
      }
      const bool leaf_nullable =
          src.join_type == JoinType::kLeft || src.join_type == JoinType::kFull;
      const size_t leaf_idx = sources.size();
      sources.push_back(
          GwSourceSchema{.user_alias = alias,
                         .internal_alias = internal_alias,
                         .schema = std::move(leaf_schema),
                         .nullable_side = leaf_nullable,
                         .is_base_table = leaf->expr.operation == LO::kScan,
                         .domains = std::move(domains),
                         .bare_names = std::move(bare_names)});
      UsingSubtree leaf_using;
      leaf_using.src_begin = leaf_idx;
      leaf_using.src_end = leaf_idx + 1;
      const GwSourceSchema& pushed_src = sources[leaf_idx];
      leaf_using.star.reserve(pushed_src.schema.ColumnCount());
      for (size_t ci = 0; ci < pushed_src.schema.ColumnCount(); ++ci) {
        const std::string& cn = pushed_src.schema.GetColumn(ci).Name().name;
        leaf_using.star.emplace_back(
            cn, ColumnValueExp(ColumnName(pushed_src.user_alias, cn)));
      }
      Expression qualified_on;
      RETURN_IF_FAIL(
          finalize_join_part(src, si, std::move(leaf_using), &qualified_on));
      const std::string lower_internal = AsciiToLower(internal_alias);
      PreparedGwSource leaf_ps;
      leaf_ps.alias = internal_alias;
      leaf_ps.lower_alias = lower_internal;
      leaf_ps.lower_aliases = {lower_internal};
      leaf_ps.join_type = src.join_type;
      leaf_ps.qualified_on = std::move(qualified_on);
      leaf_ps.leaf = std::move(leaf);
      leaf_ps.lateral = lateral && si > 0;
      leaf_ps.nullable_side = leaf_nullable;
      leaf_ps.vector_search_spec = std::move(prepared_vs_spec);
      leaf_ps.vector_search_phys_table = std::move(prepared_vs_phys);
      out_prepared->push_back(std::move(leaf_ps));
    }
    UsingBindings finalized =
        build_active_using_bindings(acc_using, key_sources, parts);
    out_using->coalesced = std::move(acc_using.coalesced);
    out_using->star = std::move(acc_using.star);
    out_using->ambiguous = std::move(finalized.ambiguous);
    out_using->src_begin = list_src_begin;
    out_using->src_end = sources.size();
    return Status::kSuccess;
  };
  UsingBindings top_using_bindings;
  std::vector<NamedExpression> using_star;
  if (!select.Sources().empty()) {
    UsingSubtree root_using;
    RETURN_IF_FAIL(prepare_source_list(prepare_source_list, select.Sources(),
                                       /*nested_depth=*/0, &prepared,
                                       &root_using));
    if (has_using) {
      top_using_bindings.ambiguous = std::move(root_using.ambiguous);
      for (auto& [k, pair] : root_using.coalesced) {
        if (!top_using_bindings.ambiguous.contains(k)) {
          top_using_bindings.coalesced.emplace(k,
                                               std::move(pair.internal_expr));
        }
      }
      using_star = std::move(root_using.star);
    }
  }
  const UsingBindings* active_using = has_using ? &top_using_bindings : nullptr;

  Schema combined_schema;
  for (size_t si = 0; si < sources.size(); ++si) {
    const GwSourceSchema& src = sources[si];
    const bool nullable_side = src.nullable_side;
    std::vector<Column> qcols;
    qcols.reserve(src.schema.ColumnCount());
    for (size_t ci = 0; ci < src.schema.ColumnCount(); ++ci) {
      Column c = src.schema.GetColumn(ci);
      if (nullable_side) {
        c = plan_ir::ColumnMeta::FromColumn(c).ToColumn(
            SourceColumnName(src, ci));
      } else {
        c.Name() = SourceColumnName(src, ci);
      }
      qcols.push_back(std::move(c));
    }
    Schema part("", std::move(qcols));
    combined_schema = combined_schema.ColumnCount() == 0
                          ? std::move(part)
                          : (combined_schema + part);
  }

  auto append_outer_frames = [&](Schema base) -> Schema {
    if (lopts.outer_frames == nullptr) {
      return base;
    }
    for (const auto& frame : *lopts.outer_frames) {
      for (const GwSourceSchema& src : frame.sources) {
        std::vector<Column> qcols;
        qcols.reserve(src.schema.ColumnCount());
        for (size_t ci = 0; ci < src.schema.ColumnCount(); ++ci) {
          Column c = src.schema.GetColumn(ci);
          if (src.nullable_side) {
            c = plan_ir::ColumnMeta::FromColumn(c).ToColumn(
                SourceColumnName(src, ci));
          } else {
            c.Name() = SourceColumnName(src, ci);
          }
          qcols.push_back(std::move(c));
        }
        Schema part("", std::move(qcols));
        base = base.ColumnCount() == 0 ? std::move(part) : (base + part);
      }
    }
    return base;
  };

  Schema scope_schema = append_outer_frames(combined_schema);
  const bool scope_has_nullable =
      has_outer_join ||
      (lopts.outer_frames != nullptr &&
       std::ranges::any_of(*lopts.outer_frames, [](const GwScopeFrame& f) {
         return std::ranges::any_of(f.sources, [](const GwSourceSchema& s) {
           return s.nullable_side;
         });
       }));
  const bool scope_trust_not_null =
      !scope_has_nullable && lopts.derived_plans == nullptr;

  const bool uses_default_expr_rules =
      MatchesDefaultExpressionRules(opts.expression_rules);
  std::optional<ExpressionRuleSet> custom_pred_rules;
  const ExpressionRuleSet* base_pred_rules = nullptr;
  if (uses_default_expr_rules) {
    base_pred_rules = &LogicalPredicateRules();
  } else if (opts.expression_rules.Contains("inner_join_not_null_inference")) {
    custom_pred_rules = opts.expression_rules;
    custom_pred_rules->Remove("inner_join_not_null_inference");
    base_pred_rules = &*custom_pred_rules;
  } else {
    base_pred_rules = &opts.expression_rules;
  }

  auto rewrite_predicate = [&](const Expression& raw, const Schema& sc,
                               bool trust_nn) -> StatusOr<Expression> {
    if (!raw) {
      return Expression{};
    }
    auto run_once = [&](const Expression& e) -> StatusOr<Expression> {
      ExpressionRewriter rw(*base_pred_rules);
      rw.set_schema(&sc, trust_nn);
      return rw.TryRewrite(e, RewriteContext::kPredicate);
    };
    auto rw1 = run_once(raw);
    if (!rw1.HasValue() || !rw1.Value()) {
      return Status::kNotImplemented;
    }
    Expression typed1 = RewriteTypedArithmetic(rw1.Value(), sc);
    if (!typed1) {
      return Status::kNotImplemented;
    }
    if (typed1.get() == rw1.Value().get()) {
      return typed1;
    }
    auto rw2 = run_once(typed1);
    if (!rw2.HasValue() || !rw2.Value()) {
      return Status::kNotImplemented;
    }
    Expression typed2 = RewriteTypedArithmetic(rw2.Value(), sc);
    if (!typed2) {
      return Status::kNotImplemented;
    }
    return typed2;
  };

  auto track_safe = [&](const Expression& e, const Schema& sc) {
    if (!e || may_throw) {
      return;
    }
    if (select_rewrite_detail::ContainsQueryExpression(e) ||
        !SafeToReduceEvaluationCountWithSchema(e, sc)) {
      may_throw = true;
    }
  };
  auto rewrite_prepared_ons =
      [&](auto&& self, std::vector<PreparedGwSource>& list) -> Status {
    for (PreparedGwSource& ps : list) {
      if (!ps.nested_prepared.empty()) {
        RETURN_IF_FAIL(self(self, ps.nested_prepared));
      }
      if (ps.is_unnest) {
        track_safe(ps.unnest_expr, scope_schema);
      }
      if (ps.qualified_on != nullptr) {
        ASSIGN_OR_RETURN(Expression, rw_on,
                         rewrite_predicate(ps.qualified_on, scope_schema,
                                           scope_trust_not_null));
        ps.qualified_on = std::move(rw_on);
      }
      track_safe(ps.qualified_on, scope_schema);
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(rewrite_prepared_ons(rewrite_prepared_ons, prepared));

  struct ScopedConjunct {
    Expression expr;
    std::unordered_set<std::string> rels;
    bool placed{false};
  };
  auto split_and = [&](auto&& self, const Expression& e,
                       std::vector<Expression>* out) -> void {
    if (!e) {
      return;
    }
    if (e->Type() == TypeTag::kBinaryExp &&
        e->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
      self(self, e->AsBinaryExpression().Left(), out);
      self(self, e->AsBinaryExpression().Right(), out);
      return;
    }
    out->push_back(e);
  };
  auto combine_and = [](const std::vector<Expression>& parts) -> Expression {
    Expression acc;
    for (const Expression& p : parts) {
      acc = acc ? BinaryExpressionExp(std::move(acc), BinaryOperation::kAnd, p)
                : p;
    }
    return acc;
  };
  auto collect_rels = [](const Expression& e) {
    std::unordered_set<std::string> rels;
    if (!e) {
      return rels;
    }
    for (const ColumnName& cn : e->TouchedColumns()) {
      if (!cn.schema.empty()) {
        rels.insert(AsciiToLower(cn.schema));
      }
    }
    return rels;
  };

  std::vector<ScopedConjunct> where_conjs;
  std::vector<Expression> subq_where_conjs = std::move(on_subq_conjs);
  if (select.WhereClause() != nullptr) {
    std::vector<Expression> raw_flat;
    split_and(split_and, select.WhereClause(), &raw_flat);
    std::vector<Expression> plain_raw;
    plain_raw.reserve(raw_flat.size());
    for (Expression& rc : raw_flat) {
      if (select_rewrite_detail::ContainsQueryExpression(rc)) {
        if (!lopts.allow_subquery) {
          return Status::kNotImplemented;
        }
        subq_where_conjs.push_back(std::move(rc));
      } else {
        plain_raw.push_back(std::move(rc));
      }
    }
    if (!plain_raw.empty()) {
      const Expression plain_where = combine_and(plain_raw);
      Expression qualified_where = QualifyInputExpr(
          plain_where, sources, /*allow_star=*/false, &ok, lopts.outer_frames,
          /*synth_cols=*/nullptr, &used_outer, active_using);
      if (!ok || !qualified_where) {
        return Status::kNotImplemented;
      }
      ASSIGN_OR_RETURN(Expression, rw_where,
                       rewrite_predicate(qualified_where, scope_schema,
                                         scope_trust_not_null));
      track_safe(rw_where, scope_schema);
      std::vector<Expression> flat;
      split_and(split_and, rw_where, &flat);
      where_conjs.reserve(flat.size());
      for (Expression& c : flat) {
        auto rels = collect_rels(c);
        where_conjs.push_back(
            ScopedConjunct{.expr = std::move(c), .rels = std::move(rels)});
      }
    }
  }

  // Build the join tree while attaching eligible multi-table WHERE/ON conjuncts
  // directly onto INNER/CROSS edges (avoiding trapped CrossJoins beneath a root
  // Selection, matching Optimizer::Optimize's QueryData lowering). Within each
  // contiguous INNER/CROSS run, greedily pick a source connected to the
  // accumulated relation set so comma joins written dimension-first stay
  // connected for DP-Hyp.
  const auto is_outer_join = [](JoinType jt) {
    return jt == JoinType::kLeft || jt == JoinType::kRight ||
           jt == JoinType::kFull;
  };
  // Any run before the last RIGHT/FULL join is on the null-supplying side, so
  // outer WHERE conjuncts must stay above the outer join instead of attaching
  // to inner edges inside that run.
  std::optional<size_t> last_right_or_full;
  for (size_t si = 0; si < prepared.size(); ++si) {
    if (prepared[si].join_type == JoinType::kRight ||
        prepared[si].join_type == JoinType::kFull) {
      last_right_or_full = si;
    }
  }
  // Push eligible single-relation, non-`distance` base-table WHERE conjuncts
  // directly into VECTOR_SEARCH sources so Cascades competes HNSW post-filter
  // against exact pre-filter (with secondary indexes / TLCS ZoneMaps) in the
  // main Memo, while preserving error-suppression and outer-join null safety.
  if (!where_conjs.empty()) {
    auto expr_refs_distance = [](const Expression& e) -> bool {
      if (!e) {
        return false;
      }
      for (const ColumnName& cn : e->TouchedColumns()) {
        if (IdentifierEquals(cn.name, "distance")) {
          return true;
        }
      }
      return false;
    };
    for (size_t si = 0; si < prepared.size(); ++si) {
      PreparedGwSource& ps = prepared[si];
      if (!ps.vector_search_spec) {
        continue;
      }
      if (ps.nullable_side ||
          (last_right_or_full.has_value() && si < *last_right_or_full)) {
        continue;
      }
      std::vector<Expression> pushed;
      bool saw_unpushed_prior = !subq_where_conjs.empty();
      for (ScopedConjunct& sc : where_conjs) {
        if (sc.placed) {
          continue;
        }
        const bool single_rel =
            sc.rels.size() == 1 && sc.rels.contains(ps.lower_alias);
        const bool can_push =
            single_rel && !expr_refs_distance(sc.expr) &&
            !ContainsVolatileCall(sc.expr) &&
            (!saw_unpushed_prior ||
             SafeToReduceEvaluationCountWithSchema(sc.expr, scope_schema));
        if (can_push) {
          Expression rebased = select_rewrite_detail::MapExpression(
              sc.expr,
              [](const Expression& n) {
                return n->Type() == TypeTag::kQueryExp;
              },
              [&](const Expression& n) -> Expression {
                if (n->Type() != TypeTag::kColumnValue) {
                  return n;
                }
                const ColumnName& cn = n->AsColumnValue().GetColumnName();
                if (!cn.schema.empty() &&
                    IdentifierEquals(cn.schema, ps.alias)) {
                  return ColumnValueExp(
                      ColumnName(ps.vector_search_phys_table, cn.name));
                }
                return n;
              });
          pushed.push_back(std::move(rebased));
          sc.placed = true;
        } else {
          saw_unpushed_prior = true;
        }
      }
      if (!pushed.empty()) {
        ps.vector_search_spec->pushed_where = combine_and(pushed);
      }
    }
  }
  // Guard against plan/normalize/decorrelate.cpp:CollectNodeOutputCols dropping
  // child columns of a kUnnest whose output_schema is populated.
  if (has_unnest_with_prior && (lopts.outer_frames != nullptr ||
                                !subq_where_conjs.empty() || has_lateral)) {
    return Status::kNotImplemented;
  }

  auto build_join_list = [&](auto&& self, std::vector<PreparedGwSource>& list,
                             bool allow_where_attach) -> LogicalNodePtr {
    for (PreparedGwSource& ps : list) {
      if (!ps.nested_prepared.empty()) {
        ps.leaf = self(self, ps.nested_prepared, /*allow_where_attach=*/false);
      }
    }
    LogicalNodePtr cur;
    std::unordered_set<std::string> acc_rels;
    auto can_attach_edge = [&](const ScopedConjunct& sc,
                               const std::vector<std::string>& next_rels) {
      if (sc.placed || sc.rels.size() < 2) {
        return false;
      }
      bool hits_next = false;
      bool hits_acc = false;
      for (const std::string& r : sc.rels) {
        if (std::ranges::find(next_rels, r) != next_rels.end()) {
          hits_next = true;
        } else if (acc_rels.contains(r)) {
          hits_acc = true;
        } else {
          return false;
        }
      }
      return hits_next && hits_acc;
    };
    auto can_attach_where_edge =
        [&](const ScopedConjunct& sc,
            const std::vector<std::string>& next_rels) {
          if (!subq_where_conjs.empty() &&
              !SafeToReduceEvaluationCountWithSchema(sc.expr, scope_schema)) {
            return false;
          }
          return can_attach_edge(sc, next_rels);
        };
    for (size_t i = 0; i < list.size();) {
      if (list[i].is_unnest) {
        PreparedGwSource& ps = list[i];
        if (cur == nullptr) {
          cur = builder.DummyScan();
        }
        cur = builder.Unnest(
            std::move(cur), std::move(ps.unnest_expr), ps.unnest_left_outer,
            std::move(ps.unnest_alias), std::move(ps.unnest_offset_alias),
            std::move(ps.unnest_schema), "unnest_" + std::to_string(i));
        if (ps.qualified_on != nullptr && !ps.unnest_left_outer) {
          cur = builder.Select(std::move(cur), std::move(ps.qualified_on),
                               "unnest_on");
        }
        acc_rels.insert(ps.lower_aliases.begin(), ps.lower_aliases.end());
        ++i;
        continue;
      }
      if (i > 0 && list[i].lateral) {
        PreparedGwSource& ps = list[i];
        cur = builder.Apply(
            std::move(cur), std::move(ps.leaf),
            ps.join_type == JoinType::kLeft ? JoinKind::kLeftOuter
                                            : JoinKind::kInner,
            std::move(ps.qualified_on), {}, /*mark_null_aware=*/false, {},
            ps.join_type == JoinType::kLeft ? "apply_left_lateral"
                                            : "apply_lateral");
        acc_rels.insert(ps.lower_aliases.begin(), ps.lower_aliases.end());
        ++i;
        continue;
      }
      if (i > 0 && is_outer_join(list[i].join_type)) {
        PreparedGwSource& ps = list[i];
        const uint8_t jkind = ps.join_type == JoinType::kLeft    ? 0
                              : ps.join_type == JoinType::kRight ? 1
                                                                 : 2;
        cur = builder.Join(std::move(cur), std::move(ps.leaf), LO::kOuterJoin,
                           jkind, std::move(ps.qualified_on));
        acc_rels.insert(ps.lower_aliases.begin(), ps.lower_aliases.end());
        ++i;
        continue;
      }
      const bool allow_where_in_run =
          allow_where_attach &&
          (!last_right_or_full.has_value() || i > *last_right_or_full);
      size_t run_end = i + 1;
      while (run_end < list.size() && !is_outer_join(list[run_end].join_type) &&
             !list[run_end].lateral && !list[run_end].is_unnest) {
        ++run_end;
      }
      std::vector<ScopedConjunct> run_on_conjs;
      for (size_t r = i; r < run_end; ++r) {
        if (list[r].qualified_on != nullptr) {
          std::vector<Expression> flat;
          split_and(split_and, list[r].qualified_on, &flat);
          for (Expression& c : flat) {
            auto rels = collect_rels(c);
            run_on_conjs.push_back(
                ScopedConjunct{.expr = std::move(c), .rels = std::move(rels)});
          }
          list[r].qualified_on.reset();
        }
      }
      std::vector<bool> used(run_end - i, false);
      for (size_t step = 0; step < run_end - i; ++step) {
        size_t pick = run_end - i;
        if (cur != nullptr) {
          for (size_t off = 0; off < run_end - i; ++off) {
            if (used[off]) {
              continue;
            }
            const std::vector<std::string>& cand = list[i + off].lower_aliases;
            const bool connected =
                std::ranges::any_of(run_on_conjs,
                                    [&](const ScopedConjunct& sc) {
                                      return can_attach_edge(sc, cand);
                                    }) ||
                (allow_where_in_run &&
                 std::ranges::any_of(where_conjs,
                                     [&](const ScopedConjunct& sc) {
                                       return can_attach_where_edge(sc, cand);
                                     }));
            if (connected) {
              pick = off;
              break;
            }
          }
        }
        if (pick == run_end - i) {
          for (size_t off = 0; off < run_end - i; ++off) {
            if (!used[off]) {
              pick = off;
              break;
            }
          }
        }
        used[pick] = true;
        PreparedGwSource& ps = list[i + pick];
        if (cur == nullptr) {
          cur = std::move(ps.leaf);
        } else {
          std::vector<Expression> edge_preds;
          for (ScopedConjunct& sc : run_on_conjs) {
            if (can_attach_edge(sc, ps.lower_aliases)) {
              sc.placed = true;
              edge_preds.push_back(std::move(sc.expr));
            }
          }
          if (allow_where_in_run) {
            for (ScopedConjunct& sc : where_conjs) {
              if (can_attach_where_edge(sc, ps.lower_aliases)) {
                sc.placed = true;
                edge_preds.push_back(std::move(sc.expr));
              }
            }
          }
          if (edge_preds.empty()) {
            cur = builder.CrossJoin(std::move(cur), std::move(ps.leaf));
          } else {
            cur = builder.Join(std::move(cur), std::move(ps.leaf), LO::kJoin, 0,
                               combine_and(edge_preds));
          }
        }
        acc_rels.insert(ps.lower_aliases.begin(), ps.lower_aliases.end());
      }
      std::vector<Expression> leftover_on;
      for (ScopedConjunct& sc : run_on_conjs) {
        if (!sc.placed) {
          leftover_on.push_back(std::move(sc.expr));
        }
      }
      if (!leftover_on.empty()) {
        cur = builder.Select(std::move(cur), combine_and(leftover_on),
                             "selection");
      }
      i = run_end;
    }
    return cur;
  };
  LogicalNodePtr current =
      build_join_list(build_join_list, prepared, /*allow_where_attach=*/true);
  if (current == nullptr) {
    current = builder.DummyScan();
  }

  std::vector<Expression> remaining_where;
  std::vector<Expression> deferred_unsafe_where;
  for (ScopedConjunct& sc : where_conjs) {
    if (!sc.placed) {
      if (!subq_where_conjs.empty() &&
          !SafeToReduceEvaluationCountWithSchema(sc.expr, scope_schema)) {
        deferred_unsafe_where.push_back(std::move(sc.expr));
      } else {
        remaining_where.push_back(std::move(sc.expr));
      }
    }
  }
  if (!remaining_where.empty()) {
    current = builder.Select(std::move(current), combine_and(remaining_where),
                             "selection");
  }

  std::unordered_set<std::string> synth_cols;
  auto append_synth_col = [&](const std::string& name, const Column& col) {
    synth_cols.insert(AsciiToLower(name));
    Column nc =
        plan_ir::ColumnMeta::FromColumn(col).ToColumn(ColumnName("", name));
    Schema part("", {std::move(nc)});
    combined_schema =
        combined_schema.ColumnCount() == 0 ? part : (combined_schema + part);
    scope_schema = scope_schema.ColumnCount() == 0 ? std::move(part)
                                                   : (scope_schema + part);
  };
  auto is_plain_distinct_over_single_proj =
      [](const normalize::LogicalNode* n) -> bool {
    return n != nullptr && !n->sample_barrier &&
           n->expr.operation == LO::kDistinct && n->expr.target_list.empty() &&
           n->expr.grouping_sets.empty() && !n->expr.predicate.has_value() &&
           n->kids.size() == 1 && n->kids[0] != nullptr &&
           !n->kids[0]->sample_barrier &&
           n->kids[0]->expr.operation == LO::kProjection &&
           n->kids[0]->expr.target_list.size() == 1;
  };
  auto is_defer_scalar_col = [](const Column& c) -> bool {
    if (c.HasNestedType() || c.IsVector() || c.GetCollation() != 0) {
      return false;
    }
    switch (c.Type()) {
      case ValueType::kInt64:
      case ValueType::kDouble:
      case ValueType::kVarChar:
      case ValueType::kDate:
      case ValueType::kBytes:
      case ValueType::kNumeric:
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
      case ValueType::kTime:
        return true;
      default:
        return false;
    }
  };
  enum class DeferUncorrScalar : uint8_t {
    kNone,
    kDistinctThrowingOnly,
    kAll,
  };
  struct DeferredScalarCol {
    std::string val_col;
    std::string cnt_col;
    std::string err_col;
    Expression err_rethrow;
  };
  auto append_deferred_scalar_checks =
      [](const DeferredScalarCol& ds,
         std::vector<std::pair<Expression, Expression>>* whens) {
        if (!ds.err_col.empty()) {
          Expression has_err =
              BinaryExpressionExp(ColumnValueExp(ColumnName("", ds.err_col)),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{0})));
          Expression fallback_err = FunctionCallExp(
              "error",
              {ConstantValueExp(Value(std::string("Scalar subquery failed")))});
          Expression trigger = fallback_err;
          if (ds.err_rethrow) {
            trigger = Expression(std::make_shared<CaseExpression>(
                std::vector<std::pair<Expression, Expression>>{
                    {UnaryExpressionExp(ds.err_rethrow,
                                        UnaryOperation::kIsNotNull),
                     fallback_err}},
                fallback_err));
          }
          whens->emplace_back(std::move(has_err), std::move(trigger));
        }
        if (!ds.cnt_col.empty()) {
          Expression too_many =
              BinaryExpressionExp(ColumnValueExp(ColumnName("", ds.cnt_col)),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{1})));
          Expression err = FunctionCallExp(
              "error", {ConstantValueExp(Value(std::string(
                           "Scalar subquery produced more than one row")))});
          whens->emplace_back(std::move(too_many), std::move(err));
        }
      };
  auto rename_single_output_col = [&](LoweredSelect* sub,
                                      const std::string& col_name) {
    sub->node = TrimLoweredSelectNode(builder, sub, "sq_trim");
    if (sub->node->expr.operation == LO::kProjection &&
        sub->node->expr.target_list.size() == 1) {
      sub->node->expr.target_list[0].name = col_name;
    } else if (is_plain_distinct_over_single_proj(sub->node.get())) {
      sub->node->kids[0]->expr.target_list[0].name = col_name;
      sub->node->expr.output_schema = Schema{};
      sub->node->kids[0]->expr.output_schema = Schema{};
    } else {
      const ColumnName orig_col = sub->output_schema.GetColumn(0).Name();
      sub->node = builder.Project(
          std::move(sub->node),
          {NamedExpression(col_name, ColumnValueExp(orig_col))}, "sq_rename");
    }
  };
  auto combine_guard = [](const Expression& a, const Expression& b) {
    if (!a) {
      return b;
    }
    if (!b) {
      return a;
    }
    return BinaryExpressionExp(a, BinaryOperation::kAnd, b);
  };
  auto is_supported_quant_cmp = [](BinaryOperation op) -> bool {
    switch (op) {
      case BinaryOperation::kEquals:
      case BinaryOperation::kNotEquals:
      case BinaryOperation::kLessThan:
      case BinaryOperation::kLessThanEquals:
      case BinaryOperation::kGreaterThan:
      case BinaryOperation::kGreaterThanEquals:
        return true;
      default:
        return false;
    }
  };
  std::vector<GwSourceSchema> post_agg_shadow_sources;
  // > 0 while lowering an argument of an error-catching call (IFERROR /
  // ISERROR / NULLIFERROR). The per-row evaluator would swallow any error the
  // subquery raises there, but an Apply raises it for the whole statement, so
  // only subqueries that provably cannot raise may be unnested.
  size_t error_catch_depth = 0;
  auto lower_query_expr =
      [&](const QueryExpression& qe, const Expression& cur_guard,
          bool in_short_circuit, bool root_where,
          DeferUncorrScalar defer_mode = DeferUncorrScalar::kNone,
          std::vector<DeferredScalarCol>* out_deferred_scalar_cols =
              nullptr) -> StatusOr<Expression> {
    if (!lopts.allow_subquery || !qe.Query()) {
      return Status::kNotImplemented;
    }
    if (qe.ArrayResult() &&
        (qe.Exists() || qe.Test() != nullptr ||
         !qe.Query()->OrderBy().empty() || qe.Query()->HasLimit() ||
         qe.Query()->Offset() > 0 || qe.Query()->WithTies())) {
      return Status::kNotImplemented;
    }
    if (!qe.Exists() && qe.Test() != nullptr) {
      if (qe.Mode() == QuantifierMode::kIn) {
        if (qe.Op() != BinaryOperation::kEquals) {
          return Status::kNotImplemented;
        }
      } else if (qe.Mode() == QuantifierMode::kAny ||
                 qe.Mode() == QuantifierMode::kAll) {
        if (!is_supported_quant_cmp(qe.Op())) {
          return Status::kNotImplemented;
        }
      } else {
        return Status::kNotImplemented;
      }
    }
    if (relational_detail::StatementContainsVolatileFunction(*qe.Query())) {
      return Status::kNotImplemented;
    }
    OuterScopeFrames child_frames;
    if (lopts.outer_frames != nullptr) {
      child_frames = *lopts.outer_frames;
    }
    child_frames.push_back(
        GwScopeFrame{.sources = sources,
                     .shadow_sources = post_agg_shadow_sources,
                     .using_bindings = top_using_bindings});
    LowerSelectOptions sq_opts;
    sq_opts.allow_with = true;
    sq_opts.allow_inline_derived = true;
    sq_opts.allow_star = lopts.allow_star;
    sq_opts.allow_setop = lopts.allow_setop;
    sq_opts.allow_distinct_agg = lopts.allow_distinct_agg;
    sq_opts.allow_subquery = true;
    sq_opts.compute_output_schema = true;
    sq_opts.outer_frames = &child_frames;
    ASSIGN_OR_RETURN(LoweredSelect, sub,
                     LowerSelectToLogicalNode(*qe.Query(), inner_ctes, sq_opts,
                                              state, depth + 1));
    if (!sub.node || sub.output_schema.ColumnCount() == 0) {
      return Status::kNotImplemented;
    }
    if (!qe.Exists() && sub.output_schema.ColumnCount() != 1) {
      return Status::kNotImplemented;
    }
    used_outer = used_outer || sub.used_outer;
    const bool is_array_subq = qe.ArrayResult();
    if (is_array_subq) {
      const Column& elem_col = sub.output_schema.GetColumn(0);
      if (elem_col.Type() == ValueType::kArray ||
          elem_col.Type() == ValueType::kNull ||
          (elem_col.Type() == ValueType::kStruct &&
           !elem_col.HasNestedType())) {
        return Status::kNotImplemented;
      }
    }
    const bool scalar_at_most_one =
        !qe.Exists() && qe.Test() == nullptr &&
        (is_array_subq || IsProvenAtMostOneRow(*sub.node));
    const bool uncorr_scalar_candidate =
        !qe.Exists() && qe.Test() == nullptr && !is_array_subq &&
        !sub.used_outer && !in_short_circuit && error_catch_depth == 0 &&
        out_deferred_scalar_cols != nullptr;
    const bool allow_defer_all = defer_mode == DeferUncorrScalar::kAll;
    const bool allow_defer_throwing =
        allow_defer_all ||
        (defer_mode == DeferUncorrScalar::kDistinctThrowingOnly &&
         sub.node->expr.operation == LO::kDistinct);
    normalize::LogicalNode* defer_err_proj = nullptr;
    std::optional<ColumnName> defer_err_arg_cn;
    std::optional<Column> defer_err_arg_col;
    if (uncorr_scalar_candidate && sub.may_throw && !sub.pre_proj_may_throw &&
        !sub.needs_trim && allow_defer_throwing &&
        is_defer_scalar_col(sub.output_schema.GetColumn(0))) {
      normalize::LogicalNode* cand_proj = nullptr;
      if (!sub.node->sample_barrier &&
          sub.node->expr.operation == LO::kProjection &&
          sub.node->expr.target_list.size() == 1) {
        cand_proj = sub.node.get();
      } else if (is_plain_distinct_over_single_proj(sub.node.get())) {
        cand_proj = sub.node->kids[0].get();
      }
      if (cand_proj != nullptr) {
        const Expression& proj_expr = cand_proj->expr.target_list[0].expression;
        if (proj_expr &&
            !select_rewrite_detail::AnyExpressionNode(
                proj_expr,
                [](const Expression& n) {
                  const TypeTag t = n->Type();
                  if (t == TypeTag::kAggregateExp ||
                      t == TypeTag::kWindowFunctionExp ||
                      t == TypeTag::kQueryExp || t == TypeTag::kLambdaExp) {
                    return true;
                  }
                  return t == TypeTag::kColumnValue &&
                         n->AsColumnValue().GetColumnName().name == "*";
                },
                /*descend_query=*/false)) {
          std::vector<ColumnName> unique_cols;
          std::unordered_set<std::string> seen_cols;
          for (const ColumnName& cn : proj_expr->TouchedColumns()) {
            if (seen_cols.insert(CanonicalColKey(cn)).second) {
              unique_cols.push_back(cn);
            }
          }
          if (unique_cols.empty()) {
            defer_err_proj = cand_proj;
          } else if (unique_cols.size() == 1) {
            const std::string want_key = CanonicalColKey(unique_cols[0]);
            int matches = 0;
            std::optional<Column> matched_col;
            for (slot_t ci = 0; ci < sub.proj_input_schema.ColumnCount();
                 ++ci) {
              const Column& sc = sub.proj_input_schema.GetColumn(ci);
              if (CanonicalColKey(sc.Name()) == want_key) {
                matched_col = sc;
                ++matches;
              }
            }
            if (matches == 1 && matched_col.has_value() &&
                is_defer_scalar_col(*matched_col)) {
              defer_err_proj = cand_proj;
              defer_err_arg_cn = unique_cols[0];
              defer_err_arg_col = std::move(matched_col);
            }
          }
        }
      }
    }
    const bool defer_uncorr_scalar =
        uncorr_scalar_candidate &&
        ((!scalar_at_most_one && !sub.may_throw && allow_defer_all) ||
         defer_err_proj != nullptr);
    Expression qualified_test;
    bool test_may_throw = false;
    if (!qe.Exists() && qe.Test() != nullptr) {
      qualified_test = QualifyInputExpr(
          qe.Test(), sources, /*allow_star=*/false, &ok, lopts.outer_frames,
          &synth_cols, &used_outer, active_using);
      if (!ok || !qualified_test) {
        return Status::kNotImplemented;
      }
      const ColumnName probe_name("", "__sq_cmp_probe__");
      test_may_throw =
          sub.domains.size() != 1 ||
          sub.domains.front() == DomainProof::kUnknown ||
          scope_schema.Offset(probe_name) >= 0 ||
          !ReadsProvenColumns(qualified_test, sources, lopts.outer_frames,
                              DomainProof::kComparison) ||
          !SafeToReduceEvaluationCountWithSchema(qualified_test, scope_schema);
      // Even an unconditional comparison here may be inside a guarded
      // scalar subquery. Propagate comparison errors to its enclosing scope.
      if (!test_may_throw) {
        Column rhs_col =
            plan_ir::ColumnMeta::FromColumn(sub.output_schema.GetColumn(0))
                .ToColumn(probe_name);
        Schema rhs_part("", {std::move(rhs_col)});
        Schema cmp_schema = scope_schema.ColumnCount() == 0
                                ? std::move(rhs_part)
                                : (scope_schema + rhs_part);
        Expression probe_cmp = BinaryExpressionExp(qualified_test, qe.Op(),
                                                   ColumnValueExp(probe_name));
        test_may_throw =
            !SafeToReduceEvaluationCountWithSchema(probe_cmp, cmp_schema);
      }
    }
    const bool need_guard = (!qe.Exists() && qe.Test() == nullptr &&
                             !scalar_at_most_one && !defer_uncorr_scalar) ||
                            (sub.may_throw && defer_err_proj == nullptr) ||
                            test_may_throw || is_array_subq;
    if (error_catch_depth > 0 &&
        (sub.may_throw || qe.Test() != nullptr || is_array_subq ||
         (!qe.Exists() && !scalar_at_most_one))) {
      return Status::kNotImplemented;
    }
    Expression eff_guard;
    if (need_guard && in_short_circuit) {
      if (!cur_guard ||
          !SafeToReduceEvaluationCountWithSchema(cur_guard, scope_schema)) {
        return Status::kNotImplemented;
      }
      eff_guard = cur_guard;
    }
    if ((sub.may_throw && defer_err_proj == nullptr) || test_may_throw ||
        is_array_subq ||
        (!qe.Exists() && !qe.Test() && !scalar_at_most_one &&
         !defer_uncorr_scalar)) {
      may_throw = true;
    }
    if (is_array_subq) {
      const Column& elem_col = sub.output_schema.GetColumn(0);
      const std::string elem_type = qe.ArrayElementSqlType().empty()
                                        ? elem_col.RuntimeSqlTypeName()
                                        : qe.ArrayElementSqlType();
      if (elem_type.empty()) {
        return Status::kNotImplemented;
      }
      const std::string in_col = "__sq_" + std::to_string(state->sq_seq++);
      const std::string arr_col = "__sq_" + std::to_string(state->sq_seq++);
      rename_single_output_col(&sub, in_col);
      auto agg = std::make_shared<AggregateExpression>(
          AggregationType::kArrayAgg, ColumnValueExp(ColumnName("", in_col)),
          /*distinct=*/false);
      agg->SetArrayElementSqlType(elem_type);
      std::vector<NamedExpression> agg_targets;
      agg_targets.emplace_back(arr_col, std::move(agg));
      LogicalNodePtr agg_node = builder.Aggregate(
          std::move(sub.node), {}, std::move(agg_targets), "array_subq_agg");
      current = builder.Apply(std::move(current), std::move(agg_node),
                              JoinKind::kSingle, nullptr, {}, false,
                              std::move(eff_guard), "apply_array");
      Column arr_schema_col =
          Column::OfRuntimeSqlTypeName("ARRAY<" + elem_type + ">")
              .value_or(Column(ColumnName("", arr_col), ValueType::kArray));
      arr_schema_col.Name() = ColumnName("", arr_col);
      append_synth_col(arr_col, arr_schema_col);
      return FunctionCallExp("coalesce",
                             {ColumnValueExp(ColumnName("", arr_col)),
                              ConstantValueExp(Value::Array({}, elem_type))});
    }
    if (qe.Exists()) {
      while (!sub.may_throw && sub.node && PureExistsProjection(*sub.node)) {
        sub.node = std::move(sub.node->kids[0]);
      }
      if (root_where) {
        current = builder.Apply(
            std::move(current), std::move(sub.node),
            qe.Negated() ? JoinKind::kAnti : JoinKind::kSemi, nullptr, {},
            false, {}, qe.Negated() ? "apply_not_exists" : "apply_exists");
        return Expression{};
      }
      const std::string mark_col = "__sq_" + std::to_string(state->sq_seq++);
      current = builder.Apply(std::move(current), std::move(sub.node),
                              JoinKind::kMark, nullptr, mark_col,
                              /*mark_null_aware=*/false, std::move(eff_guard),
                              "apply_mark_exists");
      append_synth_col(mark_col,
                       Column(ColumnName("", mark_col), ValueType::kInt64));
      Expression ref = ColumnValueExp(ColumnName("", mark_col));
      return qe.Negated()
                 ? UnaryExpressionExp(std::move(ref), UnaryOperation::kNot)
                 : ref;
    }
    if (qe.Test() != nullptr) {
      // Lowering IN/ANY/ALL to `test op __sq_n` turns the subquery's output
      // into an implicit column reference, so EncodeBinaryCollationOverride
      // would let an explicit COLLATE() on `test` override an explicit
      // COLLATE() from the subquery instead of raising a collation conflict.
      if (HasExplicitCollation(qualified_test.get())) {
        return Status::kNotImplemented;
      }
      BinaryOperation cmp_op = qe.Op();
      bool negate_result = qe.Negated();
      bool wrap_inner_not = false;
      if (qe.Mode() == QuantifierMode::kAll) {
        if (cmp_op == BinaryOperation::kNotEquals) {
          cmp_op = BinaryOperation::kEquals;
          negate_result = !negate_result;
        } else if (cmp_op == BinaryOperation::kEquals) {
          cmp_op = BinaryOperation::kNotEquals;
          negate_result = !negate_result;
        } else {
          // Preserve IEEE 754 NaN and ARRAY comparison semantics:
          // NOT (x op y) is not equivalent to (x flip(op) y).
          wrap_inner_not = true;
          negate_result = !negate_result;
        }
      }
      const std::string sub_col = "__sq_" + std::to_string(state->sq_seq++);
      rename_single_output_col(&sub, sub_col);
      Expression eq =
          BinaryExpressionExp(std::move(qualified_test), cmp_op,
                              ColumnValueExp(ColumnName("", sub_col)));
      if (wrap_inner_not) {
        eq = UnaryExpressionExp(std::move(eq), UnaryOperation::kNot);
      }
      if (root_where && !wrap_inner_not && cmp_op == BinaryOperation::kEquals) {
        const JoinKind jk =
            negate_result ? JoinKind::kNullAwareAnti : JoinKind::kSemi;
        current = builder.Apply(std::move(current), std::move(sub.node), jk,
                                std::move(eq), {},
                                /*mark_null_aware=*/negate_result, {},
                                negate_result ? "apply_not_in" : "apply_in");
        return Expression{};
      }
      const std::string mark_col = "__sq_" + std::to_string(state->sq_seq++);
      current = builder.Apply(std::move(current), std::move(sub.node),
                              JoinKind::kMark, std::move(eq), mark_col,
                              /*mark_null_aware=*/true, std::move(eff_guard),
                              "apply_mark_in");
      append_synth_col(mark_col,
                       Column(ColumnName("", mark_col), ValueType::kInt64));
      Expression ref = ColumnValueExp(ColumnName("", mark_col));
      Expression res = negate_result ? UnaryExpressionExp(std::move(ref),
                                                          UnaryOperation::kNot)
                                     : std::move(ref);
      if (root_where) {
        current =
            builder.Select(std::move(current), std::move(res), "selection");
        return Expression{};
      }
      return res;
    }
    if (defer_uncorr_scalar) {
      const std::string in_col = "__sq_" + std::to_string(state->sq_seq++);
      const std::string val_col = "__sq_" + std::to_string(state->sq_seq++);
      std::string cnt_col;
      std::string err_col;
      std::string err_arg_col;
      Expression err_rethrow;
      std::vector<NamedExpression> agg_targets;
      if (defer_err_proj != nullptr) {
        const Expression orig_expr =
            defer_err_proj->expr.target_list[0].expression;
        const std::string err_in_col =
            "__sq_err_" + std::to_string(state->sq_seq++);
        err_col = "__sq_ecnt_" + std::to_string(state->sq_seq++);
        std::string arg_in_col;
        std::vector<NamedExpression> safe_targets;
        safe_targets.reserve(defer_err_arg_cn.has_value() ? 3 : 2);
        safe_targets.emplace_back(in_col,
                                  FunctionCallExp("nulliferror", {orig_expr}));
        safe_targets.emplace_back(err_in_col,
                                  FunctionCallExp("iserror", {orig_expr}));
        if (defer_err_arg_cn.has_value()) {
          arg_in_col = "__sq_earg_" + std::to_string(state->sq_seq++);
          err_arg_col = "__sq_ev_" + std::to_string(state->sq_seq++);
          Expression is_err_one = BinaryExpressionExp(
              FunctionCallExp("iserror", {orig_expr}), BinaryOperation::kEquals,
              ConstantValueExp(Value(int64_t{1})));
          // Leave non-throwing rows NULL so DISTINCT still collapses them and
          // ANY_VALUE below skips them in favor of a failing input value.
          safe_targets.emplace_back(
              arg_in_col, Expression(std::make_shared<CaseExpression>(
                              std::vector<std::pair<Expression, Expression>>{
                                  {std::move(is_err_one),
                                   ColumnValueExp(*defer_err_arg_cn)}},
                              Expression{})));
        }
        defer_err_proj->expr.target_list = std::move(safe_targets);
        defer_err_proj->expr.output_schema = Schema{};
        if (sub.node.get() != defer_err_proj) {
          sub.node->expr.output_schema = Schema{};
        }
        agg_targets.emplace_back(
            val_col, AggregateExpressionExp(
                         AggregationType::kAnyValue,
                         ColumnValueExp(ColumnName("", in_col)), false));
        if (!scalar_at_most_one) {
          cnt_col = "__sq_cnt_" + std::to_string(state->sq_seq++);
          agg_targets.emplace_back(
              cnt_col, AggregateExpressionExp(
                           AggregationType::kCount,
                           ConstantValueExp(Value(int64_t{1})), false));
        }
        agg_targets.emplace_back(
            err_col,
            AggregateExpressionExp(
                AggregationType::kCount,
                Expression(std::make_shared<CaseExpression>(
                    std::vector<std::pair<Expression, Expression>>{
                        {BinaryExpressionExp(
                             ColumnValueExp(ColumnName("", err_in_col)),
                             BinaryOperation::kEquals,
                             ConstantValueExp(Value(int64_t{1}))),
                         ConstantValueExp(Value(int64_t{1}))}},
                    Expression{})),
                false));
        if (defer_err_arg_cn.has_value()) {
          agg_targets.emplace_back(
              err_arg_col,
              AggregateExpressionExp(AggregationType::kAnyValue,
                                     ColumnValueExp(ColumnName("", arg_in_col)),
                                     false));
          const std::string want_key = CanonicalColKey(*defer_err_arg_cn);
          err_rethrow = select_rewrite_detail::MapExpression(
              orig_expr, [](const Expression&) { return true; },
              [&](const Expression& n) -> Expression {
                if (n->Type() == TypeTag::kColumnValue &&
                    CanonicalColKey(n->AsColumnValue().GetColumnName()) ==
                        want_key) {
                  return ColumnValueExp(ColumnName("", err_arg_col));
                }
                return n;
              });
        } else {
          err_rethrow = orig_expr;
        }
      } else {
        cnt_col = "__sq_cnt_" + std::to_string(state->sq_seq++);
        rename_single_output_col(&sub, in_col);
        agg_targets.emplace_back(
            val_col, AggregateExpressionExp(
                         AggregationType::kAnyValue,
                         ColumnValueExp(ColumnName("", in_col)), false));
        agg_targets.emplace_back(
            cnt_col,
            AggregateExpressionExp(AggregationType::kCount,
                                   ConstantValueExp(Value(int64_t{1})), false));
      }
      LogicalNodePtr agg_node = builder.Aggregate(
          std::move(sub.node), {}, std::move(agg_targets), "scalar_agg");
      current = builder.CrossJoin(std::move(current), std::move(agg_node));
      append_synth_col(val_col, sub.output_schema.GetColumn(0));
      if (!cnt_col.empty()) {
        append_synth_col(cnt_col,
                         Column(ColumnName("", cnt_col), ValueType::kInt64));
      }
      if (!err_col.empty()) {
        append_synth_col(err_col,
                         Column(ColumnName("", err_col), ValueType::kInt64));
      }
      if (!err_arg_col.empty() && defer_err_arg_col.has_value()) {
        append_synth_col(err_arg_col, *defer_err_arg_col);
      }
      Expression val_expr = ColumnValueExp(ColumnName("", val_col));
      DeferredScalarCol ds{
          .val_col = val_col,
          .cnt_col = std::move(cnt_col),
          .err_col = std::move(err_col),
          .err_rethrow = std::move(err_rethrow),
      };
      out_deferred_scalar_cols->push_back(std::move(ds));
      return val_expr;
    }
    const std::string sub_col = "__sq_" + std::to_string(state->sq_seq++);
    rename_single_output_col(&sub, sub_col);
    current = builder.Apply(std::move(current), std::move(sub.node),
                            JoinKind::kSingle, nullptr, {}, false,
                            std::move(eff_guard), "apply_scalar");
    append_synth_col(sub_col, sub.output_schema.GetColumn(0));
    return ColumnValueExp(ColumnName("", sub_col));
  };
  auto lower_expr_with_subqueries =
      [&](auto&& self, const Expression& expr, const Expression& cur_guard,
          bool in_short_circuit,
          DeferUncorrScalar defer_mode = DeferUncorrScalar::kNone,
          std::vector<DeferredScalarCol>* out_deferred_scalar_cols =
              nullptr) -> StatusOr<Expression> {
    if (!expr) {
      return expr;
    }
    const TypeTag tt = expr->Type();
    if (tt == TypeTag::kAggregateExp || tt == TypeTag::kWindowFunctionExp) {
      return select_rewrite_detail::ContainsQueryExpression(expr)
                 ? StatusOr<Expression>(Status::kNotImplemented)
                 : StatusOr<Expression>(expr);
    }
    if (tt == TypeTag::kQueryExp) {
      return lower_query_expr(expr->AsQueryExpression(), cur_guard,
                              in_short_circuit, /*root_where=*/false,
                              defer_mode, out_deferred_scalar_cols);
    }
    if (!select_rewrite_detail::ContainsQueryExpression(expr)) {
      return QualifyInputExpr(expr, sources, /*allow_star=*/false, &ok,
                              lopts.outer_frames, &synth_cols, &used_outer,
                              active_using);
    }
    if (tt == TypeTag::kFunctionCallExp) {
      // Mirrors EvalCall (expression/function_call_expression.cpp): IF,
      // IFNULL/COALESCE and __between evaluate some arguments only on demand,
      // so a subquery there is lowered under the guard that selects its
      // argument; IFERROR/ISERROR/NULLIFERROR swallow errors raised by their
      // arguments. Every other known builtin (including SAFE_* arithmetic)
      // evaluates all arguments eagerly and propagates their errors.
      const auto& fc = static_cast<const FunctionCallExpression&>(*expr);
      const ScalarFunctionId fid = fc.FuncId();
      const std::vector<Expression>& args = fc.Args();
      // Always forward out_deferred_scalar_cols whenever defer_mode is kept so
      // deferred checks stay outside OR expressions (avoiding lamb:R11 hoisting
      // pure RHS disjuncts ahead of an inline throwing CASE).
      auto lower_arg = [&](const Expression& arg, const Expression& guard,
                           bool short_circuit, DeferUncorrScalar arg_defer,
                           std::vector<DeferredScalarCol>* arg_out =
                               nullptr) -> StatusOr<Expression> {
        ASSIGN_OR_RETURN(
            Expression, lowered,
            self(self, arg, guard, short_circuit, arg_defer, arg_out));
        if (!ok || !lowered) {
          return Status::kNotImplemented;
        }
        return lowered;
      };
      if (fid == ScalarFunctionId::kUnknown) {
        return Status::kNotImplemented;
      }
      if (fid == ScalarFunctionId::kIf) {
        if (args.size() != 3 || !args[0] || !args[1] || !args[2]) {
          return Status::kNotImplemented;
        }
        ASSIGN_OR_RETURN(Expression, cond,
                         lower_arg(args[0], cur_guard, in_short_circuit,
                                   defer_mode, out_deferred_scalar_cols));
        ASSIGN_OR_RETURN(
            Expression, then_arg,
            lower_arg(
                args[1],
                combine_guard(cur_guard, UnaryExpressionExp(
                                             cond, UnaryOperation::kIsTrue)),
                /*short_circuit=*/true, DeferUncorrScalar::kNone));
        ASSIGN_OR_RETURN(
            Expression, else_arg,
            lower_arg(
                args[2],
                combine_guard(cur_guard, UnaryExpressionExp(
                                             cond, UnaryOperation::kIsNotTrue)),
                /*short_circuit=*/true, DeferUncorrScalar::kNone));
        return WithExpressionChildren(
            expr, {std::move(cond), std::move(then_arg), std::move(else_arg)});
      }
      if (fid == ScalarFunctionId::kIfnull ||
          fid == ScalarFunctionId::kCoalesce) {
        std::vector<Expression> lowered_args;
        lowered_args.reserve(args.size());
        Expression all_prior_null = cur_guard;
        for (size_t i = 0; i < args.size(); ++i) {
          if (!args[i]) {
            return Status::kNotImplemented;
          }
          ASSIGN_OR_RETURN(
              Expression, la,
              lower_arg(args[i], all_prior_null, in_short_circuit || i > 0,
                        i == 0 ? defer_mode : DeferUncorrScalar::kNone,
                        i == 0 ? out_deferred_scalar_cols : nullptr));
          all_prior_null = combine_guard(
              all_prior_null, UnaryExpressionExp(la, UnaryOperation::kIsNull));
          lowered_args.push_back(std::move(la));
        }
        return WithExpressionChildren(expr, std::move(lowered_args));
      }
      if (fid == ScalarFunctionId::kInternalBetween) {
        if (args.size() != 3 || !args[0] || !args[1] || !args[2]) {
          return Status::kNotImplemented;
        }
        ASSIGN_OR_RETURN(Expression, lhs,
                         lower_arg(args[0], cur_guard, in_short_circuit,
                                   defer_mode, out_deferred_scalar_cols));
        ASSIGN_OR_RETURN(Expression, lo,
                         lower_arg(args[1], cur_guard, in_short_circuit,
                                   DeferUncorrScalar::kNone));
        // The upper bound is skipped once `lhs >= lo` is FALSE.
        Expression hi_guard = combine_guard(
            cur_guard, UnaryExpressionExp(
                           BinaryExpressionExp(
                               lhs, BinaryOperation::kGreaterThanEquals, lo),
                           UnaryOperation::kIsNotFalse));
        ASSIGN_OR_RETURN(Expression, hi,
                         lower_arg(args[2], hi_guard, /*short_circuit=*/true,
                                   DeferUncorrScalar::kNone));
        return WithExpressionChildren(
            expr, {std::move(lhs), std::move(lo), std::move(hi)});
      }
      if (fid == ScalarFunctionId::kIferror ||
          fid == ScalarFunctionId::kIserror ||
          fid == ScalarFunctionId::kNulliferror) {
        std::vector<Expression> lowered_args;
        lowered_args.reserve(args.size());
        ++error_catch_depth;
        for (size_t i = 0; i < args.size(); ++i) {
          if (!args[i]) {
            --error_catch_depth;
            return Status::kNotImplemented;
          }
          // IFERROR's fallback runs only after its first argument failed;
          // with no expressible guard, only non-raising subqueries (which
          // need none) may be lowered there.
          auto la = lower_arg(args[i], cur_guard, in_short_circuit || i > 0,
                              DeferUncorrScalar::kNone);
          if (!la.HasValue()) {
            --error_catch_depth;
            return la.GetStatus();
          }
          lowered_args.push_back(la.MoveValue());
        }
        --error_catch_depth;
        return WithExpressionChildren(expr, std::move(lowered_args));
      }
    }
    if (tt == TypeTag::kInExp) {
      // Linear IN-list membership stops at the first match, so list elements
      // are demand-evaluated without an expressible guard.
      std::vector<Expression> kids = ExpressionChildren(expr);
      for (size_t i = 0; i < kids.size(); ++i) {
        ASSIGN_OR_RETURN(Expression, nk,
                         self(self, kids[i], i == 0 ? cur_guard : Expression{},
                              in_short_circuit || i > 0,
                              i == 0 ? defer_mode : DeferUncorrScalar::kNone,
                              i == 0 ? out_deferred_scalar_cols : nullptr));
        if (!ok || !nk) {
          return Status::kNotImplemented;
        }
        kids[i] = std::move(nk);
      }
      return WithExpressionChildren(expr, std::move(kids));
    }
    if (tt == TypeTag::kBinaryExp) {
      const auto& b = expr->AsBinaryExpression();
      if (b.Op() == BinaryOperation::kOr || b.Op() == BinaryOperation::kAnd) {
        ASSIGN_OR_RETURN(Expression, lhs,
                         self(self, b.Left(), cur_guard, in_short_circuit,
                              defer_mode, out_deferred_scalar_cols));
        if (!ok || !lhs) {
          return Status::kNotImplemented;
        }
        Expression rhs_guard = combine_guard(
            cur_guard,
            UnaryExpressionExp(lhs, b.Op() == BinaryOperation::kOr
                                        ? UnaryOperation::kIsNotTrue
                                        : UnaryOperation::kIsNotFalse));
        const bool rhs_sc = true;
        ASSIGN_OR_RETURN(
            Expression, rhs,
            self(self, b.Right(), rhs_guard, rhs_sc, DeferUncorrScalar::kNone));
        if (!ok || !rhs) {
          return Status::kNotImplemented;
        }
        return BinaryExpressionExp(std::move(lhs), b.Op(), std::move(rhs));
      }
    }
    if (tt == TypeTag::kCaseExp) {
      const auto& ce = static_cast<const CaseExpression&>(*expr);
      Expression prior_false = cur_guard;
      std::vector<std::pair<Expression, Expression>> new_whens;
      new_whens.reserve(ce.when_clauses_.size());
      for (const auto& [cond, res] : ce.when_clauses_) {
        const bool first_when = new_whens.empty();
        ASSIGN_OR_RETURN(
            Expression, nc,
            self(self, cond, prior_false, in_short_circuit || !first_when,
                 first_when ? defer_mode : DeferUncorrScalar::kNone,
                 first_when ? out_deferred_scalar_cols : nullptr));
        if (!ok || !nc) {
          return Status::kNotImplemented;
        }
        Expression then_guard = combine_guard(
            prior_false, UnaryExpressionExp(nc, UnaryOperation::kIsTrue));
        ASSIGN_OR_RETURN(Expression, nr,
                         self(self, res, then_guard, /*in_short_circuit=*/true,
                              DeferUncorrScalar::kNone));
        if (!ok || !nr) {
          return Status::kNotImplemented;
        }
        prior_false = combine_guard(
            prior_false, UnaryExpressionExp(nc, UnaryOperation::kIsNotTrue));
        new_whens.emplace_back(std::move(nc), std::move(nr));
      }
      Expression ne;
      if (ce.else_clause_) {
        ASSIGN_OR_RETURN(
            Expression, lowered_else,
            self(self, ce.else_clause_, prior_false,
                 /*in_short_circuit=*/true, DeferUncorrScalar::kNone));
        if (!ok || !lowered_else) {
          return Status::kNotImplemented;
        }
        ne = std::move(lowered_else);
      }
      return Expression(std::make_shared<CaseExpression>(
          std::move(new_whens), std::move(ne), ce.IsFromIf()));
    }
    std::vector<Expression> kids = ExpressionChildren(expr);
    const bool eager_node = tt == TypeTag::kBinaryExp ||
                            tt == TypeTag::kUnaryExp ||
                            tt == TypeTag::kFunctionCallExp ||
                            tt == TypeTag::kCastExp || tt == TypeTag::kArrayExp;
    bool prior_kids_safe = true;
    for (Expression& k : kids) {
      const bool can_defer_kid = eager_node && prior_kids_safe &&
                                 defer_mode != DeferUncorrScalar::kNone &&
                                 out_deferred_scalar_cols != nullptr;
      const bool saved_kid_throw = may_throw;
      ASSIGN_OR_RETURN(
          Expression, nk,
          self(self, k, cur_guard, in_short_circuit,
               can_defer_kid ? defer_mode : DeferUncorrScalar::kNone,
               can_defer_kid ? out_deferred_scalar_cols : nullptr));
      if (!ok) {
        return Status::kNotImplemented;
      }
      if ((may_throw && !saved_kid_throw) ||
          (nk && !SafeToReduceEvaluationCountWithSchema(nk, scope_schema))) {
        prior_kids_safe = false;
      }
      k = std::move(nk);
    }
    return WithExpressionChildren(expr, std::move(kids));
  };

  auto contains_scalar_subquery = [](const Expression& root) -> bool {
    if (!root) {
      return false;
    }
    std::vector<Expression> stack{root};
    while (!stack.empty()) {
      Expression cur = std::move(stack.back());
      stack.pop_back();
      if (!cur) {
        continue;
      }
      if (cur->Type() == TypeTag::kQueryExp) {
        const auto& qe = cur->AsQueryExpression();
        if (!qe.Exists() && qe.Test() == nullptr) {
          return true;
        }
        continue;
      }
      for (const Expression& child : ExpressionChildren(cur)) {
        stack.push_back(child);
      }
    }
    return false;
  };
  auto all_scalars_likely_at_most_one = [](const Expression& root) -> bool {
    if (!root) {
      return true;
    }
    std::vector<std::pair<Expression, bool>> stack{{root, false}};
    while (!stack.empty()) {
      auto [cur, under_arith] = std::move(stack.back());
      stack.pop_back();
      if (!cur) {
        continue;
      }
      if (cur->Type() == TypeTag::kQueryExp) {
        const auto& qe = cur->AsQueryExpression();
        if (!qe.Exists() && qe.Test() == nullptr &&
            (under_arith || !qe.Query() ||
             !IsLikelyAtMostOneRowScalarQuery(*qe.Query()))) {
          return false;
        }
        continue;
      }
      bool child_arith = under_arith;
      if (cur->Type() == TypeTag::kBinaryExp) {
        const BinaryOperation op = cur->AsBinaryExpression().Op();
        if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
            op == BinaryOperation::kMultiply ||
            op == BinaryOperation::kDivide || op == BinaryOperation::kModulo) {
          child_arith = true;
        }
      }
      for (const Expression& child : ExpressionChildren(cur)) {
        stack.emplace_back(child, child_arith);
      }
    }
    return true;
  };
  std::vector<std::pair<size_t, Expression>> ordered_subq_conjs;
  ordered_subq_conjs.reserve(subq_where_conjs.size());
  for (size_t idx = 0; idx < subq_where_conjs.size(); ++idx) {
    ordered_subq_conjs.emplace_back(idx, std::move(subq_where_conjs[idx]));
  }
  if (ordered_subq_conjs.size() > 1) {
    // Run EXISTS/IN first, then proven <=1-row scalar subqueries whose outer
    // wrapper does not introduce arithmetic overflow (so e.g. `d.m = (SELECT
    // DISTINCT ...)` can still push down below `i.price > 1.2 * (SELECT AVG)`),
    // leaving remaining scalar conjuncts in SQL order. Deferred throwing checks
    // are restored to `orig_idx` order before emitting the final Selection.
    auto scalar_begin =
        std::stable_partition(ordered_subq_conjs.begin(),
                              ordered_subq_conjs.end(), [&](const auto& item) {
                                return !contains_scalar_subquery(item.second);
                              });
    std::stable_partition(scalar_begin, ordered_subq_conjs.end(),
                          [&](const auto& item) {
                            return all_scalars_likely_at_most_one(item.second);
                          });
  }
  std::vector<std::pair<size_t, Expression>> deferred_subq_unsafe;
  for (size_t i = 0; i < ordered_subq_conjs.size(); ++i) {
    const size_t orig_idx = ordered_subq_conjs[i].first;
    const Expression& sc = ordered_subq_conjs[i].second;
    const bool saved_may_throw = may_throw;
    may_throw = false;
    const bool has_later_or_deferred = i + 1 < ordered_subq_conjs.size() ||
                                       !deferred_unsafe_where.empty() ||
                                       !deferred_subq_unsafe.empty();
    if (sc->Type() == TypeTag::kQueryExp) {
      ASSIGN_OR_RETURN(Expression, unused,
                       lower_query_expr(sc->AsQueryExpression(), {},
                                        /*in_short_circuit=*/false,
                                        /*root_where=*/true));
      (void)unused;
      const bool sc_threw = may_throw;
      may_throw = saved_may_throw || sc_threw;
      if (sc_threw && has_later_or_deferred) {
        return Status::kNotImplemented;
      }
      continue;
    }
    const DeferUncorrScalar defer_mode =
        has_later_or_deferred ? DeferUncorrScalar::kAll
                              : DeferUncorrScalar::kDistinctThrowingOnly;
    std::vector<DeferredScalarCol> deferred_scalar_cols;
    ASSIGN_OR_RETURN(
        Expression, rewritten_sc,
        lower_expr_with_subqueries(lower_expr_with_subqueries, sc, {},
                                   /*in_short_circuit=*/false, defer_mode,
                                   &deferred_scalar_cols));
    if (!ok || !rewritten_sc) {
      may_throw = saved_may_throw || may_throw;
      return Status::kNotImplemented;
    }
    if (deferred_scalar_cols.empty()) {
      auto rw_sc =
          rewrite_predicate(rewritten_sc, scope_schema, /*trust_nn=*/false);
      if (!rw_sc.HasValue() || !rw_sc.Value()) {
        may_throw = saved_may_throw || may_throw;
        return Status::kNotImplemented;
      }
      rewritten_sc = rw_sc.MoveValue();
    }
    const bool apply_threw = may_throw;
    track_safe(rewritten_sc, scope_schema);
    const bool sc_threw = may_throw;
    may_throw = saved_may_throw || sc_threw || !deferred_scalar_cols.empty();
    if (apply_threw &&
        (has_later_or_deferred || !deferred_scalar_cols.empty())) {
      return Status::kNotImplemented;
    }
    if (!deferred_scalar_cols.empty()) {
      Expression deferred_failed;
      std::vector<std::pair<Expression, Expression>> deferred_whens;
      for (const DeferredScalarCol& ds : deferred_scalar_cols) {
        if (!ds.err_col.empty()) {
          Expression gt0 =
              BinaryExpressionExp(ColumnValueExp(ColumnName("", ds.err_col)),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{0})));
          deferred_failed =
              deferred_failed
                  ? BinaryExpressionExp(std::move(deferred_failed),
                                        BinaryOperation::kOr, std::move(gt0))
                  : std::move(gt0);
        }
        if (!ds.cnt_col.empty()) {
          Expression gt1 =
              BinaryExpressionExp(ColumnValueExp(ColumnName("", ds.cnt_col)),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{1})));
          deferred_failed =
              deferred_failed
                  ? BinaryExpressionExp(std::move(deferred_failed),
                                        BinaryOperation::kOr, std::move(gt1))
                  : std::move(gt1);
        }
        append_deferred_scalar_checks(ds, &deferred_whens);
      }
      if (!sc_threw) {
        Expression pre_filter =
            BinaryExpressionExp(std::move(rewritten_sc), BinaryOperation::kOr,
                                std::move(deferred_failed));
        bool attached_to_leaf = false;
        if (deferred_scalar_cols.size() == 1 && current != nullptr &&
            current->expr.operation == LO::kCrossJoin &&
            current->kids.size() == 2 && current->kids[0] != nullptr &&
            current->kids[1] != nullptr &&
            current->kids[1]->expr.operation == LO::kAggregation) {
          const DeferredScalarCol& only_ds = deferred_scalar_cols[0];
          std::string target_rel;
          bool single_rel_ok = true;
          for (const ColumnName& cn : pre_filter->TouchedColumns()) {
            if (cn.schema.empty()) {
              if (cn.name != only_ds.val_col &&
                  (only_ds.cnt_col.empty() || cn.name != only_ds.cnt_col) &&
                  (only_ds.err_col.empty() || cn.name != only_ds.err_col)) {
                single_rel_ok = false;
                break;
              }
            } else {
              const std::string lr = AsciiToLower(cn.schema);
              if (target_rel.empty()) {
                target_rel = lr;
              } else if (target_rel != lr) {
                single_rel_ok = false;
                break;
              }
            }
          }
          if (single_rel_ok && !target_rel.empty()) {
            std::unordered_set<std::string> left_rels;
            for (const std::string& r : current->kids[0]->relations) {
              left_rels.insert(AsciiToLower(r));
            }
            const bool disjoint = std::ranges::none_of(
                current->kids[1]->relations, [&](const std::string& r) {
                  return left_rels.contains(AsciiToLower(r));
                });
            auto count_and_find = [&](auto&& self, LogicalNodePtr& node,
                                      LogicalNodePtr** out_slot,
                                      size_t* count) -> bool {
              if (!node || node->sample_barrier) {
                return false;
              }
              const LO op = node->expr.operation;
              if ((op == LO::kJoin && node->expr.join_type == 0) ||
                  op == LO::kCrossJoin) {
                return node->kids.size() == 2 &&
                       self(self, node->kids[0], out_slot, count) &&
                       self(self, node->kids[1], out_slot, count);
              }
              if (op == LO::kSelection) {
                return node->kids.size() == 1 &&
                       self(self, node->kids[0], out_slot, count);
              }
              if (node->kids.empty() && node->relations.size() == 1 &&
                  AsciiToLower(node->relations[0]) == target_rel) {
                *out_slot = &node;
                ++(*count);
              }
              return node->kids.empty();
            };
            auto refresh_rels =
                [&](auto&& self, normalize::LogicalNode& node,
                    const normalize::LogicalNode* stop_at) -> bool {
              if (&node == stop_at) {
                return true;
              }
              bool found = false;
              for (LogicalNodePtr& k : node.kids) {
                if (k && self(self, *k, stop_at)) {
                  found = true;
                }
              }
              if (found) {
                std::vector<std::string> rels =
                    node.kids.size() == 2
                        ? ConcatRelations(*node.kids[0], *node.kids[1])
                        : node.kids[0]->relations;
                std::ranges::sort(rels);
                const auto dup = std::ranges::unique(rels);
                rels.erase(dup.begin(), dup.end());
                node.relations = std::move(rels);
              }
              return found;
            };
            LogicalNodePtr* target_slot = nullptr;
            size_t matches = 0;
            if (disjoint &&
                count_and_find(count_and_find, current->kids[0], &target_slot,
                               &matches) &&
                matches == 1 && target_slot != nullptr) {
              // Attach the 1-row scalar aggregate directly onto the filtered
              // base relation so Cascades can prune the join before larger
              // fact tables (while `err` stays above in deferred_unsafe_where).
              if (target_slot == &current->kids[0]) {
                current = builder.Join(std::move(current->kids[0]),
                                       std::move(current->kids[1]), LO::kJoin,
                                       0, pre_filter);
              } else {
                LogicalNodePtr left_tree = std::move(current->kids[0]);
                LogicalNodePtr agg_node = std::move(current->kids[1]);
                LogicalNodePtr joined =
                    builder.Join(std::move(*target_slot), std::move(agg_node),
                                 LO::kJoin, 0, pre_filter);
                const normalize::LogicalNode* joined_ptr = joined.get();
                *target_slot = std::move(joined);
                (void)refresh_rels(refresh_rels, *left_tree, joined_ptr);
                current = std::move(left_tree);
              }
              attached_to_leaf = true;
            }
          }
        }
        if (!attached_to_leaf) {
          current = builder.Select(std::move(current), std::move(pre_filter),
                                   "selection");
        }
        deferred_subq_unsafe.emplace_back(
            orig_idx,
            Expression(std::make_shared<CaseExpression>(
                std::move(deferred_whens), ConstantValueExp(Value(true)))));
      } else {
        deferred_subq_unsafe.emplace_back(
            orig_idx, Expression(std::make_shared<CaseExpression>(
                          std::move(deferred_whens), std::move(rewritten_sc))));
      }
      continue;
    }
    if (!apply_threw && sc_threw) {
      deferred_subq_unsafe.emplace_back(orig_idx, std::move(rewritten_sc));
      continue;
    }
    current = builder.Select(std::move(current), std::move(rewritten_sc),
                             "selection");
  }
  if (!deferred_subq_unsafe.empty()) {
    std::stable_sort(
        deferred_subq_unsafe.begin(), deferred_subq_unsafe.end(),
        [](const auto& a, const auto& b) { return a.first < b.first; });
    for (auto& [idx, expr] : deferred_subq_unsafe) {
      (void)idx;
      deferred_unsafe_where.push_back(std::move(expr));
    }
  }
  if (!deferred_unsafe_where.empty()) {
    current = builder.Select(std::move(current),
                             combine_and(deferred_unsafe_where), "selection");
  }

  std::vector<NamedExpression> expanded_select;
  expanded_select.reserve(select.SelectList().size());
  for (const NamedExpression& ne : select.SelectList()) {
    if (!ne.expression) {
      return Status::kNotImplemented;
    }
    if (ne.expression->Type() == TypeTag::kColumnValue &&
        ne.expression->AsColumnValue().GetColumnName().name == "*") {
      if (!lopts.allow_star) {
        return Status::kNotImplemented;
      }
      const std::string& qual =
          ne.expression->AsColumnValue().GetColumnName().schema;
      if (has_using && qual.empty()) {
        std::vector<NamedExpression> star_cols = using_star;
        if (std::ranges::any_of(star_cols, [](const NamedExpression& c) {
              return c.name.empty();
            })) {
          return Status::kNotImplemented;
        }
        if (ne.star_modifiers != nullptr) {
          for (const std::string& ex : ne.star_modifiers->except_columns) {
            if (ex.find('.') != std::string::npos) {
              return Status::kNotImplemented;
            }
            if (std::erase_if(star_cols, [&](const NamedExpression& c) {
                  return IdentifierEquals(c.name, ex);
                }) == 0) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "star modifier column not present in any FROM relation");
            }
          }
          for (const StarReplaceItem& rep : ne.star_modifiers->replace_items) {
            bool found = false;
            for (NamedExpression& c : star_cols) {
              if (IdentifierEquals(c.name, rep.column)) {
                c.expression = rep.expression;
                found = true;
              }
            }
            if (!found) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "star modifier column not present in any FROM relation");
            }
          }
          RETURN_IF_FAIL(
              ApplyStarColumnAliases(*ne.star_modifiers, 0, &star_cols));
        }
        expanded_select.insert(expanded_select.end(),
                               std::make_move_iterator(star_cols.begin()),
                               std::make_move_iterator(star_cols.end()));
        continue;
      }
      size_t matched_srcs = 0;
      const size_t star_start = expanded_select.size();
      std::unordered_set<std::string> resolved_except;
      std::unordered_set<std::string> resolved_replace;
      for (const GwSourceSchema& src : sources) {
        if (!qual.empty() && !IdentifierEquals(qual, src.user_alias)) {
          continue;
        }
        ++matched_srcs;
        for (size_t ci = 0; ci < src.schema.ColumnCount(); ++ci) {
          if (src.schema.GetColumn(ci).Name().name.empty()) {
            return Status::kNotImplemented;
          }
        }
        if (ne.star_modifiers != nullptr) {
          ExpandStarWithModifiers(ne, src.user_alias, src.schema,
                                  &expanded_select, &resolved_except,
                                  &resolved_replace);
        } else {
          for (size_t ci = 0; ci < src.schema.ColumnCount(); ++ci) {
            const std::string& cn = src.schema.GetColumn(ci).Name().name;
            expanded_select.emplace_back(
                cn, ColumnValueExp(ColumnName(src.user_alias, cn)));
          }
        }
      }
      if (matched_srcs == 0) {
        return Status::kNotImplemented;
      }
      if (ne.star_modifiers != nullptr) {
        if (resolved_except.size() !=
                ne.star_modifiers->except_columns.size() ||
            resolved_replace.size() !=
                ne.star_modifiers->replace_items.size()) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "star modifier column not present in any FROM relation");
        }
        RETURN_IF_FAIL(ApplyStarColumnAliases(*ne.star_modifiers, star_start,
                                              &expanded_select));
      }
      continue;
    }
    if (ne.star_modifiers != nullptr) {
      return Status::kNotImplemented;
    }
    expanded_select.push_back(ne);
  }
  if (expanded_select.empty()) {
    return Status::kNotImplemented;
  }

  const bool has_agg =
      select.IsGroupAll() || !select.GroupBy().empty() ||
      select.Having() != nullptr ||
      std::ranges::any_of(expanded_select,
                          [](const NamedExpression& ne) {
                            return ExprContainsAggregate(ne.expression);
                          }) ||
      (select.Qualify() != nullptr &&
       ExprContainsAggregate(select.Qualify())) ||
      std::ranges::any_of(select.OrderBy(), [](const auto& t) {
        return ExprContainsAggregate(t.expression);
      });

  const bool has_select_subquery =
      std::ranges::any_of(expanded_select, [](const NamedExpression& ne) {
        return select_rewrite_detail::ContainsQueryExpression(ne.expression);
      });
  // ORDER BY terms carrying their own subquery (not an ordinal of a select
  // item) are lowered like select-list subqueries: before projection when the
  // statement is ungrouped, after aggregation otherwise. HAVING subqueries
  // are lowered after aggregation, ahead of any select-list subquery, so rows
  // HAVING rejects never evaluate (or raise from) select-list subqueries.
  std::vector<Expression> order_exprs;
  order_exprs.reserve(select.OrderBy().size());
  bool has_order_subquery = false;
  for (const SelectStatement::OrderByTerm& t : select.OrderBy()) {
    order_exprs.push_back(t.expression);
    if (t.expression && !t.ordinal_resolved &&
        select_rewrite_detail::ContainsQueryExpression(t.expression)) {
      has_order_subquery = true;
    }
  }
  const bool has_having_subquery =
      select.Having() != nullptr &&
      select_rewrite_detail::ContainsQueryExpression(select.Having());
  const bool any_post_from_subquery =
      has_select_subquery || has_order_subquery || has_having_subquery;
  const bool defer_select_subquery_post_agg = any_post_from_subquery && has_agg;
  if (has_unnest_with_prior && any_post_from_subquery) {
    return Status::kNotImplemented;
  }
  if (defer_select_subquery_post_agg && has_using) {
    return Status::kNotImplemented;
  }
  if (any_post_from_subquery) {
    if (!lopts.allow_subquery) {
      return Status::kNotImplemented;
    }
    if (!defer_select_subquery_post_agg) {
      for (NamedExpression& ne : expanded_select) {
        if (!select_rewrite_detail::ContainsQueryExpression(ne.expression)) {
          continue;
        }
        ASSIGN_OR_RETURN(Expression, rewritten_ne,
                         lower_expr_with_subqueries(
                             lower_expr_with_subqueries, ne.expression, {},
                             /*in_short_circuit=*/false));
        if (!ok || !rewritten_ne) {
          return Status::kNotImplemented;
        }
        ne.expression = std::move(rewritten_ne);
      }
      for (size_t oi = 0; oi < order_exprs.size(); ++oi) {
        if (select.OrderBy()[oi].ordinal_resolved ||
            !select_rewrite_detail::ContainsQueryExpression(order_exprs[oi])) {
          continue;
        }
        ASSIGN_OR_RETURN(Expression, rewritten_ord,
                         lower_expr_with_subqueries(
                             lower_expr_with_subqueries, order_exprs[oi], {},
                             /*in_short_circuit=*/false));
        if (!ok || !rewritten_ord) {
          return Status::kNotImplemented;
        }
        order_exprs[oi] = std::move(rewritten_ord);
      }
    }
  }

  std::vector<Expression> group_keys;
  std::unordered_set<std::string> group_key_set;
  std::unordered_map<std::string, ColumnName> group_key_exprs;
  std::unordered_set<std::string> group_key_synth_names;
  if (!select.IsGroupAll()) {
    group_keys.reserve(select.GroupBy().size());
    std::unordered_set<std::string> group_key_expr_seen;
    auto add_expr_group_key = [&](Expression qk) -> Status {
      const std::string key_str = qk->ToString();
      if (group_key_expr_seen.insert(key_str).second) {
        const std::string synth_name =
            "group_key_" + std::to_string(group_keys.size());
        for (const GwSourceSchema& src : sources) {
          for (size_t ci = 0; ci < src.schema.ColumnCount(); ++ci) {
            if (IdentifierEquals(src.schema.GetColumn(ci).Name().name,
                                 synth_name)) {
              return Status::kNotImplemented;
            }
          }
        }
        for (const NamedExpression& ne : expanded_select) {
          if (!ne.name.empty() && IdentifierEquals(ne.name, synth_name)) {
            return Status::kNotImplemented;
          }
        }
        track_safe(qk, combined_schema);
        group_key_exprs.emplace(key_str, ColumnName("", synth_name));
        group_key_synth_names.insert(AsciiToLower(synth_name));
        group_keys.push_back(std::move(qk));
      }
      return Status::kSuccess;
    };
    for (const Expression& k : select.GroupBy()) {
      if (k->Type() == TypeTag::kConstantValue) {
        group_keys.push_back(k);
        continue;
      }
      if (k->Type() == TypeTag::kColumnValue) {
        Expression resolved =
            ResolveInputColumnExpr(sources, k->AsColumnValue().GetColumnName(),
                                   nullptr, nullptr, nullptr, active_using);
        if (!resolved) {
          return Status::kNotImplemented;
        }
        if (resolved->Type() == TypeTag::kColumnValue) {
          const ColumnName& rcn = resolved->AsColumnValue().GetColumnName();
          if (group_key_set.insert(CanonicalColKey(rcn)).second) {
            group_keys.push_back(std::move(resolved));
          }
        } else {
          RETURN_IF_FAIL(add_expr_group_key(std::move(resolved)));
        }
        continue;
      }
      Expression qk = QualifyInputExpr(k, sources, /*allow_star=*/false, &ok,
                                       nullptr, nullptr, nullptr, active_using);
      if (!ok || !qk) {
        return Status::kNotImplemented;
      }
      RETURN_IF_FAIL(add_expr_group_key(std::move(qk)));
    }
  }

  std::vector<NamedExpression> agg_targets;
  std::unordered_map<std::string, std::string> agg_intern;
  auto rewrite_post_agg = [&](auto&& self, const Expression& expr,
                              bool allow_top_level_query =
                                  false) -> Expression {
    if (!ok || !expr) {
      return expr;
    }
    const TypeTag tt = expr->Type();
    if (tt == TypeTag::kQueryExp) {
      if (allow_top_level_query) {
        return expr;
      }
      ok = false;
      return {};
    }
    if (tt == TypeTag::kAggregateExp) {
      if (!has_agg) {
        ok = false;
        return {};
      }
      // `AGG(x) FILTER (WHERE p)` over a NULL-ignoring basic aggregate is
      // normalized to `AGG(CASE WHEN p THEN x END)` (COUNT(*) counts the
      // `1` sentinel): both skip rows where `p` is not TRUE, evaluate `x`
      // only when `p` is TRUE, and agree on empty groups, while the CASE form
      // keeps every filter-blind aggregate rule and executor fast path.
      Expression norm_expr = expr;
      if (const auto& src = expr->AsAggregateExpression();
          src.HasWhereFilter()) {
        if (ExpressionContainsQuery(src.WhereFilter()) ||
            ExprContainsAggregate(src.WhereFilter()) ||
            ExprContainsWindow(src.WhereFilter())) {
          ok = false;
          return {};
        }
        norm_expr = NormalizeAggregateFilterToCase(expr);
      }
      const auto& agg = norm_expr->AsAggregateExpression();
      const bool partial_ok = agg.GetPartialMode() != PartialAggMode::kNone &&
                              (agg.GetType() == AggregationType::kSum ||
                               agg.GetType() == AggregationType::kAvg);
      const bool distinct_ok =
          lopts.allow_distinct_agg && IsSupportedLogicalDistinctAgg(agg);
      const bool elem_type_ok = agg.ArrayElementSqlType().empty() ||
                                partial_ok ||
                                agg.ArrayElementSqlType() == "UINT64";
      if ((agg.Distinct() && !distinct_ok) || agg.NeedsGroupContext() ||
          !agg.InnerGroupBy().empty() || !agg.InnerOrderBy().empty() ||
          agg.InnerLimit().has_value() ||
          agg.Having() != AggregateHavingModifier::kNone ||
          !agg.TrailingArgs().empty() || agg.SecondaryArg() != nullptr ||
          !elem_type_ok || agg.GetNullHandling() != NullHandling::kDefault ||
          (agg.GetPartialMode() != PartialAggMode::kNone && !partial_ok)) {
        ok = false;
        return {};
      }
      Expression qagg = norm_expr;
      Expression qch = agg.Child();
      if (qch != nullptr) {
        qch = QualifyInputExpr(
            agg.Child(), sources,
            /*allow_star=*/agg.GetType() == AggregationType::kCount &&
                !agg.Distinct(),
            &ok, nullptr, nullptr, nullptr, active_using);
        if (!ok) {
          return {};
        }
      }
      Expression qfilter = agg.WhereFilter();
      if (qfilter != nullptr) {
        qfilter = QualifyInputExpr(qfilter, sources, /*allow_star=*/false, &ok,
                                   nullptr, nullptr, nullptr, active_using);
        if (!ok || !qfilter) {
          ok = false;
          return {};
        }
      }
      if (qch != agg.Child() || qfilter != agg.WhereFilter()) {
        auto rebuilt = std::make_shared<AggregateExpression>(
            agg.GetType(), std::move(qch), agg.Distinct());
        rebuilt->SetPartialMode(agg.GetPartialMode());
        if (!agg.ArrayElementSqlType().empty()) {
          rebuilt->SetArrayElementSqlType(agg.ArrayElementSqlType());
        }
        if (qfilter != nullptr) {
          rebuilt->SetWhereFilter(std::move(qfilter));
        }
        qagg = std::move(rebuilt);
      }
      const std::string key =
          qagg->ToString() + "#" +
          std::to_string(static_cast<int>(agg.GetPartialMode())) + "#" +
          agg.ArrayElementSqlType();
      auto [it, inserted] = agg_intern.emplace(key, std::string{});
      if (inserted) {
        it->second = "__gw_agg_" + std::to_string(agg_targets.size());
        agg_targets.emplace_back(it->second, std::move(qagg));
      }
      return ColumnValueExp(ColumnName("", it->second));
    }
    if (tt == TypeTag::kWindowFunctionExp) {
      return RewriteWindowChildren(
          expr->AsWindowFunctionCallExpression(),
          [&](const Expression& sub) { return self(self, sub); }, &ok);
    }
    if (!group_key_exprs.empty() && tt != TypeTag::kColumnValue &&
        !ExprContainsAggregate(expr) && !ExprContainsWindow(expr) &&
        !select_rewrite_detail::ContainsQueryExpression(expr)) {
      bool qok = true;
      Expression qexpr =
          QualifyInputExpr(expr, sources, /*allow_star=*/false, &qok, nullptr,
                           nullptr, nullptr, active_using);
      if (qok && qexpr) {
        if (const auto git = group_key_exprs.find(qexpr->ToString());
            git != group_key_exprs.end()) {
          return ColumnValueExp(git->second);
        }
      }
    }
    if (tt == TypeTag::kColumnValue) {
      const ColumnName& cn = expr->AsColumnValue().GetColumnName();
      if (cn.schema.empty() &&
          ((cn.name.starts_with("__gw_agg_") &&
            std::ranges::any_of(
                agg_targets,
                [&](const NamedExpression& t) { return t.name == cn.name; })) ||
           group_key_synth_names.contains(AsciiToLower(cn.name)))) {
        return expr;
      }
      Expression resolved =
          ResolveInputColumnExpr(sources, cn, lopts.outer_frames, &synth_cols,
                                 &used_outer, active_using);
      if (!resolved) {
        ok = false;
        return {};
      }
      if (has_agg) {
        if (resolved->Type() == TypeTag::kColumnValue) {
          if (!group_key_set.contains(
                  CanonicalColKey(resolved->AsColumnValue().GetColumnName()))) {
            ok = false;
            return {};
          }
        } else {
          const auto git = group_key_exprs.find(resolved->ToString());
          if (git == group_key_exprs.end()) {
            ok = false;
            return {};
          }
          return ColumnValueExp(git->second);
        }
      }
      return resolved;
    }
    std::vector<Expression> kids = ExpressionChildren(expr);
    bool changed = false;
    for (Expression& k : kids) {
      Expression nk = self(self, k, allow_top_level_query);
      if (!ok) {
        return {};
      }
      if (nk != k) {
        k = std::move(nk);
        changed = true;
      }
    }
    return changed ? WithExpressionChildren(expr, std::move(kids)) : expr;
  };

  std::unordered_map<std::string, Expression> orig_nonwin_aliases;
  std::unordered_map<std::string, size_t> raw_alias_counts;
  for (const NamedExpression& ne : expanded_select) {
    if (!ne.name.empty()) {
      const std::string low = AsciiToLower(ne.name);
      if (low.starts_with("__gw_")) {
        return Status::kNotImplemented;
      }
      ++raw_alias_counts[low];
    }
  }
  auto sources_have_bare_col = [&](std::string_view col_name) {
    for (const GwSourceSchema& src : sources) {
      for (size_t ci = 0; ci < src.schema.ColumnCount(); ++ci) {
        if (IdentifierEquals(src.schema.GetColumn(ci).Name().name, col_name)) {
          return true;
        }
      }
    }
    return false;
  };
  for (const NamedExpression& ne : expanded_select) {
    if (!ne.name.empty() && ne.expression &&
        !ExprContainsWindow(ne.expression) &&
        !select_rewrite_detail::ContainsQueryExpression(ne.expression) &&
        raw_alias_counts[AsciiToLower(ne.name)] == 1 &&
        !sources_have_bare_col(ne.name)) {
      orig_nonwin_aliases.emplace(AsciiToLower(ne.name), ne.expression);
    }
  }

  Expression having_expr;
  if (select.Having() != nullptr) {
    Expression expanded = ExpandBareAliases(
        select.Having(), orig_nonwin_aliases, &ok, has_having_subquery);
    if (!ok || !expanded) {
      return Status::kNotImplemented;
    }
    having_expr =
        rewrite_post_agg(rewrite_post_agg, expanded, has_having_subquery);
    if (!ok || !having_expr || ExprContainsWindow(having_expr)) {
      return Status::kNotImplemented;
    }
  }

  std::vector<NamedExpression> win_specs;
  std::unordered_map<std::string, std::string> win_intern;
  auto extract_windows = [&](auto&& self,
                             const Expression& expr) -> Expression {
    if (!ok || !expr) {
      return expr;
    }
    if (expr->Type() == TypeTag::kWindowFunctionExp) {
      for (const Expression& ch : ExpressionChildren(expr)) {
        if (ExprContainsWindow(ch)) {
          ok = false;
          return {};
        }
      }
      const std::string key = expr->ToString();
      auto [it, inserted] = win_intern.emplace(key, std::string{});
      if (inserted) {
        it->second = "$win" + std::to_string(win_specs.size());
        win_specs.emplace_back(it->second, expr);
      }
      return ColumnValueExp(ColumnName("", it->second));
    }
    std::vector<Expression> kids = ExpressionChildren(expr);
    bool changed = false;
    for (Expression& k : kids) {
      Expression nk = self(self, k);
      if (!ok) {
        return {};
      }
      if (nk != k) {
        k = std::move(nk);
        changed = true;
      }
    }
    return changed ? WithExpressionChildren(expr, std::move(kids)) : expr;
  };

  std::vector<NamedExpression> proj_items;
  std::vector<std::string> orig_out_names;
  proj_items.reserve(expanded_select.size());
  orig_out_names.reserve(expanded_select.size());
  std::unordered_map<std::string, Expression> rewritten_select_aliases;
  std::unordered_map<std::string, size_t> alias_counts;
  for (const NamedExpression& ne : expanded_select) {
    if (!ne.expression || ne.star_modifiers != nullptr) {
      return Status::kNotImplemented;
    }
    Expression post = rewrite_post_agg(rewrite_post_agg, ne.expression,
                                       defer_select_subquery_post_agg);
    if (!ok || !post) {
      return Status::kNotImplemented;
    }
    if (!ne.name.empty() && raw_alias_counts[AsciiToLower(ne.name)] == 1) {
      rewritten_select_aliases.emplace(AsciiToLower(ne.name), post);
    }
    Expression vis = extract_windows(extract_windows, post);
    if (!ok || !vis) {
      return Status::kNotImplemented;
    }
    std::string out_name = ne.name;
    if (out_name.empty() && ne.expression->Type() == TypeTag::kColumnValue) {
      out_name = ne.expression->AsColumnValue().GetColumnName().name;
    }
    if (!out_name.empty()) {
      ++alias_counts[AsciiToLower(out_name)];
    }
    orig_out_names.push_back(out_name);
    proj_items.emplace_back(std::move(out_name), std::move(vis));
  }

  Expression qualify_expr;
  if (select.Qualify() != nullptr) {
    Expression expanded =
        ExpandBareAliases(select.Qualify(), rewritten_select_aliases, &ok);
    if (!ok || !expanded) {
      return Status::kNotImplemented;
    }
    Expression post = rewrite_post_agg(rewrite_post_agg, expanded);
    if (!ok || !post) {
      return Status::kNotImplemented;
    }
    qualify_expr = extract_windows(extract_windows, post);
    if (!ok || !qualify_expr) {
      return Status::kNotImplemented;
    }
  }

  const size_t visible_columns = proj_items.size();
  bool hid_ord = false;
  bool renamed_vis = false;
  std::vector<NamedExpression> sort_keys;
  std::vector<bool> sort_ascending;
  std::vector<std::optional<bool>> sort_nulls_first;
  sort_keys.reserve(select.OrderBy().size());
  sort_ascending.reserve(select.OrderBy().size());
  sort_nulls_first.reserve(select.OrderBy().size());
  const bool has_empty_out =
      std::ranges::any_of(orig_out_names, &std::string::empty);
  const auto needs_unique_vis = [&](size_t idx) {
    const std::string& nm = orig_out_names[idx];
    if (nm.empty()) {
      return true;
    }
    const std::string low = AsciiToLower(nm);
    if (const auto it = alias_counts.find(low);
        it != alias_counts.end() && it->second > 1) {
      return true;
    }
    return has_empty_out && low.starts_with("$col");
  };
  const auto bind_vis_slot = [&](size_t idx,
                                 const Expression& collate_arg = {}) {
    if (needs_unique_vis(idx)) {
      proj_items[idx].name = "__gw_vis_" + std::to_string(idx);
      renamed_vis = true;
    }
    const std::string& slot_name = !proj_items[idx].name.empty()
                                       ? proj_items[idx].name
                                       : orig_out_names[idx];
    Expression key_expr = ColumnValueExp(ColumnName("", slot_name));
    if (collate_arg != nullptr) {
      key_expr = FunctionCallExp("collate", {std::move(key_expr), collate_arg});
    }
    sort_keys.emplace_back("", std::move(key_expr));
  };
  for (size_t term_idx = 0; term_idx < select.OrderBy().size(); ++term_idx) {
    const SelectStatement::OrderByTerm& term = select.OrderBy()[term_idx];
    if (!term.expression) {
      return Status::kNotImplemented;
    }
    sort_ascending.push_back(term.ascending);
    sort_nulls_first.push_back(term.nulls_first);
    if (term.ordinal_resolved) {
      if (term.resolved_ordinal < 1 ||
          term.resolved_ordinal > visible_columns) {
        return Status::kNotImplemented;
      }
      Expression collate_arg;
      if (term.expression->Type() == TypeTag::kFunctionCallExp) {
        const auto& fn = term.expression->AsFunctionCallExpression();
        if (IdentifierEquals(fn.FuncName(), "collate") &&
            fn.Args().size() == 2 && fn.Args()[1] != nullptr) {
          collate_arg = fn.Args()[1];
        }
      }
      bind_vis_slot(term.resolved_ordinal - 1, collate_arg);
      continue;
    }
    {
      const ExpressionBase* raw_ord = term.expression.get();
      if (raw_ord->Type() == TypeTag::kFunctionCallExp) {
        const auto& fn = raw_ord->AsFunctionCallExpression();
        if (IdentifierEquals(fn.FuncName(), "collate") &&
            fn.Args().size() == 2 && fn.Args()[0] != nullptr) {
          raw_ord = fn.Args()[0].get();
        }
      }
      if (raw_ord->Type() == TypeTag::kConstantValue) {
        const Value& v = raw_ord->AsConstantValue().GetValue();
        if (v.type == ValueType::kInt64 && !v.IsNull()) {
          return Status::kNotImplemented;
        }
      }
    }
    if (term.expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& cn = term.expression->AsColumnValue().GetColumnName();
      if (cn.schema.empty() && !cn.name.empty()) {
        const std::string low = AsciiToLower(cn.name);
        if (const auto cit = alias_counts.find(low);
            cit != alias_counts.end()) {
          if (cit->second > 1) {
            return StatusError(StatusCode::kInvalidArgument,
                               "Column name " + cn.name + " is ambiguous");
          }
          if (cit->second == 1) {
            for (size_t i = 0; i < visible_columns; ++i) {
              if (IdentifierEquals(orig_out_names[i], cn.name)) {
                bind_vis_slot(i);
                goto next_order_term;
              }
            }
          }
        }
      }
    }
    {
      Expression post =
          rewrite_post_agg(rewrite_post_agg, order_exprs[term_idx],
                           defer_select_subquery_post_agg);
      if (!ok || !post) {
        return Status::kNotImplemented;
      }
      Expression ord_vis = extract_windows(extract_windows, post);
      if (!ok || !ord_vis) {
        return Status::kNotImplemented;
      }
      const std::string printed = ord_vis->ToString();
      bool matched = false;
      for (size_t i = 0; i < visible_columns; ++i) {
        if (proj_items[i].expression &&
            proj_items[i].expression->ToString() == printed) {
          const std::string& nm = orig_out_names[i];
          if (nm.empty() || alias_counts[AsciiToLower(nm)] == 1) {
            bind_vis_slot(i);
            matched = true;
            break;
          }
        }
      }
      if (!matched) {
        const std::string hidden =
            "__gw_ord_" + std::to_string(sort_keys.size());
        proj_items.emplace_back(hidden, std::move(ord_vis));
        sort_keys.emplace_back("", ColumnValueExp(ColumnName("", hidden)));
        hid_ord = true;
      }
    }
  next_order_term:;
  }

  if (lopts.require_agg_and_window &&
      (agg_targets.empty() || win_specs.empty())) {
    return Status::kNotImplemented;
  }
  const bool key_only_group_by =
      has_agg && agg_targets.empty() && !group_keys.empty();
  if (has_agg && agg_targets.empty() && !key_only_group_by) {
    return Status::kNotImplemented;
  }
  if (qualify_expr != nullptr && win_specs.empty()) {
    return Status::kNotImplemented;
  }
  if ((select.Distinct() && hid_ord) ||
      (has_agg && !key_only_group_by &&
       !SupportsLogicalAggTargets(
           group_keys, agg_targets,
           lopts.allow_distinct_agg && win_specs.empty()))) {
    return Status::kNotImplemented;
  }
  std::vector<NamedExpression> key_proj_items;
  if (key_only_group_by) {
    key_proj_items.reserve(group_keys.size());
    std::unordered_map<std::string, ColumnName> col_key_remap;
    for (size_t i = 0; i < group_keys.size(); ++i) {
      const Expression& k = group_keys[i];
      if (k->Type() == TypeTag::kColumnValue) {
        const std::string nm = "__gw_gkey_" + std::to_string(i);
        col_key_remap.emplace(
            CanonicalColKey(k->AsColumnValue().GetColumnName()),
            ColumnName("", nm));
        key_proj_items.emplace_back(nm, k);
      } else {
        key_proj_items.emplace_back("group_key_" + std::to_string(i), k);
      }
    }
    auto remap_key_cols = [&](auto&& self, const Expression& e) -> Expression {
      if (!e) {
        return e;
      }
      if (e->Type() == TypeTag::kWindowFunctionExp) {
        bool wok = true;
        return RewriteWindowChildren(
            e->AsWindowFunctionCallExpression(),
            [&](const Expression& sub) { return self(self, sub); }, &wok);
      }
      if (e->Type() == TypeTag::kColumnValue) {
        const ColumnName& cn = e->AsColumnValue().GetColumnName();
        if (const auto rit = col_key_remap.find(CanonicalColKey(cn));
            rit != col_key_remap.end()) {
          return ColumnValueExp(rit->second);
        }
        return e;
      }
      std::vector<Expression> kids = ExpressionChildren(e);
      bool changed = false;
      for (Expression& ch : kids) {
        Expression nch = self(self, ch);
        if (nch != ch) {
          ch = std::move(nch);
          changed = true;
        }
      }
      return changed ? WithExpressionChildren(e, std::move(kids)) : e;
    };
    if (!col_key_remap.empty()) {
      having_expr = remap_key_cols(remap_key_cols, having_expr);
      qualify_expr = remap_key_cols(remap_key_cols, qualify_expr);
      for (NamedExpression& ws : win_specs) {
        ws.expression = remap_key_cols(remap_key_cols, ws.expression);
      }
      for (NamedExpression& pi : proj_items) {
        pi.expression = remap_key_cols(remap_key_cols, pi.expression);
      }
      for (NamedExpression& sk : sort_keys) {
        sk.expression = remap_key_cols(remap_key_cols, sk.expression);
      }
    }
  }
  if (hid_ord || renamed_vis) {
    for (size_t i = 0; i < visible_columns; ++i) {
      if (needs_unique_vis(i)) {
        proj_items[i].name = "__gw_vis_" + std::to_string(i);
      }
    }
  }

  auto agg_cannot_throw = [&](const Expression& e, const Schema& sc) -> bool {
    if (!e || e->Type() != TypeTag::kAggregateExp) {
      return false;
    }
    const auto& agg = e->AsAggregateExpression();
    if (agg.Distinct() || agg.NeedsGroupContext() || agg.HasWhereFilter() ||
        agg.GetNullHandling() != NullHandling::kDefault) {
      return false;
    }
    // Type of the unique schema column a bare-column aggregate argument names
    // (kNull when the argument is not such a column).
    auto plain_column_arg_type = [&]() -> ValueType {
      if (agg.GetPartialMode() != PartialAggMode::kNone ||
          !agg.ArrayElementSqlType().empty() || agg.Child() == nullptr ||
          agg.Child()->Type() != TypeTag::kColumnValue ||
          agg.SecondaryArg() != nullptr || !agg.TrailingArgs().empty() ||
          !agg.InnerOrderBy().empty() || agg.InnerLimit().has_value() ||
          agg.Having() != AggregateHavingModifier::kNone) {
        return ValueType::kNull;
      }
      const ColumnName& cn = agg.Child()->AsColumnValue().GetColumnName();
      int matches = 0;
      ValueType col_type = ValueType::kNull;
      for (slot_t i = 0; i < sc.ColumnCount(); ++i) {
        if (sc.GetColumn(i).Name() == cn) {
          col_type = sc.GetColumn(i).Type();
          ++matches;
        }
      }
      return matches == 1 ? col_type : ValueType::kNull;
    };
    if (agg.GetType() == AggregationType::kAvg) {
      // Non-distinct AVG over a unique DOUBLE column accumulates in ExactF64Sum
      // and divides in IEEE 754 double without an overflow/Inf throw (only the
      // unreachable count == INT64_MAX guard matches kCount below).
      return plain_column_arg_type() == ValueType::kDouble;
    }
    if (agg.GetType() == AggregationType::kMin ||
        agg.GetType() == AggregationType::kMax) {
      // MIN/MAX of one column only compare values of that column's single
      // scalar type (and collation); NULLs are skipped and NaN orders
      // without error, so no input can make them raise.
      switch (plain_column_arg_type()) {
        case ValueType::kInt64:
        case ValueType::kVarChar:
        case ValueType::kDouble:
        case ValueType::kDate:
        case ValueType::kBytes:
        case ValueType::kNumeric:
        case ValueType::kTimestamp:
        case ValueType::kDatetime:
        case ValueType::kTime:
          return true;
        default:
          return false;
      }
    }
    if (agg.GetType() != AggregationType::kCount &&
        agg.GetType() != AggregationType::kAnyValue) {
      return false;
    }
    return !agg.Child() ||
           SafeToReduceEvaluationCountWithSchema(agg.Child(), sc);
  };
  for (const NamedExpression& at : agg_targets) {
    if (!agg_cannot_throw(at.expression, combined_schema)) {
      track_safe(at.expression, combined_schema);
    }
  }
  Schema inferred_out_schema;
  DomainProofs domains;
  Schema post_agg_schema_cache;
  bool pre_proj_may_throw = true;
  Schema proj_input_schema;
  const bool compute_out_after_post_agg =
      defer_select_subquery_post_agg && lopts.compute_output_schema;
  const bool need_post_agg_probe =
      lopts.compute_output_schema || defer_select_subquery_post_agg ||
      having_expr != nullptr || qualify_expr != nullptr;
  if (need_post_agg_probe) {
    Plan probe =
        std::make_shared<ValuesPlan>(combined_schema, std::vector<Row>{});
    if (key_only_group_by) {
      probe =
          std::make_shared<ProjectionPlan>(std::move(probe), key_proj_items);
    } else if (has_agg) {
      AggregatePayload pl;
      pl.group_keys.reserve(group_keys.size());
      for (size_t i = 0; i < group_keys.size(); ++i) {
        const Expression& k = group_keys[i];
        pl.group_keys.emplace_back(k->Type() == TypeTag::kColumnValue
                                       ? k->AsColumnValue().GetColumnName().name
                                       : ("group_key_" + std::to_string(i)),
                                   k);
      }
      pl.aggregates = agg_targets;
      probe = std::make_shared<AggregationPlan>(std::move(probe), std::move(pl),
                                                AggregationStrategy::kHash);
    }
    post_agg_schema_cache = probe->GetSchema();
    const Schema& post_agg_schema = post_agg_schema_cache;
    if (having_expr != nullptr && !has_having_subquery) {
      const Schema having_sc = append_outer_frames(post_agg_schema);
      ASSIGN_OR_RETURN(
          Expression, rw_having,
          rewrite_predicate(having_expr, having_sc, /*trust_nn=*/false));
      having_expr = std::move(rw_having);
    }
    track_safe(having_expr, post_agg_schema);
    if (!win_specs.empty()) {
      for (const NamedExpression& ws : win_specs) {
        for (const Expression& ch : ExpressionChildren(ws.expression)) {
          track_safe(ch, post_agg_schema);
        }
      }
      probe = std::make_shared<WindowPlan>(std::move(probe), win_specs);
    }
    const Schema post_win_schema = probe->GetSchema();
    if (qualify_expr != nullptr) {
      const Schema qualify_sc = append_outer_frames(post_win_schema);
      ASSIGN_OR_RETURN(
          Expression, rw_qualify,
          rewrite_predicate(qualify_expr, qualify_sc, /*trust_nn=*/false));
      qualify_expr = std::move(rw_qualify);
    }
    track_safe(qualify_expr, post_win_schema);
    if (!compute_out_after_post_agg && lopts.compute_output_schema) {
      const bool saved_pre_proj_throw = may_throw || !win_specs.empty();
      std::vector<NamedExpression> vis_items;
      vis_items.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns; ++i) {
        track_safe(proj_items[i].expression, post_win_schema);
        vis_items.emplace_back(orig_out_names[i], proj_items[i].expression);
      }
      for (size_t i = visible_columns; i < proj_items.size(); ++i) {
        track_safe(proj_items[i].expression, post_win_schema);
      }
      pre_proj_may_throw = saved_pre_proj_throw;
      if (!pre_proj_may_throw && may_throw) {
        proj_input_schema = post_win_schema;
      }
      probe = std::make_shared<ProjectionPlan>(std::move(probe),
                                               std::move(vis_items));
      const Schema& raw_sc = probe->GetSchema();
      if (raw_sc.ColumnCount() != visible_columns) {
        return Status::kNotImplemented;
      }
      if (select.Sources().empty() || lopts.in_setop_branch) {
        for (size_t i = 0; i < visible_columns; ++i) {
          if (HasUntrustedResolveType(proj_items[i].expression)) {
            return Status::kNotImplemented;
          }
        }
      }
      inferred_out_schema = StripSchemaQualifiers(raw_sc, orig_out_names);
      domains.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns; ++i) {
        domains.push_back(
            ProjectedDomain(proj_items[i].expression, sources, agg_targets));
      }
    }
  }

  std::vector<std::string> internal_vis_names;
  internal_vis_names.reserve(visible_columns);
  for (size_t i = 0; i < visible_columns; ++i) {
    internal_vis_names.push_back(
        !proj_items[i].name.empty() ? proj_items[i].name : orig_out_names[i]);
  }

  if (key_only_group_by) {
    current = builder.Project(std::move(current), std::move(key_proj_items),
                              "group_keys");
    current = builder.Distinct(std::move(current), "group_distinct");
    if (having_expr != nullptr && !has_having_subquery) {
      current =
          builder.Select(std::move(current), std::move(having_expr), "having");
    }
  } else if (has_agg) {
    current = builder.Aggregate(std::move(current), std::move(group_keys),
                                std::move(agg_targets), "aggregation");
    if (having_expr != nullptr && !has_having_subquery) {
      current =
          builder.Select(std::move(current), std::move(having_expr), "having");
    }
  }
  if (!win_specs.empty()) {
    std::vector<std::string> part_order;
    std::unordered_map<std::string, std::vector<NamedExpression>> part_targets;
    std::unordered_map<std::string, std::vector<Expression>> part_keys;
    for (NamedExpression& spec : win_specs) {
      const auto& call = spec.expression->AsWindowFunctionCallExpression();
      std::string sig = std::to_string(call.partition_by.size()) + ":";
      for (const Expression& p : call.partition_by) {
        const std::string txt = p ? p->ToString() : std::string{};
        sig += std::to_string(txt.size()) + ":" + txt;
      }
      if (!part_targets.contains(sig)) {
        part_order.push_back(sig);
        part_keys.emplace(sig, call.partition_by);
      }
      part_targets[sig].push_back(std::move(spec));
    }
    for (const std::string& sig : part_order) {
      current = builder.Window(std::move(current), std::move(part_targets[sig]),
                               std::move(part_keys[sig]), "window|" + sig);
    }
  }
  if (qualify_expr != nullptr) {
    current =
        builder.Select(std::move(current), std::move(qualify_expr), "qualify");
  }
  if (defer_select_subquery_post_agg) {
    if (key_only_group_by || !win_specs.empty() || qualify_expr != nullptr) {
      return Status::kNotImplemented;
    }
    std::vector<GwSourceSchema> post_agg_sources;
    std::unordered_map<std::string, size_t> alias_idx;
    std::vector<std::vector<Column>> grouped_cols;
    std::vector<std::string> group_aliases;
    for (size_t i = 0; i < post_agg_schema_cache.ColumnCount(); ++i) {
      const Column& c = post_agg_schema_cache.GetColumn(i);
      const std::string key = AsciiToLower(c.Name().schema);
      auto [it, inserted] = alias_idx.emplace(key, group_aliases.size());
      if (inserted) {
        group_aliases.push_back(c.Name().schema);
        grouped_cols.emplace_back();
      }
      grouped_cols[it->second].push_back(c);
    }
    std::unordered_map<std::string, std::string> internal_to_user;
    for (const GwSourceSchema& src : sources) {
      internal_to_user.emplace(AsciiToLower(src.internal_alias),
                               src.user_alias);
    }
    post_agg_sources.reserve(group_aliases.size());
    for (size_t i = 0; i < group_aliases.size(); ++i) {
      const auto uit = internal_to_user.find(AsciiToLower(group_aliases[i]));
      // Only direct grouping keys retain their qualified input identity;
      // aggregate and computed key slots have bare synthetic names.
      DomainProofs key_domains;
      for (const Column& c : grouped_cols[i]) {
        key_domains.push_back(InputDomain(c.Name(), sources));
      }
      post_agg_sources.push_back(GwSourceSchema{
          .user_alias =
              uit != internal_to_user.end() ? uit->second : group_aliases[i],
          .internal_alias = group_aliases[i],
          .schema = Schema(group_aliases[i], std::move(grouped_cols[i])),
          .domains = std::move(key_domains),
      });
    }
    std::vector<NamedExpression> pre_sq_proj;
    pre_sq_proj.reserve(post_agg_schema_cache.ColumnCount());
    for (size_t i = 0; i < post_agg_schema_cache.ColumnCount(); ++i) {
      const ColumnName& cn = post_agg_schema_cache.GetColumn(i).Name();
      pre_sq_proj.emplace_back(cn.schema.empty() ? cn.name : std::string{},
                               ColumnValueExp(cn));
    }
    // Expose grouping keys alongside aggregate targets so decorrelate's
    // CollectNodeOutputCols sees them above kAggregation.
    current = builder.Project(std::move(current), std::move(pre_sq_proj),
                              "post_agg_cols");
    post_agg_shadow_sources = std::move(sources);
    sources = std::move(post_agg_sources);
    scope_schema = post_agg_schema_cache;
    combined_schema = post_agg_schema_cache;
    synth_cols.clear();
    if (has_having_subquery) {
      ASSIGN_OR_RETURN(
          Expression, lowered_having,
          lower_expr_with_subqueries(lower_expr_with_subqueries, having_expr,
                                     {}, /*in_short_circuit=*/false));
      if (!ok || !lowered_having) {
        return Status::kNotImplemented;
      }
      ASSIGN_OR_RETURN(
          Expression, rw_having,
          rewrite_predicate(lowered_having, append_outer_frames(scope_schema),
                            /*trust_nn=*/false));
      track_safe(rw_having, scope_schema);
      current =
          builder.Select(std::move(current), std::move(rw_having), "having");
    }
    for (NamedExpression& pi : proj_items) {
      if (!select_rewrite_detail::ContainsQueryExpression(pi.expression)) {
        continue;
      }
      ASSIGN_OR_RETURN(
          Expression, rewritten_pi,
          lower_expr_with_subqueries(lower_expr_with_subqueries, pi.expression,
                                     {}, /*in_short_circuit=*/false));
      if (!ok || !rewritten_pi) {
        return Status::kNotImplemented;
      }
      pi.expression = std::move(rewritten_pi);
    }
    if (compute_out_after_post_agg) {
      const bool saved_pre_proj_throw = may_throw || !win_specs.empty();
      Plan probe =
          std::make_shared<ValuesPlan>(combined_schema, std::vector<Row>{});
      std::vector<NamedExpression> vis_items;
      vis_items.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns; ++i) {
        track_safe(proj_items[i].expression, combined_schema);
        vis_items.emplace_back(orig_out_names[i], proj_items[i].expression);
      }
      for (size_t i = visible_columns; i < proj_items.size(); ++i) {
        track_safe(proj_items[i].expression, combined_schema);
      }
      pre_proj_may_throw = saved_pre_proj_throw;
      if (!pre_proj_may_throw && may_throw) {
        proj_input_schema = combined_schema;
      }
      probe = std::make_shared<ProjectionPlan>(std::move(probe),
                                               std::move(vis_items));
      const Schema& raw_sc = probe->GetSchema();
      if (raw_sc.ColumnCount() != visible_columns) {
        return Status::kNotImplemented;
      }
      if (select.Sources().empty() || lopts.in_setop_branch) {
        for (size_t i = 0; i < visible_columns; ++i) {
          if (HasUntrustedResolveType(proj_items[i].expression)) {
            return Status::kNotImplemented;
          }
        }
      }
      inferred_out_schema = StripSchemaQualifiers(raw_sc, orig_out_names);
    }
  }
  current =
      builder.Project(std::move(current), std::move(proj_items), "projection");
  if (select.Distinct()) {
    current = builder.Distinct(std::move(current), "distinct");
  }
  const bool use_topn =
      !sort_keys.empty() && select.HasLimit() && select.Limit() > 0;
  if (!sort_keys.empty()) {
    if (use_topn) {
      current = builder.TopN(std::move(current), std::move(sort_keys),
                             std::move(sort_ascending),
                             std::move(sort_nulls_first), select.Limit(),
                             select.Offset(), select.WithTies(), "topn");
    } else {
      current = builder.Sort(std::move(current), std::move(sort_keys),
                             std::move(sort_ascending),
                             std::move(sort_nulls_first), "sort");
    }
  }
  if (!use_topn &&
      ((select.HasLimit() && select.Limit() > 0) || select.Offset() > 0)) {
    current =
        builder.Limit(std::move(current),
                      select.HasLimit() ? std::optional<size_t>(select.Limit())
                                        : std::nullopt,
                      select.Offset(), "limit");
  }

  LoweredSelect out;
  out.node = wrap_anchors(std::move(current));
  out.output_schema = std::move(inferred_out_schema);
  out.domains = std::move(domains);
  out.orig_out_names = std::move(orig_out_names);
  out.internal_vis_names = std::move(internal_vis_names);
  out.needs_trim = hid_ord || renamed_vis;
  out.may_throw = may_throw;
  out.pre_proj_may_throw = pre_proj_may_throw || !select.OrderBy().empty();
  out.used_outer = used_outer;
  out.proj_input_schema = std::move(proj_input_schema);
  return out;
}

StatusOr<Plan> FinalizeLoweredRootSelect(
    const SelectStatement& select, LogicalPlanBuilder& builder,
    LoweredSelect lowered, const Database* database,
    feedback::CeFeedbackCache* ce_feedback, TransactionContext& ctx,
    const OptimizerOptions& opts,
    const std::unordered_set<std::string>* builder_expr_rules = nullptr) {
  if (!lowered.node) {
    return Status::kNotImplemented;
  }
  if (ce_feedback != nullptr && database != nullptr &&
      !ctx.HasUncommittedStatsUpdate()) {
    for (const auto& [rel, phys] : builder.BaseTables()) {
      (void)rel;
      if (auto t = ctx.GetTable(phys); t.HasValue() && t.Value() != nullptr) {
        const std::string lower = AsciiToLower(t.Value()->GetSchema().Name());
        (void)ce_feedback->SyncTableStatsEpoch(
            lower, database->TableStatsEpoch(lower));
      }
    }
  }
  const bool order_has_volatile =
      !select.OrderBy().empty() &&
      (std::ranges::any_of(select.OrderBy(),
                           [](const SelectStatement::OrderByTerm& t) {
                             return t.expression &&
                                    ContainsVolatileCall(t.expression);
                           }) ||
       std::ranges::any_of(select.SelectList(), [](const NamedExpression& ne) {
         return ne.expression && ContainsVolatileCall(ne.expression);
       }));
  if (select.HasLimit() && select.Limit() > 0 && !order_has_volatile) {
    constexpr size_t kMax = std::numeric_limits<size_t>::max();
    builder.MutableRootRequired().limit_hint =
        select.Offset() > kMax - select.Limit()
            ? kMax
            : select.Offset() + select.Limit();
  }
  builder.MutableRootRequired().access_method = opts.access_method;

  ASSIGN_OR_RETURN(LogicalOptimizeResult, res,
                   Optimizer::OptimizeLogical(
                       builder.Finish(std::move(lowered.node)), ctx, opts));
  Plan plan = std::move(res.plan);
  if (plan == nullptr) {
    return Status::kNotImplemented;
  }
  if (builder_expr_rules != nullptr && !builder_expr_rules->empty()) {
    PlanExplainInfo info = plan->ExplainInfo();
    std::vector<std::string> parts;
    size_t pos = 0;
    while (pos < info.applied_rules.size()) {
      const size_t comma = info.applied_rules.find(',', pos);
      const size_t end =
          comma == std::string::npos ? info.applied_rules.size() : comma;
      if (end > pos) {
        parts.push_back(info.applied_rules.substr(pos, end - pos));
      }
      pos = comma == std::string::npos ? info.applied_rules.size() : comma + 1;
    }
    for (const std::string& er : *builder_expr_rules) {
      parts.push_back("expr:" + er);
    }
    std::ranges::sort(parts);
    parts.erase(std::ranges::unique(parts).begin(), parts.end());
    info.applied_rules.clear();
    for (size_t i = 0; i < parts.size(); ++i) {
      if (i > 0) {
        info.applied_rules.push_back(',');
      }
      info.applied_rules += parts[i];
    }
    plan->SetExplainInfo(std::move(info));
  }
  if (lowered.needs_trim) {
    const Schema& psc = plan->GetSchema();
    const size_t visible_columns = lowered.orig_out_names.size();
    std::vector<NamedExpression> trim;
    trim.reserve(visible_columns);
    for (size_t i = 0; i < visible_columns && i < psc.ColumnCount(); ++i) {
      trim.emplace_back(lowered.orig_out_names[i],
                        ColumnValueExp(psc.GetColumn(i).Name()));
    }
    auto wrapped = std::make_shared<ProjectionPlan>(plan, std::move(trim));
    wrapped->SetExplainInfo(plan->ExplainInfo());
    if (plan->DependsOnSnapshotProof()) {
      wrapped->MarkDependsOnSnapshotProof();
    }
    if (plan->SearchIncomplete()) {
      wrapped->MarkSearchIncomplete();
    }
    plan = std::move(wrapped);
  }
  if (select.HasLimit() && select.Limit() == 0) {
    auto empty = std::make_shared<EmptyPlan>(plan);
    empty->SetExplainInfo(plan->ExplainInfo());
    plan = std::move(empty);
  }
  return plan;
}

}  // namespace

StatusOr<Plan> TryOptimizeGroupedWindowSelect(
    const SelectStatement& select,
    const std::unordered_map<std::string, Plan>& derived_plans,
    const Database* database, feedback::CeFeedbackCache* ce_feedback,
    TransactionContext& ctx, const OptimizerOptions& opts) {
  LogicalPlanBuilder builder;
  LowerSelectState state{.builder = &builder, .ctx = &ctx, .opts = &opts};
  LowerSelectOptions lopts;
  lopts.require_agg_and_window = true;
  lopts.is_root = true;
  lopts.derived_plans = &derived_plans;
  std::unordered_set<std::string> builder_expr_rules;
  std::optional<ScopedExpressionRuleTrace> builder_trace(std::in_place,
                                                         &builder_expr_rules);
  ASSIGN_OR_RETURN(
      LoweredSelect, lowered,
      LowerSelectToLogicalNode(select, {}, lopts, &state, /*depth=*/0));
  builder_trace.reset();
  return FinalizeLoweredRootSelect(select, builder, std::move(lowered),
                                   database, ce_feedback, ctx, opts,
                                   &builder_expr_rules);
}

StatusOr<Plan> TryOptimizeLogicalSelect(const SelectStatement& select,
                                        const Database* database,
                                        feedback::CeFeedbackCache* ce_feedback,
                                        TransactionContext& ctx,
                                        const OptimizerOptions& opts) {
  LogicalPlanBuilder builder;
  LowerSelectState state{.builder = &builder, .ctx = &ctx, .opts = &opts};
  LowerSelectOptions lopts;
  lopts.allow_with = true;
  lopts.allow_inline_derived = true;
  lopts.allow_star = true;
  lopts.allow_setop = true;
  lopts.allow_distinct_agg = true;
  lopts.allow_subquery = true;
  lopts.is_root = true;
  std::unordered_set<std::string> builder_expr_rules;
  std::optional<ScopedExpressionRuleTrace> builder_trace(std::in_place,
                                                         &builder_expr_rules);
  ASSIGN_OR_RETURN(
      LoweredSelect, lowered,
      LowerSelectToLogicalNode(select, {}, lopts, &state, /*depth=*/0));
  builder_trace.reset();
  return FinalizeLoweredRootSelect(select, builder, std::move(lowered),
                                   database, ce_feedback, ctx, opts,
                                   &builder_expr_rules);
}

}  // namespace tinylamb
