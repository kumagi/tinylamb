/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/logical_plan_builder.hpp"

#include <limits>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/set_operation_plan.hpp"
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

namespace {

bool SameSetOpScalarDomain(const Schema& left, const Schema& right) {
  if (left.ColumnCount() == 0 || left.ColumnCount() != right.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < left.ColumnCount(); ++i) {
    const Column& a = left.GetColumn(i);
    const Column& b = right.GetColumn(i);
    if (a.Type() == ValueType::kNull || a.Type() == ValueType::kStruct ||
        a.Type() == ValueType::kArray || a.Projected({}) != b.Projected({})) {
      return false;
    }
  }
  return true;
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

}  // namespace tinylamb
