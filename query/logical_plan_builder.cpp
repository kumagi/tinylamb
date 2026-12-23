/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/logical_plan_builder.hpp"

#include <algorithm>
#include <limits>
#include <memory>
#include <ranges>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/rewrite.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/empty_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/sql_normalizer.hpp"
#include "table/table.hpp"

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

namespace {

bool ExprContainsWindow(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr), ExprContainsWindow);
}

bool IsSupportedGwSource(const SelectSource& src, bool allow_derived) {
  if (src.unnest || src.is_lateral || src.from_nested_join ||
      !src.nested_sources.empty() || src.sample.has_value() ||
      !src.using_columns.empty() || src.vector_search.has_value()) {
    return false;
  }
  if (src.query != nullptr && !allow_derived) {
    return false;
  }
  if (src.query == nullptr && src.table.empty()) {
    return false;
  }
  if (src.join_type == JoinType::kLeft) {
    return src.join_condition != nullptr;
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

struct GwSourceSchema {
  std::string alias;
  Schema schema;
};

bool ResolveInputColumn(const std::vector<GwSourceSchema>& sources,
                        const ColumnName& col, ColumnName* out) {
  if (col.name.empty() || col.name == "*") {
    return false;
  }
  size_t matches = 0;
  ColumnName found;
  for (const GwSourceSchema& src : sources) {
    if (!col.schema.empty() && !IdentifierEquals(col.schema, src.alias)) {
      continue;
    }
    const int off = src.schema.Offset(ColumnName("", col.name));
    if (off >= 0) {
      found = ColumnName(
          src.alias,
          src.schema.GetColumn(static_cast<size_t>(off)).Name().name);
      ++matches;
    }
  }
  if (matches != 1) {
    return false;
  }
  *out = std::move(found);
  return true;
}

Expression QualifyInputExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr, const std::vector<GwSourceSchema>& sources,
    bool allow_star, bool* ok) {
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
    ColumnName resolved;
    if (!ResolveInputColumn(sources, cn, &resolved)) {
      *ok = false;
      return {};
    }
    return ColumnValueExp(std::move(resolved));
  }
  std::vector<Expression> kids = ExpressionChildren(expr);
  bool changed = false;
  for (Expression& k : kids) {
    Expression nk = QualifyInputExpr(k, sources, allow_star, ok);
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

// Stops at kAggregateExp because aggregate arguments bind to input FROM
// columns rather than SELECT-list aliases. Outside aggregates, bare aliases
// match legacy subst_having (query/sql_engine.cpp) precedence.
Expression ExpandBareAliases(  // NOLINT(misc-no-recursion)
    const Expression& expr,
    const std::unordered_map<std::string, Expression>& aliases, bool* ok) {
  if (!*ok || !expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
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
          return ExpandBareAliases(sub, aliases, ok);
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
    Expression nk = ExpandBareAliases(k, aliases, ok);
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

StatusOr<Plan> TryOptimizeGroupedWindowSelect(
    const SelectStatement& select,
    const std::unordered_map<std::string, Plan>& derived_plans,
    const Database* database, feedback::CeFeedbackCache* ce_feedback,
    TransactionContext& ctx, const OptimizerOptions& opts) {
  if (!select.WithQueries().empty() || !select.UnionAll().empty() ||
      select.GetSetOperationTree() != nullptr ||
      !select.GroupingSets().empty() || !select.GroupingSetKeys().empty() ||
      select.Sources().empty() || select.SelectList().empty() ||
      select.HasDistinctOn() || select.AsStruct() || select.IsGroupAll() ||
      select.IsGroupByAll()) {
    return Status::kNotImplemented;
  }
  if (select.WithTies() &&
      (!select.HasLimit() || select.Limit() == 0 || select.OrderBy().empty())) {
    return Status::kNotImplemented;
  }
  if (select.Having() && ExprContainsWindow(select.Having())) {
    return Status::kNotImplemented;
  }
  for (const Expression& k : select.GroupBy()) {
    if (!k || k->Type() != TypeTag::kColumnValue) {
      return Status::kNotImplemented;
    }
  }

  struct PreparedGwSource {
    std::string alias;
    std::string lower_alias;
    JoinType join_type{JoinType::kInner};
    Expression qualified_on;
    LogicalNodePtr leaf;
  };
  LogicalPlanBuilder builder;
  std::vector<GwSourceSchema> sources;
  std::vector<PreparedGwSource> prepared;
  sources.reserve(select.Sources().size());
  prepared.reserve(select.Sources().size());
  std::unordered_set<std::string> seen_aliases;
  bool has_left_join = false;
  bool ok = true;

  for (size_t si = 0; si < select.Sources().size(); ++si) {
    const SelectSource& src = select.Sources()[si];
    if (!IsSupportedGwSource(src, /*allow_derived=*/true)) {
      return Status::kNotImplemented;
    }
    const std::string alias = select_rewrite_detail::SourceEffectiveName(src);
    const std::string lower_alias = AsciiToLower(alias);
    if (alias.empty() || !seen_aliases.insert(lower_alias).second) {
      return Status::kNotImplemented;
    }
    if (si == 0 && src.join_condition != nullptr) {
      return Status::kNotImplemented;
    }
    LogicalNodePtr leaf;
    Schema leaf_schema;
    if (src.query != nullptr) {
      const auto dit = derived_plans.find(alias);
      if (dit == derived_plans.end() || dit->second == nullptr ||
          dit->second->GetSchema().ColumnCount() == 0) {
        return Status::kNotImplemented;
      }
      Plan dp = dit->second;
      leaf_schema = dp->GetSchema();
      leaf = builder.Derived(alias, std::move(dp));
    } else {
      auto tbl_or = ctx.GetTable(src.table);
      if (!tbl_or.HasValue() || tbl_or.Value() == nullptr) {
        return Status::kNotImplemented;
      }
      leaf_schema = tbl_or.Value()->GetSchema();
      leaf = builder.Scan(alias, src.table);
    }
    for (size_t ci = 0; ci < leaf_schema.ColumnCount(); ++ci) {
      if (AsciiToLower(leaf_schema.GetColumn(ci).Name().name)
              .starts_with("__gw_")) {
        return Status::kNotImplemented;
      }
    }
    sources.push_back({alias, std::move(leaf_schema)});
    Expression qualified_on;
    if (src.join_condition != nullptr) {
      if (src.join_type == JoinType::kLeft) {
        has_left_join = true;
      }
      qualified_on = QualifyInputExpr(src.join_condition, sources,
                                      /*allow_star=*/false, &ok);
      if (!ok || !qualified_on) {
        return Status::kNotImplemented;
      }
    }
    prepared.push_back(PreparedGwSource{.alias = alias,
                                        .lower_alias = lower_alias,
                                        .join_type = src.join_type,
                                        .qualified_on = std::move(qualified_on),
                                        .leaf = std::move(leaf)});
  }

  Schema combined_schema;
  for (const GwSourceSchema& src : sources) {
    std::vector<Column> qcols;
    qcols.reserve(src.schema.ColumnCount());
    for (size_t ci = 0; ci < src.schema.ColumnCount(); ++ci) {
      Column c = src.schema.GetColumn(ci);
      c.Name() = ColumnName(src.alias, c.Name().name);
      qcols.push_back(std::move(c));
    }
    Schema part("", std::move(qcols));
    combined_schema = combined_schema.ColumnCount() == 0
                          ? std::move(part)
                          : (combined_schema + part);
  }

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
  if (select.WhereClause() != nullptr) {
    Expression qualified_where = QualifyInputExpr(select.WhereClause(), sources,
                                                  /*allow_star=*/false, &ok);
    if (!ok || !qualified_where) {
      return Status::kNotImplemented;
    }
    ExpressionRewriter pred_rw(opts.expression_rules);
    pred_rw.set_schema(&combined_schema, !has_left_join);
    auto rw_or = pred_rw.TryRewrite(qualified_where);
    if (!rw_or.HasValue() || !rw_or.Value()) {
      return Status::kNotImplemented;
    }
    std::vector<Expression> flat;
    split_and(split_and, rw_or.Value(), &flat);
    where_conjs.reserve(flat.size());
    for (Expression& c : flat) {
      auto rels = collect_rels(c);
      where_conjs.push_back(
          ScopedConjunct{.expr = std::move(c), .rels = std::move(rels)});
    }
  }

  // Build the join tree while attaching eligible multi-table WHERE/ON conjuncts
  // directly onto INNER/CROSS edges (avoiding trapped CrossJoins beneath a root
  // Selection, matching Optimizer::Optimize's QueryData lowering). Within each
  // contiguous INNER/CROSS run, greedily pick a source connected to the
  // accumulated relation set so comma joins written dimension-first stay
  // connected for DP-Hyp.
  LogicalNodePtr current;
  std::unordered_set<std::string> acc_rels;
  auto can_attach_edge = [&](const ScopedConjunct& sc,
                             const std::string& next_rel) {
    if (sc.placed || sc.rels.size() < 2 || !sc.rels.contains(next_rel)) {
      return false;
    }
    return std::ranges::all_of(sc.rels, [&](const std::string& r) {
      return r == next_rel || acc_rels.contains(r);
    });
  };
  for (size_t i = 0; i < prepared.size();) {
    if (i > 0 && prepared[i].join_type == JoinType::kLeft) {
      PreparedGwSource& ps = prepared[i];
      current =
          builder.Join(std::move(current), std::move(ps.leaf), LO::kOuterJoin,
                       /*join_type=*/0, std::move(ps.qualified_on));
      acc_rels.insert(ps.lower_alias);
      ++i;
      continue;
    }
    size_t run_end = i + 1;
    while (run_end < prepared.size() &&
           prepared[run_end].join_type != JoinType::kLeft) {
      ++run_end;
    }
    std::vector<ScopedConjunct> run_on_conjs;
    for (size_t r = i; r < run_end; ++r) {
      if (prepared[r].qualified_on != nullptr) {
        std::vector<Expression> flat;
        split_and(split_and, prepared[r].qualified_on, &flat);
        for (Expression& c : flat) {
          auto rels = collect_rels(c);
          run_on_conjs.push_back(
              ScopedConjunct{.expr = std::move(c), .rels = std::move(rels)});
        }
        prepared[r].qualified_on.reset();
      }
    }
    std::vector<bool> used(run_end - i, false);
    for (size_t step = 0; step < run_end - i; ++step) {
      size_t pick = run_end - i;
      if (current != nullptr) {
        for (size_t off = 0; off < run_end - i; ++off) {
          if (used[off]) {
            continue;
          }
          const std::string& cand = prepared[i + off].lower_alias;
          const bool connected =
              std::ranges::any_of(run_on_conjs,
                                  [&](const ScopedConjunct& sc) {
                                    return can_attach_edge(sc, cand);
                                  }) ||
              std::ranges::any_of(where_conjs, [&](const ScopedConjunct& sc) {
                return can_attach_edge(sc, cand);
              });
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
      PreparedGwSource& ps = prepared[i + pick];
      if (current == nullptr) {
        current = std::move(ps.leaf);
      } else {
        std::vector<Expression> edge_preds;
        for (ScopedConjunct& sc : run_on_conjs) {
          if (can_attach_edge(sc, ps.lower_alias)) {
            sc.placed = true;
            edge_preds.push_back(std::move(sc.expr));
          }
        }
        for (ScopedConjunct& sc : where_conjs) {
          if (can_attach_edge(sc, ps.lower_alias)) {
            sc.placed = true;
            edge_preds.push_back(std::move(sc.expr));
          }
        }
        if (edge_preds.empty()) {
          current = builder.CrossJoin(std::move(current), std::move(ps.leaf));
        } else {
          current = builder.Join(std::move(current), std::move(ps.leaf),
                                 LO::kJoin, 0, combine_and(edge_preds));
        }
      }
      acc_rels.insert(ps.lower_alias);
    }
    std::vector<Expression> leftover_on;
    for (ScopedConjunct& sc : run_on_conjs) {
      if (!sc.placed) {
        leftover_on.push_back(std::move(sc.expr));
      }
    }
    if (!leftover_on.empty()) {
      current = builder.Select(std::move(current), combine_and(leftover_on),
                               "selection");
    }
    i = run_end;
  }

  std::vector<Expression> remaining_where;
  for (ScopedConjunct& sc : where_conjs) {
    if (!sc.placed) {
      remaining_where.push_back(std::move(sc.expr));
    }
  }
  if (!remaining_where.empty()) {
    current = builder.Select(std::move(current), combine_and(remaining_where),
                             "selection");
  }

  std::vector<Expression> group_keys;
  std::unordered_set<std::string> group_key_set;
  group_keys.reserve(select.GroupBy().size());
  for (const Expression& k : select.GroupBy()) {
    ColumnName resolved;
    if (!ResolveInputColumn(sources, k->AsColumnValue().GetColumnName(),
                            &resolved)) {
      return Status::kNotImplemented;
    }
    if (group_key_set.insert(CanonicalColKey(resolved)).second) {
      group_keys.push_back(ColumnValueExp(std::move(resolved)));
    }
  }

  std::vector<NamedExpression> agg_targets;
  std::unordered_map<std::string, std::string> agg_intern;
  auto rewrite_post_agg = [&](auto&& self,
                              const Expression& expr) -> Expression {
    if (!ok || !expr) {
      return expr;
    }
    const TypeTag tt = expr->Type();
    if (tt == TypeTag::kQueryExp) {
      ok = false;
      return {};
    }
    if (tt == TypeTag::kAggregateExp) {
      const auto& agg = expr->AsAggregateExpression();
      if (agg.Distinct() || agg.NeedsGroupContext() || agg.HasWhereFilter() ||
          !agg.InnerGroupBy().empty() || !agg.InnerOrderBy().empty() ||
          agg.InnerLimit().has_value() || !agg.ArrayElementSqlType().empty() ||
          agg.GetNullHandling() != NullHandling::kDefault ||
          agg.GetPartialMode() != PartialAggMode::kNone) {
        ok = false;
        return {};
      }
      Expression qagg = expr;
      if (agg.Child() != nullptr) {
        Expression qch = QualifyInputExpr(
            agg.Child(), sources,
            /*allow_star=*/agg.GetType() == AggregationType::kCount, &ok);
        if (!ok) {
          return {};
        }
        if (qch != agg.Child()) {
          qagg = AggregateExpressionExp(agg.GetType(), std::move(qch), false);
        }
      }
      const std::string key = qagg->ToString();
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
    if (tt == TypeTag::kColumnValue) {
      const ColumnName& cn = expr->AsColumnValue().GetColumnName();
      if (cn.schema.empty() && cn.name.starts_with("__gw_agg_") &&
          std::ranges::any_of(agg_targets, [&](const NamedExpression& t) {
            return t.name == cn.name;
          })) {
        return expr;
      }
      ColumnName resolved;
      if (!ResolveInputColumn(sources, cn, &resolved) ||
          !group_key_set.contains(CanonicalColKey(resolved))) {
        ok = false;
        return {};
      }
      return ColumnValueExp(std::move(resolved));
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

  std::unordered_map<std::string, Expression> orig_nonwin_aliases;
  std::unordered_map<std::string, size_t> raw_alias_counts;
  for (const NamedExpression& ne : select.SelectList()) {
    if (!ne.name.empty()) {
      const std::string low = AsciiToLower(ne.name);
      if (low.starts_with("__gw_")) {
        return Status::kNotImplemented;
      }
      ++raw_alias_counts[low];
    }
  }
  for (const NamedExpression& ne : select.SelectList()) {
    if (!ne.name.empty() && ne.expression &&
        !ExprContainsWindow(ne.expression) &&
        raw_alias_counts[AsciiToLower(ne.name)] == 1) {
      orig_nonwin_aliases.emplace(AsciiToLower(ne.name), ne.expression);
    }
  }

  Expression having_expr;
  if (select.Having() != nullptr) {
    Expression expanded =
        ExpandBareAliases(select.Having(), orig_nonwin_aliases, &ok);
    if (!ok || !expanded) {
      return Status::kNotImplemented;
    }
    having_expr = rewrite_post_agg(rewrite_post_agg, expanded);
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
        it->second = "__gw_win_" + std::to_string(win_specs.size());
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
  proj_items.reserve(select.SelectList().size());
  orig_out_names.reserve(select.SelectList().size());
  std::unordered_map<std::string, Expression> rewritten_select_aliases;
  std::unordered_map<std::string, size_t> alias_counts;
  for (const NamedExpression& ne : select.SelectList()) {
    if (!ne.expression || ne.star_modifiers != nullptr) {
      return Status::kNotImplemented;
    }
    Expression post = rewrite_post_agg(rewrite_post_agg, ne.expression);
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
  const auto bind_vis_slot = [&](size_t idx) {
    if (needs_unique_vis(idx)) {
      proj_items[idx].name = "__gw_vis_" + std::to_string(idx);
      renamed_vis = true;
    }
    sort_keys.emplace_back(
        "", ColumnValueExp(ColumnName("", proj_items[idx].name)));
  };
  for (const SelectStatement::OrderByTerm& term : select.OrderBy()) {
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
      bind_vis_slot(term.resolved_ordinal - 1);
      continue;
    }
    if (term.expression->Type() == TypeTag::kConstantValue) {
      const Value& v = term.expression->AsConstantValue().GetValue();
      if (v.type == ValueType::kInt64 && !v.IsNull()) {
        return Status::kNotImplemented;
      }
    }
    if (term.expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& cn = term.expression->AsColumnValue().GetColumnName();
      if (cn.schema.empty() && !cn.name.empty()) {
        const std::string low = AsciiToLower(cn.name);
        if (const auto cit = alias_counts.find(low);
            cit != alias_counts.end() && cit->second == 1) {
          for (size_t i = 0; i < visible_columns; ++i) {
            if (IdentifierEquals(orig_out_names[i], cn.name)) {
              bind_vis_slot(i);
              goto next_order_term;
            }
          }
        }
      }
    }
    {
      Expression post = rewrite_post_agg(rewrite_post_agg, term.expression);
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

  if (agg_targets.empty() || win_specs.empty() ||
      (select.Distinct() && hid_ord) ||
      !Optimizer::SupportsGrouping(group_keys, agg_targets)) {
    return Status::kNotImplemented;
  }
  if (hid_ord || renamed_vis) {
    for (size_t i = 0; i < visible_columns; ++i) {
      if (needs_unique_vis(i)) {
        proj_items[i].name = "__gw_vis_" + std::to_string(i);
      }
    }
  }

  current = builder.Aggregate(std::move(current), std::move(group_keys),
                              std::move(agg_targets), "aggregation");
  if (having_expr != nullptr) {
    current =
        builder.Select(std::move(current), std::move(having_expr), "having");
  }
  {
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
  if (select.HasLimit() && select.Limit() > 0) {
    constexpr size_t kMax = std::numeric_limits<size_t>::max();
    builder.MutableRootRequired().limit_hint =
        select.Offset() > kMax - select.Limit()
            ? kMax
            : select.Offset() + select.Limit();
  }
  builder.MutableRootRequired().access_method = opts.access_method;

  ASSIGN_OR_RETURN(LogicalOptimizeResult, res,
                   Optimizer::OptimizeLogical(
                       builder.Finish(std::move(current)), ctx, opts));
  Plan plan = std::move(res.plan);
  if (plan == nullptr) {
    return Status::kNotImplemented;
  }
  if (hid_ord || renamed_vis) {
    const Schema& psc = plan->GetSchema();
    std::vector<NamedExpression> trim;
    trim.reserve(visible_columns);
    for (size_t i = 0; i < visible_columns && i < psc.ColumnCount(); ++i) {
      trim.emplace_back(orig_out_names[i],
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

}  // namespace tinylamb
