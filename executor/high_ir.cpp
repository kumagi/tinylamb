/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/high_ir.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <sstream>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/lowering_admission.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/statement.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/derived_input_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/free_join_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/minmax_index_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
#include "plan/output_statistics.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/rpt_transfer_pass.hpp"
#include "plan/sample_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/unnest_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/vector_search_plan.hpp"
#include "plan/window_plan.hpp"
namespace tinylamb {
using namespace high_detail;
namespace {
using PK = PlanKind;
using std::make_shared;
using std::optional;
using std::vector;
namespace rg = std::ranges;
template <typename T>
const T* As(const PlanBase* b) noexcept {
  return static_cast<const T*>(b);
}
bool EnvOff(const char* name) { return platform::EnvTruthy(name); }
// Derive the parent memo's statistics without retaining the producer plan.
// Domain estimates follow direct column references through transparent maps.
DerivedInputPlan::Properties InputProperties(const Plan& child,
                                             const HighProgram::Tail& code) {
  const auto& last = code.back();
  const auto& schema = last.schema;
  const auto& first = code.front();
  const auto* scan = first.Scan().get();
  const auto rows = first.op == HighOp::kPublishedInput ? first.input_rows
                    : scan && scan->vector_search ? scan->vector_search->top_k
                                                  : 1;
  DerivedInputPlan::Properties out{
      .schema = schema,
      .stats = child ? child->GetStats()
                     : plan_detail::MakeSchemaStats(schema, rows),
      .access_rows = child ? child->AccessRowCount() : rows,
      .parameters = (child && child->ContainsParameterSlots()) ||
                    rg::any_of(code, &LambOp::ContainsParameterSlots),
      .snapshot = child && child->DependsOnClusteredOrder(),
      .group_domains = std::nullopt,
      .label = last.label.empty() ? "High IR" : last.label,
      .explanation = {}};
  if (!child) return out;
  std::ostringstream text;
  child->Dump(text, 0);
  out.explanation = std::move(text).str();
  const auto& source_schema = child->GetSchema();
  const auto* source = &source_schema;
  auto& stats = out.stats;
  bool grouped = false, transparent = true;
  vector<double> domains;
  if (child->NodeKind() == PK::kDerivedInput) {
    const auto& prior = As<DerivedInputPlan>(child.get())->GroupDomains();
    if (prior) {
      grouped = true;
      domains = *prior;
    }
  }
  if (!grouped) {
    domains.reserve(source_schema.ColumnCount());
    for (size_t c = 0; c < source_schema.ColumnCount(); ++c)
      domains.push_back(
          JoinKeyDomainEstimate(child, source_schema.GetColumn(c).Name()));
  }
  for (const auto& op : code) {
    if (child->OrderIsMeasured() &&
        (op.op == HighOp::kSlice || op.op == HighOp::kDistinct ||
         op.op == HighOp::kWindow || op.op == HighOp::kOrder ||
         op.op == HighOp::kIncrementalSort))
      out.snapshot = true;
    auto project = [&](const auto& columns) {
      vector<double> next(op.schema.ColumnCount());
      for (size_t i = 0; i < columns.size() && i < next.size(); ++i) {
        const auto& expr = columns[i].expression;
        if (!expr || expr->NodeKind() != TypeTag::kColumnValue) continue;
        const int slot = source->Offset(expr->AsColumnValue().GetColumnName());
        if (slot >= 0 && static_cast<size_t>(slot) < domains.size())
          next[i] = domains[slot];
      }
      domains = std::move(next);
    };
    if (op.op == HighOp::kReduce) {
      auto spec = op.ReduceSpec();
      if (!spec) break;  // VerifyInput rejects the malformed instruction.
      const auto& groups = spec->groups;
      const auto estimated =
          groups.empty()
              ? 1
              : (spec->group_domain ? spec->group_domain : stats.LiveRows());
      stats = plan_detail::GroupedStats(stats, *source, groups, op.schema,
                                        estimated);
      grouped = true;
      transparent &= !groups.empty();
      project(groups);
    } else if (op.op == HighOp::kMap) {
      stats =
          plan_detail::ProjectedStats(stats, *source, op.columns, op.schema);
      project(op.columns);
    } else if (op.op == HighOp::kSlice || op.op == HighOp::kTopN ||
               op.op == HighOp::kOrder) {
      transparent = false;
      stats = stats.ScaleCardinality(op.Bounds().Apply(stats.LiveRows()));
    } else {
      transparent &= op.op == HighOp::kAlias || op.op == HighOp::kFilter ||
                     (op.op == HighOp::kDistinct && op.Distinct() &&
                      op.Distinct()->KeySlots().empty() &&
                      op.Distinct()->Readers().empty());
      if (op.schema.ColumnCount() != stats.Columns())
        stats = plan_detail::MakeSchemaStats(op.schema, stats.LiveRows());
    }
    source = &op.schema;
  }
  if (grouped && transparent) out.group_domains = std::move(domains);
  return out;
}
// Ask opaque physical producers for a prefix once. Relational operations
// above them derive their own order from LambIR slot mappings.
std::vector<LambOrderKey> ImportOrder(const PlanBase& source) {
  const auto& schema = source.GetSchema();
  const auto width = schema.ColumnCount();
  std::vector<LambOrderKey> result;
  vector<Expression> prefix;
  vector<bool> ascending;
  vector<bool> used(width);
  while (result.size() <
         std::min<size_t>(width, lowering_admission::kMaxImportedOrderKeys)) {
    const size_t before = result.size();
    for (size_t slot = 0; slot < width; ++slot) {
      if (used[slot]) continue;
      const auto& name = schema.GetColumn(slot).Name();
      if (schema.Offset(name) != static_cast<int>(slot)) continue;
      prefix.push_back(ColumnValueExp(name));
      ascending.push_back(true);
      if (!source.IsOrderedBy(prefix, ascending)) {
        ascending.back() = false;
        if (!source.IsOrderedBy(prefix, ascending)) {
          prefix.pop_back();
          ascending.pop_back();
          continue;
        }
      }
      const size_t skip =
          std::min(prefix.size(), source.PinnedOrderSkip(prefix));
      const size_t idx = prefix.size() - 1;
      const Collation coll =
          idx < skip
              ? static_cast<Collation>(schema.GetColumn(slot).GetCollation())
              : source.OrderCollationAt(idx - skip);
      result.push_back({slot, ascending.back(), std::nullopt, coll});
      used[slot] = true;
      break;
    }
    if (result.size() == before) break;
  }
  return result;
}

void BindHighProperties(const PlanBase& plan, LambOp& ins) {
  if (ins.op == HighOp::kReduce) {
    const auto& agg = static_cast<const AggregationPlan&>(plan);
    auto spec = std::make_shared<LambReduceSpec>();
    spec->groups = agg.GroupKeys();
    spec->outputs = agg.Aggregates();
    spec->having = agg.Having();
    ins.label = agg.StrategyName();
    if (agg.Child() && !agg.GroupKeys().empty()) {
      spec->group_domain = agg.EmitRowCount();
      // Preserve pre-HAVING EstimatedGroups() so HAVING selectivity does not
      // under-size OocGroupAggSink's hash table and radix fanout.
      const double est_groups = agg.EstimatedGroups();
      if (std::isfinite(est_groups) && est_groups > 0.0) {
        const double clamped = std::min(
            est_groups,
            static_cast<double>(std::numeric_limits<size_t>::max() / 2U));
        spec->group_domain = std::max(spec->group_domain,
                                      static_cast<size_t>(std::ceil(clamped)));
      }
      // A filter on an unrelated column can retain the entire key domain.
      // Selections preserve slot identity. Stop at a change of schema.
      const PlanBase* source = agg.Child().get();
      while (source && source->NodeKind() == PK::kSelection)
        source = As<SelectionPlan>(source)->Src().get();
      if (source && source != agg.Child().get()) {
        const auto& stats = source->GetStats();
        for (const auto& key : agg.GroupKeys()) {
          auto slot =
              ResolveColumnExprOffset(source->GetSchema(), key.expression);
          if (!slot || *slot >= stats.Columns()) continue;
          const auto& c = stats.Column(*slot);
          if (!c.Unmeasured())
            spec->group_domain =
                std::max(spec->group_domain,
                         SaturatingAdd(c.Distinct(), c.NullCount() != 0));
        }
      }
    }
    spec->explain = agg.ToString();
    spec->ordered = agg.Strategy() == AggregationStrategy::kStream;
    spec->case_insensitive = false;
    for (size_t i = 0; i < spec->groups.size(); ++i) {
      if (agg.OrderCollationAt(i) == Collation::kCaseInsensitive) {
        spec->case_insensitive = true;
        break;
      }
    }
    if (agg.Strategy() == AggregationStrategy::kStream && agg.Child() &&
        !spec->groups.empty()) {
      auto keys = ExtractGroupKeyExprs(spec->groups);
      const size_t skip =
          std::min(keys.size(), agg.Child()->PinnedOrderSkip(keys));
      bool coll_ok = true;
      for (size_t i = skip; i < keys.size(); ++i) {
        const bool want_ci =
            agg.OrderCollationAt(i) == Collation::kCaseInsensitive;
        const bool have_ci = agg.Child()->OrderCollationAt(i - skip) ==
                             Collation::kCaseInsensitive;
        if (want_ci != have_ci) {
          coll_ok = false;
          break;
        }
      }
      const bool direct_ordered =
          coll_ok &&
          agg.Child()->IsOrderedBy(keys, vector<bool>(keys.size(), true),
                                   vector<optional<bool>>(keys.size(), true));
      const auto* stream_agg = dynamic_cast<const StreamAggregatePlan*>(&agg);
      const bool planner_ordered = !direct_ordered && stream_agg != nullptr &&
                                   stream_agg->OrderProvenByPlanner();
      spec->planner_order_proven = planner_ordered;
      spec->stream_aggregate = direct_ordered || planner_ordered;
      if (!spec->stream_aggregate) {
        ins.downgrade = coll_ok ? "StreamAgg:order_unproven"
                                : "StreamAgg:collation_mismatch";
      }
    }
    ins.attrs = std::move(spec);
  }
}

}  // namespace
Status PipelineLowering::LowerNode(const Plan& plan, TransactionContext& ctx,
                                   const HighBinder& hook, PipelineGraph* graph,
                                   LoweredStream* out) {
  return LowerOutput(
      ctx, graph, out,
      ImportHigh(plan, {}, hook,
                 graph && !graph->state_plan ? LambBinding::kStatement
                                             : LambBinding::kReusable));
}

HighQuery PipelineLowering::Bind(
    const Plan& plan, TransactionContext& ctx, const HighBinder& binder,
    HighProgram::Tail tail, const PipelineContext::SubqueryExecuteFn& scope) {
  const auto tail_size = tail.size();
  HighQuery query{
      ImportHigh(plan, std::move(tail), binder, LambBinding::kStatement),
      {},
      {}};
  query.program.BindRegions(ctx, scope.bind,
                            scope.outer_alias ? &*scope.outer_alias : nullptr);
  // A shared producer contributes once, even across multiple set inputs.
  const auto main_end =
      query.program.Valid() && !query.program.Instructions().empty()
          ? query.program.Output().producer + 1
          : 0;
  for (const auto& node : query.program.Instructions().first(main_end)) {
    query.memory.working_set =
        SaturatingAdd(query.memory.working_set, node.working_set_bytes);
  }
  // The grant covers the input of the SQL tail, even if a later LIMIT or
  // scalar aggregate emits only one row. Appended regions follow the root.
  if (main_end > tail_size) {
    const size_t id = main_end - tail_size - 1;
    const auto& estimate = query.program.Cardinality(id);
    query.memory.stream = EstimateRowSetMemoryBytes(
        estimate.rows.value_or(0),
        query.program.Instructions()[id].schema.ColumnCount());
    query.memory.input = estimate;
  } else if (!plan) {
    query.memory.input.upper_bound = 0;
  }
  if (!plan || EnvOff("TINYLAMB_DISABLE_RPT")) return query;
  RptTransferOptions options;
  if (EnvOff("TINYLAMB_DISABLE_RPT_BACKWARD")) options.enable_backward = false;
  auto rpt = ExtractRptForwardPlan(query.program, options);
  for (auto& edge : rpt.edges) {
    if (!edge.dst_leaf || edge.src_key_slots.empty()) continue;
    HighTransfer transfer;
    if (edge.producer_join) {
      transfer.build = edge.producer_join;
      transfer.build_left = edge.producer_builds_left;
    } else {
      if (!edge.src_leaf) continue;
      transfer.source = edge.src_leaf;
      transfer.input = edge.src_subtree;
    }
    transfer.target = edge.dst_leaf;
    transfer.src_key_slots = std::move(edge.src_key_slots);
    transfer.dst_key_slots = std::move(edge.dst_key_slots);
    transfer.key_types = std::move(edge.key_types);
    transfer.backward = edge.direction == RptTransferDirection::kBackward;
    transfer.full_reducer = edge.full_reducer;
    query.transfers.push_back(std::move(transfer));
  }
  return query;
}

HighProgram::Tail PipelineLowering::BindOutput(
    const Plan& plan, const PipelineLoweringOptions& options) {
  HighProgram::Tail tail;
  const auto append = [&](HighOp op) -> auto& {
    auto& n = tail.emplace_back();
    n.op = op;
    if (plan) n.schema = plan->GetSchema();
    return n;
  };
  if (options.apply_post_distinct && (!plan || !plan->EnforcesDistinct())) {
    auto& n = append(HighOp::kDistinct);
    n.attrs.emplace<LambDistinct>().keys = options.post_distinct_key_cols;
  }
  if (!options.post_sort_keys.empty() || options.post_limit ||
      options.post_offset) {
    auto& n = append(options.post_sort_keys.empty() ? HighOp::kSlice
                     : options.post_limit           ? HighOp::kTopN
                                                    : HighOp::kOrder);
    n.label = "Sort";
    if (n.op == HighOp::kSlice) {
      n.attrs = LambSlice{options.post_limit, options.post_offset};
    } else {
      vector<HighOrderKey> keys;
      for (const auto& k : options.post_sort_keys)
        keys.push_back({k.expression, k.ascending, k.nulls_first, k.collation,
                        k.column_slot});
      if (options.post_limit)
        n.attrs =
            LambTopN{std::move(keys), *options.post_limit, options.post_offset};
      else
        n.attrs = LambOrdering{std::move(keys), options.post_offset};
    }
  }
  if (!options.post_projection.empty()) {
    auto& n = append(HighOp::kMap);
    n.columns = options.post_projection;
    n.schema = options.post_projection_schema;
  }
  return tail;
}

StatusOr<PipelineGraph> PipelineLowering::Lower(
    const Plan& plan, TransactionContext& ctx,
    const PipelineLoweringOptions& options,
    std::optional<HighQuery>* prepared) {
  if (prepared) prepared->reset();
  PipelineGraph graph;
  graph.capture_explain = options.capture_explain;
  graph.collect_runtime_facts = options.collect_runtime_facts;
  graph.subquery_executor = options.subquery_executor;
  if (options.keep_plan_explain_text && plan != nullptr) {
    std::ostringstream oss;
    plan->Dump(oss, 0);
    graph.plan_explain_text = oss.str();
  }
  auto tail = BindOutput(plan, options);
  auto query = Bind(plan, ctx, options.bind_high, std::move(tail),
                    graph.subquery_executor);
  if (options.requested_dop == PipelineLoweringOptions::kAutoDop)
    graph.SetAutoDop(query.memory);
  else
    graph.requested_dop = options.requested_dop;
  if (options.unpruned_facts != nullptr) {
    RETURN_IF_FAIL(LowerHighWithUnprunedFacts(query, ctx, &graph,
                                              options.unpruned_facts.get()));
  } else {
    RETURN_IF_FAIL(LowerHigh(query, ctx, &graph));
  }
  if (prepared && query.CanRetain()) prepared->emplace(std::move(query));
  return graph;
}

namespace {

struct AtomicL1bStats {
  std::atomic<uint64_t> candidates{0};
  std::atomic<uint64_t> triggered{0};
  std::atomic<uint64_t> flipped_joins{0};
  std::atomic<uint64_t> adapted_aggs{0};
  std::atomic<uint64_t> reassociated_joins{0};
};

AtomicL1bStats& GlobalL1bStats() noexcept {
  static AtomicL1bStats stats;
  return stats;
}

bool L1bExprUnsafe(const Expression& expr) {
  return expr != nullptr &&
         (ContainsVolatileCall(expr) || ExpressionContainsQuery(expr));
}

bool L1bNamedExprsUnsafe(const std::vector<NamedExpression>& items) {
  return rg::any_of(items, [](const NamedExpression& ne) {
    return L1bExprUnsafe(ne.expression);
  });
}

// Validates that `root` is a single-use tree with no parameter slots, locking
// scans, shared CTEs, subqueries, volatiles, or unsupported boundary operators.
bool PlanTreeEligibleForL1b(const Plan& root) {
  if (!root || root->ContainsParameterSlots()) {
    return false;
  }
  std::unordered_set<const PlanBase*> seen;
  bool ok = true;
  auto walk = [&](auto&& self, const PlanBase* p) -> void {
    if (!p || !ok) {
      return;
    }
    if (!seen.insert(p).second) {
      ok = false;
      return;
    }
    switch (p->NodeKind()) {
      case PK::kApply:
      case PK::kRecursiveCte:
      case PK::kSample:
      case PK::kFreeJoin:
      case PK::kMergeJoin:
      case PK::kBandJoin:
      case PK::kLateMaterializationJoin:
      case PK::kGroupBy:
      case PK::kSetOperation:
      case PK::kUnnest:
      case PK::kOther:
        ok = false;
        return;
      case PK::kFullScan: {
        const auto& fs = *As<FullScanPlan>(p);
        if (fs.LockRows() || fs.EmitRowPosition()) {
          ok = false;
          return;
        }
        break;
      }
      case PK::kSelection:
        if (L1bExprUnsafe(As<SelectionPlan>(p)->Predicate())) {
          ok = false;
          return;
        }
        break;
      case PK::kProjection:
        if (L1bNamedExprsUnsafe(As<ProjectionPlan>(p)->Columns())) {
          ok = false;
          return;
        }
        break;
      case PK::kRelationRename:
        if (As<RelationRenamePlan>(p)->IsSharedCte()) {
          ok = false;
          return;
        }
        break;
      case PK::kProduct: {
        const auto& prod = *As<ProductPlan>(p);
        if (L1bExprUnsafe(prod.ResidualNote())) {
          ok = false;
          return;
        }
        break;
      }
      case PK::kAggregation: {
        const auto& agg = *As<AggregationPlan>(p);
        if (L1bNamedExprsUnsafe(agg.GroupKeys()) ||
            L1bNamedExprsUnsafe(agg.Aggregates()) ||
            L1bExprUnsafe(agg.Having())) {
          ok = false;
          return;
        }
        break;
      }
      default:
        break;
    }
    for (const PlanBase* child : p->PlanChildren()) {
      self(self, child);
    }
  };
  walk(walk, root.get());
  return ok;
}

// Returns the underlying compact pipeline-breaking operator (Aggregation,
// Distinct, Sort, TopN, or Window) beneath transparent unary wrappers, or
// nullptr if `p` is a streaming scan/join subtree. L1b never cuts streaming
// HashJoin probes because materializing a non-blocking stream adds overhead
// and breaks RPT full-reducer transfers as well as K8/K11 join-agg fusion.
const PlanBase* UnderlyingCompactBreaker(const Plan& p) {
  const PlanBase* cur = p.get();
  for (size_t depth = 0; cur != nullptr && depth < 16; ++depth) {
    switch (cur->NodeKind()) {
      case PK::kRelationRename:
        cur = As<RelationRenamePlan>(cur)->GetSource().get();
        continue;
      case PK::kProjection:
        cur = As<ProjectionPlan>(cur)->GetSource().get();
        continue;
      case PK::kSelection:
        cur = As<SelectionPlan>(cur)->Src().get();
        continue;
      case PK::kAggregation:
      case PK::kDistinct:
      case PK::kSortDistinct:
      case PK::kSort:
      case PK::kTopN:
      case PK::kWindow:
        return cur;
      default:
        return nullptr;
    }
  }
  return nullptr;
}

// True when the compact breaker under `side` is an Aggregation whose output
// estimate is thinned by a HAVING clause or a post-aggregate Selection. That
// selectivity rests on per-group size distributions derived from multi-column
// NDV estimates, the least reliable cardinality in a plan. A scalar aggregate
// (no GROUP BY) emits at most one row whatever its HAVING, and has no group
// key a join-key runtime filter could prune, so it never qualifies.
bool IsHavingFilteredAggregate(const Plan& side, const PlanBase* breaker) {
  if (breaker == nullptr || breaker->NodeKind() != PK::kAggregation) {
    return false;
  }
  if (As<AggregationPlan>(breaker)->GroupKeys().empty()) {
    return false;
  }
  if (As<AggregationPlan>(breaker)->Having() != nullptr) {
    return true;
  }
  const PlanBase* cur = side.get();
  for (size_t depth = 0; cur != nullptr && cur != breaker && depth < 16;
       ++depth) {
    switch (cur->NodeKind()) {
      case PK::kRelationRename:
        cur = As<RelationRenamePlan>(cur)->GetSource().get();
        continue;
      case PK::kProjection:
        cur = As<ProjectionPlan>(cur)->GetSource().get();
        continue;
      case PK::kSelection:
        return true;
      default:
        return false;
    }
  }
  return false;
}

struct L1bBoundaryCandidate {
  Plan cut_plan;
  uint64_t breaker_rid{0};
  size_t planned_rows{0};
  int priority{0};
  bool consumer_is_agg{false};
};

// Finds a true compact blocking wave boundary where an upstream blocking
// subtree feeds an unstarted downstream hash join or grouped hash aggregation,
// respecting early-stop LIMITs, order-dependent downstream operators, and
// L1a sealed-vs-sealed build-side flip boundaries.
optional<L1bBoundaryCandidate> FindL1bWaveBoundary(const Plan& root) {
  if (!PlanTreeEligibleForL1b(root)) {
    return std::nullopt;
  }
  optional<L1bBoundaryCandidate> best;
  auto consider = [&](const Plan& cut, const PlanBase* breaker, int priority,
                      bool consumer_is_agg) {
    if (!cut || breaker == nullptr || cut->GetSchema().ColumnCount() == 0) {
      return;
    }
    if (!best.has_value() || priority > best->priority) {
      best = L1bBoundaryCandidate{
          .cut_plan = cut,
          .breaker_rid = breaker->ResourceId(),
          .planned_rows = cut->EmitRowCount(),
          .priority = priority,
          .consumer_is_agg = consumer_is_agg,
      };
    }
  };
  auto visit = [&](auto&& self, const Plan& node, bool has_small_limit,
                   bool order_required, bool inside_df_probe) -> void {
    if (!node || has_small_limit || order_required || inside_df_probe) {
      return;
    }
    switch (node->NodeKind()) {
      case PK::kLimit: {
        const auto& lim = *As<LimitPlan>(node.get());
        const bool small =
            lim.LimitCountOpt().has_value() && *lim.LimitCountOpt() <= 64;
        self(self, lim.Src(), has_small_limit || small, order_required,
             inside_df_probe);
        return;
      }
      case PK::kTopN: {
        const auto& topn = *As<TopNPlan>(node.get());
        self(self, topn.Child(), has_small_limit, order_required,
             inside_df_probe);
        return;
      }
      case PK::kSort:
        self(self, As<SortPlan>(node.get())->Child(), has_small_limit,
             order_required, inside_df_probe);
        return;
      case PK::kIncrementalSort:
      case PK::kSortDistinct:
        // Child order is required; never interpose an unordered published cut.
        return;
      case PK::kDistinct:
        self(self, As<DistinctPlan>(node.get())->Child(), has_small_limit,
             order_required, inside_df_probe);
        return;
      case PK::kWindow:
        self(self, As<WindowPlan>(node.get())->GetSource(), has_small_limit,
             order_required, inside_df_probe);
        return;
      case PK::kProjection:
        self(self, As<ProjectionPlan>(node.get())->GetSource(), has_small_limit,
             order_required, inside_df_probe);
        return;
      case PK::kSelection:
        self(self, As<SelectionPlan>(node.get())->Src(), has_small_limit,
             order_required, inside_df_probe);
        return;
      case PK::kRelationRename:
        self(self, As<RelationRenamePlan>(node.get())->GetSource(),
             has_small_limit, order_required, inside_df_probe);
        return;
      case PK::kAggregation: {
        const auto& agg = *As<AggregationPlan>(node.get());
        if (agg.Strategy() == AggregationStrategy::kStream &&
            !agg.GroupKeys().empty()) {
          return;
        }
        const Plan& child = agg.Child();
        if (agg.Strategy() == AggregationStrategy::kHash &&
            !agg.GroupKeys().empty() && child != nullptr) {
          if (const PlanBase* breaker = UnderlyingCompactBreaker(child)) {
            consider(child, breaker, /*priority=*/20,
                     /*consumer_is_agg=*/true);
          }
        }
        self(self, child, has_small_limit, order_required, inside_df_probe);
        return;
      }
      case PK::kProduct: {
        const auto& prod = *As<ProductPlan>(node.get());
        if (prod.Right() == nullptr || prod.LeftKeys().empty() ||
            prod.PrefersBatchNestedLoop()) {
          return;
        }
        const PlanBase* left_breaker = UnderlyingCompactBreaker(prod.Left());
        const PlanBase* right_breaker = UnderlyingCompactBreaker(prod.Right());
        const bool build_left = prod.BuildLeft();
        const bool df = prod.PrefersDynamicFilter();
        const bool df_left = prod.DynamicFilterBuildsLeft();
        auto receives_df = [&](bool is_left) {
          return df && (df_left != is_left) && (build_left != is_left);
        };
        // Wave 1 would run a HAVING-filtered aggregate over its whole
        // unfiltered input before the join starts. When the opposite inner-join
        // input is estimated smaller than that aggregate input, it is the
        // natural source of a join-key runtime filter into the aggregate, and
        // a reopt that finds the HAVING estimate wrong could only flip the join
        // around an aggregate already materialized without that filter. Keep
        // the whole side out of Wave 1.
        auto rf_candidate = [&](bool is_left) {
          const PlanBase* breaker = is_left ? left_breaker : right_breaker;
          const Plan& side = is_left ? prod.Left() : prod.Right();
          const Plan& other = is_left ? prod.Right() : prod.Left();
          if (prod.Kind() != JoinKind::kInner || other == nullptr ||
              !IsHavingFilteredAggregate(side, breaker)) {
            return false;
          }
          const Plan& agg_input = As<AggregationPlan>(breaker)->Child();
          return agg_input != nullptr &&
                 other->EmitRowCount() < agg_input->EmitRowCount();
        };
        // L1a inside PipelineRunner already handles sealed-vs-sealed equi-inner
        // build-side flipping in a single graph without extra materialization.
        // Dynamic-filter joins (including planner-marked kHybrid, which keep
        // dynamic_filter enabled until runtime spill) add RequirePublication on
        // the probe side, which blocks L1a prefetch, so keep L1b wave cutting
        // enabled.
        const bool effective_df = df;
        if (!(prod.AllowBuildSideFlip() && !effective_df &&
              left_breaker != nullptr && right_breaker != nullptr)) {
          auto check_side = [&](const Plan& side, const PlanBase* breaker,
                                bool is_left) {
            if (breaker == nullptr) {
              return;
            }
            const bool side_is_build = (is_left == build_left);
            if (!receives_df(is_left) && !rf_candidate(is_left)) {
              consider(side, breaker, side_is_build ? 40 : 35,
                       /*consumer_is_agg=*/false);
            }
          };
          check_side(prod.Left(), left_breaker, /*is_left=*/true);
          check_side(prod.Right(), right_breaker, /*is_left=*/false);
        }
        // Do not cut a descendant inside a DF-probed or runtime-filter
        // candidate subtree into L1bWave1, which would execute it before this
        // join can filter it.
        self(self, prod.Left(), has_small_limit, order_required,
             inside_df_probe || receives_df(/*is_left=*/true) ||
                 rf_candidate(/*is_left=*/true));
        self(self, prod.Right(), has_small_limit, order_required,
             inside_df_probe || receives_df(/*is_left=*/false) ||
                 rf_candidate(/*is_left=*/false));
        return;
      }
      default:
        return;
    }
  };
  visit(visit, root, /*has_small_limit=*/false, /*order_required=*/false,
        /*inside_df_probe=*/false);
  return best;
}

double EstimatePlanRowBytesForJoin(const Plan& side) {
  if (!side) {
    return cost_model::kMinHashJoinRowBytes;
  }
  return static_cast<double>(plan_detail::EstimatePlanRowBytes(
      side->GetSchema(), &side->GetStats(),
      static_cast<size_t>(cost_model::kMinHashJoinRowBytes)));
}

bool AllJoinKeysNotNullSafe(const std::vector<bool>& ns) {
  return rg::none_of(ns, [](bool v) { return v; });
}

size_t SatMulSize(size_t a, size_t b) noexcept {
  if (a == 0 || b == 0) {
    return 0;
  }
  if (a > std::numeric_limits<size_t>::max() / b) {
    return std::numeric_limits<size_t>::max();
  }
  return a * b;
}

size_t SatAddSize(size_t a, size_t b) noexcept {
  const size_t max_sz = std::numeric_limits<size_t>::max();
  return a > max_sz - b ? max_sz : a + b;
}

size_t ScaleCountSafe(size_t base, double factor, size_t lo,
                      size_t hi) noexcept {
  if (lo >= hi) {
    return lo;
  }
  if (base == 0 || !(factor > 0.0)) {
    return lo;
  }
  if (!std::isfinite(factor)) {
    return hi;
  }
  // 2^64 is exact in IEEE-754 double; reject >= 2^64 before casting to size_t.
  constexpr double kTwoTo64 = 18446744073709551616.0;
  const double prod = static_cast<double>(base) * factor;
  if (!std::isfinite(prod) || prod >= kTwoTo64 ||
      prod >= static_cast<double>(hi)) {
    return hi;
  }
  if (prod <= static_cast<double>(lo)) {
    return lo;
  }
  const auto rounded = static_cast<size_t>(std::floor(prod + 0.5));
  return std::clamp(rounded, lo, hi);
}

size_t EstimateAdaptedJoinRows(const ProductPlan& orig, size_t l_rows,
                               size_t r_rows, bool diverged) noexcept {
  using enum JoinKind;
  const JoinKind kind = orig.Kind();
  if (kind == kMark || kind == kSingle) {
    return l_rows;
  }
  if (kind == kInner || kind == kSemi) {
    if (l_rows == 0 || r_rows == 0) {
      return 0;
    }
  } else if (kind == kAnti || kind == kNullAwareAnti || kind == kLeftOuter) {
    if (l_rows == 0) {
      return 0;
    }
    if (r_rows == 0) {
      return l_rows;
    }
  } else if (kind == kRightOuter) {
    if (r_rows == 0) {
      return 0;
    }
    if (l_rows == 0) {
      return r_rows;
    }
  } else if (kind == kFullOuter) {
    if (l_rows == 0) {
      return r_rows;
    }
    if (r_rows == 0) {
      return l_rows;
    }
  }

  const size_t cart = SatMulSize(l_rows, r_rows);
  size_t lo = 1;
  size_t hi = cart;
  if (kind == kSemi || kind == kAnti || kind == kNullAwareAnti) {
    // ProductPlan existence joins always return a subset of `left` even when
    // `build_left` is enabled (RightSemi/RightAnti).
    hi = l_rows;
  } else if (kind == kLeftOuter) {
    lo = l_rows;
  } else if (kind == kRightOuter) {
    lo = r_rows;
  } else if (kind == kFullOuter) {
    lo = std::max(l_rows, r_rows);
    hi = std::max(SatAddSize(l_rows, r_rows), cart);
  }

  const size_t orig_out = orig.EmitRowCount();
  if (!diverged) {
    const size_t floor_nd =
        (kind == kLeftOuter || kind == kRightOuter || kind == kFullOuter)
            ? lo
            : size_t{0};
    return std::clamp(orig_out, floor_nd, hi);
  }

  const size_t orig_l = orig.Left() ? orig.Left()->EmitRowCount() : 0;
  const size_t orig_r = orig.Right() ? orig.Right()->EmitRowCount() : 0;
  const double l_scale = static_cast<double>(l_rows) /
                         static_cast<double>(std::max<size_t>(1, orig_l));
  const double r_scale = static_cast<double>(r_rows) /
                         static_cast<double>(std::max<size_t>(1, orig_r));
  if (kind == kAnti || kind == kNullAwareAnti) {
    if (orig_l == 0 || orig_r == 0 || orig_out >= orig_l) {
      return l_rows;
    }
    if (orig_out == 0) {
      return lo;
    }
    const double p_miss = std::clamp(
        static_cast<double>(orig_out) / static_cast<double>(orig_l), 0.0, 1.0);
    return ScaleCountSafe(l_rows, std::pow(p_miss, r_scale), lo, hi);
  }
  const size_t base = std::max<size_t>(1, orig_out);
  return ScaleCountSafe(base, l_scale * r_scale, lo, hi);
}

void ConfigureAdaptedHashJoin(
    ProductPlan* prod, const ProductPlan& orig, const Plan& left,
    const Plan& right, size_t op_budget, size_t dop, bool always_spill,
    bool diverged, L1bWaveReoptStats* stats,
    std::optional<size_t> out_rows_override = std::nullopt) {
  prod->SetJoinNotes(orig.KeyNullSafe(), orig.ResidualNote());
  prod->SetAllowBuildSideFlip(orig.AllowBuildSideFlip());
  prod->SetSafeKeyGuards(orig.SafeKeyGuards());
  if (orig.Kind() == JoinKind::kMark) {
    prod->SetMarkMetadata(orig.MarkColumn(), orig.MarkNullAware());
  }
  const size_t l_rows = left->EmitRowCount();
  const size_t r_rows = right->EmitRowCount();
  const size_t est_out = out_rows_override.value_or(
      EstimateAdaptedJoinRows(orig, l_rows, r_rows, diverged));
  prod->ApplyJoinCardinality(est_out, std::nullopt, std::nullopt, false, false);

  if (!diverged) {
    prod->SetHashJoinMode(orig.GetHashJoinMode());
    if (orig.PrefersBatchNestedLoop()) {
      prod->PreferBatchNestedLoop();
    }
    if (orig.PrefersSemiReduction()) {
      prod->PreferSemiReduction();
    }
    if (orig.PrefersDynamicFilter()) {
      prod->PreferDynamicFilter(orig.DynamicFilterBuildsLeft());
    } else if (orig.BuildLeft() && !prod->BuildLeft()) {
      if (prod->CanBuildLeftForExistence()) {
        prod->PreferBuildLeft();
      } else {
        prod->SetBuildSideRowHints(0, 1);
      }
    } else if (!orig.BuildLeft() && prod->BuildLeft()) {
      prod->SetBuildSideRowHints(1, 0);
    }
    return;
  }

  const double lr = static_cast<double>(l_rows);
  const double rr = static_cast<double>(r_rows);
  const double l_rb = EstimatePlanRowBytesForJoin(left);
  const double r_rb = EstimatePlanRowBytesForJoin(right);
  const double budget_d = static_cast<double>(op_budget);

  prod->SetBuildSideRowHints(l_rows, r_rows);
  const bool can_flip =
      !orig.HasPinnedBuildSide() && !orig.PrefersBatchNestedLoop() &&
      (orig.Kind() == JoinKind::kInner || orig.Kind() == JoinKind::kLeftOuter ||
       orig.Kind() == JoinKind::kRightOuter ||
       orig.Kind() == JoinKind::kFullOuter ||
       (orig.Kind() == JoinKind::kSemi && prod->CanBuildLeftForExistence()));
  if (!can_flip) {
    if (orig.PrefersBatchNestedLoop()) {
      prod->SetHashJoinMode(orig.GetHashJoinMode());
      prod->PreferBatchNestedLoop();
    } else if (orig.RightTable() != nullptr) {
      prod->SetHashJoinMode(orig.GetHashJoinMode());
    } else {
      if (orig.BuildLeft() && !prod->BuildLeft() &&
          prod->CanBuildLeftForExistence()) {
        prod->PreferBuildLeft();
      }
      const bool bl = prod->BuildLeft();
      const HashJoinMode mode =
          cost_model::ShouldUseHybridHashJoin(bl ? lr : rr, bl ? l_rb : r_rb,
                                              budget_d, always_spill)
              ? HashJoinMode::kHybrid
              : HashJoinMode::kInMemory;
      prod->SetHashJoinMode(mode);
    }
    if (orig.PrefersSemiReduction()) {
      prod->PreferSemiReduction();
    }
    if (orig.PrefersDynamicFilter() &&
        prod->GetHashJoinMode() == HashJoinMode::kInMemory) {
      prod->PreferDynamicFilter(orig.DynamicFilterBuildsLeft());
    }
    return;
  }

  const cost_model::PlanCost build_l_cost = cost_model::EstimateHashJoinCost(
      lr, rr, l_rb, r_rb, budget_d, always_spill, dop);
  const cost_model::PlanCost build_r_cost = cost_model::EstimateHashJoinCost(
      rr, lr, r_rb, l_rb, budget_d, always_spill, dop);
  bool want_build_left = false;
  if (build_l_cost.total != build_r_cost.total) {
    want_build_left = build_l_cost.total < build_r_cost.total;
  } else {
    want_build_left = (lr * l_rb) < (rr * r_rb);
  }
  const size_t build_rows = want_build_left ? l_rows : r_rows;
  const size_t probe_rows = want_build_left ? r_rows : l_rows;
  const double build_rb = want_build_left ? l_rb : r_rb;
  const HashJoinMode mode =
      cost_model::ShouldUseHybridHashJoin(static_cast<double>(build_rows),
                                          build_rb, budget_d, always_spill)
          ? HashJoinMode::kHybrid
          : HashJoinMode::kInMemory;
  prod->SetHashJoinMode(mode);
  const bool df_kind_ok =
      orig.Kind() == JoinKind::kInner ||
      (orig.Kind() == JoinKind::kSemi && !want_build_left) ||
      (orig.Kind() == JoinKind::kLeftOuter && want_build_left) ||
      (orig.Kind() == JoinKind::kRightOuter && !want_build_left);
  if (mode == HashJoinMode::kInMemory && df_kind_ok &&
      orig.SafeKeyGuards().empty() &&
      AllJoinKeysNotNullSafe(orig.KeyNullSafe()) &&
      (orig.PrefersDynamicFilter() ||
       (probe_rows >= 256U && build_rows <= probe_rows / 4U))) {
    prod->PreferDynamicFilter(want_build_left);
  } else if (want_build_left && !prod->BuildLeft()) {
    if (prod->CanBuildLeftForExistence()) {
      prod->PreferBuildLeft();
    } else {
      prod->SetBuildSideRowHints(0, 1);
    }
  } else if (!want_build_left && prod->BuildLeft()) {
    prod->SetBuildSideRowHints(1, 0);
  }
  if (prod->BuildLeft() != orig.BuildLeft()) {
    ++stats->flipped_joins;
  }
}

double EstimateJoinedRowBytes(const Plan& lhs, const Plan& rhs) {
  constexpr size_t kHeader = 16;
  constexpr size_t kFloor =
      static_cast<size_t>(cost_model::kMinHashJoinRowBytes);
  const size_t l_raw = lhs ? plan_detail::EstimatePlanRowBytes(
                                 lhs->GetSchema(), &lhs->GetStats(), kHeader)
                           : kHeader;
  const size_t r_raw = rhs ? plan_detail::EstimatePlanRowBytes(
                                 rhs->GetSchema(), &rhs->GetStats(), kHeader)
                           : kHeader;
  const size_t combined =
      SatAddSize(l_raw, r_raw >= kHeader ? (r_raw - kHeader) : 0);
  return static_cast<double>(std::max(kFloor, combined));
}

bool PlanKeysAreUnique(const PlanBase* plan, const Schema& schema,
                       const std::vector<ColumnName>& keys) {
  const PlanBase* cur = plan;
  while (cur != nullptr && cur->NodeKind() == PK::kSelection) {
    cur = As<SelectionPlan>(cur)->Src().get();
  }
  if (cur == nullptr) {
    return false;
  }
  auto has_key_offset = [&](int off) -> bool {
    if (off < 0) {
      return false;
    }
    return rg::any_of(
        keys, [&](const ColumnName& k) { return schema.Offset(k) == off; });
  };
  if (cur->NodeKind() == PK::kAggregation) {
    const auto& agg = *As<AggregationPlan>(cur);
    if (!agg.EnforcesDistinct() ||
        rg::any_of(agg.Aggregates(), [](const NamedExpression& a) {
          if (!a.expression ||
              a.expression->NodeKind() != TypeTag::kAggregateExp) {
            return true;
          }
          const PartialAggMode pm =
              a.expression->AsAggregateExpression().GetPartialMode();
          return pm == PartialAggMode::kPartial ||
                 pm == PartialAggMode::kCombine;
        })) {
      return false;
    }
    for (size_t i = 0; i < agg.GroupKeys().size(); ++i) {
      if (!has_key_offset(static_cast<int>(i))) {
        return false;
      }
    }
    return true;
  }
  if (cur->NodeKind() == PK::kDistinct) {
    const auto& dist = *As<DistinctPlan>(cur);
    if (dist.DistinctOn().empty()) {
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        if (!has_key_offset(static_cast<int>(i))) {
          return false;
        }
      }
      return true;
    }
    for (const Expression& e : dist.DistinctOn()) {
      if (!e || e->NodeKind() != TypeTag::kColumnValue) {
        return false;
      }
      if (!has_key_offset(schema.Offset(e->AsColumnValue().GetColumnName()))) {
        return false;
      }
    }
    return true;
  }
  return false;
}

std::optional<double> EstimateMeasuredKeyNdv(
    const Plan& p, const std::vector<ColumnName>& keys) {
  if (!p || keys.empty()) {
    return std::nullopt;
  }
  const TableStatistics& st = p->GetStats();
  const Schema& sc = p->GetSchema();
  if (!st.IsMeasured() || st.Rows() == 0) {
    return std::nullopt;
  }
  std::vector<Expression> exprs;
  exprs.reserve(keys.size());
  for (const ColumnName& k : keys) {
    const int off = sc.Offset(k);
    if (off < 0 || static_cast<size_t>(off) >= st.Columns() ||
        !st.Column(static_cast<size_t>(off)).IsMeasured()) {
      return std::nullopt;
    }
    exprs.push_back(ColumnValueExp(k));
  }
  const double ndv = plan_detail::EstimateDistinctExprs(st, sc, exprs);
  if (!std::isfinite(ndv) || !(ndv >= 1.0)) {
    return std::nullopt;
  }
  const double rows = static_cast<double>(p->EmitRowCount());
  return rows >= 1.0 ? std::min(rows, ndv) : 1.0;
}

size_t EstimateReassocJoinRows(const Plan& lhs,
                               const std::vector<ColumnName>& lkeys,
                               bool lhs_unique_on_keys, const Plan& rhs,
                               const std::vector<ColumnName>& rkeys,
                               const ProductPlan& template_join,
                               size_t fallback_rows) {
  const size_t lr = lhs->EmitRowCount();
  const size_t rr = rhs->EmitRowCount();
  if (lr == 0 || rr == 0) {
    return 0;
  }
  const size_t tl =
      template_join.Left() ? template_join.Left()->EmitRowCount() : 0;
  const size_t tr =
      template_join.Right() ? template_join.Right()->EmitRowCount() : 0;
  const bool has_template_sel =
      tl > 0 && tr > 0 && template_join.EmitRowCount() < SatMulSize(tl, tr);
  const std::optional<double> l_ndv =
      lhs_unique_on_keys ? std::optional<double>(static_cast<double>(lr))
                         : EstimateMeasuredKeyNdv(lhs, lkeys);
  const std::optional<double> r_ndv = EstimateMeasuredKeyNdv(rhs, rkeys);
  const size_t cart = SatMulSize(lr, rr);
  if (l_ndv.has_value() && r_ndv.has_value()) {
    const double denom = std::max(1.0, std::max(*l_ndv, *r_ndv));
    const size_t cont = ScaleCountSafe(lr, static_cast<double>(rr) / denom,
                                       /*lo=*/1, cart);
    return has_template_sel ? std::min(fallback_rows, cont) : cont;
  }
  if (!has_template_sel && (l_ndv.has_value() || r_ndv.has_value())) {
    const double eff_l = l_ndv.value_or(static_cast<double>(lr));
    const double eff_r = r_ndv.value_or(static_cast<double>(rr));
    const double denom = std::max(1.0, std::max(eff_l, eff_r));
    return ScaleCountSafe(lr, static_cast<double>(rr) / denom, /*lo=*/1, cart);
  }
  return std::clamp<size_t>(fallback_rows, 1, cart);
}

// Attempts bounded 2-join unstarted inner re-association:
// ((X ⋈ Y) ⋈ Z) -> Projection(orig_order)((X ⋈ Z) ⋈ Y)
// when X is the newly published Wave-1 output, top join keys connect X and Z
// (independent of Y), and the reassociated candidate beats the left-deep chain
// under the shared `cost_model::EstimateHashJoinCost` (including row widths,
// intermediate cardinality, and spill) by the hysteresis margin.
Plan TryReassociateInnerJoinChain(const ProductPlan& top,
                                  const ProductPlan& orig_inner,
                                  const Plan& new_left, const Plan& new_right,
                                  const PlanBase* cut_target,
                                  const Plan& published_plan, size_t op_budget,
                                  size_t dop, bool always_spill,
                                  L1bWaveReoptStats* stats) {
  if (top.Kind() != JoinKind::kInner || top.HasPinnedBuildSide() ||
      top.PrefersBatchNestedLoop() || top.PrefersSemiReduction() ||
      top.LeftKeys().empty() ||
      top.LeftKeys().size() != top.RightKeys().size() ||
      top.ResidualNote() != nullptr || !top.SafeKeyGuards().empty() ||
      !AllJoinKeysNotNullSafe(top.KeyNullSafe()) || new_left == nullptr ||
      new_right == nullptr || new_left->NodeKind() != PK::kProduct) {
    return nullptr;
  }
  const auto& inner = *As<ProductPlan>(new_left.get());
  if (inner.Kind() != JoinKind::kInner || inner.HasPinnedBuildSide() ||
      orig_inner.HasPinnedBuildSide() || inner.PrefersSemiReduction() ||
      orig_inner.PrefersSemiReduction() || inner.Right() == nullptr ||
      inner.LeftKeys().empty() ||
      inner.LeftKeys().size() != inner.RightKeys().size() ||
      inner.PrefersBatchNestedLoop() || inner.ResidualNote() != nullptr ||
      !inner.SafeKeyGuards().empty() ||
      !AllJoinKeysNotNullSafe(inner.KeyNullSafe())) {
    return nullptr;
  }
  const bool x_is_inner_left = inner.Left().get() == published_plan.get();
  const bool x_is_inner_right = inner.Right().get() == published_plan.get();
  if (!x_is_inner_left && !x_is_inner_right) {
    return nullptr;
  }
  const Plan& x = published_plan;
  const Plan& y = x_is_inner_left ? inner.Right() : inner.Left();
  const Plan& z = new_right;
  const Schema& x_sc = x->GetSchema();
  const Schema& inner_sc = inner.GetSchema();
  const size_t x_begin = x_is_inner_left ? 0U : y->GetSchema().ColumnCount();
  const size_t x_end = x_begin + x_sc.ColumnCount();
  for (const ColumnName& lk : top.LeftKeys()) {
    const int x_off = x_sc.Offset(lk);
    const int inner_off = inner_sc.Offset(lk);
    if (x_off < 0 || inner_off < 0 ||
        static_cast<size_t>(inner_off) < x_begin ||
        static_cast<size_t>(inner_off) >= x_end) {
      return nullptr;
    }
  }

  const auto& xy_x_keys =
      x_is_inner_left ? inner.LeftKeys() : inner.RightKeys();
  const auto& xy_y_keys =
      x_is_inner_left ? inner.RightKeys() : inner.LeftKeys();
  const size_t x_rows = x->EmitRowCount();
  const size_t y_rows = y->EmitRowCount();
  const size_t z_rows = z->EmitRowCount();
  const bool x_unique_xy = PlanKeysAreUnique(cut_target, x_sc, xy_x_keys);
  const bool x_unique_xz = PlanKeysAreUnique(cut_target, x_sc, top.LeftKeys());
  const size_t xy_rows =
      EstimateReassocJoinRows(x, xy_x_keys, x_unique_xy, y, xy_y_keys,
                              orig_inner, inner.EmitRowCount());
  const size_t xz_fallback =
      EstimateAdaptedJoinRows(top, x_rows, z_rows, /*diverged=*/true);
  const size_t xz_rows = EstimateReassocJoinRows(
      x, top.LeftKeys(), x_unique_xz, z, top.RightKeys(), top, xz_fallback);

  const double x_rb = EstimatePlanRowBytesForJoin(x);
  const double y_rb = EstimatePlanRowBytesForJoin(y);
  const double z_rb = EstimatePlanRowBytesForJoin(z);
  const double xy_rb = EstimateJoinedRowBytes(x, y);
  const double xz_rb = EstimateJoinedRowBytes(x, z);
  const double budget_d = static_cast<double>(op_budget);

  auto best_step_cost = [&](double lr, double rr, double lrb, double rrb,
                            double out_rows) noexcept -> double {
    const double bl = cost_model::EstimateHashJoinCost(
                          lr, rr, lrb, rrb, budget_d, always_spill, dop)
                          .total;
    const double br = cost_model::EstimateHashJoinCost(
                          rr, lr, rrb, lrb, budget_d, always_spill, dop)
                          .total;
    const double base = std::min(bl, br);
    const double emit_excess = (std::isfinite(out_rows) && out_rows > (lr + rr))
                                   ? (out_rows - (lr + rr))
                                   : 0.0;
    if (!(emit_excess > 0.0)) {
      return base;
    }
    const double dfac = (dop > 1 && (lr + rr) >= 1024.0)
                            ? (1.0 / cost_model::ParallelSpeedup(dop, 0.88))
                            : 1.0;
    return base +
           (emit_excess * cost_model::kDefaultWeights.seq_row_scan * dfac);
  };
  const double xr = static_cast<double>(x_rows);
  const double yr = static_cast<double>(y_rows);
  const double zr = static_cast<double>(z_rows);
  const double xyr = static_cast<double>(xy_rows);
  const double xzr = static_cast<double>(xz_rows);
  // Final root-join emit excess is identical for both associative orderings;
  // price join-1 intermediate emit excess plus both joins' build/probe/spill.
  const double orig_cost = best_step_cost(xr, yr, x_rb, y_rb, xyr) +
                           best_step_cost(xyr, zr, xy_rb, z_rb, 0.0);
  const double reassoc_cost = best_step_cost(xr, zr, x_rb, z_rb, xzr) +
                              best_step_cost(xzr, yr, xz_rb, y_rb, 0.0);
  constexpr double kReassocHysteresis = 1.10;
  constexpr double kMinReassocSavings = 16.0;
  if (!std::isfinite(orig_cost) || !std::isfinite(reassoc_cost) ||
      !(orig_cost > reassoc_cost * kReassocHysteresis) ||
      (orig_cost - reassoc_cost) < kMinReassocSavings) {
    return nullptr;
  }

  const size_t orig_final_est = EstimateReassocJoinRows(
      new_left, top.LeftKeys(), /*lhs_unique_on_keys=*/false, z,
      top.RightKeys(), top,
      EstimateAdaptedJoinRows(top, xy_rows, z_rows, /*diverged=*/true));
  const size_t reassoc_final_fallback = EstimateAdaptedJoinRows(
      orig_inner, x_is_inner_left ? xz_rows : y_rows,
      x_is_inner_left ? y_rows : xz_rows, /*diverged=*/true);
  const size_t final_rows =
      (xy_rows == 0 || xz_rows == 0 || y_rows == 0 || z_rows == 0)
          ? 0
          : std::min(orig_final_est, reassoc_final_fallback);

  L1bWaveReoptStats reassoc_stats;
  auto xz = make_shared<ProductPlan>(x, top.LeftKeys(), z, top.RightKeys(),
                                     HashJoinMode::kInMemory, JoinKind::kInner);
  ConfigureAdaptedHashJoin(xz.get(), top, x, z, op_budget, dop, always_spill,
                           /*diverged=*/true, &reassoc_stats, xz_rows);
  auto xzy = make_shared<ProductPlan>(
      xz, xy_x_keys, y, xy_y_keys, HashJoinMode::kInMemory, JoinKind::kInner);
  ConfigureAdaptedHashJoin(xzy.get(), inner, xz, y, op_budget, dop,
                           always_spill, /*diverged=*/true, &reassoc_stats,
                           final_rows);

  // Restore the exact original column order and qualifiers so ancestors above
  // `top` see an identical schema (empty alias preserves ColumnName::schema).
  const Schema& orig_sc = top.GetSchema();
  const Schema& reord_sc = xzy->GetSchema();
  if (orig_sc.ColumnCount() != reord_sc.ColumnCount()) {
    return nullptr;
  }
  std::vector<NamedExpression> proj;
  proj.reserve(orig_sc.ColumnCount());
  for (size_t i = 0; i < orig_sc.ColumnCount(); ++i) {
    const ColumnName& cn = orig_sc.GetColumn(i).Name();
    int found = -1;
    size_t matches = 0;
    for (size_t j = 0; j < reord_sc.ColumnCount(); ++j) {
      if (reord_sc.GetColumn(j).Name() == cn) {
        found = static_cast<int>(j);
        ++matches;
      }
    }
    if (found < 0 || matches != 1 || reord_sc.Offset(cn) != found) {
      return nullptr;
    }
    proj.emplace_back("", ColumnValueExp(cn));
  }
  auto projected = make_shared<ProjectionPlan>(std::move(xzy), std::move(proj));
  const Schema& proj_sc = projected->GetSchema();
  if (proj_sc.ColumnCount() != orig_sc.ColumnCount()) {
    return nullptr;
  }
  for (size_t i = 0; i < orig_sc.ColumnCount(); ++i) {
    if (proj_sc.GetColumn(i).Name() != orig_sc.GetColumn(i).Name()) {
      return nullptr;
    }
  }
  stats->flipped_joins += reassoc_stats.flipped_joins;
  ++stats->reassociated_joins;
  return projected;
}

size_t CountDownstreamBlockingOps(const Plan& root,
                                  const PlanBase* cut_target) {
  size_t count = 0;
  auto walk = [&](auto&& self,  // NOLINT(misc-no-recursion)
                  const PlanBase* p) -> void {
    if (p == nullptr || p == cut_target) {
      return;
    }
    switch (p->NodeKind()) {
      case PK::kProduct:
        if (As<ProductPlan>(p)->RightTable() == nullptr) {
          ++count;
        }
        break;
      case PK::kAggregation:
        if (As<AggregationPlan>(p)->Strategy() !=
            AggregationStrategy::kStream) {
          ++count;
        }
        break;
      case PK::kSample:
        if (As<SamplePlan>(p)->Spec().method == TableSampleMethod::kReservoir) {
          ++count;
        }
        break;
      case PK::kWindow:
      case PK::kSort:
      case PK::kTopN:
      case PK::kDistinct:
      case PK::kSortDistinct:
      case PK::kMergeJoin:
      case PK::kBandJoin:
      case PK::kLateMaterializationJoin:
      case PK::kGroupBy:
      case PK::kSetOperation:
      case PK::kApply:
      case PK::kRecursiveCte:
      case PK::kFreeJoin:
      case PK::kVectorSearch:
        ++count;
        break;
      default:
        break;
    }
    for (const PlanBase* child : p->PlanChildren()) {
      self(self, child);
    }
  };
  walk(walk, root.get());
  return std::max<size_t>(1, count);
}

struct AdaptedPlanResult {
  Plan plan;
  bool replaced{false};
};

AdaptedPlanResult AdaptDownstreamPlanForL1b(
    const Plan& node, const PlanBase* cut_target, const Plan& published_plan,
    size_t op_budget, size_t dop, bool always_spill, bool diverged,
    L1bWaveReoptStats* stats,
    std::unordered_map<uint64_t, uint64_t>* rid_remap) {
  if (!node) {
    return {nullptr, false};
  }
  if (node.get() == cut_target) {
    if (rid_remap != nullptr && published_plan != nullptr) {
      (*rid_remap)[published_plan->ResourceId()] = node->ResourceId();
    }
    return {published_plan, true};
  }
  auto bind_rid = [&](const Plan& rebuilt) {
    if (rid_remap != nullptr && rebuilt != nullptr) {
      (*rid_remap)[rebuilt->ResourceId()] = node->ResourceId();
    }
  };
  auto recurse = [&](const Plan& child) {
    return AdaptDownstreamPlanForL1b(child, cut_target, published_plan,
                                     op_budget, dop, always_spill, diverged,
                                     stats, rid_remap);
  };
  switch (node->NodeKind()) {
    case PK::kProduct: {
      const auto& prod = *As<ProductPlan>(node.get());
      auto l = recurse(prod.Left());
      auto r = recurse(prod.Right());
      if (!l.replaced && !r.replaced) {
        return {node, false};
      }
      if (diverged && l.replaced && !r.replaced && prod.Left() != nullptr &&
          prod.Left()->NodeKind() == PK::kProduct) {
        const auto& orig_inner = *As<ProductPlan>(prod.Left().get());
        if (Plan reassoc = TryReassociateInnerJoinChain(
                prod, orig_inner, l.plan, r.plan, cut_target, published_plan,
                op_budget, dop, always_spill, stats)) {
          bind_rid(reassoc);
          return {std::move(reassoc), true};
        }
      }
      auto rebuilt = make_shared<ProductPlan>(
          l.plan, prod.LeftKeys(), r.plan, prod.RightKeys(),
          prod.GetHashJoinMode(), prod.Kind());
      ConfigureAdaptedHashJoin(rebuilt.get(), prod, l.plan, r.plan, op_budget,
                               dop, always_spill, diverged, stats);
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kAggregation: {
      const auto& agg = *As<AggregationPlan>(node.get());
      auto ch = recurse(agg.Child());
      if (!ch.replaced) {
        return {node, false};
      }
      AggregatePayload payload{
          .group_keys = agg.GroupKeys(),
          .aggregates = agg.Aggregates(),
          .having = agg.Having(),
          .estimated_groups = agg.EstimatedGroups(),
          .memory = agg.Memory(),
      };
      if (agg.Strategy() == AggregationStrategy::kHash &&
          !agg.GroupKeys().empty()) {
        const size_t new_in_rows = ch.plan->EmitRowCount();
        if (!diverged) {
          if (new_in_rows == 0) {
            payload.estimated_groups = 0.0;
          }
        } else {
          if (new_in_rows == 0) {
            payload.estimated_groups = 0.0;
          } else {
            const double new_in = static_cast<double>(new_in_rows);
            const TableStatistics& ch_stats = ch.plan->GetStats();
            const Schema& ch_schema = ch.plan->GetSchema();
            double stats_cap = new_in;
            if (ch_stats.IsMeasured() && ch_stats.Rows() > 0) {
              std::vector<Expression> key_exprs;
              key_exprs.reserve(agg.GroupKeys().size());
              bool all_keys_measured = true;
              for (const NamedExpression& k : agg.GroupKeys()) {
                if (!k.expression ||
                    k.expression->NodeKind() != TypeTag::kColumnValue) {
                  all_keys_measured = false;
                  break;
                }
                const int off = ch_schema.Offset(
                    k.expression->AsColumnValue().GetColumnName());
                if (off < 0 || static_cast<size_t>(off) >= ch_stats.Columns() ||
                    !ch_stats.Column(static_cast<size_t>(off)).IsMeasured()) {
                  all_keys_measured = false;
                  break;
                }
                key_exprs.push_back(k.expression);
              }
              if (all_keys_measured) {
                const double ndv = plan_detail::EstimateDistinctExprs(
                    ch_stats, ch_schema, key_exprs);
                if (std::isfinite(ndv) && ndv >= 1.0) {
                  stats_cap = std::min(stats_cap, ndv);
                }
              }
            }
            const size_t old_in_rows =
                agg.Child() ? agg.Child()->EmitRowCount() : 0;
            const double orig_groups = (std::isfinite(agg.EstimatedGroups()) &&
                                        agg.EstimatedGroups() > 0.0)
                                           ? agg.EstimatedGroups()
                                           : 0.0;
            if (old_in_rows == 0) {
              const double prior =
                  stats_cap < new_in ? stats_cap : std::sqrt(new_in);
              payload.estimated_groups = std::clamp(prior, 1.0, new_in);
            } else {
              const double ratio = std::clamp(
                  orig_groups / static_cast<double>(old_in_rows), 0.0, 1.0);
              const double scaled = std::clamp(new_in * ratio, 1.0, new_in);
              payload.estimated_groups =
                  std::clamp(std::min(scaled, stats_cap), 1.0, new_in);
            }
          }
          ++stats->adapted_aggs;
        }
      }
      Plan rebuilt;
      if (agg.Strategy() == AggregationStrategy::kStream) {
        const auto& sa = *As<StreamAggregatePlan>(node.get());
        rebuilt = make_shared<StreamAggregatePlan>(
            std::move(ch.plan), std::move(payload), sa.OrderProvenByPlanner());
      } else {
        rebuilt = make_shared<HashAggregatePlan>(std::move(ch.plan),
                                                 std::move(payload));
      }
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kSelection: {
      const auto& sel = *As<SelectionPlan>(node.get());
      auto ch = recurse(sel.Src());
      if (!ch.replaced) {
        return {node, false};
      }
      auto rebuilt = make_shared<SelectionPlan>(ch.plan, sel.Predicate(),
                                                ch.plan->GetStats());
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kProjection: {
      const auto& proj = *As<ProjectionPlan>(node.get());
      auto ch = recurse(proj.GetSource());
      if (!ch.replaced) {
        return {node, false};
      }
      auto rebuilt =
          make_shared<ProjectionPlan>(std::move(ch.plan), proj.Columns());
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kRelationRename: {
      const auto& ren = *As<RelationRenamePlan>(node.get());
      auto ch = recurse(ren.GetSource());
      if (!ch.replaced) {
        return {node, false};
      }
      auto rebuilt = make_shared<RelationRenamePlan>(
          std::move(ch.plan), ren.RelationName(), ren.PhysicalName());
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kLimit: {
      const auto& lim = *As<LimitPlan>(node.get());
      auto ch = recurse(lim.Src());
      if (!ch.replaced) {
        return {node, false};
      }
      auto rebuilt =
          make_shared<LimitPlan>(std::move(ch.plan), lim.LimitCountOpt(),
                                 lim.LimitOffset(), lim.PriorOffset());
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kSort: {
      const auto& srt = *As<SortPlan>(node.get());
      auto ch = recurse(srt.Child());
      if (!ch.replaced) {
        return {node, false};
      }
      const size_t rows = ch.plan->EmitRowCount();
      Plan rebuilt =
          MakeSortPlan(std::move(ch.plan), srt.Keys(), rows, srt.Memory());
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kTopN: {
      const auto& topn = *As<TopNPlan>(node.get());
      auto ch = recurse(topn.Child());
      if (!ch.replaced) {
        return {node, false};
      }
      auto rebuilt = make_shared<TopNPlan>(std::move(ch.plan), topn.Keys(),
                                           topn.LimitOpt(), topn.Offset(),
                                           topn.WithTies(), topn.PriorOffset());
      if (!topn.ExplainLabel().empty()) {
        rebuilt->SetExplainLabel(topn.ExplainLabel());
      }
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kDistinct: {
      const auto& dist = *As<DistinctPlan>(node.get());
      auto ch = recurse(dist.Child());
      if (!ch.replaced) {
        return {node, false};
      }
      auto rebuilt =
          make_shared<DistinctPlan>(std::move(ch.plan), dist.DistinctOn());
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    case PK::kWindow: {
      const auto& win = *As<WindowPlan>(node.get());
      auto ch = recurse(win.GetSource());
      if (!ch.replaced) {
        return {node, false};
      }
      auto rebuilt = make_shared<WindowPlan>(
          std::move(ch.plan), win.WindowOutputs(), win.Memory(),
          win.RankingLimit(), win.RankingLimitSlot());
      bind_rid(rebuilt);
      return {std::move(rebuilt), true};
    }
    default:
      return {node, false};
  }
}

// 2-row sentinel source for L1b Wave 1 that lets PipelineRunner execute all
// Wave-1 stages while keeping its PipelineContext (SpillStore + Grant) alive,
// and delegates DumpExplain/Explain to the actual materialized Wave-1 stage
// so Wave-1 scans, peek filters, and SelectionStats stay visible in Dump()
// and EXPLAIN ANALYZE.
class L1bWaveBarrierSource final : public PipelineSource {
 public:
  explicit L1bWaveBarrierSource(size_t wave1_stage_id)
      : sentinel_(std::make_shared<StreamingExecutorSource>(
            std::make_shared<ValuesExecutor>(std::vector<Row>{
                Row({Value(int64_t{1})}), Row({Value(int64_t{2})})}),
            "L1bWaveBoundaryBarrier")),
        explain_ref_("L1bWave1") {
    explain_ref_.SetUpstreamStageId(wave1_stage_id);
  }

  Status Open(PipelineContext* ctx) override { return sentinel_->Open(ctx); }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    return sentinel_->NextTile(ctx, arena, out, max_rows);
  }
  [[nodiscard]] std::string Describe() const override {
    return "L1bWaveBoundaryBarrier";
  }
  void DumpExplain(std::ostream& out, int indent) const override {
    explain_ref_.DumpExplain(out, indent);
  }
  void Explain(std::ostream& out, int indent) const override {
    explain_ref_.Explain(out, indent);
  }

 private:
  std::shared_ptr<StreamingExecutorSource> sentinel_;
  DeferredPipelineSource explain_ref_;
};

std::string FormatUpstreamWave1Dump(std::string raw) {
  // Rewrite Wave 1's trailing `Pipeline: ` summary tag to `L1bWave1Pipeline: `
  // so callers searching for `Pipeline:` still land on Wave 2's root summary
  // while preserving every Wave-1 scan, peek filter, and SelectionStats token.
  if (raw.starts_with("Pipeline: ")) {
    raw.replace(0, 10, "L1bWave1Pipeline: ");
  }
  size_t pos = 0;
  while ((pos = raw.find("\nPipeline: ", pos)) != std::string::npos) {
    raw.replace(pos, 11, "\nL1bWave1Pipeline: ");
    pos += 19;
  }
  return raw;
}

void WriteIndentedWaveLines(std::ostream& out, int indent,
                            std::string_view text) {
  const std::string prefix(static_cast<size_t>(std::max(indent, 0)), ' ');
  size_t pos = 0;
  while (pos < text.size()) {
    const size_t nl = text.find('\n', pos);
    const size_t len =
        (nl == std::string::npos) ? (text.size() - pos) : (nl - pos);
    out << prefix << text.substr(pos, len) << '\n';
    if (nl == std::string::npos) {
      break;
    }
    pos = nl + 1;
  }
}

Plan BindHighInputWithStats(const Plan& producer, HighProgram::Tail tail,
                            const HighBinder& binder,
                            std::optional<TableStatistics> stats_override);

}  // namespace

AdaptiveWaveBoundaryExecutor::AdaptiveWaveBoundaryExecutor(
    TransactionContext& ctx, Plan full_plan, Plan cut_plan,
    size_t planned_wave_rows, PipelineLoweringOptions options,
    std::shared_ptr<PipelineExecutor> static_explain_exec)
    : ctx_(ctx),
      full_plan_(std::move(full_plan)),
      cut_plan_(std::move(cut_plan)),
      planned_wave_rows_(planned_wave_rows),
      options_(std::move(options)),
      static_explain_exec_(std::move(static_explain_exec)) {
  local_stats_.candidates = 1;
  GlobalL1bStats().candidates.fetch_add(1, std::memory_order_relaxed);
}

AdaptiveWaveBoundaryExecutor::~AdaptiveWaveBoundaryExecutor() {
  ReleaseWaveState();
}

void AdaptiveWaveBoundaryExecutor::ReleaseWaveState() noexcept {
  downstream_exec_.reset();
  if (published_state_ != nullptr) {
    published_state_->ReleasePayload();
  }
  upstream_runner_.reset();
  static_explain_exec_.reset();
}

Status AdaptiveWaveBoundaryExecutor::ExecuteWave1AndPrepareWave2() {
  RETURN_IF_FAIL(ctx_.txn_.CheckStatementTimeout());
  PipelineLoweringOptions w1_opts;
  w1_opts.requested_dop = options_.requested_dop;
  // Always capture Wave-1 stage dumps before PipelineRunner releases Wave-1
  // stage operators so Dump() (even when Prepare() did not set capture_explain)
  // and EXPLAIN ANALYZE both retain Wave-1 scans, peek filters, and
  // SelectionStats.
  w1_opts.capture_explain = true;
  w1_opts.collect_runtime_facts =
      options_.collect_runtime_facts || options_.capture_explain;
  w1_opts.unpruned_facts = options_.unpruned_facts;
  w1_opts.bind_high = options_.bind_high;
  w1_opts.subquery_executor = options_.subquery_executor;
  w1_opts.enable_l1b = false;

  ASSIGN_OR_RETURN(PipelineGraph, w1_graph,
                   PipelineLowering::Lower(cut_plan_, ctx_, w1_opts));
  if (w1_graph.stages.empty() || w1_graph.state_plan != nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "L1b wave boundary requires direct pipeline graph");
  }
  published_state_ =
      std::make_shared<OocSharedCteState>(cut_plan_->GetSchema());
  published_state_->PinForCalls();

  const size_t mat_stage_id = w1_graph.stages.size() - 1;
  PipelineStage& mat_stage = w1_graph.stages.back();
  mat_stage.name = "L1bWaveBoundaryMaterialize";
  mat_stage.sink = std::make_shared<OocSharedCteSink>(
      published_state_, "L1bWaveBoundaryMaterialize");
  // Keep a 2-row sentinel root stage and pull only 1 row so PipelineRunner
  // completes all Wave-1 stages and publishes `published_state_` while keeping
  // its PipelineContext (SpillStore + QueryMemoryGrant) alive for Wave 2.
  auto sentinel_src = std::make_shared<L1bWaveBarrierSource>(mat_stage_id);
  w1_graph.stages.push_back(PipelineStage{
      .id = w1_graph.stages.size(),
      .name = "L1bWaveBoundaryBarrier",
      .source = std::move(sentinel_src),
      .operators = {},
      .sink = nullptr,
  });
  w1_graph.output_schema =
      Schema("__l1b_barrier", {Column("b", ValueType::kInt64)});
  if (w1_graph.estimated_grant_bytes == 0) {
    w1_graph.estimated_grant_bytes =
        PipelineGrantRequestBytes(kUnknownCardinalityGrantFloor);
  }
  w1_graph.min_grant_bytes =
      std::max<size_t>(w1_graph.min_grant_bytes, size_t{64} << 10);

  upstream_runner_ =
      std::make_unique<PipelineRunner>(&ctx_, std::move(w1_graph));
  TileView sentinel_tile;
  (void)upstream_runner_->NextTile(&sentinel_tile, /*max_rows=*/1);
  sentinel_tile.Reset();
  RETURN_IF_FAIL(upstream_runner_->GetStatus());
  RETURN_IF_FAIL(ctx_.txn_.CheckStatementTimeout());
  if (!published_state_->published.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kRuntimeError,
                       "L1b wave boundary did not publish state");
  }
  actual_wave_rows_ = published_state_->total_rows;
  {
    std::ostringstream w1_dump;
    upstream_runner_->Dump(w1_dump, 0);
    upstream_dump_ = FormatUpstreamWave1Dump(std::move(w1_dump).str());
  }
  if (options_.collect_runtime_facts || options_.capture_explain) {
    upstream_facts_ = upstream_runner_->CollectRuntimeFacts();
  }
  // Under a bounded ProcessMemoryBudget, spill resident Wave-1 tiles to
  // `upstream_runner_`'s SpillStore and release its grant charges/consumer
  // guard before Wave 2 acquires grant #2 so Wave 2 never stalls waiting on
  // a parked grant's SpillRequested signal.
  auto& global_budget = ProcessMemoryBudget::Global();
  if (!global_budget.Unlimited()) {
    const size_t pool_max =
        global_budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
    const size_t held = published_state_->HeldMemoryBytes();
    if (held > pool_max / 4 || pool_max <= (size_t{64} << 20) ||
        global_budget.AlwaysSpillEnabled()) {
      RETURN_IF_FAIL(published_state_->SpillInMemoryToDisk(&ctx_));
    }
  }

  const double est = std::max(1.0, static_cast<double>(planned_wave_rows_));
  const double act = static_cast<double>(actual_wave_rows_);
  const bool diverged = std::max(est, act) >= 64.0 &&
                        (act >= est * 10.0 || (act == 0.0 && est >= 64.0) ||
                         (act > 0.0 && est >= act * 10.0));

  ASSIGN_OR_RETURN(LambOp, pub_leaf,
                   MakePublishedInput("L1bPublished", published_state_));
  std::optional<TableStatistics> pub_stats;
  if (cut_plan_ != nullptr) {
    const TableStatistics& cut_stats = cut_plan_->GetStats();
    // Preserve measured column stats when accurate or shrinking. Skip upward
    // scaling on diverged waves because ScaleDistinctYao caps NDV at the old
    // distinct count (e.g. est=1 -> actual=277 would freeze NDV=1).
    const bool can_scale =
        cut_stats.IsMeasured() &&
        cut_stats.Columns() == pub_leaf.schema.ColumnCount() &&
        (actual_wave_rows_ == 0 || cut_stats.Rows() > 0) &&
        (!diverged || actual_wave_rows_ <= cut_stats.Rows());
    if (can_scale) {
      pub_stats = cut_stats.ScaleCardinality(
          actual_wave_rows_,
          /*is_subset=*/actual_wave_rows_ <= cut_stats.Rows());
    }
  }
  Plan published_plan = BindHighInputWithStats(
      {}, {std::move(pub_leaf)}, HighBinder{}, std::move(pub_stats));

  const bool always_spill = global_budget.AlwaysSpillEnabled();
  const size_t concurrent_blocking_ops =
      CountDownstreamBlockingOps(full_plan_, cut_plan_.get());
  const size_t op_budget = cascades::DefaultPlannerOperatorMemoryBudgetBytes(
      concurrent_blocking_ops);
  const size_t raw_dop =
      options_.requested_dop == PipelineLoweringOptions::kAutoDop
          ? std::max<size_t>(
                1, ParallelWorkerCount(std::numeric_limits<size_t>::max()))
          : std::max<size_t>(1, options_.requested_dop);
  const size_t eff_dop = QueryMemoryGrant::ComputeEffectiveDop(
      raw_dop, op_budget, size_t{64} << 10);
  rid_remap_.clear();
  AdaptedPlanResult adapted = AdaptDownstreamPlanForL1b(
      full_plan_, cut_plan_.get(), published_plan, op_budget, eff_dop,
      always_spill, diverged, &local_stats_, &rid_remap_);
  if (!adapted.replaced || !adapted.plan) {
    return StatusError(StatusCode::kRuntimeError,
                       "L1b wave boundary failed to substitute cut target");
  }

  if (diverged) {
    local_stats_.triggered = 1;
    GlobalL1bStats().triggered.fetch_add(1, std::memory_order_relaxed);
    GlobalL1bStats().flipped_joins.fetch_add(local_stats_.flipped_joins,
                                             std::memory_order_relaxed);
    GlobalL1bStats().adapted_aggs.fetch_add(local_stats_.adapted_aggs,
                                            std::memory_order_relaxed);
    GlobalL1bStats().reassociated_joins.fetch_add(
        local_stats_.reassociated_joins, std::memory_order_relaxed);
    if (options_.on_l1b_triggered) {
      options_.on_l1b_triggered();
    }
  }

  PipelineLoweringOptions w2_opts = options_;
  w2_opts.enable_l1b = false;
  w2_opts.on_l1b_triggered = {};
  ASSIGN_OR_RETURN(Executor, exec2,
                   PipelineLowering::LowerToExecutor(adapted.plan, ctx_,
                                                     std::move(w2_opts)));
  downstream_exec_ = std::dynamic_pointer_cast<PipelineExecutor>(exec2);
  if (!downstream_exec_) {
    return StatusError(StatusCode::kRuntimeError,
                       "L1b Wave 2 did not lower to PipelineExecutor");
  }
  return Status::kSuccess;
}

size_t AdaptiveWaveBoundaryExecutor::NextBatch(DataChunk* destination,
                                               size_t max_rows) {
  destination->Reset();
  if (max_rows == 0 || finished_ || GetStatus() != Status::kSuccess) {
    return 0;
  }
  if (!initialized_) {
    initialized_ = true;
    const Status st = ExecuteWave1AndPrepareWave2();
    if (!st.ok()) {
      finished_ = true;
      ReleaseWaveState();
      FailWith(st);
      return 0;
    }
  }
  const size_t n = downstream_exec_->NextBatch(destination, max_rows);
  if (const Status st = downstream_exec_->GetStatus(); !st.ok()) {
    finished_ = true;
    FailWith(st);
    return 0;
  }
  if (n == 0) {
    finished_ = true;
    // `downstream_exec_` already closed its OocSharedCteSource readers inside
    // its EOF cleanup; release published payload promptly if all readers
    // closed.
    if (published_state_ != nullptr && published_state_->remaining_readers.load(
                                           std::memory_order_acquire) == 0) {
      published_state_->ReleasePayload();
      upstream_runner_.reset();
    }
  }
  return n;
}

void AdaptiveWaveBoundaryExecutor::AppendL1bTelemetry(std::ostream& output,
                                                      int indent) const {
  if (!initialized_) {
    return;
  }
  const std::string pad(static_cast<size_t>(std::max(indent, 0)), ' ');
  output << "\n"
         << pad << "L1bWaveReopt(candidates=" << local_stats_.candidates
         << ", triggered=" << (local_stats_.triggered > 0 ? "true" : "false")
         << ", est=" << planned_wave_rows_ << ", actual=" << actual_wave_rows_
         << ", flipped_joins=" << local_stats_.flipped_joins
         << ", adapted_aggs=" << local_stats_.adapted_aggs
         << ", reassociated_joins=" << local_stats_.reassociated_joins << ")";
  if (!upstream_dump_.empty()) {
    output << "\n" << pad << "L1bWave1:\n";
    WriteIndentedWaveLines(output, std::max(indent, 0) + 2, upstream_dump_);
  }
}

void AdaptiveWaveBoundaryExecutor::Dump(std::ostream& output,
                                        int indent) const {
  if (const PipelineExecutor* p = ActivePipeline()) {
    p->Dump(output, indent);
  }
  AppendL1bTelemetry(output, indent);
}

void AdaptiveWaveBoundaryExecutor::Explain(std::ostream& output,
                                           int indent) const {
  if (const PipelineExecutor* p = ActivePipeline()) {
    p->Explain(output, indent);
  }
  AppendL1bTelemetry(output, indent);
}

const PipelineExecutor* AdaptiveWaveBoundaryExecutor::ActivePipeline()
    const noexcept {
  if (downstream_exec_ != nullptr) {
    return downstream_exec_.get();
  }
  return static_explain_exec_.get();
}

std::vector<RuntimeFacts> AdaptiveWaveBoundaryExecutor::CollectRuntimeFacts()
    const {
  if (downstream_exec_ == nullptr) {
    if (static_explain_exec_ != nullptr) {
      return static_explain_exec_->CollectRuntimeFacts();
    }
    return upstream_facts_;
  }
  auto w2 = downstream_exec_->CollectRuntimeFacts();
  std::vector<RuntimeFacts> out;
  out.reserve(upstream_facts_.size() + w2.size());
  out.insert(out.end(), upstream_facts_.begin(), upstream_facts_.end());
  for (RuntimeFacts& f : w2) {
    if (const auto it = rid_remap_.find(f.plan_resource_id);
        it != rid_remap_.end()) {
      f.plan_resource_id = it->second;
    }
    out.push_back(std::move(f));
  }
  return out;
}

bool AdaptiveWaveBoundaryExecutor::RootExternallyRuntimeFilterPruned()
    const noexcept {
  const PipelineExecutor* p = ActivePipeline();
  return p != nullptr && p->RootExternallyRuntimeFilterPruned();
}

L1bWaveReoptStats PipelineLowering::L1bStats() noexcept {
  const auto& g = GlobalL1bStats();
  return L1bWaveReoptStats{
      .candidates = g.candidates.load(std::memory_order_relaxed),
      .triggered = g.triggered.load(std::memory_order_relaxed),
      .flipped_joins = g.flipped_joins.load(std::memory_order_relaxed),
      .adapted_aggs = g.adapted_aggs.load(std::memory_order_relaxed),
      .reassociated_joins =
          g.reassociated_joins.load(std::memory_order_relaxed),
  };
}

void PipelineLowering::ResetL1bStatsForTest() noexcept {
  auto& g = GlobalL1bStats();
  g.candidates.store(0, std::memory_order_relaxed);
  g.triggered.store(0, std::memory_order_relaxed);
  g.flipped_joins.store(0, std::memory_order_relaxed);
  g.adapted_aggs.store(0, std::memory_order_relaxed);
  g.reassociated_joins.store(0, std::memory_order_relaxed);
}

StatusOr<Executor> PipelineLowering::LowerToExecutor(
    const Plan& plan, TransactionContext& ctx,
    const PipelineLoweringOptions& options,
    std::optional<HighQuery>* prepared) {
  const bool small_post_limit =
      options.post_limit.has_value() && *options.post_limit <= 64U;
  const auto& global_budget = ProcessMemoryBudget::Global();
  const bool ultra_tiny_budget =
      !global_budget.Unlimited() &&
      global_budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery) <=
          (size_t{512} << 10);
  if (options.enable_l1b && plan != nullptr && !small_post_limit &&
      !ultra_tiny_budget) {
    if (auto cand = FindL1bWaveBoundary(plan); cand.has_value()) {
      std::optional<HighQuery> bound_query;
      auto ensure_bound = [&]() -> HighQuery& {
        if (!bound_query.has_value()) {
          auto tail = BindOutput(plan, options);
          bound_query.emplace(Bind(plan, ctx, options.bind_high,
                                   std::move(tail), options.subquery_executor));
        }
        return *bound_query;
      };
      bool blocked_by_l12 = false;
      if (cand->consumer_is_agg && cand->breaker_rid != 0) {
        const HighQuery& q = ensure_bound();
        for (const LambOp& n : q.program.Instructions()) {
          if (n.resource_id == cand->breaker_rid &&
              n.partition_chain.has_value() &&
              n.partition_chain->stage_index + 1U <
                  n.partition_chain->chain_length) {
            blocked_by_l12 = true;
            break;
          }
        }
      }
      if (!blocked_by_l12) {
        if (prepared) {
          prepared->reset();
          HighQuery& q = ensure_bound();
          if (q.CanRetain()) {
            prepared->emplace(std::move(q));
          }
        }
        std::shared_ptr<PipelineExecutor> static_explain;
        if (options.capture_explain) {
          PipelineLoweringOptions static_opts = options;
          static_opts.enable_l1b = false;
          static_opts.on_l1b_triggered = {};
          ASSIGN_OR_RETURN(PipelineGraph, sg, Lower(plan, ctx, static_opts));
          static_explain = make_shared<PipelineExecutor>(&ctx, std::move(sg));
        }
        return Executor(make_shared<AdaptiveWaveBoundaryExecutor>(
            ctx, plan, std::move(cand->cut_plan), cand->planned_rows, options,
            std::move(static_explain)));
      }
    }
  }
  ASSIGN_OR_RETURN(PipelineGraph, graph, Lower(plan, ctx, options, prepared));
  return Executor(make_shared<PipelineExecutor>(&ctx, std::move(graph)));
}

// Pending SSA import, before liveness, operand binding or optimization.
// The graph owns neither a Plan nor callbacks into the producer's optimizer.
struct ImportedRelation {
  HighProgram::Tail nodes;
  LambEditor::FilterInputs filters;
};

namespace {
using Kind = PlanKind;
HighOp ImportOp(PlanKind kind) {
  switch (kind) {
    case Kind::kDerivedInput:
    case Kind::kOther:
      return HighOp::kInvalid;
    case Kind::kFullScan:
      return HighOp::kScan;
    case Kind::kIndexScan:
      return HighOp::kIndexScan;
    case Kind::kIndexOnlyScan:
      return HighOp::kIndexOnlyScan;
    case Kind::kBitmapScan:
      return HighOp::kBitmapScan;
    case Kind::kMultiIndexCoveringScan:
      return HighOp::kMultiIndexCoveringScan;
    case Kind::kVectorSearch:
      return HighOp::kVectorScan;
    case Kind::kMinMaxIndex:
      return HighOp::kMinMaxIndex;
    case Kind::kValues:
      return HighOp::kValues;
    case Kind::kDummyScan:
      return HighOp::kDummyScan;
    case Kind::kEmpty:
      return HighOp::kEmpty;
    case Kind::kSelection:
      return HighOp::kFilter;
    case Kind::kProjection:
      return HighOp::kMap;
    case Kind::kRelationRename:
      return HighOp::kAlias;
    case Kind::kLimit:
      return HighOp::kSlice;
    case Kind::kSort:
      return HighOp::kOrder;
    case Kind::kIncrementalSort:
      return HighOp::kIncrementalSort;
    case Kind::kTopN:
      return HighOp::kTopN;
    case Kind::kDistinct:
    case Kind::kSortDistinct:
      return HighOp::kDistinct;
    case Kind::kSkipScanDistinct:
      return HighOp::kSkipScanDistinct;
    case Kind::kAggregation:
      return HighOp::kReduce;
    case Kind::kWindow:
      return HighOp::kWindow;
    case Kind::kProduct:
      return HighOp::kJoin;
    case Kind::kMergeJoin:
      return HighOp::kMergeJoin;
    case Kind::kBandJoin:
      return HighOp::kBandJoin;
    case Kind::kLateMaterializationJoin:
      return HighOp::kLateMaterializationJoin;
    case Kind::kFreeJoin:
      return HighOp::kFreeJoin;
    case Kind::kSetOperation:
      return HighOp::kSet;
    case Kind::kSample:
      return HighOp::kSample;
    case Kind::kUnnest:
      return HighOp::kUnnest;
    case Kind::kApply:
      return HighOp::kApply;
    case Kind::kRecursiveCte:
      return HighOp::kRecursiveCte;
    case Kind::kGroupBy:
      return HighOp::kInvalid;
  }
  return HighOp::kInvalid;
}
}  // namespace

HighScan ImportScan(const PlanBase& p) {
  HighScan s;
  s.table = p.ScanSource();
  s.schema = p.GetSchema();
  auto indexed = [&](const auto& scan) {
    s.index = &scan.GetIndex();
    s.ascending = scan.IsAscending();
  };
  auto seek = [&](const auto& scan) {
    indexed(scan);
    s.begin = scan.BeginKey();
    s.end = scan.EndKey();
    s.where = scan.ScanPredicate();
  };
  auto ranges = [&](const auto& scan) {
    for (const auto& r : scan.Ranges())
      s.ranges.push_back({r.index, r.begin_key, r.end_key});
    s.where = scan.Where();
  };
  auto capture_stats = [&](const TableStatistics& stats,
                           const Schema& out_schema) {
    s.stats_rows = stats.Rows();
    s.stats_measured = stats.IsMeasured();
    s.generation = stats.LayoutGeneration();
    if (!stats.IsMeasured()) return;
    const size_t ncols = out_schema.ColumnCount();
    if (stats.Columns() != ncols) return;
    s.column_ndv.assign(ncols, 0);
    for (size_t c = 0; c < ncols; ++c) {
      const auto& cs = stats.Column(c);
      if (!cs.Unmeasured()) s.column_ndv[c] = cs.Distinct();
    }
  };
  switch (p.NodeKind()) {
    case Kind::kFullScan: {
      const auto& scan = static_cast<const FullScanPlan&>(p);
      s.max_rows = scan.MaxRows();
      s.projection = scan.Projection();
      s.peek = scan.PeekCompares();
      s.lock_rows = scan.LockRows();
      s.wait = scan.WaitForWriteIntent();
      s.emit_row_position = scan.EmitRowPosition();
      s.clustered = scan.ClusteredColumn();
      s.reports_order = scan.ReportsClusteredOrder();
      s.search_index_decided = scan.SearchIndexDecided();
      if (const auto& si = scan.SearchIndex()) {
        s.search_index = HighScan::SearchIndex{.index_pos = si->index_pos,
                                               .index_name = si->index_name,
                                               .query = si->query,
                                               .exact = si->exact};
      }
      capture_stats(scan.GetStats(), scan.GetSchema());
      s.parallel_size = s.stats_rows >= kParallelScanMinRows;
      break;
    }
    case Kind::kIndexScan: {
      const auto& scan = static_cast<const IndexScanPlan&>(p);
      seek(scan);
      s.lock_rows = scan.LockRows();
      s.wait = scan.WaitForWriteIntent();
      s.points = scan.PointRanges();
      s.skip_prefix_cols = scan.SkipPrefixCols();
      s.estimated_rows = scan.EmitRowCount();
      s.max_rows = scan.LimitHint();
      capture_stats(scan.GetStats(), scan.GetSchema());
      break;
    }
    case Kind::kIndexOnlyScan: {
      const auto& scan = static_cast<const IndexOnlyScanPlan&>(p);
      seek(scan);
      s.points = scan.PointRanges();
      capture_stats(scan.GetStats(), scan.GetSchema());
      break;
    }
    case Kind::kSkipScanDistinct: {
      const auto& scan = static_cast<const SkipScanDistinctPlan&>(p);
      indexed(scan);
      s.select = scan.SelectItems();
      break;
    }
    case Kind::kBitmapScan: {
      const auto& scan = static_cast<const BitmapScanPlan&>(p);
      ranges(scan);
      s.intersect = scan.Combine() == BitmapCombine::kAnd;
      break;
    }
    case Kind::kMultiIndexCoveringScan: {
      const auto& scan = static_cast<const MultiIndexCoveringScanPlan&>(p);
      ranges(scan);
      s.covered = scan.CoveredSlots();
      break;
    }
    case Kind::kVectorSearch: {
      const auto& scan = static_cast<const VectorSearchPlan&>(p);
      s.where = scan.PushedWhere();
      s.vector_search = HighScan::VectorSearch{
          scan.IndexName(), scan.QueryVector(), scan.TopK(), scan.EfSearch()};
      capture_stats(scan.GetStats(), scan.GetSchema());
      break;
    }
    default:
      break;
  }
  return s;
}

namespace {
struct Importer {
  std::vector<LambOp> nodes_;
  std::unordered_map<uint64_t, size_t> ids_;
  vector<std::pair<const PlanBase*, size_t>> scan_sources_;
  LambEditor::FilterInputs filters_;
  const HighBinder& binder;
  explicit Importer(const HighBinder& bind) : binder(bind) {}
  size_t Append(std::optional<size_t> input, HighProgram::Tail tail) {
    for (auto& n : tail) {
      if (input) n.inputs = {{*input, {}, {}}};
      input = nodes_.size();
      nodes_.push_back(std::move(n));
    }
    return *input;
  }
  size_t Add(const Plan& binding);
  // Rebase operands in producer order. Separately imported inputs can share
  // scans or CTEs. Stop at the existing definition, including its entire tail.
  size_t Connect(const ImportedRelation& input, size_t index) {
    const auto& source = input.nodes[index];
    if (source.resource_id) {
      auto found = ids_.find(source.resource_id);
      if (found != ids_.end()) return found->second;
    }
    auto node = source;
    for (auto& edge : node.inputs) {
      if (edge.producer >= index) {
        node.op = HighOp::kInvalid;
        break;
      }
      edge.producer = Connect(input, edge.producer);
    }
    const auto id = nodes_.size();
    if (auto it = input.filters.find(index); it != input.filters.end())
      filters_.emplace(id, it->second);
    if (node.resource_id) ids_.emplace(node.resource_id, id);
    nodes_.push_back(std::move(node));
    return id;
  }
  void CaptureOrder() {
    for (const auto& [source, id] : scan_sources_)
      nodes_[id].provided_order = ImportOrder(*source);
  }
  HighProgram Build(const Plan& root, HighProgram::Tail tail,
                    LambBinding binding) {
    if (root) Append(Add(root), std::move(tail));
    if (rg::any_of(nodes_, [](const LambOp& n) {
          return n.op == HighOp::kDistinct || n.op == HighOp::kWindow ||
                 n.op == HighOp::kIncrementalSort;
        })) {
      CaptureOrder();
    }
    return LambEditor(std::move(nodes_), std::move(filters_), binding).Finish();
  }
};
Plan BindHighInputWithStats(const Plan& producer, HighProgram::Tail tail,
                            const HighBinder& binder,
                            std::optional<TableStatistics> stats_override) {
  if (tail.empty()) return producer;
  auto facts = InputProperties(producer, tail);
  if (stats_override.has_value()) {
    facts.stats = std::move(*stats_override);
  }
  Importer import(binder);
  std::optional<size_t> child;
  if (producer) child = import.Add(producer);
  const size_t output = import.Append(child, std::move(tail));
  import.CaptureOrder();
  auto relation = make_shared<ImportedRelation>(std::move(import.nodes_),
                                                std::move(import.filters_));
  auto input = make_shared<DerivedInputPlan>(relation, std::move(facts));
  auto& result = relation->nodes[output];
  result.resource_id = input->ResourceId();
  result.planned_rows = input->EmitRowCount();
  result.access_rows = input->AccessRowCount();
  return input;
}
}  // namespace

Plan BindHighInput(const Plan& producer, HighProgram::Tail tail,
                   const HighBinder& binder) {
  return BindHighInputWithStats(producer, std::move(tail), binder,
                                std::nullopt);
}

HighProgram ImportHigh(const Plan& plan, HighProgram::Tail tail,
                       const HighBinder& binder, LambBinding binding) {
  return Importer(binder).Build(plan, std::move(tail), binding);
}

size_t Importer::Add(const Plan& binding) {
  const auto* p = binding.get();
  if (const auto it = ids_.find(p->ResourceId()); it != ids_.end())
    return it->second;
  if (p->NodeKind() == Kind::kDerivedInput) {
    const auto* relation = As<DerivedInputPlan>(p)->Source();
    if (!relation || relation->nodes.empty()) {
      auto& invalid = nodes_.emplace_back();
      invalid.op = HighOp::kInvalid;
      return nodes_.size() - 1;
    }
    return Connect(*relation, relation->nodes.size() - 1);
  }
  auto append = [&](const Plan& child, HighProgram::Tail tail) {
    std::optional<size_t> producer;
    if (child) producer = Add(child);
    const auto id = Append(producer, std::move(tail));
    nodes_[id].resource_id = p->ResourceId();
    nodes_[id].planned_rows = p->EmitRowCount();
    nodes_[id].access_rows = p->AccessRowCount();
    ids_.emplace(p->ResourceId(), id);
    return id;
  };
  if (binder) {
    auto expansion = binder(binding);
    if (!expansion.empty()) {
      Plan child;
      if (p->NodeKind() == Kind::kGroupBy)
        child = static_cast<const GroupByPlan*>(p)->Child();
      return append(child, std::move(expansion));
    }
  }
  LambOp node;
  node.resource_id = p->ResourceId();
  node.op = ImportOp(p->NodeKind());
  node.schema = p->GetSchema();
  auto order = [](const auto& keys, auto& out) {
    for (const auto& k : keys)
      out.push_back({k.expression, k.ascending, k.nulls_first, k.collation});
  };
  auto input = [&](const Plan& child) {
    if (child) node.inputs.push_back({Add(child), {}, {}});
  };
  auto join_keys = [](const auto& plan, JoinKind kind = JoinKind::kInner) {
    auto join = make_shared<HighJoin>();
    join->kind = kind;
    join->left_keys = plan.LeftKeys();
    join->right_keys = plan.RightKeys();
    return join;
  };
  auto binary = [&](const auto& join) {
    input(join.Left());
    input(join.Right());
  };
  switch (p->NodeKind()) {
    case Kind::kGroupBy:
      // Only the SQL binder knows how to expand an unbound grouped statement.
      // Leave it without operands so verification rejects it before execution.
      break;
    case Kind::kDerivedInput:  // Already imported at the input boundary.
    case Kind::kOther:
      break;  // Unknown nodes have no executable representation.
    case Kind::kFullScan:
    case Kind::kIndexScan:
    case Kind::kIndexOnlyScan:
    case Kind::kSkipScanDistinct:
    case Kind::kBitmapScan:
    case Kind::kMultiIndexCoveringScan:
    case Kind::kVectorSearch:
      node.attrs = std::make_shared<HighScan>(ImportScan(*p));
      node.label = p->ToString();
      break;
    case Kind::kValues:
      node.attrs = static_cast<const ValuesPlan*>(p)->SharedRows();
      [[fallthrough]];
    case Kind::kDummyScan:
    case Kind::kEmpty:
      node.label = p->ToString();
      break;
    case Kind::kSelection: {
      const auto& ins = *static_cast<const SelectionPlan*>(p);
      node.predicate = ins.Predicate();
      node.predicate_enforced = ins.ChildAppliesPredicate();
      input(ins.Src());
      if (ins.Src() && !node.predicate_enforced)
        filters_.emplace(nodes_.size(), ins.Src()->GetStats());
      break;
    }
    case Kind::kLimit: {
      const auto& ins = *static_cast<const LimitPlan*>(p);
      node.attrs = LambSlice{ins.LimitCountOpt(), ins.LimitOffset()};
      input(ins.Src());
      break;
    }
    case Kind::kProjection: {
      const auto& ins = *static_cast<const ProjectionPlan*>(p);
      node.columns = ins.Columns();
      input(ins.GetSource());
      break;
    }
    case Kind::kRelationRename: {
      const auto& ins = *static_cast<const RelationRenamePlan*>(p);
      auto source = std::make_shared<HighSource>();
      source->name = ins.PhysicalName();
      source->alias = ins.RelationName();
      node.attrs = std::move(source);
      if (ins.IsSharedCte() && ins.GetSource())
        node.shared_cte = ins.GetSource()->ResourceId();
      node.label = ins.ToString();
      input(ins.GetSource());
      break;
    }
    case Kind::kWindow: {
      const auto& ins = *static_cast<const WindowPlan*>(p);
      auto& win = node.attrs.emplace<LambWindow>();
      win.spec = std::make_shared<const LambWindow::Spec>(
          ins.WindowOutputs(), ins.Memory().memory_budget_bytes,
          ins.SpillCapable());
      if (const auto cap = ins.RankingLimit(); cap.has_value()) {
        // Only a preliminary check: PlanConsumerHints revalidates the limit
        // against types traced through the imported producers.
        const Schema* const input_schema =
            ins.GetSource() ? &ins.GetSource()->GetSchema() : nullptr;
        std::optional<size_t> slot = ins.RankingLimitSlot();
        if (!slot.has_value()) {
          std::optional<size_t> unique_slot;
          std::string unique_fn;
          bool ambiguous = false;
          for (size_t i = 0; i < win.spec->outputs.size(); ++i) {
            const Expression& e = win.spec->outputs[i].expression;
            if (!e || e->Type() != TypeTag::kWindowFunctionExp) continue;
            const std::string fn =
                AsciiToUpper(e->AsWindowFunctionCallExpression().function);
            if (fn != "ROW_NUMBER" && fn != "RANK" && fn != "DENSE_RANK") {
              continue;
            }
            if (!HighRankingLimit::Supports(win.spec->outputs, i, *cap,
                                            input_schema)) {
              ambiguous = true;
              break;
            }
            if (!unique_slot.has_value()) {
              unique_slot = i;
              unique_fn = fn;
            } else if (unique_fn != fn) {
              ambiguous = true;
              break;
            }
          }
          if (!ambiguous) slot = unique_slot;
        }
        if (slot.has_value() &&
            HighRankingLimit::Supports(win.spec->outputs, *slot, *cap,
                                       input_schema)) {
          win.ranking_limit = HighRankingLimit{*slot, *cap};
        }
      }
      input(ins.GetSource());
      break;
    }
    case Kind::kSort: {
      const auto& ins = *static_cast<const SortPlan*>(p);
      order(ins.Keys(), node.attrs.emplace<LambOrdering>().keys);
      // Forward the planner's BufferedSort / ExternalMergeSort label for
      // EXPLAIN; OocSortSink itself spills adaptively under QueryMemoryGrant
      // rather than enforcing a second static spill threshold.
      node.label = ins.StrategyName();
      input(ins.Child());
      break;
    }
    case Kind::kIncrementalSort: {
      const auto& ins = *static_cast<const IncrementalSortPlan*>(p);
      auto& keys = node.attrs.emplace<LambIncrementalSort>();
      order(ins.PrefixKeys(), keys.keys);
      order(ins.SuffixKeys(), keys.suffix);
      keys.planner_prefix_proven = ins.PrefixOrderProvenByPlanner();
      input(ins.Child());
      break;
    }
    case Kind::kTopN: {
      const auto& ins = *static_cast<const TopNPlan*>(p);
      auto& top = node.attrs.emplace<LambTopN>();
      order(ins.Keys(), top.keys);
      top.limit = ins.Limit();
      top.offset = ins.Offset();
      top.with_ties = ins.WithTies();
      node.label = ins.ExplainLabel();
      input(ins.Child());
      break;
    }
    case Kind::kDistinct:
      node.attrs.emplace<LambDistinct>().keys =
          static_cast<const DistinctPlan*>(p)->DistinctOn();
      input(static_cast<const DistinctPlan*>(p)->Child());
      break;
    case Kind::kSortDistinct: {
      const auto& ins = *static_cast<const SortDistinctPlan*>(p);
      auto& dist = node.attrs.emplace<LambDistinct>();
      dist.from_sort_distinct = true;
      dist.planner_order_proven = ins.OrderProvenByPlanner();
      input(ins.Child());
      break;
    }
    case Kind::kAggregation: {
      const auto& ins = *static_cast<const AggregationPlan*>(p);
      input(ins.Child());
      break;
    }
    case Kind::kSample: {
      const auto& ins = *static_cast<const SamplePlan*>(p);
      auto source = std::make_shared<HighSource>();
      source->sample = ins.Spec();
      node.attrs = std::move(source);
      input(ins.Child());
      break;
    }
    case Kind::kUnnest: {
      const auto& ins = *static_cast<const UnnestPlan*>(p);
      auto source = std::make_shared<HighSource>();
      source->name = ins.Alias();
      source->alias = ins.OffsetAlias();
      source->section = ins.UnnestSection();
      source->left_outer = ins.LeftOuter();
      node.predicate = ins.UnnestExpr();
      node.attrs = std::move(source);
      input(ins.Child());
      break;
    }
    case Kind::kProduct: {
      const auto& ins = *static_cast<const ProductPlan*>(p);
      node.predicate = ins.ResidualNote();
      auto join = join_keys(ins, ins.Kind());
      join->table = ins.RightTable();
      join->index = ins.RightIndex();
      join->lookup = ins.Lookup();
      join->null_safe = ins.KeyNullSafe();
      join->nested_loop = ins.PrefersBatchNestedLoop();
      // Preserve planner-selected dynamic filters even when static costing
      // predicts HashJoinMode::kHybrid: runtime grants may grow to keep the
      // build in memory, and OocHashBuildSink skips scan-filter publication
      // dynamically on spill (emitting GraceBloom or skipped=build_spilled).
      join->dynamic_filter = ins.PrefersDynamicFilter();
      join->semi_reduction = ins.PrefersSemiReduction();
      join->build_left = ins.BuildLeft();
      join->allow_build_side_flip = ins.AllowBuildSideFlip();
      join->safe_key_guards = ins.SafeKeyGuards();
      join->left_rows = ins.Left() ? ins.Left()->EmitRowCount() : 1;
      join->right_rows = ins.Right() ? ins.Right()->EmitRowCount() : 1;
      node.attrs = std::move(join);
      binary(ins);
      break;
    }
    case Kind::kMergeJoin: {
      const auto& ins = *static_cast<const MergeJoinPlan*>(p);
      auto join = join_keys(ins, ins.Kind());
      join->null_safe = ins.KeyNullSafe();
      join->ascending = ins.KeyAscending();
      node.attrs = std::move(join);
      node.predicate = ins.Residual();
      binary(ins);
      break;
    }
    case Kind::kBandJoin: {
      const auto& ins = *static_cast<const BandJoinPlan*>(p);
      node.predicate = ins.Predicate();
      auto join = join_keys(ins, ins.Kind());
      join->comparison = ins.Comparison();
      if (ins.IsIeJoin()) {
        join->comparison2 = ins.Comparison2();
        join->ie_left_expr2 = ins.LeftExpr2();
        join->ie_right_expr2 = ins.RightExpr2();
      }
      node.attrs = std::move(join);
      binary(ins);
      break;
    }
    case Kind::kLateMaterializationJoin: {
      const auto& ins = *static_cast<const LateMaterializationJoinPlan*>(p);
      node.predicate = ins.Predicate();
      auto join = join_keys(ins);
      join->table = ins.RightTable();
      join->index = ins.RightIndex();
      join->identity = ins.Identity();
      join->unique = ins.UniqueWinner();
      join->row_id = ins.RowId();
      join->projection = ins.RightProjection();
      node.attrs = std::move(join);
      node.label = ins.ToString();
      input(ins.Left());
      break;
    }
    case Kind::kFreeJoin: {
      const auto& ins = *static_cast<const FreeJoinPlan*>(p);
      auto fj = std::make_shared<HighFreeJoin>();
      fj->num_vars = ins.NumVars();
      fj->atoms.reserve(ins.Atoms().size());
      for (const auto& atom : ins.Atoms()) {
        HighFreeJoin::Atom ha;
        ha.key_vars = atom.key_vars;
        ha.key_cols = atom.key_cols;
        fj->atoms.push_back(std::move(ha));
      }
      fj->levels.reserve(ins.Levels().size());
      for (const auto& lvl : ins.Levels()) {
        fj->levels.push_back(HighFreeJoin::Level{
            .vars = lvl.vars,
            .cover_atom = lvl.cover_atom,
            .probe_atoms = lvl.probe_atoms,
        });
      }
      fj->output_map.reserve(ins.OutputMap().size());
      for (const auto& ref : ins.OutputMap()) {
        fj->output_map.push_back(
            HighFreeJoin::OutputRef{.atom = ref.atom, .col = ref.col});
      }
      node.predicate = ins.Residual();
      node.attrs = std::move(fj);
      node.label = ins.ToString();
      for (const auto& atom : ins.Atoms()) {
        input(atom.input);
      }
      break;
    }
    case Kind::kApply: {
      const auto& apply = *static_cast<const ApplyPlan*>(p);
      auto source = std::make_shared<LambApply>();
      source->query = apply.InnerQuery();
      source->alias = apply.Alias();
      source->has_outer = apply.Child() != nullptr;
      source->has_inner = apply.InnerChild() != nullptr;
      source->kind = apply.Kind();
      node.predicate = apply.Predicate();
      node.attrs = std::move(source);
      input(apply.Child());
      input(apply.InnerChild());
      break;
    }
    case Kind::kRecursiveCte: {
      const auto& cte = *static_cast<const RecursiveCtePlan*>(p);
      auto source = std::make_shared<LambLoop>();
      source->query = cte.Body();
      source->name = cte.CteName();
      source->depth = cte.DepthSpec();
      node.attrs = std::move(source);
      input(cte.Child());
      input(cte.RecursiveChild());
      break;
    }
    case Kind::kSetOperation: {
      const auto& ins = *static_cast<const SetOperationPlan*>(p);
      auto& set = node.attrs.emplace<LambSet>();
      set.operation = ins.Operation();
      order(ins.OrderKeys(), set.keys);
      for (const auto& c : ins.Children()) input(c);
      break;
    }
    case Kind::kMinMaxIndex:
      node.attrs =
          LambMinMax{static_cast<const MinMaxIndexPlan*>(p)->ValueSlot()};
      input(static_cast<const MinMaxIndexPlan*>(p)->Child());
      break;
    default:
      break;
  }
  node.planned_rows = p->EmitRowCount();
  node.access_rows = p->AccessRowCount();
  BindHighProperties(*p, node);
  const size_t id = nodes_.size();
  nodes_.push_back(std::move(node));

  ids_.emplace(p->ResourceId(), id);
  const auto& n = nodes_[id];
  if (n.inputs.empty() && n.Scan() &&
      (n.Scan()->reports_order || n.Scan()->index ||
       n.Scan()->vector_search.has_value()))
    scan_sources_.emplace_back(p, id);
  return id;
}

}  // namespace tinylamb
