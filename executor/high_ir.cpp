/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/high_ir.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <sstream>
#include <unordered_map>
#include <utility>

#include "common/join_kind.hpp"
#include "common/platform/process.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/lowering_admission.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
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
              : (spec->group_domain ? spec->group_domain : stats.Rows());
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
      stats = stats.ScaleCardinality(op.Bounds().Apply(stats.Rows()));
    } else {
      transparent &= op.op == HighOp::kAlias || op.op == HighOp::kFilter ||
                     (op.op == HighOp::kDistinct && op.Distinct() &&
                      op.Distinct()->KeySlots().empty() &&
                      op.Distinct()->Readers().empty());
      if (op.schema.ColumnCount() != stats.Columns())
        stats = plan_detail::MakeSchemaStats(op.schema, stats.Rows());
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

StatusOr<Executor> PipelineLowering::LowerToExecutor(
    const Plan& plan, TransactionContext& ctx,
    const PipelineLoweringOptions& options,
    std::optional<HighQuery>* prepared) {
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
}  // namespace

Plan BindHighInput(const Plan& producer, HighProgram::Tail tail,
                   const HighBinder& binder) {
  if (tail.empty()) return producer;
  auto facts = InputProperties(producer, tail);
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
      node.attrs.emplace<LambWindow>().spec =
          std::make_shared<const LambWindow::Spec>(
              ins.WindowOutputs(), ins.Memory().memory_budget_bytes,
              ins.SpillCapable());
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
      // Reconcile ProductPlan::GetHashJoinMode(): a planner-predicted spilling
      // hybrid build must not attach an in-memory dynamic filter (runtime
      // spilling itself remains adaptive under QueryMemoryGrant).
      join->dynamic_filter = ins.PrefersDynamicFilter() &&
                             ins.GetHashJoinMode() != HashJoinMode::kHybrid;
      join->semi_reduction = ins.PrefersSemiReduction();
      join->build_left = ins.BuildLeft();
      join->allow_build_side_flip = ins.AllowBuildSideFlip();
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
      (n.Scan()->reports_order || n.Scan()->index))
    scan_sources_.emplace_back(p, id);
  return id;
}

}  // namespace tinylamb
