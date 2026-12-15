/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/pipeline_lowering.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <ranges>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/polar_adaptive_router.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/full_scan.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/index_scan.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/lookup_join.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/projection.hpp"
#include "executor/selection.hpp"
#include "executor/table_sample.hpp"
#include "executor/unnest.hpp"
#include "executor/values.hpp"
#include "executor/zigzag_join.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/jit.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/index_skip_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/minmax_index_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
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
#include "plan/window_plan.hpp"
#include "plan/zigzag_join_plan.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

std::atomic<size_t> g_semi_reduction_max_domain_keys{size_t{1} << 20};

struct RptLoweringTracker {
  struct JoinBuildRecord {
    std::shared_ptr<OocHashJoinContext> join_ctx;
    size_t build_stage_id{0};
  };

  bool recording_transfer_scan{false};
  std::unordered_map<const PlanBase*,
                     std::vector<std::shared_ptr<PipelineSource>>>
      main_leaf_sources;
  std::unordered_map<const PlanBase*, size_t> main_leaf_first_stage;
  std::unordered_map<const PlanBase*,
                     std::vector<std::shared_ptr<PipelineSource>>>
      transfer_leaf_sources;
  std::unordered_map<const ProductPlan*, JoinBuildRecord> join_builds;

  void RecordLeafSource(const PlanBase* leaf,
                        const std::shared_ptr<PipelineSource>& src,
                        size_t cur_stage_count) {
    if (leaf == nullptr || src == nullptr) {
      return;
    }
    if (recording_transfer_scan) {
      transfer_leaf_sources[leaf].push_back(src);
    } else {
      main_leaf_sources[leaf].push_back(src);
      main_leaf_first_stage.try_emplace(leaf, cur_stage_count);
    }
  }
};

thread_local RptLoweringTracker* g_rpt_tracker = nullptr;

class ScopedRptTracker {
 public:
  explicit ScopedRptTracker(RptLoweringTracker* tracker)
      : prev_(g_rpt_tracker) {
    g_rpt_tracker = tracker;
  }
  ScopedRptTracker(const ScopedRptTracker&) = delete;
  ScopedRptTracker& operator=(const ScopedRptTracker&) = delete;
  ScopedRptTracker(ScopedRptTracker&&) = delete;
  ScopedRptTracker& operator=(ScopedRptTracker&&) = delete;
  ~ScopedRptTracker() { g_rpt_tracker = prev_; }

 private:
  RptLoweringTracker* prev_{nullptr};
};

bool IsStreamingLeafPlan(const PlanBase* base) noexcept {
  if (base == nullptr) {
    return false;
  }
  switch (base->NodeKind()) {
    case PlanKind::kFullScan:
    case PlanKind::kIndexScan:
    case PlanKind::kIndexOnlyScan:
    case PlanKind::kValues:
    case PlanKind::kEmpty:
    case PlanKind::kDummyScan:
    case PlanKind::kSkipScanDistinct:
      return true;
    default:
      return false;
  }
}

bool SupportsScanFilterOrigin(const PlanBase* base) noexcept {
  if (base == nullptr) {
    return false;
  }
  switch (base->NodeKind()) {
    case PlanKind::kFullScan:
    case PlanKind::kIndexScan:
    case PlanKind::kIndexOnlyScan:
      return true;
    default:
      return false;
  }
}

bool ResolveKeyOffsets(const Schema& schema,
                       const std::vector<ColumnName>& cols,
                       std::vector<slot_t>* out) {
  out->clear();
  out->reserve(cols.size());
  for (const ColumnName& col : cols) {
    const int off = schema.Offset(col);
    if (off < 0 || std::cmp_greater_equal(off, schema.ColumnCount())) {
      return false;
    }
    out->push_back(static_cast<slot_t>(off));
  }
  return true;
}

void AttachJoinDynamicFilter(const ProductPlan& prod,
                             const std::vector<slot_t>& probe_cols,
                             const LoweredStream& probe_stream,
                             OocHashJoinSpec* spec) {
  if (!prod.PrefersDynamicFilter() || probe_cols.empty() ||
      !probe_stream.scan_origin.has_value()) {
    return;
  }
  if (std::ranges::any_of(spec->key_null_safe, [](bool s) { return s; })) {
    return;
  }
  const bool drops_unmatched_probe =
      spec->kind == JoinKind::kInner || spec->kind == JoinKind::kSemi ||
      (spec->kind == JoinKind::kRightOuter && !spec->build_left) ||
      (spec->kind == JoinKind::kLeftOuter && spec->build_left);
  if (!drops_unmatched_probe) {
    return;
  }

  const LoweredStream::ScanOrigin& origin = *probe_stream.scan_origin;
  spec->runtime_filter_bindings.clear();
  for (size_t ki = 0; ki < probe_cols.size(); ++ki) {
    if (ki < spec->key_null_safe.size() && spec->key_null_safe[ki]) {
      continue;
    }
    const slot_t pslot = probe_cols[ki];
    if (pslot >= origin.output_to_leaf_col.size() ||
        pslot >= origin.output_to_leaf_idx.size()) {
      continue;
    }
    const ColumnName& leaf_col = origin.output_to_leaf_col[pslot];
    const size_t leaf_idx = origin.output_to_leaf_idx[pslot];
    if (leaf_col.name.empty() || leaf_idx >= origin.leaves.size()) {
      continue;
    }
    const LoweredStream::LeafRef& leaf = origin.leaves[leaf_idx];
    if (!leaf.leaf_source) {
      continue;
    }
    const int leaf_off = leaf.leaf_schema.Offset(leaf_col);
    if (leaf_off < 0 ||
        std::cmp_greater_equal(leaf_off, leaf.leaf_schema.ColumnCount())) {
      continue;
    }
    const Column& col_def =
        leaf.leaf_schema.GetColumn(static_cast<size_t>(leaf_off));
    if (col_def.IsUnsigned() || (col_def.Type() != ValueType::kInt64 &&
                                 col_def.Type() != ValueType::kDate &&
                                 col_def.Type() != ValueType::kVarChar)) {
      continue;
    }
    spec->runtime_filter_bindings.push_back(
        OocHashJoinSpec::RuntimeFilterBinding{
            .key_index = ki,
            .probe_leaf_col = static_cast<slot_t>(leaf_off),
            .probe_type = col_def.Type(),
            .probe_target = leaf.leaf_source,
        });
  }
  if (spec->runtime_filter_bindings.empty()) {
    return;
  }
  spec->runtime_filter_probe_target =
      spec->runtime_filter_bindings[0].probe_target;
  if (probe_cols.size() == 1) {
    spec->runtime_filter_probe_col =
        spec->runtime_filter_bindings[0].probe_leaf_col;
    spec->runtime_filter_probe_type =
        spec->runtime_filter_bindings[0].probe_type;
  }
}

size_t SaturatingAdd(size_t a, size_t b) noexcept {
  if (a > std::numeric_limits<size_t>::max() - b) {
    return std::numeric_limits<size_t>::max();
  }
  return a + b;
}

size_t EstimateRowSetMemoryBytes(size_t rows, size_t cols,
                                 size_t extra_per_row = 0) noexcept {
  if (rows == 0) {
    return 0;
  }
  const size_t width = std::max<size_t>(1, cols);
  // Account for Value cells (~40 B + string/aux slack) plus Row container
  // overhead so in-memory grant requests match real resident working sets.
  constexpr size_t kEstCellBytes = 48;
  constexpr size_t kEstRowOverhead = 64;
  if (width >
      (std::numeric_limits<size_t>::max() - kEstRowOverhead) / kEstCellBytes) {
    return std::numeric_limits<size_t>::max();
  }
  const size_t per_row =
      SaturatingAdd((width * kEstCellBytes) + kEstRowOverhead, extra_per_row);
  if (rows > std::numeric_limits<size_t>::max() / per_row) {
    return std::numeric_limits<size_t>::max();
  }
  return rows * per_row;
}

size_t EstimateStreamMemoryBytes(const Plan& plan,
                                 size_t extra_per_row = 0) noexcept {
  if (!plan) {
    return 0;
  }
  return EstimateRowSetMemoryBytes(
      plan->EmitRowCount(), plan->GetSchema().ColumnCount(), extra_per_row);
}

constexpr size_t kUnknownCardinalityGrantFloor = size_t{64} << 20;

bool IsKnownZeroRowPlan(  // NOLINT(misc-no-recursion)
    const Plan& plan, size_t depth = 0) noexcept {
  if (!plan || depth >= 64) {
    return !plan;
  }
  switch (plan->NodeKind()) {
    case PlanKind::kEmpty:
      return true;
    case PlanKind::kValues:
      return plan->EmitRowCount() == 0;
    case PlanKind::kRelationRename:
      return IsKnownZeroRowPlan(
          static_cast<const RelationRenamePlan*>(plan.get())->GetSource(),
          depth + 1);
    case PlanKind::kSelection:
      return IsKnownZeroRowPlan(
          static_cast<const SelectionPlan*>(plan.get())->Src(), depth + 1);
    case PlanKind::kProjection:
      return IsKnownZeroRowPlan(
          static_cast<const ProjectionPlan*>(plan.get())->GetSource(),
          depth + 1);
    case PlanKind::kLimit:
      return IsKnownZeroRowPlan(
          static_cast<const LimitPlan*>(plan.get())->Src(), depth + 1);
    case PlanKind::kSortDistinct:
      return IsKnownZeroRowPlan(
          static_cast<const SortDistinctPlan*>(plan.get())->Child(), depth + 1);
    case PlanKind::kSort:
      return IsKnownZeroRowPlan(
          static_cast<const SortPlan*>(plan.get())->Child(), depth + 1);
    case PlanKind::kTopN:
      return IsKnownZeroRowPlan(
          static_cast<const TopNPlan*>(plan.get())->Child(), depth + 1);
    case PlanKind::kDistinct:
      return IsKnownZeroRowPlan(
          static_cast<const DistinctPlan*>(plan.get())->Child(), depth + 1);
    case PlanKind::kIncrementalSort:
      return IsKnownZeroRowPlan(
          static_cast<const IncrementalSortPlan*>(plan.get())->Child(),
          depth + 1);
    case PlanKind::kWindow:
      return IsKnownZeroRowPlan(
          static_cast<const WindowPlan*>(plan.get())->GetSource(), depth + 1);
    case PlanKind::kSample:
      return IsKnownZeroRowPlan(
          static_cast<const SamplePlan*>(plan.get())->Child(), depth + 1);
    case PlanKind::kUnnest: {
      const auto* u = static_cast<const UnnestPlan*>(plan.get());
      return u->Child() != nullptr && IsKnownZeroRowPlan(u->Child(), depth + 1);
    }
    case PlanKind::kAggregation: {
      const auto* agg = static_cast<const AggregationPlan*>(plan.get());
      // Scalar (ungrouped) aggregation always emits 1 row even on 0 input rows.
      return !agg->GroupKeys().empty() &&
             IsKnownZeroRowPlan(agg->Child(), depth + 1);
    }
    case PlanKind::kGroupBy: {
      const auto* gb = static_cast<const GroupByPlan*>(plan.get());
      return gb->EmitRowCount() == 0 &&
             IsKnownZeroRowPlan(gb->Child(), depth + 1);
    }
    default:
      return false;
  }
}

// Recursively sums the working-set memory estimates of every blocking operator
// in `plan` (OOC-01) so scalar aggregates (`SELECT COUNT(*) FROM 100M JOIN
// 50M`) and `LIMIT` wrappers never crush the pipeline's memory grant down to
// the root node's tiny emitted row count.
size_t EstimatePlanMemoryBytes(const Plan& plan, size_t depth = 0) noexcept {
  constexpr size_t kMaxPlanDepth = 256;
  if (!plan || depth >= kMaxPlanDepth) {
    return 0;
  }
  const PlanBase* base = plan.get();
  switch (base->NodeKind()) {
    case PlanKind::kRelationRename:
      return EstimatePlanMemoryBytes(
          static_cast<const RelationRenamePlan*>(base)->GetSource(), depth + 1);
    case PlanKind::kSelection:
      return EstimatePlanMemoryBytes(
          static_cast<const SelectionPlan*>(base)->Src(), depth + 1);
    case PlanKind::kProjection:
      return EstimatePlanMemoryBytes(
          static_cast<const ProjectionPlan*>(base)->GetSource(), depth + 1);
    case PlanKind::kLimit:
      return EstimatePlanMemoryBytes(static_cast<const LimitPlan*>(base)->Src(),
                                     depth + 1);
    case PlanKind::kSortDistinct:
      return EstimatePlanMemoryBytes(
          static_cast<const SortDistinctPlan*>(base)->Child(), depth + 1);
    case PlanKind::kSort: {
      const auto* sort = static_cast<const SortPlan*>(base);
      size_t own = EstimateStreamMemoryBytes(sort->Child());
      if (own == 0 && !IsKnownZeroRowPlan(sort->Child())) {
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(EstimatePlanMemoryBytes(sort->Child(), depth + 1),
                           own);
    }
    case PlanKind::kTopN: {
      const auto* topn = static_cast<const TopNPlan*>(base);
      const size_t child_rows =
          topn->Child() ? topn->Child()->EmitRowCount() : 0;
      const size_t keep_cap = SaturatingAdd(topn->Limit(), topn->Offset());
      const size_t buffered_rows =
          topn->WithTies() ? child_rows : std::min(child_rows, keep_cap);
      const size_t cols = topn->Child()
                              ? topn->Child()->GetSchema().ColumnCount()
                              : topn->GetSchema().ColumnCount();
      size_t own = EstimateRowSetMemoryBytes(buffered_rows, cols);
      if (own == 0 && topn->WithTies() && !IsKnownZeroRowPlan(topn->Child())) {
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(EstimatePlanMemoryBytes(topn->Child(), depth + 1),
                           own);
    }
    case PlanKind::kDistinct: {
      const auto* dist = static_cast<const DistinctPlan*>(base);
      size_t own = std::max(
          EstimateStreamMemoryBytes(plan, /*extra_per_row=*/32),
          EstimateStreamMemoryBytes(dist->Child(), /*extra_per_row=*/32));
      if (own == 0 && !IsKnownZeroRowPlan(dist->Child())) {
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(EstimatePlanMemoryBytes(dist->Child(), depth + 1),
                           own);
    }
    case PlanKind::kAggregation: {
      const auto* agg = static_cast<const AggregationPlan*>(base);
      const size_t child_mem = EstimatePlanMemoryBytes(agg->Child(), depth + 1);
      bool needs_full_input_buffer = false;
      for (const NamedExpression& ne : agg->Aggregates()) {
        if (ne.expression && ne.expression->Type() == TypeTag::kAggregateExp) {
          const auto& ae = ne.expression->AsAggregateExpression();
          if (ae.Distinct() || ae.NeedsGroupContext()) {
            needs_full_input_buffer = true;
            break;
          }
        }
      }
      size_t own = 0;
      if (!agg->GroupKeys().empty() || needs_full_input_buffer) {
        own = std::max(
            EstimateStreamMemoryBytes(plan, /*extra_per_row=*/64),
            needs_full_input_buffer
                ? EstimateStreamMemoryBytes(agg->Child(), /*extra_per_row=*/32)
                : size_t{0});
        if (own == 0 && !IsKnownZeroRowPlan(agg->Child())) {
          own = kUnknownCardinalityGrantFloor;
        }
      } else if (child_mem == 0 &&
                 EstimateStreamMemoryBytes(agg->Child()) == 0 &&
                 !IsKnownZeroRowPlan(agg->Child())) {
        // Scalar aggregation over an unanalyzed scan emits 1 row, so
        // `EstimateStreamMemoryBytes(plan)` is nonzero and would skip the
        // unknown-cardinality floor in `FinalizeGraphPasses`.
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(child_mem, own);
    }
    case PlanKind::kGroupBy: {
      const auto* gb = static_cast<const GroupByPlan*>(base);
      const size_t child_mem = EstimatePlanMemoryBytes(gb->Child(), depth + 1);
      size_t own = EstimateStreamMemoryBytes(plan, /*extra_per_row=*/64);
      if (own == 0 && !IsKnownZeroRowPlan(gb->Child())) {
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(child_mem, own);
    }
    case PlanKind::kProduct: {
      const auto* prod = static_cast<const ProductPlan*>(base);
      size_t total =
          SaturatingAdd(EstimatePlanMemoryBytes(prod->Left(), depth + 1),
                        EstimatePlanMemoryBytes(prod->Right(), depth + 1));
      if (prod->Right() != nullptr) {
        if (!prod->LeftKeys().empty() &&
            prod->LeftKeys().size() == prod->RightKeys().size()) {
          const Plan& build_plan =
              prod->BuildLeft() ? prod->Left() : prod->Right();
          size_t own = EstimateStreamMemoryBytes(build_plan,
                                                 /*extra_per_row=*/32);
          if (own == 0 && !IsKnownZeroRowPlan(build_plan)) {
            own = kUnknownCardinalityGrantFloor;
          }
          total = SaturatingAdd(total, own);
        } else {
          // Cross / nested-loop join materializes its right input.
          size_t own = EstimateStreamMemoryBytes(prod->Right());
          if (own == 0 && !IsKnownZeroRowPlan(prod->Right())) {
            own = kUnknownCardinalityGrantFloor;
          }
          total = SaturatingAdd(total, own);
        }
      }
      return total;
    }
    case PlanKind::kWindow: {
      const auto* win = static_cast<const WindowPlan*>(base);
      size_t own = EstimateStreamMemoryBytes(win->GetSource());
      if (own == 0 && !IsKnownZeroRowPlan(win->GetSource())) {
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(EstimatePlanMemoryBytes(win->GetSource(), depth + 1),
                           own);
    }
    case PlanKind::kIncrementalSort: {
      const auto* inc = static_cast<const IncrementalSortPlan*>(base);
      size_t own = EstimateStreamMemoryBytes(inc->Child());
      if (own == 0 && !IsKnownZeroRowPlan(inc->Child())) {
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(EstimatePlanMemoryBytes(inc->Child(), depth + 1),
                           own);
    }
    case PlanKind::kSetOperation: {
      const auto* setop = static_cast<const SetOperationPlan*>(base);
      size_t total = 0;
      const bool buffers_branches =
          setop->Operation() != SetOperationKind::kUnionAll;
      for (const Plan& child : setop->Children()) {
        total = SaturatingAdd(total, EstimatePlanMemoryBytes(child, depth + 1));
        if (buffers_branches) {
          size_t child_est =
              EstimateStreamMemoryBytes(child, /*extra_per_row=*/32);
          if (child_est == 0 && !IsKnownZeroRowPlan(child)) {
            child_est = kUnknownCardinalityGrantFloor;
          }
          total = SaturatingAdd(total, child_est);
        }
      }
      return total;
    }
    case PlanKind::kMergeJoin: {
      const auto* mj = static_cast<const MergeJoinPlan*>(base);
      return SaturatingAdd(EstimatePlanMemoryBytes(mj->Left(), depth + 1),
                           EstimatePlanMemoryBytes(mj->Right(), depth + 1));
    }
    case PlanKind::kBandJoin: {
      const auto* bj = static_cast<const BandJoinPlan*>(base);
      return SaturatingAdd(EstimatePlanMemoryBytes(bj->Left(), depth + 1),
                           EstimatePlanMemoryBytes(bj->Right(), depth + 1));
    }
    case PlanKind::kLateMaterializationJoin: {
      const auto* lm = static_cast<const LateMaterializationJoinPlan*>(base);
      return EstimatePlanMemoryBytes(lm->Left(), depth + 1);
    }
    case PlanKind::kZigZagJoin: {
      const auto* zz = static_cast<const ZigZagJoinPlan*>(base);
      return SaturatingAdd(EstimatePlanMemoryBytes(zz->Left(), depth + 1),
                           EstimatePlanMemoryBytes(zz->Right(), depth + 1));
    }
    case PlanKind::kApply: {
      const auto* app = static_cast<const ApplyPlan*>(base);
      size_t total =
          SaturatingAdd(EstimatePlanMemoryBytes(app->Child(), depth + 1),
                        EstimatePlanMemoryBytes(app->InnerChild(), depth + 1));
      size_t own = EstimateStreamMemoryBytes(plan);
      if (own == 0 && !IsKnownZeroRowPlan(app->Child())) {
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(total, own);
    }
    case PlanKind::kRecursiveCte: {
      size_t est = EstimateStreamMemoryBytes(plan, /*extra_per_row=*/32);
      return est == 0 ? kUnknownCardinalityGrantFloor : est;
    }
    case PlanKind::kBitmapScan:
    case PlanKind::kMultiIndexCoveringScan:
      return EstimateRowSetMemoryBytes(plan->EmitRowCount(), 1);
    case PlanKind::kSample: {
      const auto* samp = static_cast<const SamplePlan*>(base);
      const size_t child_mem =
          EstimatePlanMemoryBytes(samp->Child(), depth + 1);
      if (samp->Spec().method != TableSampleMethod::kReservoir) {
        return child_mem;
      }
      size_t own = EstimateStreamMemoryBytes(plan, /*extra_per_row=*/32);
      if (own == 0 && !IsKnownZeroRowPlan(samp->Child())) {
        own = kUnknownCardinalityGrantFloor;
      }
      return SaturatingAdd(child_mem, own);
    }
    case PlanKind::kUnnest: {
      const auto* unnest = static_cast<const UnnestPlan*>(base);
      return unnest->Child()
                 ? EstimatePlanMemoryBytes(unnest->Child(), depth + 1)
                 : 0;
    }
    default:
      return 0;
  }
}

bool ChildHasAnyOrder(const Plan& child) {
  if (!child) {
    return false;
  }
  const Schema& schema = child->GetSchema();
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    Expression col = ColumnValueExp(schema.GetColumn(i).Name());
    if (child->IsOrderedBy({col}, {true}) ||
        child->IsOrderedBy({col}, {false})) {
      return true;
    }
  }
  return false;
}

// Returns true when `child` guarantees binary-collated ordering across every
// output column (in any column permutation / direction), so equal rows are
// adjacent and plain `DISTINCT` can stream in O(1) memory via
// `AdjacentDistinctOp`.
bool ChildOrderedOnAllColumns(const Plan& child) {
  if (!child || child->OrderCollation() != Collation::kBinary) {
    return false;
  }
  const Schema& schema = child->GetSchema();
  const size_t n = schema.ColumnCount();
  if (n == 0 || n > 16) {
    return false;
  }
  std::vector<Expression> col_exprs;
  col_exprs.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    const ColumnName& name = schema.GetColumn(i).Name();
    if (schema.Offset(name) != static_cast<int>(i)) {
      return false;
    }
    col_exprs.push_back(ColumnValueExp(name));
  }
  std::vector<bool> used(n, false);
  std::vector<Expression> exprs;
  std::vector<bool> dirs;
  exprs.reserve(n);
  dirs.reserve(n);
  for (size_t step = 0; step < n; ++step) {
    bool matched = false;
    for (size_t i = 0; i < n; ++i) {
      if (used[i]) {
        continue;
      }
      exprs.push_back(col_exprs[i]);
      dirs.push_back(true);
      if (child->IsOrderedBy(exprs, dirs)) {
        used[i] = true;
        matched = true;
        break;
      }
      dirs.back() = false;
      if (child->IsOrderedBy(exprs, dirs)) {
        used[i] = true;
        matched = true;
        break;
      }
      exprs.pop_back();
      dirs.pop_back();
    }
    if (!matched) {
      return false;
    }
  }
  return true;
}

// Returns true when `child` guarantees ordering across every expression in
// `keys` (in any permutation / direction) with matching collation, so rows
// sharing a `PARTITION BY` tuple arrive contiguously.
bool ChildOrderedOnExpressions(const Plan& child,
                               const std::vector<Expression>& keys) {
  if (!child || keys.empty() || keys.size() > 16) {
    return false;
  }
  const Schema& schema = child->GetSchema();
  bool any_ci = false;
  for (const Expression& k : keys) {
    if (!k) {
      return false;
    }
    if (CollationOfExpression(k) == Collation::kCaseInsensitive) {
      any_ci = true;
    } else if (k->Type() == TypeTag::kColumnValue) {
      const int off = schema.Offset(k->AsColumnValue().GetColumnName());
      if (off >= 0 && std::cmp_less(off, schema.ColumnCount()) &&
          static_cast<Collation>(
              schema.GetColumn(static_cast<size_t>(off)).GetCollation()) ==
              Collation::kCaseInsensitive) {
        any_ci = true;
      }
    }
  }
  const Collation child_coll = child->OrderCollation();
  if (any_ci) {
    if (child_coll != Collation::kCaseInsensitive) {
      return false;
    }
  } else if (child_coll == Collation::kCaseInsensitive) {
    return false;
  }

  const size_t n = keys.size();
  std::vector<bool> used(n, false);
  std::vector<Expression> prefix;
  std::vector<bool> dirs;
  prefix.reserve(n);
  dirs.reserve(n);
  for (size_t step = 0; step < n; ++step) {
    bool matched = false;
    for (size_t i = 0; i < n; ++i) {
      if (used[i]) {
        continue;
      }
      prefix.push_back(keys[i]);
      dirs.push_back(true);
      if (child->IsOrderedBy(prefix, dirs)) {
        used[i] = true;
        matched = true;
        break;
      }
      dirs.back() = false;
      if (child->IsOrderedBy(prefix, dirs)) {
        used[i] = true;
        matched = true;
        break;
      }
      prefix.pop_back();
      dirs.pop_back();
    }
    if (!matched) {
      return false;
    }
  }
  return true;
}

bool CanStreamCombineAggregates(const std::vector<Expression>& agg_owners,
                                const Schema& input_schema) {
  for (const Expression& expr : agg_owners) {
    if (!expr || expr->Type() != TypeTag::kAggregateExp) {
      return false;
    }
    const AggregateExpression& ae = expr->AsAggregateExpression();
    if (ae.Distinct() || ae.NeedsGroupContext() || ae.HasInnerGroupBy() ||
        !ae.InnerOrderBy().empty()) {
      return false;
    }
    const auto shape = relational_detail::AggregateAccumulator::AnalyzeShape(
        &ae, &input_schema);
    relational_detail::AggregateAccumulator probe(&ae, shape);
    if (!probe.CanSerializePartial()) {
      return false;
    }
  }
  return true;
}

bool ContainsOpaqueCapture(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp ||
      expr->Type() == TypeTag::kLambdaExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr), ContainsOpaqueCapture);
}

Schema BuildSimpleProjectionSchema(
    const Schema& src_schema, const std::vector<NamedExpression>& projections,
    const std::vector<size_t>& proj_cols) {
  std::vector<Column> cols;
  cols.reserve(projections.size());
  for (size_t i = 0; i < projections.size(); ++i) {
    const Column& source = src_schema.GetColumn(proj_cols[i]);
    if (projections[i].name.empty()) {
      cols.push_back(source);
    } else {
      Column out(projections[i].name);
      out.SetType(source.Type());
      out.SetUnsigned(source.IsUnsigned());
      cols.push_back(std::move(out));
    }
  }
  return {"", std::move(cols)};
}

bool TryFuseFilterProjectIntoRange(
    std::vector<std::shared_ptr<PipelineOperator>>* operators, size_t end_idx,
    const std::vector<NamedExpression>& projections, const Schema& src_schema,
    const Schema* out_schema_opt) {
  if (end_idx == 0 || projections.empty() ||
      ::tinylamb::platform::EnvTruthy(
          "TINYLAMB_DISABLE_FUSED_FILTER_PROJECT")) {
    return false;
  }
  // Walk backward across layout-preserving boundaries (`RenameOp`, and
  // `LimitOp` for pure-column projections only) to locate a fusible `FilterOp`.
  size_t filter_idx = end_idx;
  bool crossed_limit = false;
  for (size_t i = end_idx; i > 0; --i) {
    const auto* op = (*operators)[i - 1].get();
    if (dynamic_cast<const RenameOp*>(op) != nullptr) {
      continue;
    }
    if (dynamic_cast<const LimitOp*>(op) != nullptr) {
      crossed_limit = true;
      continue;
    }
    if (dynamic_cast<const FilterOp*>(op) != nullptr) {
      filter_idx = i - 1;
    }
    break;
  }
  if (filter_idx == end_idx) {
    return false;
  }
  const auto* filter_op =
      dynamic_cast<const FilterOp*>((*operators)[filter_idx].get());
  if (filter_op == nullptr ||
      filter_op->InputSchema().ColumnCount() != src_schema.ColumnCount()) {
    return false;
  }

  std::vector<size_t> proj_cols;
  proj_cols.reserve(projections.size());
  bool all_simple_cols = true;
  for (const auto& named : projections) {
    if (!named.expression ||
        named.expression->Type() != TypeTag::kColumnValue) {
      all_simple_cols = false;
      break;
    }
    const int off =
        src_schema.Offset(named.expression->AsColumnValue().GetColumnName());
    if (off < 0 || std::cmp_greater_equal(off, src_schema.ColumnCount())) {
      all_simple_cols = false;
      break;
    }
    proj_cols.push_back(static_cast<size_t>(off));
  }
  if (all_simple_cols) {
    Expression pred = filter_op->Predicate();
    Schema f_in_schema = filter_op->InputSchema();
    Schema out_schema =
        out_schema_opt != nullptr
            ? *out_schema_opt
            : BuildSimpleProjectionSchema(src_schema, projections, proj_cols);
    (*operators)[filter_idx] = std::make_shared<FusedFilterProjectOp>(
        std::move(pred), projections, std::move(proj_cols),
        std::move(f_in_schema), std::move(out_schema));
    return true;
  }

  // Expression projections cannot safely cross a `LimitOp`: evaluating
  // fallible expressions on rows past the limit would alter SQL error
  // semantics.
  if (crossed_limit) {
    return false;
  }

  // Expression projection: gather only the columns referenced by the
  // projection expressions for surviving rows, then evaluate expressions
  // strictly on those surviving rows. Subqueries (`kQueryExp`) and lambdas
  // (`kLambdaExp`) may capture outer/row columns that `TouchedColumns()` omits,
  // so bail out of narrowing whenever any projection expression contains them.
  std::vector<size_t> needed_cols;
  std::vector<std::pair<ColumnName, size_t>> touched_offsets;
  for (const auto& named : projections) {
    if (!named.expression || ContainsOpaqueCapture(named.expression)) {
      return false;
    }
    for (const ColumnName& col_name : named.expression->TouchedColumns()) {
      const int off = src_schema.Offset(col_name);
      if (off < 0 || std::cmp_greater_equal(off, src_schema.ColumnCount())) {
        return false;
      }
      needed_cols.push_back(static_cast<size_t>(off));
      touched_offsets.emplace_back(col_name, static_cast<size_t>(off));
    }
  }
  std::sort(needed_cols.begin(), needed_cols.end());
  needed_cols.erase(std::unique(needed_cols.begin(), needed_cols.end()),
                    needed_cols.end());
  if (needed_cols.size() >= src_schema.ColumnCount()) {
    bool can_stage_jit =
        BytecodeEnabled() &&
        !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
        !projections.empty();
    if (can_stage_jit) {
      std::vector<Expression> proj_exprs;
      proj_exprs.reserve(projections.size());
      for (const auto& named : projections) {
        if (!named.expression) {
          can_stage_jit = false;
          break;
        }
        proj_exprs.push_back(named.expression);
      }
      if (can_stage_jit) {
        can_stage_jit = JitStageProgram::TryCompileFilterProject(
                            filter_op->Predicate(), proj_exprs, src_schema)
                            .has_value();
      }
    }
    if (!can_stage_jit) {
      return false;
    }
  }
  std::vector<Column> narrow_cols;
  narrow_cols.reserve(needed_cols.size());
  for (const size_t c : needed_cols) {
    narrow_cols.push_back(src_schema.GetColumn(c));
  }
  Schema narrow_schema(std::string(src_schema.Name()), std::move(narrow_cols));
  for (const auto& [col_name, orig_off] : touched_offsets) {
    const int noff = narrow_schema.Offset(col_name);
    if (noff < 0 || static_cast<size_t>(noff) >= needed_cols.size() ||
        needed_cols[static_cast<size_t>(noff)] != orig_off) {
      return false;
    }
  }
  Expression pred = filter_op->Predicate();
  Schema f_in_schema = filter_op->InputSchema();
  Schema out_schema =
      out_schema_opt != nullptr ? *out_schema_opt : Schema("", {});
  (*operators)[filter_idx] = std::make_shared<FusedFilterProjectOp>(
      std::move(pred), projections, std::move(needed_cols),
      std::move(f_in_schema), std::move(narrow_schema), std::move(out_schema),
      /*evaluate_expressions=*/true);
  return true;
}

void FusePipelineStageOperators(PipelineGraph* graph) {
  if (graph == nullptr || ::tinylamb::platform::EnvTruthy(
                              "TINYLAMB_DISABLE_FUSED_FILTER_PROJECT")) {
    return;
  }
  for (PipelineStage& stage : graph->stages) {
    size_t i = 0;
    while (i < stage.operators.size()) {
      const auto* proj_op =
          dynamic_cast<const ProjectOp*>(stage.operators[i].get());
      if (proj_op != nullptr && TryFuseFilterProjectIntoRange(
                                    &stage.operators, i, proj_op->Expressions(),
                                    proj_op->InputSchema(), nullptr)) {
        stage.operators.erase(stage.operators.begin() +
                              static_cast<std::ptrdiff_t>(i));
        continue;
      }
      ++i;
    }
  }
}

bool TryFuseSortOutputProjection(PipelineGraph* graph, LoweredStream* stream,
                                 const std::vector<NamedExpression>& columns,
                                 const Schema& src_schema,
                                 const Schema& out_schema) {
  if (graph == nullptr || stream == nullptr || !stream->operators.empty() ||
      stream->source == nullptr || columns.empty()) {
    return false;
  }
  const auto* deferred =
      dynamic_cast<const DeferredPipelineSource*>(stream->source.get());
  if (deferred == nullptr) {
    return false;
  }
  const auto stage_id = deferred->UpstreamStageId();
  if (!stage_id.has_value() || *stage_id >= graph->stages.size()) {
    return false;
  }
  auto* sort_sink =
      dynamic_cast<OocSortSink*>(graph->stages[*stage_id].sink.get());
  if (sort_sink == nullptr) {
    return false;
  }
  const Schema& sink_schema = sort_sink->OutputSchema();
  if (sink_schema.ColumnCount() != src_schema.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < src_schema.ColumnCount(); ++i) {
    if (sink_schema.GetColumn(i).Name() != src_schema.GetColumn(i).Name()) {
      return false;
    }
  }
  std::vector<slot_t> slots;
  slots.reserve(columns.size());
  const auto& existing_proj = sort_sink->OutputProjection();
  for (const NamedExpression& ne : columns) {
    if (!ne.expression || ne.expression->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const int off =
        src_schema.Offset(ne.expression->AsColumnValue().GetColumnName());
    if (off < 0 || !std::cmp_less(off, src_schema.ColumnCount()) ||
        !std::cmp_less_equal(off, std::numeric_limits<slot_t>::max())) {
      return false;
    }
    if (existing_proj.has_value()) {
      if (static_cast<size_t>(off) >= existing_proj->size()) {
        return false;
      }
      slots.push_back((*existing_proj)[static_cast<size_t>(off)]);
    } else {
      slots.push_back(static_cast<slot_t>(off));
    }
  }
  sort_sink->SetOutputProjection(std::move(slots), out_schema);
  return true;
}

bool AreOperatorsRescannable(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  return std::ranges::all_of(
      ops, [](const std::shared_ptr<PipelineOperator>& op) {
        if (!op) {
          return false;
        }
        return dynamic_cast<const FilterOp*>(op.get()) != nullptr ||
               dynamic_cast<const ProjectOp*>(op.get()) != nullptr ||
               dynamic_cast<const FusedFilterProjectOp*>(op.get()) != nullptr ||
               dynamic_cast<const RenameOp*>(op.get()) != nullptr;
      });
}

const Index* ZigZagIndexOf(const Plan& plan) {
  if (!plan) {
    return nullptr;
  }
  switch (plan->NodeKind()) {
    case PlanKind::kIndexScan:
      return &static_cast<const IndexScanPlan*>(plan.get())->GetIndex();
    case PlanKind::kIndexOnlyScan:
      return &static_cast<const IndexOnlyScanPlan*>(plan.get())->GetIndex();
    case PlanKind::kIndexSkipScan:
      return ZigZagIndexOf(
          static_cast<const IndexSkipScanPlan*>(plan.get())->GetSource());
    default:
      return nullptr;
  }
}

class PipelineStreamExecutor final : public ExecutorBase {
 public:
  PipelineStreamExecutor(PipelineContext* pctx,
                         std::shared_ptr<PipelineSource> source,
                         std::vector<std::shared_ptr<PipelineOperator>> ops,
                         std::string explain_name)
      : pctx_(pctx),
        source_(std::move(source)),
        ops_(std::move(ops)),
        explain_name_(std::move(explain_name)) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset();
    if (GetStatus() != Status::kSuccess || eof_ || max_rows == 0) {
      return 0;
    }
    if (!opened_) {
      opened_ = true;
      if (source_ != nullptr) {
        Status st = source_->Open(pctx_);
        if (st != Status::kSuccess) {
          FailWith(st);
          return 0;
        }
      }
      for (const auto& op : ops_) {
        Status st = op->Open(pctx_);
        if (st != Status::kSuccess) {
          FailWith(st);
          return 0;
        }
      }
    }
    while (true) {
      if (pctx_ != nullptr && pctx_->txn != nullptr &&
          pctx_->txn->txn_.HasStatementTimeout()) {
        const Status ts = pctx_->txn->txn_.CheckStatementTimeout();
        if (ts != Status::kSuccess) {
          FailWith(ts);
          return 0;
        }
      }
      if (source_ == nullptr) {
        eof_ = true;
        return 0;
      }
      cur_.Reset();
      StatusOr<bool> got = source_->NextBatch(pctx_, &cur_, max_rows);
      if (!got.HasValue()) {
        FailWith(got.GetStatus());
        return 0;
      }
      if (!got.Value() || cur_.Empty()) {
        eof_ = true;
        return 0;
      }
      bool exhausted = false;
      for (const auto& op : ops_) {
        if (cur_.Empty()) {
          break;
        }
        next_.Reset();
        Status ost = op->Process(pctx_, cur_, &next_, &exhausted);
        if (ost != Status::kSuccess) {
          FailWith(ost);
          return 0;
        }
        // Swap rather than move: `next_` keeps the consumed chunk's storage
        // so each operator's output reuses allocated columns instead of
        // re-allocating them every batch (`DataChunk::Reset` reuse path).
        std::swap(cur_, next_);
        // An operator may produce its final rows AND set exhausted (e.g.
        // LimitOp reaching its cap). Keep feeding later operators so their
        // projection/filter still applies; only stop after the last one,
        // matching PipelineExecutor::ApplyOperators.
        if (exhausted) {
          eof_ = true;
        }
      }
      if (!cur_.Empty()) {
        std::swap(*destination, cur_);
        return destination->Size();
      }
      if (eof_) {
        return 0;
      }
    }
  }

  void Dump(std::ostream& output, int indent) const override {
    for (const auto& op : std::views::reverse(ops_)) {
      op->DumpExplain(output, indent);
    }
    if (source_ != nullptr) {
      source_->DumpExplain(output, indent);
    } else {
      output << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
             << explain_name_ << "\n";
    }
  }

 private:
  PipelineContext* pctx_{nullptr};
  std::shared_ptr<PipelineSource> source_;
  std::vector<std::shared_ptr<PipelineOperator>> ops_;
  std::string explain_name_;
  DataChunk cur_;
  DataChunk next_;
  bool opened_{false};
  bool eof_{false};
};

class LazyAdaptedPipelineSource final : public PipelineSource {
 public:
  LazyAdaptedPipelineSource(
      std::function<StatusOr<Executor>(PipelineContext*)> factory,
      std::string label,
      std::function<void(std::ostream&, int)> explain_fn = nullptr,
      bool requires_buffer_memory_grant = false)
      : factory_(std::move(factory)),
        label_(std::move(label)),
        explain_fn_(std::move(explain_fn)),
        requires_buffer_memory_grant_(requires_buffer_memory_grant) {}

  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return requires_buffer_memory_grant_;
  }

  Status Open(PipelineContext* ctx) override {
    if (!exec_) {
      ASSIGN_OR_RETURN(Executor, built, factory_(ctx));
      exec_ = std::move(built);
    }
    return Status::kSuccess;
  }

  StatusOr<bool> NextBatch(PipelineContext* /*ctx*/, DataChunk* out,
                           size_t max_rows) override {
    if (!exec_) {
      // Open() must run first; an uninitialized source is not an empty one.
      return StatusError(StatusCode::kRuntimeError,
                         "LazyAdaptedPipelineSource read before Open");
    }
    const size_t n = exec_->NextBatch(out, max_rows);
    if (exec_->GetStatus() != Status::kSuccess) {
      return exec_->GetStatus();
    }
    return n > 0;
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    if (exec_ != nullptr) {
      exec_->Dump(out, indent);
      out << "\n";
    } else if (explain_fn_ != nullptr) {
      explain_fn_(out, indent);
    } else {
      out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
          << label_ << "\n";
    }
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  std::function<StatusOr<Executor>(PipelineContext*)> factory_;
  std::string label_;
  std::function<void(std::ostream&, int)> explain_fn_;
  bool requires_buffer_memory_grant_{false};
  Executor exec_;
};

Expression SubstituteProjectColumns(
    const Expression& expr, const Schema& proj_schema,
    const std::vector<NamedExpression>& proj_cols) {
  if (!expr) {
    return nullptr;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
      return expr;
    case TypeTag::kColumnValue: {
      const int off = proj_schema.Offset(expr->AsColumnValue().GetColumnName());
      if (off < 0 || static_cast<size_t>(off) >= proj_cols.size() ||
          !proj_cols[static_cast<size_t>(off)].expression) {
        return nullptr;
      }
      return proj_cols[static_cast<size_t>(off)].expression;
    }
    case TypeTag::kBinaryExp: {
      const auto& bin = expr->AsBinaryExpression();
      Expression lhs =
          SubstituteProjectColumns(bin.Left(), proj_schema, proj_cols);
      Expression rhs =
          SubstituteProjectColumns(bin.Right(), proj_schema, proj_cols);
      if (!lhs || !rhs) {
        return nullptr;
      }
      return BinaryExpressionExp(std::move(lhs), bin.Op(), std::move(rhs));
    }
    case TypeTag::kUnaryExp: {
      const auto& un = expr->AsUnaryExpression();
      Expression child =
          SubstituteProjectColumns(un.Child(), proj_schema, proj_cols);
      if (!child) {
        return nullptr;
      }
      return UnaryExpressionExp(std::move(child), un.Op());
    }
    case TypeTag::kCastExp: {
      const auto* cast = static_cast<const CastExpression*>(expr.get());
      Expression child =
          SubstituteProjectColumns(cast->Child(), proj_schema, proj_cols);
      if (!child) {
        return nullptr;
      }
      return std::make_shared<CastExpression>(
          std::move(child), cast->TargetTypeName(), cast->ReturnNullOnError());
    }
    default:
      return nullptr;
  }
}

bool SchemasMatchColumns(const Schema& a, const Schema& b) {
  if (a.ColumnCount() != b.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < a.ColumnCount(); ++i) {
    if (a.GetColumn(i).Name() != b.GetColumn(i).Name() ||
        a.GetColumn(i).Type() != b.GetColumn(i).Type() ||
        a.GetColumn(i).IsUnsigned() != b.GetColumn(i).IsUnsigned()) {
      return false;
    }
  }
  return true;
}

std::shared_ptr<PipelineSink> TryFuseFilterStageAggregate(
    const AggregationPlan& plan, const std::vector<Expression>& agg_owners,
    LoweredStream* stream) {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_FUSED_FILTER_AGG") ||
      !BytecodeEnabled() || !plan.GroupKeys().empty() ||
      plan.Aggregates().empty() || plan.Aggregates().size() > 32 ||
      plan.Child() == nullptr) {
    return nullptr;
  }
  const bool stage_jit_disabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");

  const Schema agg_input_schema = plan.Child()->GetSchema();
  const Schema& out_schema = plan.GetSchema();
  if (out_schema.ColumnCount() != plan.Aggregates().size()) {
    return nullptr;
  }
  bool all_out_int64 = true;
  for (size_t i = 0; i < out_schema.ColumnCount(); ++i) {
    const Column& col = out_schema.GetColumn(i);
    if (col.Type() == ValueType::kInt64 && !col.IsUnsigned()) {
      continue;
    }
    all_out_int64 = false;
    if (col.Type() != ValueType::kDouble && col.Type() != ValueType::kDate) {
      return nullptr;
    }
  }

  size_t tail = 0;
  Expression predicate;
  const std::vector<NamedExpression>* proj_exprs = nullptr;
  Schema raw_schema = agg_input_schema;
  std::shared_ptr<PipelineOperator> fallback_filter;
  std::shared_ptr<PipelineOperator> fallback_project;

  size_t op_count = stream->operators.size();
  while (op_count > 0 &&
         dynamic_cast<const RenameOp*>(stream->operators[op_count - 1].get()) !=
             nullptr) {
    --op_count;
  }
  const size_t skipped_renames = stream->operators.size() - op_count;

  if (op_count > 0) {
    if (const auto* fused_fp = dynamic_cast<const FusedFilterProjectOp*>(
            stream->operators[op_count - 1].get());
        fused_fp != nullptr) {
      tail = 1 + skipped_renames;
      predicate = fused_fp->Predicate();
      proj_exprs = &fused_fp->Expressions();
      raw_schema = fused_fp->InputSchema();
      fallback_filter = std::make_shared<FilterOp>(predicate, raw_schema);
      fallback_project = std::make_shared<ProjectOp>(*proj_exprs, raw_schema);
    } else if (const auto* proj_op = dynamic_cast<const ProjectOp*>(
                   stream->operators[op_count - 1].get());
               proj_op != nullptr) {
      if (op_count >= 2) {
        if (const auto* filter_op = dynamic_cast<const FilterOp*>(
                stream->operators[op_count - 2].get());
            filter_op != nullptr &&
            SchemasMatchColumns(filter_op->InputSchema(),
                                proj_op->InputSchema())) {
          tail = 2 + skipped_renames;
          predicate = filter_op->Predicate();
          proj_exprs = &proj_op->Expressions();
          raw_schema = filter_op->InputSchema();
          fallback_filter = stream->operators[op_count - 2];
          fallback_project = stream->operators[op_count - 1];
        }
      }
      if (tail == 0) {
        tail = 1 + skipped_renames;
        proj_exprs = &proj_op->Expressions();
        raw_schema = proj_op->InputSchema();
        fallback_project = stream->operators[op_count - 1];
      }
    } else if (const auto* filter_op = dynamic_cast<const FilterOp*>(
                   stream->operators[op_count - 1].get());
               filter_op != nullptr &&
               SchemasMatchColumns(filter_op->InputSchema(),
                                   agg_input_schema)) {
      tail = 1 + skipped_renames;
      predicate = filter_op->Predicate();
      raw_schema = filter_op->InputSchema();
      fallback_filter = stream->operators[op_count - 1];
    }
  }

  if (predicate && relational_detail::ContainsQuery(predicate)) {
    return nullptr;
  }
  std::optional<BytecodeProgram> pred_bc;
  if (predicate) {
    pred_bc = BytecodeCompiler::Compile(predicate, raw_schema);
    if (!pred_bc || pred_bc->ResultType() != ValueType::kInt64) {
      return nullptr;
    }
  }

  std::vector<JitStageAggKind> agg_kinds;
  std::vector<std::optional<BytecodeProgram>> agg_bcs;
  std::vector<OocFusedFilterAggSink::ColumnarAggInput> columnar_inputs;
  agg_kinds.reserve(plan.Aggregates().size());
  agg_bcs.reserve(plan.Aggregates().size());
  columnar_inputs.reserve(plan.Aggregates().size());
  bool all_count_star = true;
  bool jit_capable = !stage_jit_disabled && all_out_int64;

  for (const NamedExpression& named : plan.Aggregates()) {
    if (!named.expression ||
        named.expression->Type() != TypeTag::kAggregateExp) {
      return nullptr;
    }
    const auto& ae = named.expression->AsAggregateExpression();
    if (ae.Distinct() || ae.HasWhereFilter() || ae.NeedsGroupContext() ||
        ae.HasInnerGroupBy() || ae.Having() != AggregateHavingModifier::kNone ||
        ae.InnerLimit() || !ae.InnerOrderBy().empty() || ae.SecondaryArg() ||
        !ae.ExtraArgs().empty() || !ae.TrailingArgs().empty()) {
      return nullptr;
    }
    const AggregationType agg_type = ae.GetType();
    if (agg_type != AggregationType::kCount &&
        agg_type != AggregationType::kSum &&
        agg_type != AggregationType::kAvg &&
        agg_type != AggregationType::kMin &&
        agg_type != AggregationType::kMax) {
      return nullptr;
    }
    const bool count_star_child =
        agg_type == AggregationType::kCount &&
        (ae.Child() == nullptr ||
         (ae.Child()->Type() == TypeTag::kColumnValue &&
          ae.Child()->AsColumnValue().GetColumnName().name == "*"));
    if (!count_star_child && ae.Child() == nullptr) {
      return nullptr;
    }

    OocFusedFilterAggSink::ColumnarAggInput col_in;
    col_in.type = agg_type;
    col_in.is_count_star = count_star_child;

    JitStageAggKind kind = JitStageAggKind::kCountStar;
    switch (agg_type) {
      case AggregationType::kCount:
        kind = count_star_child ? JitStageAggKind::kCountStar
                                : JitStageAggKind::kCountExpr;
        break;
      case AggregationType::kSum:
        kind = JitStageAggKind::kSumInt64;
        break;
      case AggregationType::kAvg:
        jit_capable = false;
        break;
      case AggregationType::kMin:
        kind = JitStageAggKind::kMinInt64;
        break;
      case AggregationType::kMax:
        kind = JitStageAggKind::kMaxInt64;
        break;
      default:
        break;
    }
    agg_kinds.push_back(kind);

    if (count_star_child) {
      agg_bcs.emplace_back(std::nullopt);
      columnar_inputs.push_back(std::move(col_in));
      continue;
    }
    all_count_star = false;
    Expression arg = ae.Child();
    if (proj_exprs != nullptr) {
      arg = SubstituteProjectColumns(arg, agg_input_schema, *proj_exprs);
      if (!arg) {
        return nullptr;
      }
    }

    if (arg->Type() == TypeTag::kColumnValue) {
      const int off = raw_schema.Offset(arg->AsColumnValue().GetColumnName());
      if (off >= 0 && std::cmp_less(off, raw_schema.ColumnCount()) &&
          std::cmp_less_equal(off, std::numeric_limits<slot_t>::max())) {
        col_in.direct_slot = static_cast<slot_t>(off);
      }
    } else if (agg_type == AggregationType::kAvg &&
               arg->Type() == TypeTag::kCastExp) {
      const auto* cast = static_cast<const CastExpression*>(arg.get());
      if (cast->TargetValueType() == ValueType::kDouble &&
          cast->Child() != nullptr &&
          cast->Child()->Type() == TypeTag::kColumnValue) {
        const int off =
            raw_schema.Offset(cast->Child()->AsColumnValue().GetColumnName());
        if (off >= 0 && std::cmp_less(off, raw_schema.ColumnCount()) &&
            std::cmp_less_equal(off, std::numeric_limits<slot_t>::max())) {
          const Column& cdef = raw_schema.GetColumn(static_cast<size_t>(off));
          if (!cdef.IsBool() && (cdef.Type() == ValueType::kInt64 ||
                                 cdef.Type() == ValueType::kDouble)) {
            col_in.direct_slot = static_cast<slot_t>(off);
          }
        }
      }
    }

    std::optional<BytecodeProgram> bc;
    if (jit_capable || !col_in.direct_slot.has_value()) {
      bc = BytecodeCompiler::Compile(arg, raw_schema);
      if (!bc) {
        if (!col_in.direct_slot.has_value()) {
          return nullptr;
        }
        jit_capable = false;
      } else {
        const ValueType rtype = bc->ResultType();
        if (rtype != ValueType::kInt64) {
          jit_capable = false;
        }
        if (!col_in.direct_slot.has_value()) {
          if (rtype != ValueType::kInt64 && rtype != ValueType::kDouble &&
              rtype != ValueType::kDate) {
            return nullptr;
          }
          col_in.eval_bytecode = BytecodeProgram(*bc);
        }
      }
    }
    agg_bcs.push_back(std::move(bc));
    columnar_inputs.push_back(std::move(col_in));
  }

  // Avoid fusing trivial unfiltered `COUNT(*)` which already hits
  // `OocGroupAggSink::TryConsumeExactRowCount` in O(1).
  if (tail == 0 && all_count_star) {
    return nullptr;
  }

  if (jit_capable) {
    std::vector<JitStageAggSpec> specs;
    specs.reserve(agg_kinds.size());
    for (size_t i = 0; i < agg_kinds.size(); ++i) {
      const auto& bytecode = agg_bcs[i];
      specs.push_back(JitStageAggSpec{
          .kind = agg_kinds[i],
          .expr = bytecode.has_value() ? &*bytecode : nullptr,
      });
    }
    if (auto compiled = JitStageProgram::CompileFilterAggregate(
            pred_bc ? &*pred_bc : nullptr, specs, raw_schema)) {
      stream->operators.resize(stream->operators.size() - tail);
      return std::make_shared<OocFusedFilterAggSink>(
          std::move(*compiled), std::move(agg_kinds),
          std::move(fallback_filter), std::move(fallback_project),
          std::move(raw_schema), agg_input_schema, agg_owners, plan.Having(),
          out_schema, "FusedFilterAgg", plan.ToString());
    }
  }

  stream->operators.resize(stream->operators.size() - tail);
  return std::make_shared<OocFusedFilterAggSink>(
      std::move(pred_bc), std::move(columnar_inputs),
      std::move(fallback_filter), std::move(fallback_project),
      std::move(raw_schema), agg_input_schema, agg_owners, plan.Having(),
      out_schema, "FusedFilterAgg", plan.ToString());
}

void TryPushSelectionRowNumberLimit(const SelectionPlan& sel,
                                    const PipelineGraph& graph,
                                    const LoweredStream& stream) {
  if (sel.Src() == nullptr || sel.Predicate() == nullptr) {
    return;
  }
  const auto* deferred =
      dynamic_cast<const DeferredPipelineSource*>(stream.source.get());
  if (deferred == nullptr) {
    return;
  }
  const auto stage_id = deferred->UpstreamStageId();
  if (!stage_id.has_value() || *stage_id >= graph.stages.size()) {
    return;
  }
  auto* win_sink =
      dynamic_cast<OocWindowSink*>(graph.stages[*stage_id].sink.get());
  if (win_sink == nullptr) {
    return;
  }
  const Schema& sel_src_schema = sel.Src()->GetSchema();
  const size_t win_input_cols = win_sink->InputSchema().ColumnCount();
  for (const Expression& conjunct : SplitConjuncts(sel.Predicate())) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& bin = conjunct->AsBinaryExpression();
    const Expression& lhs = bin.Left();
    const Expression& rhs = bin.Right();
    const BinaryOperation op = bin.Op();
    const ColumnValue* col_expr = nullptr;
    int64_t bound_val = 0;
    bool col_on_left = true;
    auto read_signed_const = [](const Expression& e, int64_t* out) {
      if (!e || e->Type() != TypeTag::kConstantValue) {
        return false;
      }
      const Value& v = e->AsConstantValue().GetValue();
      if (v.type != ValueType::kInt64 || v.IsUnsigned()) {
        return false;
      }
      *out = v.value.int_value;
      return true;
    };
    if (lhs && lhs->Type() == TypeTag::kColumnValue &&
        read_signed_const(rhs, &bound_val)) {
      col_expr = &lhs->AsColumnValue();
      col_on_left = true;
    } else if (rhs && rhs->Type() == TypeTag::kColumnValue &&
               read_signed_const(lhs, &bound_val)) {
      col_expr = &rhs->AsColumnValue();
      col_on_left = false;
    } else {
      continue;
    }
    std::optional<size_t> upper;
    if ((col_on_left && op == BinaryOperation::kLessThanEquals) ||
        (!col_on_left && op == BinaryOperation::kGreaterThanEquals)) {
      upper = bound_val < 0 ? size_t{0} : static_cast<size_t>(bound_val);
    } else if ((col_on_left && op == BinaryOperation::kLessThan) ||
               (!col_on_left && op == BinaryOperation::kGreaterThan)) {
      upper = bound_val <= 1 ? size_t{0} : static_cast<size_t>(bound_val - 1);
    } else if (op == BinaryOperation::kEquals) {
      upper = bound_val < 1 ? size_t{0} : static_cast<size_t>(bound_val);
    }
    if (!upper.has_value()) {
      continue;
    }
    const int start_off = sel_src_schema.Offset(col_expr->GetColumnName());
    if (start_off < 0 ||
        static_cast<size_t>(start_off) >= sel_src_schema.ColumnCount()) {
      continue;
    }
    size_t col_idx = static_cast<size_t>(start_off);
    bool traceable = true;
    for (size_t oi = stream.operators.size(); oi > 0; --oi) {
      const PipelineOperator* op_ptr = stream.operators[oi - 1].get();
      if (dynamic_cast<const FilterOp*>(op_ptr) != nullptr ||
          dynamic_cast<const RenameOp*>(op_ptr) != nullptr) {
        continue;
      }
      if (const auto* proj = dynamic_cast<const ProjectOp*>(op_ptr)) {
        if (col_idx >= proj->Expressions().size()) {
          traceable = false;
          break;
        }
        const Expression& pe = proj->Expressions()[col_idx].expression;
        if (!pe || pe->Type() != TypeTag::kColumnValue) {
          traceable = false;
          break;
        }
        const int next_off =
            proj->InputSchema().Offset(pe->AsColumnValue().GetColumnName());
        if (next_off < 0 || static_cast<size_t>(next_off) >=
                                proj->InputSchema().ColumnCount()) {
          traceable = false;
          break;
        }
        col_idx = static_cast<size_t>(next_off);
        continue;
      }
      if (const auto* fused =
              dynamic_cast<const FusedFilterProjectOp*>(op_ptr)) {
        if (col_idx >= fused->Expressions().size()) {
          traceable = false;
          break;
        }
        const Expression& pe = fused->Expressions()[col_idx].expression;
        if (!pe || pe->Type() != TypeTag::kColumnValue) {
          traceable = false;
          break;
        }
        const int next_off =
            fused->InputSchema().Offset(pe->AsColumnValue().GetColumnName());
        if (next_off < 0 || static_cast<size_t>(next_off) >=
                                fused->InputSchema().ColumnCount()) {
          traceable = false;
          break;
        }
        col_idx = static_cast<size_t>(next_off);
        continue;
      }
      traceable = false;
      break;
    }
    if (!traceable || col_idx < win_input_cols) {
      continue;
    }
    const size_t win_idx = col_idx - win_input_cols;
    (void)win_sink->TryEnableRowNumberLimit(win_idx, *upper);
  }
}

void TryPushTopNHintToGroupAgg(PipelineGraph* graph,
                               const LoweredStream& stream,
                               const std::vector<OocSortSink::KeySpec>& keys,
                               std::optional<size_t> limit, size_t offset,
                               bool with_ties) {
  if (graph == nullptr || with_ties || !limit.has_value() || keys.empty() ||
      stream.source == nullptr) {
    return;
  }
  const auto* deferred =
      dynamic_cast<const DeferredPipelineSource*>(stream.source.get());
  if (deferred == nullptr) {
    return;
  }
  const auto stage_id = deferred->UpstreamStageId();
  if (!stage_id.has_value() || *stage_id >= graph->stages.size()) {
    return;
  }
  auto* agg_sink =
      dynamic_cast<OocGroupAggSink*>(graph->stages[*stage_id].sink.get());
  if (agg_sink == nullptr) {
    if (auto* fused_sink = dynamic_cast<OocFusedHashProbeAggSink*>(
            graph->stages[*stage_id].sink.get())) {
      agg_sink = fused_sink->AggSink();
    }
  }
  if (agg_sink == nullptr || agg_sink->HavingPredicate() ||
      agg_sink->OutputLimit().has_value() || agg_sink->GroupKeys().empty()) {
    return;
  }
  const Schema& agg_schema = agg_sink->OutputSchema();
  if (agg_sink->GroupKeys().size() + agg_sink->Aggregates().size() !=
      agg_schema.ColumnCount()) {
    return;
  }

  OocGroupAggSink::TopKHint hint;
  hint.keep_count = (*limit <= std::numeric_limits<size_t>::max() - offset)
                        ? (*limit + offset)
                        : std::numeric_limits<size_t>::max();
  hint.keys.reserve(keys.size());

  for (const OocSortSink::KeySpec& ks : keys) {
    size_t col_idx = 0;
    if (ks.column_slot.has_value()) {
      col_idx = *ks.column_slot;
    } else if (ks.expression != nullptr &&
               ks.expression->Type() == TypeTag::kColumnValue) {
      const int off =
          stream.schema.Offset(ks.expression->AsColumnValue().GetColumnName());
      if (off < 0 || std::cmp_greater_equal(off, stream.schema.ColumnCount())) {
        return;
      }
      col_idx = static_cast<size_t>(off);
    } else {
      return;
    }

    for (size_t oi = stream.operators.size(); oi > 0; --oi) {
      const PipelineOperator* op_ptr = stream.operators[oi - 1].get();
      if (dynamic_cast<const RenameOp*>(op_ptr) != nullptr) {
        continue;
      }
      if (const auto* proj = dynamic_cast<const ProjectOp*>(op_ptr)) {
        if (col_idx >= proj->Expressions().size()) {
          return;
        }
        const Expression& pe = proj->Expressions()[col_idx].expression;
        if (!pe || pe->Type() != TypeTag::kColumnValue) {
          return;
        }
        const int next_off =
            proj->InputSchema().Offset(pe->AsColumnValue().GetColumnName());
        if (next_off < 0 || static_cast<size_t>(next_off) >=
                                proj->InputSchema().ColumnCount()) {
          return;
        }
        col_idx = static_cast<size_t>(next_off);
        continue;
      }
      return;
    }

    if (col_idx >= agg_schema.ColumnCount()) {
      return;
    }
    hint.keys.push_back(OocGroupAggSink::TopKHintKey{
        .agg_output_slot = col_idx,
        .ascending = ks.ascending,
        .nulls_first = ks.nulls_first.value_or(ks.ascending),
        .collation = ks.collation,
    });
  }
  agg_sink->SetTopKHint(std::move(hint));
}

}  // namespace

Status PipelineLowering::BreakWithSink(PipelineGraph* graph,
                                       LoweredStream* stream,
                                       std::shared_ptr<PipelineSink> sink,
                                       const std::string& stage_name,
                                       const Schema& out_schema,
                                       bool preserve_scan_origin) {
  auto binding =
      std::make_shared<DeferredPipelineSource>(stage_name + "Output");
  const size_t stage_id = graph->stages.size();
  binding->SetUpstreamStageId(stage_id);
  graph->stages.push_back(PipelineStage{
      .id = stage_id,
      .name = stage_name,
      .source = std::move(stream->source),
      .operators = std::move(stream->operators),
      .sink = std::move(sink),
      .output_binding = binding,
  });
  stream->source = std::move(binding);
  stream->operators.clear();
  stream->schema = out_schema;
  if (!preserve_scan_origin) {
    stream->scan_origin.reset();
  }
  return Status::kSuccess;
}

Status PipelineLowering::LowerNode(const Plan& plan, TransactionContext& ctx,
                                   const CustomPlanLowerer& custom_hook,
                                   PipelineGraph* graph, LoweredStream* out) {
  if (!plan) {
    out->source = std::make_shared<EmptyPipelineSource>();
    out->operators.clear();
    out->schema = Schema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  if (custom_hook) {
    ASSIGN_OR_RETURN(bool, handled, custom_hook(plan, ctx, graph, out));
    if (handled) {
      return Status::kSuccess;
    }
  }

  const PlanBase* base = plan.get();

  // 1. Streaming leaf sources (`FullScan`, `IndexScan`, `IndexOnlyScan`,
  //    `Values`, `Empty`, `DummyScan`, `SkipScanDistinct`).
  if (base->NodeKind() == PlanKind::kFullScan) {
    const auto* fsp = static_cast<const FullScanPlan*>(base);
    if (fsp->ScanSource() != nullptr && !fsp->LockRows() &&
        fsp->MaxRows() == std::numeric_limits<size_t>::max() &&
        !fsp->ReportsClusteredOrder() &&
        !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN")) {
      const bool explain_as_parallel =
          fsp->GetStats().Rows() >= kParallelScanMinRows;
      const bool fresh_stats = fsp->GetStats().Rows() > 0 &&
                               fsp->GetStats().LayoutGeneration() ==
                                   fsp->ScanSource()->LayoutGeneration();
      const std::optional<size_t> est_rows =
          fresh_stats ? std::optional<size_t>(fsp->GetStats().Rows())
                      : std::nullopt;
      auto src = std::make_shared<ParallelTableScanSource>(
          fsp->ScanSource(), fsp->GetSchema(), fsp->Projection(),
          explain_as_parallel ? fsp->PeekCompares()
                              : std::vector<IntegerPeekCompare>{},
          /*pages_per_morsel=*/8, explain_as_parallel, est_rows,
          fsp->ToString());
      out->source = src;
      out->operators.clear();
      out->schema = plan->GetSchema();
      out->scan_origin.reset();
      if (SupportsScanFilterOrigin(base)) {
        if (g_rpt_tracker != nullptr) {
          g_rpt_tracker->RecordLeafSource(base, src, graph->stages.size());
        }
        LoweredStream::ScanOrigin origin;
        origin.leaves.push_back(LoweredStream::LeafRef{
            .leaf_source = std::move(src), .leaf_schema = out->schema});
        origin.output_to_leaf_idx.assign(out->schema.ColumnCount(), 0U);
        origin.output_to_leaf_col.reserve(out->schema.ColumnCount());
        for (size_t i = 0; i < out->schema.ColumnCount(); ++i) {
          origin.output_to_leaf_col.push_back(out->schema.GetColumn(i).Name());
        }
        out->scan_origin = std::move(origin);
      }
      return Status::kSuccess;
    }
  }
  if (IsStreamingLeafPlan(base)) {
    Executor leaf_exec = plan->EmitExecutor(ctx);
    StreamingExecutorSource::ResetFactory reset_factory =
        [plan](PipelineContext* pctx) -> Executor {
      if (pctx == nullptr || pctx->txn == nullptr) {
        return nullptr;
      }
      return plan->EmitExecutor(*pctx->txn);
    };
    std::optional<uint64_t> exact_leaf_rows;
    switch (base->NodeKind()) {
      case PlanKind::kEmpty:
        exact_leaf_rows = 0;
        break;
      case PlanKind::kDummyScan:
        exact_leaf_rows = 1;
        break;
      case PlanKind::kValues:
        exact_leaf_rows = static_cast<const ValuesPlan*>(base)->EmitRowCount();
        break;
      default:
        break;
    }
    auto src = std::make_shared<StreamingExecutorSource>(
        std::move(leaf_exec), plan->ToString(), std::move(reset_factory),
        exact_leaf_rows);
    out->source = src;
    out->operators.clear();
    out->schema = plan->GetSchema();
    out->scan_origin.reset();
    if (SupportsScanFilterOrigin(base)) {
      if (g_rpt_tracker != nullptr) {
        g_rpt_tracker->RecordLeafSource(base, src, graph->stages.size());
      }
      LoweredStream::ScanOrigin origin;
      origin.leaves.push_back(LoweredStream::LeafRef{
          .leaf_source = std::move(src), .leaf_schema = out->schema});
      origin.output_to_leaf_idx.assign(out->schema.ColumnCount(), 0U);
      origin.output_to_leaf_col.reserve(out->schema.ColumnCount());
      for (size_t i = 0; i < out->schema.ColumnCount(); ++i) {
        origin.output_to_leaf_col.push_back(out->schema.GetColumn(i).Name());
      }
      out->scan_origin = std::move(origin);
    }
    return Status::kSuccess;
  }

  // 2. Layout-transparent relation alias rename.
  if (base->NodeKind() == PlanKind::kRelationRename) {
    const auto* rename = static_cast<const RelationRenamePlan*>(base);
    RETURN_IF_FAIL(
        LowerNode(rename->GetSource(), ctx, custom_hook, graph, out));
    if (!rename->RelationName().empty() || !rename->PhysicalName().empty()) {
      out->operators.push_back(std::make_shared<RenameOp>(
          rename->PhysicalName(), rename->RelationName()));
    }
    out->schema = rename->GetSchema();
    return Status::kSuccess;
  }

  // 3. Filter (`SelectionPlan`).
  if (base->NodeKind() == PlanKind::kSelection) {
    const auto* sel = static_cast<const SelectionPlan*>(base);
    if (!sel->ChildAppliesPredicate() &&
        !::tinylamb::platform::EnvTruthy(
            "TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN")) {
      Plan scan_plan_ref = sel->Src();
      const PlanBase* scan_node = scan_plan_ref.get();
      if (scan_node != nullptr &&
          scan_node->NodeKind() == PlanKind::kRelationRename) {
        const auto* rn = static_cast<const RelationRenamePlan*>(scan_node);
        if (rn->GetSource() != nullptr) {
          scan_plan_ref = rn->GetSource();
          scan_node = scan_plan_ref.get();
        }
      }
      if (scan_node != nullptr &&
          scan_node->NodeKind() == PlanKind::kFullScan) {
        const auto* fsp = static_cast<const FullScanPlan*>(scan_node);
        if (fsp->ScanSource() != nullptr) {
          CosineRangeFilter vrf;
          if (TryExtractCosineRangeFilter(sel->Predicate(),
                                          sel->Src()->GetSchema(), &vrf)) {
            slot_t table_col = vrf.schema_col;
            bool col_valid = true;
            if (fsp->Projection().has_value()) {
              if (vrf.schema_col < fsp->Projection()->size()) {
                table_col = (*fsp->Projection())[vrf.schema_col];
              } else {
                col_valid = false;
              }
            }
            if (col_valid) {
              auto build_split_scan =
                  [src_plan = scan_plan_ref, table_col, query = vrf.query,
                   threshold = vrf.threshold, strict_less = vrf.strict_less](
                      TransactionContext& tctx) -> Executor {
                const auto* scan_plan =
                    static_cast<const FullScanPlan*>(src_plan.get());
                const slot_t clustered = scan_plan->ClusteredColumn();
                std::optional<ColumnName> clustered_order;
                if (clustered != kNoClusteredColumn) {
                  clustered_order = scan_plan->ScanSource()
                                        ->GetSchema()
                                        .GetColumn(clustered)
                                        .Name();
                }
                auto full_scan = std::make_shared<FullScan>(
                    tctx.txn_, *scan_plan->ScanSource(), scan_plan->MaxRows(),
                    scan_plan->LockRows(), scan_plan->WaitForWriteIntent(),
                    std::move(clustered_order), scan_plan->Projection());
                full_scan->SetVectorRangeFilter(table_col, query, threshold,
                                                strict_less);
                return full_scan;
              };
              Executor leaf_exec = build_split_scan(ctx);
              StreamingExecutorSource::ResetFactory reset_factory =
                  [build_split_scan](PipelineContext* pctx) -> Executor {
                if (pctx == nullptr || pctx->txn == nullptr) {
                  return nullptr;
                }
                return build_split_scan(*pctx->txn);
              };
              auto src = std::make_shared<StreamingExecutorSource>(
                  std::move(leaf_exec), sel->Src()->ToString(),
                  std::move(reset_factory));
              out->source = src;
              out->operators.clear();
              out->schema = sel->Src()->GetSchema();
              out->scan_origin.reset();
              if (SupportsScanFilterOrigin(fsp)) {
                if (g_rpt_tracker != nullptr) {
                  g_rpt_tracker->RecordLeafSource(fsp, src,
                                                  graph->stages.size());
                }
                LoweredStream::ScanOrigin origin;
                origin.leaves.push_back(LoweredStream::LeafRef{
                    .leaf_source = std::move(src), .leaf_schema = out->schema});
                origin.output_to_leaf_idx.assign(out->schema.ColumnCount(), 0U);
                origin.output_to_leaf_col.reserve(out->schema.ColumnCount());
                for (size_t i = 0; i < out->schema.ColumnCount(); ++i) {
                  origin.output_to_leaf_col.push_back(
                      out->schema.GetColumn(i).Name());
                }
                out->scan_origin = std::move(origin);
              }
              out->operators.push_back(std::make_shared<FilterOp>(
                  sel->Predicate(), sel->Src()->GetSchema()));
              out->schema = sel->GetSchema();
              return Status::kSuccess;
            }
          }
        }
      }
    }
    RETURN_IF_FAIL(LowerNode(sel->Src(), ctx, custom_hook, graph, out));
    bool enforced = sel->ChildAppliesPredicate();
    if (!enforced && out->operators.empty()) {
      if (auto* ses =
              dynamic_cast<StreamingExecutorSource*>(out->source.get())) {
        if (const auto* idx_scan =
                dynamic_cast<const IndexScan*>(ses->Underlying().get())) {
          enforced = idx_scan->EnforcesIntegerPredicate(sel->Predicate());
        } else if (auto* pscan =
                       dynamic_cast<ParallelScan*>(ses->Underlying().get())) {
          // Same gate as SelectionPlan::EmitExecutor: an ordered scan relies
          // on morsel-ordered handoff, so it may not take a row filter.
          // Projected scans filter directly in projected-row schema.
          if (pscan->CanTakeRowFilter() &&
              !::tinylamb::platform::EnvTruthy(
                  "TINYLAMB_DISABLE_WORKER_SCAN_FILTER") &&
              !relational_detail::ContainsQuery(sel->Predicate()) &&
              BytecodeEnabled()) {
            std::vector<Expression> conjuncts =
                SplitConjuncts(sel->Predicate());
            const bool use_polar_router =
                PolarRouterEnabled() && conjuncts.size() >= 2 &&
                conjuncts.size() <= PolarAdaptiveRouter::kMaxPredicates;
            if (!use_polar_router) {
              auto filter =
                  std::make_unique<relational_detail::CompiledScanFilter>(
                      relational_detail::CompileScanFilter(
                          conjuncts, sel->Src()->GetSchema()));
              auto programs =
                  std::make_unique<relational_detail::WorkerScanFilterPrograms>(
                      relational_detail::CompileWorkerFilter(
                          *filter, sel->Src()->GetSchema()));
              if (programs->complete) {
                pscan->SetRowFilter(std::move(conjuncts), std::move(*filter),
                                    std::move(*programs));
                ses->DisableReset();
                enforced = true;
              }
            }
          }
        }
      } else if (auto* ptss = dynamic_cast<ParallelTableScanSource*>(
                     out->source.get())) {
        if (ptss->ExplainAsParallel() && !ptss->HasRowFilter() &&
            !::tinylamb::platform::EnvTruthy(
                "TINYLAMB_DISABLE_WORKER_SCAN_FILTER") &&
            !relational_detail::ContainsQuery(sel->Predicate()) &&
            BytecodeEnabled()) {
          std::vector<Expression> conjuncts = SplitConjuncts(sel->Predicate());
          const bool use_polar_router =
              PolarRouterEnabled() && conjuncts.size() >= 2 &&
              conjuncts.size() <= PolarAdaptiveRouter::kMaxPredicates;
          if (!use_polar_router) {
            auto filter =
                std::make_unique<relational_detail::CompiledScanFilter>(
                    relational_detail::CompileScanFilter(
                        conjuncts, sel->Src()->GetSchema()));
            auto programs =
                std::make_unique<relational_detail::WorkerScanFilterPrograms>(
                    relational_detail::CompileWorkerFilter(
                        *filter, sel->Src()->GetSchema()));
            if (programs->complete) {
              ptss->SetRowFilter(std::move(conjuncts), std::move(*filter),
                                 std::move(*programs));
              enforced = true;
            }
          }
        }
      }
    }
    if (!enforced && out->operators.empty() && sel->Predicate() != nullptr) {
      if (const auto* deferred =
              dynamic_cast<const DeferredPipelineSource*>(out->source.get())) {
        if (const auto stage_id = deferred->UpstreamStageId();
            stage_id.has_value() && *stage_id < graph->stages.size()) {
          auto* agg_sink = dynamic_cast<OocGroupAggSink*>(
              graph->stages[*stage_id].sink.get());
          if (agg_sink == nullptr) {
            if (auto* fused_sink = dynamic_cast<OocFusedHashProbeAggSink*>(
                    graph->stages[*stage_id].sink.get())) {
              agg_sink = fused_sink->AggSink();
            }
          }
          if (agg_sink != nullptr && !agg_sink->OutputLimit().has_value()) {
            const Schema& src_schema = sel->Src()->GetSchema();
            const Schema& agg_schema = agg_sink->OutputSchema();
            bool schema_matches =
                (src_schema.ColumnCount() == agg_schema.ColumnCount());
            for (size_t i = 0; schema_matches && i < src_schema.ColumnCount();
                 ++i) {
              if (src_schema.GetColumn(i).Name() !=
                  agg_schema.GetColumn(i).Name()) {
                schema_matches = false;
              }
            }
            if (schema_matches) {
              Expression combined =
                  agg_sink->HavingPredicate()
                      ? BinaryExpressionExp(agg_sink->HavingPredicate(),
                                            BinaryOperation::kAnd,
                                            sel->Predicate())
                      : sel->Predicate();
              agg_sink->SetHavingPredicate(std::move(combined));
              enforced = true;
            }
          }
        }
      }
    }
    if (!enforced && sel->Predicate() != nullptr) {
      TryPushSelectionRowNumberLimit(*sel, *graph, *out);
    }
    if (!enforced) {
      out->operators.push_back(std::make_shared<FilterOp>(
          sel->Predicate(), sel->Src()->GetSchema()));
    }
    out->schema = sel->GetSchema();
    return Status::kSuccess;
  }

  // 4. Projection (`ProjectionPlan`).
  if (base->NodeKind() == PlanKind::kProjection) {
    const auto* proj = static_cast<const ProjectionPlan*>(base);
    RETURN_IF_FAIL(LowerNode(proj->GetSource(), ctx, custom_hook, graph, out));
    if (auto* ses = dynamic_cast<StreamingExecutorSource*>(out->source.get())) {
      if (auto* idx_scan = dynamic_cast<IndexScan*>(ses->Underlying().get())) {
        if (out->operators.empty()) {
          if (idx_scan->TrySetSparseProjection(proj->Columns())) {
            ses->DisableReset();
          }
        } else if (out->operators.size() == 1) {
          if (const auto* filter_op =
                  dynamic_cast<const FilterOp*>(out->operators[0].get())) {
            if (idx_scan->TrySetSparseProjection(proj->Columns(),
                                                 filter_op->Predicate())) {
              ses->DisableReset();
            }
          }
        }
      }
    }
    if (out->scan_origin.has_value()) {
      LoweredStream::ScanOrigin next_origin = std::move(*out->scan_origin);
      std::vector<size_t> remapped_idx(proj->Columns().size(), 0U);
      std::vector<ColumnName> remapped_col(proj->Columns().size());
      const Schema& in_schema = proj->GetSource()->GetSchema();
      for (size_t i = 0; i < proj->Columns().size(); ++i) {
        const Expression& e = proj->Columns()[i].expression;
        if (e && e->Type() == TypeTag::kColumnValue) {
          const int off = in_schema.Offset(e->AsColumnValue().GetColumnName());
          if (off >= 0 && std::cmp_less(off, in_schema.ColumnCount()) &&
              static_cast<size_t>(off) <
                  next_origin.output_to_leaf_col.size() &&
              static_cast<size_t>(off) <
                  next_origin.output_to_leaf_idx.size()) {
            remapped_idx[i] =
                next_origin.output_to_leaf_idx[static_cast<size_t>(off)];
            remapped_col[i] =
                next_origin.output_to_leaf_col[static_cast<size_t>(off)];
          }
        }
      }
      next_origin.output_to_leaf_idx = std::move(remapped_idx);
      next_origin.output_to_leaf_col = std::move(remapped_col);
      out->scan_origin = std::move(next_origin);
    }
    const Schema& src_schema = proj->GetSource()->GetSchema();
    const bool fused_sort_project = TryFuseSortOutputProjection(
        graph, out, proj->Columns(), src_schema, proj->GetSchema());
    const bool fused_filter_project =
        !fused_sort_project &&
        TryFuseFilterProjectIntoRange(&out->operators, out->operators.size(),
                                      proj->Columns(), src_schema,
                                      &proj->GetSchema());
    bool fused_unpushed_filter_project = false;
    if (!fused_sort_project && !fused_filter_project &&
        out->operators.empty()) {
      if (auto* ptss =
              dynamic_cast<ParallelTableScanSource*>(out->source.get());
          ptss != nullptr && ptss->HasRowFilter() &&
          !ptss->RowFilterConjuncts().empty()) {
        bool all_simple_cols = !proj->Columns().empty();
        for (const auto& named : proj->Columns()) {
          if (!named.expression ||
              named.expression->Type() != TypeTag::kColumnValue ||
              src_schema.Offset(
                  named.expression->AsColumnValue().GetColumnName()) < 0) {
            all_simple_cols = false;
            break;
          }
        }
        if (!all_simple_cols) {
          Expression pred = ptss->RowFilterConjuncts()[0];
          for (size_t ci = 1; ci < ptss->RowFilterConjuncts().size(); ++ci) {
            if (pred && ptss->RowFilterConjuncts()[ci]) {
              pred = BinaryExpressionExp(std::move(pred), BinaryOperation::kAnd,
                                         ptss->RowFilterConjuncts()[ci]);
            } else {
              pred.reset();
              break;
            }
          }
          if (pred) {
            std::vector<std::shared_ptr<PipelineOperator>> probe_ops;
            probe_ops.push_back(
                std::make_shared<FilterOp>(std::move(pred), src_schema));
            if (TryFuseFilterProjectIntoRange(&probe_ops, 1, proj->Columns(),
                                              src_schema, &proj->GetSchema())) {
              ptss->ClearRowFilter();
              out->operators.push_back(std::move(probe_ops[0]));
              fused_unpushed_filter_project = true;
            }
          }
        }
      }
    }
    if (!fused_sort_project && !fused_filter_project &&
        !fused_unpushed_filter_project) {
      out->operators.push_back(
          std::make_shared<ProjectOp>(proj->Columns(), src_schema));
    }
    out->schema = proj->GetSchema();
    return Status::kSuccess;
  }

  // 5. Streaming LIMIT / OFFSET (`LimitPlan`).
  if (base->NodeKind() == PlanKind::kLimit) {
    const auto* lim = static_cast<const LimitPlan*>(base);
    RETURN_IF_FAIL(LowerNode(lim->Src(), ctx, custom_hook, graph, out));
    // LimitCount() == 0 is the unbounded sentinel used for OFFSET-only plans.
    const bool has_limit = (lim->LimitCount() > 0);
    if (has_limit && lim->LimitOffset() == 0 && out->operators.empty()) {
      if (const auto* deferred =
              dynamic_cast<const DeferredPipelineSource*>(out->source.get())) {
        if (const auto stage_id = deferred->UpstreamStageId();
            stage_id.has_value() && *stage_id < graph->stages.size()) {
          auto* agg_sink = dynamic_cast<OocGroupAggSink*>(
              graph->stages[*stage_id].sink.get());
          if (agg_sink == nullptr) {
            if (auto* fused_sink = dynamic_cast<OocFusedHashProbeAggSink*>(
                    graph->stages[*stage_id].sink.get())) {
              agg_sink = fused_sink->AggSink();
            }
          }
          if (agg_sink != nullptr) {
            const size_t effective_limit =
                agg_sink->OutputLimit().has_value()
                    ? std::min(*agg_sink->OutputLimit(), lim->LimitCount())
                    : lim->LimitCount();
            agg_sink->SetOutputLimit(effective_limit);
          }
        }
      }
    }
    out->operators.push_back(std::make_shared<LimitOp>(
        lim->LimitCount(), lim->LimitOffset(), has_limit));
    out->schema = lim->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  // 6. Ordered adjacent duplicate elimination (`SortDistinctPlan`).
  if (base->NodeKind() == PlanKind::kSortDistinct) {
    const auto* sort_dist = static_cast<const SortDistinctPlan*>(base);
    RETURN_IF_FAIL(LowerNode(sort_dist->Child(), ctx, custom_hook, graph, out));
    out->operators.push_back(std::make_shared<AdjacentDistinctOp>());
    out->schema = sort_dist->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  // 7. Sort (`SortPlan`, `BufferedSortPlan`, `ExternalMergeSortPlan`).
  if (base->NodeKind() == PlanKind::kSort) {
    const auto* sort = static_cast<const SortPlan*>(base);
    RETURN_IF_FAIL(LowerNode(sort->Child(), ctx, custom_hook, graph, out));
    std::vector<OocSortSink::KeySpec> keys;
    keys.reserve(sort->Keys().size());
    for (const SortKey& k : sort->Keys()) {
      keys.push_back(OocSortSink::KeySpec{
          .expression = k.expression,
          .ascending = k.ascending,
          .nulls_first = k.nulls_first,
          .collation = k.collation,
          .column_slot = std::nullopt,
      });
    }
    auto sink = std::make_shared<OocSortSink>(
        std::move(keys), sort->Child()->GetSchema(), std::nullopt, 0,
        sort->StrategyName());
    return BreakWithSink(graph, out, std::move(sink), sort->StrategyName(),
                         sort->GetSchema());
  }

  // 8. Bounded Top-N (`TopNPlan`), including `WITH TIES` (PIPE-13).
  if (base->NodeKind() == PlanKind::kTopN) {
    const auto* topn = static_cast<const TopNPlan*>(base);
    RETURN_IF_FAIL(LowerNode(topn->Child(), ctx, custom_hook, graph, out));
    std::vector<OocSortSink::KeySpec> keys;
    keys.reserve(topn->Keys().size());
    for (const TopNKey& k : topn->Keys()) {
      keys.push_back(OocSortSink::KeySpec{
          .expression = k.expression,
          .ascending = k.ascending,
          .nulls_first = k.nulls_first,
          .collation = k.collation,
      });
    }
    auto sink = std::make_shared<OocSortSink>(
        keys, topn->Child()->GetSchema(), topn->Limit(), topn->Offset(),
        topn->WithTies() ? "TopNWithTies" : "TopN", topn->WithTies());
    TryPushTopNHintToGroupAgg(graph, *out, keys, topn->Limit(), topn->Offset(),
                              topn->WithTies());
    return BreakWithSink(graph, out, std::move(sink),
                         topn->WithTies() ? "TopNWithTies" : "TopN",
                         topn->GetSchema());
  }

  // 9. Hash Distinct (`DistinctPlan`, including `DISTINCT ON`).
  if (base->NodeKind() == PlanKind::kDistinct) {
    const auto* dist = static_cast<const DistinctPlan*>(base);
    RETURN_IF_FAIL(LowerNode(dist->Child(), ctx, custom_hook, graph, out));
    // When plain `DISTINCT` sits on a child that already guarantees ordering on
    // every output column, equal rows arrive adjacent and we can deduplicate
    // streamingly in O(1) memory without buffering unique rows in a hash sink.
    if (!dist->HasDistinctOn() && ChildOrderedOnAllColumns(dist->Child())) {
      out->operators.push_back(std::make_shared<AdjacentDistinctOp>());
      out->schema = dist->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    // DistinctPlan advertises its child's ordering (the optimizer then omits
    // the Sort enforcer, e.g. HashDistinct over an ordered IndexOnlyScan for
    // `SELECT DISTINCT a ... ORDER BY a`).  The in-memory path keeps first-
    // seen order for free, but a spilled distinct partitions by hash, so it
    // must carry the input sequence whenever the child is ordered -- not only
    // for DISTINCT ON (sql_oracle_fuzzer under TINYLAMB_ALWAYS_SPILL returned
    // [-2];[NULL];[0]... instead of [NULL];[-2];[0]...).
    const bool preserve_order = ChildHasAnyOrder(dist->Child());
    auto sink = std::make_shared<OocDistinctSink>(
        dist->Child()->GetSchema(), std::vector<slot_t>{}, "Distinct",
        dist->DistinctOn(), preserve_order);
    return BreakWithSink(graph, out, std::move(sink), "Distinct",
                         dist->GetSchema());
  }

  // 10. Aggregation (`AggregationPlan`, `HashAggregatePlan`,
  //     `SortAggregatePlan`, `StreamAggregatePlan`), including
  //     NeedsGroupContext (`ARRAY_AGG`, `STRING_AGG`, inner `ORDER BY`,
  //     `FILTER`, `HAVING MAX/MIN`, `PERCENTILE_*`).
  if (base->NodeKind() == PlanKind::kAggregation) {
    const auto* agg = static_cast<const AggregationPlan*>(base);
    // Keyless scalar aggregates (`SELECT COUNT(*) FROM t`, `MIN`/`MAX`/`SUM`)
    // hold O(1) 1-row state (zero group hash table) and benefit from
    // `EmitScalarAggregation`'s column narrowing + `AggregationExecutor`
    // metadata/block folding (`TryFoldScan` / `TryFoldAffineSums` / JIT SIMD).
    if (agg->GroupKeys().empty() && !agg->Having() &&
        !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
        ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
        std::ranges::all_of(agg->Aggregates(), [](const NamedExpression& ne) {
          if (!ne.expression ||
              ne.expression->Type() != TypeTag::kAggregateExp) {
            return false;
          }
          const auto& ae = ne.expression->AsAggregateExpression();
          return !ae.Distinct() && !ae.NeedsGroupContext() &&
                 !ae.HasInnerGroupBy();
        })) {
      const PlanBase* cur = agg->Child().get();
      while (cur != nullptr) {
        if (cur->NodeKind() == PlanKind::kProjection) {
          cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
        } else if (cur->NodeKind() == PlanKind::kSelection) {
          cur = static_cast<const SelectionPlan*>(cur)->Src().get();
        } else if (cur->NodeKind() == PlanKind::kRelationRename) {
          cur = static_cast<const RelationRenamePlan*>(cur)->GetSource().get();
        } else {
          break;
        }
      }
      if (cur != nullptr && cur->NodeKind() == PlanKind::kIndexOnlyScan) {
        Executor scalar_exec = agg->EmitExecutor(ctx);
        out->source = std::make_shared<StreamingExecutorSource>(
            std::move(scalar_exec), agg->StrategyName());
        out->operators.clear();
        out->schema = agg->GetSchema();
        out->scan_origin.reset();
        return Status::kSuccess;
      }
    }
    bool supported = true;
    std::vector<Expression> agg_owners;
    agg_owners.reserve(agg->Aggregates().size());
    for (const NamedExpression& ne : agg->Aggregates()) {
      if (!ne.expression || ne.expression->Type() != TypeTag::kAggregateExp) {
        supported = false;
        break;
      }
      const AggregateExpression& ae = ne.expression->AsAggregateExpression();
      if (ae.HasInnerGroupBy()) {
        supported = false;
        break;
      }
      agg_owners.push_back(ne.expression);
    }

    if (supported) {
      // Option A (#38390): fuse equi-join probe + group/scalar aggregation
      // directly into a single `OocFusedHashProbeAggSink` stage when the child
      // (directly or through safe Rename/Filter/Project ops) is an eligible
      // equi-join `ProductPlan`.
      if (!::tinylamb::platform::EnvTruthy(
              "TINYLAMB_DISABLE_FUSED_HASH_PROBE_AGG")) {
        const PlanBase* cur = agg->Child().get();
        std::vector<std::shared_ptr<PipelineOperator>> rev_post_ops;
        bool chain_ok = true;
        while (cur != nullptr) {
          if (cur->NodeKind() == PlanKind::kRelationRename) {
            const auto* rename = static_cast<const RelationRenamePlan*>(cur);
            if (!rename->RelationName().empty() ||
                !rename->PhysicalName().empty()) {
              rev_post_ops.push_back(std::make_shared<RenameOp>(
                  rename->PhysicalName(), rename->RelationName()));
            }
            cur = rename->GetSource().get();
          } else if (cur->NodeKind() == PlanKind::kSelection) {
            const auto* sel = static_cast<const SelectionPlan*>(cur);
            if (!sel->Predicate() ||
                relational_detail::ContainsQuery(sel->Predicate())) {
              chain_ok = false;
              break;
            }
            rev_post_ops.push_back(std::make_shared<FilterOp>(
                sel->Predicate(), sel->Src()->GetSchema()));
            cur = sel->Src().get();
          } else if (cur->NodeKind() == PlanKind::kProjection) {
            const auto* proj = static_cast<const ProjectionPlan*>(cur);
            bool proj_ok = true;
            for (const NamedExpression& ne : proj->Columns()) {
              if (ne.expression &&
                  relational_detail::ContainsQuery(ne.expression)) {
                proj_ok = false;
                break;
              }
            }
            if (!proj_ok) {
              chain_ok = false;
              break;
            }
            rev_post_ops.push_back(std::make_shared<ProjectOp>(
                proj->Columns(), proj->GetSource()->GetSchema()));
            cur = proj->GetSource().get();
          } else {
            break;
          }
        }
        const auto* prod = (chain_ok && cur != nullptr &&
                            cur->NodeKind() == PlanKind::kProduct)
                               ? static_cast<const ProductPlan*>(cur)
                               : nullptr;
        std::vector<slot_t> left_slots;
        std::vector<slot_t> right_slots;
        const bool eligible_kind =
            prod != nullptr && (prod->Kind() == JoinKind::kInner ||
                                prod->Kind() == JoinKind::kLeftOuter ||
                                prod->Kind() == JoinKind::kSemi ||
                                prod->Kind() == JoinKind::kAnti);
        const bool is_fusable_join =
            eligible_kind && prod->Right() != nullptr &&
            !prod->Lookup().has_value() && !prod->LeftKeys().empty() &&
            !prod->RightKeys().empty() &&
            ResolveKeyOffsets(prod->Left()->GetSchema(), prod->LeftKeys(),
                              &left_slots) &&
            ResolveKeyOffsets(prod->Right()->GetSchema(), prod->RightKeys(),
                              &right_slots);
        if (is_fusable_join) {
          const JoinKind jk = prod->Kind();
          const bool use_semi_reduction =
              prod->PrefersSemiReduction() &&
              (jk == JoinKind::kSemi || jk == JoinKind::kAnti);
          const bool build_left = prod->BuildLeft();
          const bool residual_ok =
              !prod->ResidualNote() ||
              !relational_detail::ContainsQuery(prod->ResidualNote());
          if (!use_semi_reduction && residual_ok &&
              (jk == JoinKind::kInner || !build_left)) {
            OocHashJoinSpec spec;
            spec.left_cols = std::move(left_slots);
            spec.right_cols = std::move(right_slots);
            spec.left_schema = prod->Left()->GetSchema();
            spec.right_schema = prod->Right()->GetSchema();
            spec.kind = jk;
            spec.key_null_safe = prod->KeyNullSafe();
            spec.semi_reduction = false;
            spec.build_left = build_left;
            const bool any_null_safe = std::ranges::any_of(
                spec.key_null_safe, [](bool s) { return s; });
            spec.dynamic_filter =
                prod->PrefersDynamicFilter() && spec.kind == JoinKind::kInner &&
                !any_null_safe && !spec.left_cols.empty() &&
                spec.left_cols.size() == spec.right_cols.size();
            if (prod->ResidualNote() && (spec.kind == JoinKind::kLeftOuter ||
                                         spec.kind == JoinKind::kInner)) {
              spec.residual_predicate = prod->ResidualNote();
              spec.residual_schema = spec.left_schema + spec.right_schema;
            }

            const Plan& build_plan =
                spec.build_left ? prod->Left() : prod->Right();
            const Plan& probe_plan =
                spec.build_left ? prod->Right() : prod->Left();
            spec.estimated_build_bytes =
                EstimateStreamMemoryBytes(build_plan, /*extra_per_row=*/32);
            spec.estimated_probe_rows = std::max<size_t>(
                1, probe_plan ? probe_plan->EmitRowCount() : 1);

            LoweredStream build_stream;
            RETURN_IF_FAIL(
                LowerNode(build_plan, ctx, custom_hook, graph, &build_stream));

            auto join_ctx =
                std::make_shared<OocHashJoinContext>(std::move(spec));
            join_ctx->build_source_weak = build_stream.source;
            join_ctx->SetBuildOpsExplain(build_stream.operators);

            auto build_sink = std::make_shared<OocHashBuildSink>(
                join_ctx,
                join_ctx->spec.build_left ? "HashBuildLeft" : "HashBuild");
            const size_t build_stage_id = graph->stages.size();
            graph->stages.push_back(PipelineStage{
                .id = build_stage_id,
                .name = build_sink->Describe(),
                .source = std::move(build_stream.source),
                .operators = std::move(build_stream.operators),
                .sink = std::move(build_sink),
                .output_binding = nullptr,
            });
            if (g_rpt_tracker != nullptr &&
                !g_rpt_tracker->recording_transfer_scan) {
              g_rpt_tracker->join_builds[prod] =
                  RptLoweringTracker::JoinBuildRecord{
                      .join_ctx = join_ctx,
                      .build_stage_id = build_stage_id,
              };
            }

            LoweredStream probe_stream;
            RETURN_IF_FAIL(
                LowerNode(probe_plan, ctx, custom_hook, graph, &probe_stream));

            const std::vector<slot_t>& probe_cols =
                join_ctx->spec.build_left ? join_ctx->spec.right_cols
                                          : join_ctx->spec.left_cols;
            AttachJoinDynamicFilter(*prod, probe_cols, probe_stream,
                                    &join_ctx->spec);

            std::vector<Expression> group_key_exprs;
            group_key_exprs.reserve(agg->GroupKeys().size());
            for (const NamedExpression& gk : agg->GroupKeys()) {
              group_key_exprs.push_back(gk.expression);
            }
            const Schema agg_schema = agg->GetSchema();
            auto agg_sink = std::make_shared<OocGroupAggSink>(
                agg->Child()->GetSchema(), std::move(group_key_exprs),
                std::move(agg_owners), agg_schema, agg->StrategyName());
            agg_sink->SetExplainHeader(agg->ToString());
            if (agg->Having()) {
              agg_sink->SetHavingPredicate(agg->Having());
            }

            std::vector<std::shared_ptr<PipelineOperator>> post_join_ops;
            post_join_ops.reserve(rev_post_ops.size());
            for (size_t i = rev_post_ops.size(); i > 0; --i) {
              post_join_ops.push_back(std::move(rev_post_ops[i - 1]));
            }
            if (!::tinylamb::platform::EnvTruthy(
                    "TINYLAMB_DISABLE_FUSED_FILTER_AGG") &&
                !post_join_ops.empty()) {
              if (const auto* filter_op =
                      dynamic_cast<const FilterOp*>(post_join_ops.back().get());
                  filter_op != nullptr && filter_op->Predicate() != nullptr &&
                  !relational_detail::ContainsQuery(filter_op->Predicate())) {
                const Schema& f_schema = filter_op->InputSchema();
                const Schema& child_schema = agg->Child()->GetSchema();
                bool schema_matches =
                    (f_schema.ColumnCount() == child_schema.ColumnCount());
                for (size_t i = 0; schema_matches && i < f_schema.ColumnCount();
                     ++i) {
                  if (f_schema.GetColumn(i).Name() !=
                      child_schema.GetColumn(i).Name()) {
                    schema_matches = false;
                  }
                }
                if (schema_matches) {
                  agg_sink->SetInputFilter(filter_op->Predicate());
                  post_join_ops.pop_back();
                }
              }
            }

            auto fused_sink = std::make_shared<OocFusedHashProbeAggSink>(
                std::move(join_ctx), std::move(post_join_ops),
                std::move(agg_sink), "FusedHashProbeAgg");
            *out = std::move(probe_stream);
            RETURN_IF_FAIL(BreakWithSink(graph, out, std::move(fused_sink),
                                         "FusedHashProbeAgg", agg_schema));

            if (!agg->GroupKeys().empty() &&
                agg->Strategy() != AggregationStrategy::kHash) {
              std::vector<OocSortSink::KeySpec> order_keys;
              order_keys.reserve(agg->GroupKeys().size());
              for (size_t i = 0; i < agg->GroupKeys().size(); ++i) {
                order_keys.push_back(OocSortSink::KeySpec{
                    .expression =
                        ColumnValueExp(agg_schema.GetColumn(i).Name()),
                    .ascending = true,
                    .nulls_first = true,
                    .collation = Collation::kNone,
                    .column_slot = i,
                });
              }
              auto sort_sink = std::make_shared<OocSortSink>(
                  std::move(order_keys), agg_schema, std::nullopt, 0,
                  "AggregateOrder");
              RETURN_IF_FAIL(BreakWithSink(graph, out, std::move(sort_sink),
                                           "AggregateOrder", agg_schema));
            }
            out->schema = agg_schema;
            return Status::kSuccess;
          }
        }
      }

      RETURN_IF_FAIL(LowerNode(agg->Child(), ctx, custom_hook, graph, out));
      if (auto* ptss =
              dynamic_cast<ParallelTableScanSource*>(out->source.get())) {
        if (AreOperatorsRescannable(out->operators)) {
          ptss->SetCapturePositions(false);
        }
      }
      if (auto fused_stage =
              TryFuseFilterStageAggregate(*agg, agg_owners, out)) {
        return BreakWithSink(graph, out, std::move(fused_stage),
                             "FusedFilterAgg", agg->GetSchema());
      }
      if (agg->GroupKeys().empty() && agg->Aggregates().size() == 1 &&
          agg->Child()->GetSchema().ColumnCount() == 1 &&
          out->operators.empty()) {
        const auto& ae =
            agg->Aggregates()[0].expression->AsAggregateExpression();
        if (ae.GetType() == AggregationType::kCount && ae.Distinct() &&
            ae.Child() && ae.Child()->Type() == TypeTag::kColumnValue &&
            agg->Child()->GetSchema().Offset(
                ae.Child()->AsColumnValue().GetColumnName()) == 0) {
          if (auto* ses =
                  dynamic_cast<StreamingExecutorSource*>(out->source.get())) {
            if (auto* covering =
                    dynamic_cast<IndexOnlyScan*>(ses->Underlying().get())) {
              if (covering->TryEnableKeyDeduplication()) {
                ses->DisableReset();
              }
            }
          }
        }
      }
      std::vector<Expression> group_key_exprs;
      group_key_exprs.reserve(agg->GroupKeys().size());
      for (const NamedExpression& gk : agg->GroupKeys()) {
        group_key_exprs.push_back(gk.expression);
      }

      const Schema agg_schema = agg->GetSchema();
      if (!group_key_exprs.empty() &&
          agg->Strategy() == AggregationStrategy::kStream &&
          agg->Child() != nullptr &&
          CanStreamCombineAggregates(agg_owners, agg->Child()->GetSchema())) {
        std::vector<bool> asc(group_key_exprs.size(), true);
        std::vector<std::optional<bool>> nulls_first(group_key_exprs.size(),
                                                     true);
        const Collation agg_coll = agg->OrderCollation();
        const Collation child_coll = agg->Child()->OrderCollation();
        const bool coll_ok = (agg_coll == Collation::kCaseInsensitive)
                                 ? (child_coll == Collation::kCaseInsensitive)
                                 : (child_coll != Collation::kCaseInsensitive);
        if (coll_ok &&
            agg->Child()->IsOrderedBy(group_key_exprs, asc, nulls_first)) {
          out->source = std::make_shared<OocStreamGroupAggSource>(
              std::move(out->source), std::move(out->operators),
              agg->Child()->GetSchema(), std::move(group_key_exprs),
              std::move(agg_owners), agg->Having(), agg_schema,
              agg->StrategyName(), agg->ToString(),
              /*require_ordered_input=*/true);
          out->operators.clear();
          out->schema = agg_schema;
          out->scan_origin.reset();
          return Status::kSuccess;
        }
      }

      auto sink = std::make_shared<OocGroupAggSink>(
          agg->Child()->GetSchema(), group_key_exprs, std::move(agg_owners),
          agg_schema, agg->StrategyName());
      sink->SetExplainHeader(agg->ToString());
      if (agg->Having()) {
        sink->SetHavingPredicate(agg->Having());
      }
      if (!::tinylamb::platform::EnvTruthy(
              "TINYLAMB_DISABLE_FUSED_FILTER_AGG") &&
          !out->operators.empty()) {
        if (const auto* filter_op =
                dynamic_cast<const FilterOp*>(out->operators.back().get());
            filter_op != nullptr && filter_op->Predicate() != nullptr &&
            !relational_detail::ContainsQuery(filter_op->Predicate())) {
          const Schema& f_schema = filter_op->InputSchema();
          const Schema& child_schema = agg->Child()->GetSchema();
          bool schema_matches =
              (f_schema.ColumnCount() == child_schema.ColumnCount());
          for (size_t i = 0; schema_matches && i < f_schema.ColumnCount();
               ++i) {
            if (f_schema.GetColumn(i).Name() !=
                child_schema.GetColumn(i).Name()) {
              schema_matches = false;
            }
          }
          if (schema_matches) {
            sink->SetInputFilter(filter_op->Predicate());
            out->operators.pop_back();
          }
        }
      }
      RETURN_IF_FAIL(BreakWithSink(graph, out, std::move(sink),
                                   agg->StrategyName(), agg_schema));

      // `SortAggregatePlan` and `StreamAggregatePlan` promise output ordered
      // by `GroupKeys()` ascending NULLs-first when `GroupKeys()` is non-empty.
      // Preserve that contract cleanly with an OOC sort pass so downstream
      // parents relying on `IsOrderedBy()` keep sorted rows.
      if (!agg->GroupKeys().empty() &&
          agg->Strategy() != AggregationStrategy::kHash) {
        std::vector<OocSortSink::KeySpec> order_keys;
        order_keys.reserve(agg->GroupKeys().size());
        for (size_t i = 0; i < agg->GroupKeys().size(); ++i) {
          order_keys.push_back(OocSortSink::KeySpec{
              .expression = ColumnValueExp(agg_schema.GetColumn(i).Name()),
              .ascending = true,
              .nulls_first = true,
              .collation =
                  Collation::kNone,  // group keys use the default binary order
              // Slot-based resolution: aggregate output names can collide
              // with group-key names, so never re-resolve by name here.
              .column_slot = i,
          });
        }
        auto sort_sink =
            std::make_shared<OocSortSink>(std::move(order_keys), agg_schema,
                                          std::nullopt, 0, "AggregateOrder");
        RETURN_IF_FAIL(BreakWithSink(graph, out, std::move(sort_sink),
                                     "AggregateOrder", agg_schema));
      }

      out->schema = agg_schema;
      return Status::kSuccess;
    }
    if (!agg->GroupKeys().empty()) {
      return StatusError(StatusCode::kNotImplemented,
                         "Unsupported grouped aggregate expression shape");
    }
  }

  // 11. Equi Hash Join (`ProductPlan` with non-empty join keys and non-lookup
  //     right plan). Cross/BNL are lowered to OOC sinks; lookup stays on its
  //     dedicated executor.
  if (base->NodeKind() == PlanKind::kProduct) {
    const auto* prod = static_cast<const ProductPlan*>(base);
    std::vector<slot_t> left_slots;
    std::vector<slot_t> right_slots;
    const bool is_equi_hash =
        prod->Right() != nullptr && !prod->Lookup().has_value() &&
        prod->Kind() != JoinKind::kSingle && prod->Kind() != JoinKind::kMark &&
        !prod->LeftKeys().empty() && !prod->RightKeys().empty() &&
        ResolveKeyOffsets(prod->Left()->GetSchema(), prod->LeftKeys(),
                          &left_slots) &&
        ResolveKeyOffsets(prod->Right()->GetSchema(), prod->RightKeys(),
                          &right_slots);
    if (is_equi_hash) {
      OocHashJoinSpec spec;
      spec.left_cols = std::move(left_slots);
      spec.right_cols = std::move(right_slots);
      spec.left_schema = prod->Left()->GetSchema();
      spec.right_schema = prod->Right()->GetSchema();
      spec.kind = prod->Kind();
      spec.key_null_safe = prod->KeyNullSafe();
      spec.semi_reduction = prod->PrefersSemiReduction();
      if (spec.semi_reduction) {
        spec.semi_reduction_max_domain_keys =
            PipelineLowering::SemiReductionMaxDomainKeysForTest();
      }
      const bool any_null_safe =
          std::ranges::any_of(spec.key_null_safe, [](bool s) { return s; });
      spec.dynamic_filter = prod->PrefersDynamicFilter() &&
                            spec.kind == JoinKind::kInner && !any_null_safe &&
                            !spec.left_cols.empty() &&
                            spec.left_cols.size() == spec.right_cols.size();
      if (prod->ResidualNote() && (spec.kind == JoinKind::kLeftOuter ||
                                   spec.kind == JoinKind::kRightOuter ||
                                   spec.kind == JoinKind::kFullOuter ||
                                   spec.kind == JoinKind::kInner)) {
        spec.residual_predicate = prod->ResidualNote();
        spec.residual_schema = spec.left_schema + spec.right_schema;
      }

      spec.build_left = prod->BuildLeft();

      const Plan& build_plan = spec.build_left ? prod->Left() : prod->Right();
      const Plan& probe_plan = spec.build_left ? prod->Right() : prod->Left();
      spec.estimated_build_bytes =
          EstimateStreamMemoryBytes(build_plan, /*extra_per_row=*/32);
      spec.estimated_probe_rows =
          std::max<size_t>(1, probe_plan ? probe_plan->EmitRowCount() : 1);

      const bool use_semi_reduction =
          spec.semi_reduction &&
          (spec.kind == JoinKind::kSemi || spec.kind == JoinKind::kAnti ||
           spec.kind == JoinKind::kNullAwareAnti);
      const bool build_left = spec.build_left;

      LoweredStream build_stream;
      RETURN_IF_FAIL(
          LowerNode(build_plan, ctx, custom_hook, graph, &build_stream));

      auto join_ctx = std::make_shared<OocHashJoinContext>(std::move(spec));
      join_ctx->build_source_weak = build_stream.source;
      join_ctx->SetBuildOpsExplain(build_stream.operators);

      auto make_build_sink = [&]() {
        return std::make_shared<OocHashBuildSink>(
            join_ctx,
            join_ctx->spec.build_left ? "HashBuildLeft" : "HashBuild");
      };
      if (!use_semi_reduction) {
        // Schedule outer HashBuild BEFORE lowering `probe_plan` so that in a
        // 3+ table join chain the outer build finishes and publishes its
        // dynamic filter BEFORE any inner HashBuild inside `probe_plan` starts
        // scanning its own leaf source.
        auto build_sink = make_build_sink();
        const size_t build_stage_id = graph->stages.size();
        graph->stages.push_back(PipelineStage{
            .id = build_stage_id,
            .name = build_sink->Describe(),
            .source = std::move(build_stream.source),
            .operators = std::move(build_stream.operators),
            .sink = std::move(build_sink),
            .output_binding = nullptr,
        });
        if (g_rpt_tracker != nullptr &&
            !g_rpt_tracker->recording_transfer_scan) {
          g_rpt_tracker->join_builds[prod] =
              RptLoweringTracker::JoinBuildRecord{
                  .join_ctx = join_ctx,
                  .build_stage_id = build_stage_id,
          };
        }
      }

      LoweredStream probe_stream;
      RETURN_IF_FAIL(
          LowerNode(probe_plan, ctx, custom_hook, graph, &probe_stream));

      const std::vector<slot_t>& probe_cols = join_ctx->spec.build_left
                                                  ? join_ctx->spec.right_cols
                                                  : join_ctx->spec.left_cols;
      AttachJoinDynamicFilter(*prod, probe_cols, probe_stream, &join_ctx->spec);

      if (use_semi_reduction) {
        join_ctx->probe_source_weak = probe_stream.source;
        join_ctx->SetProbeOpsExplain(probe_stream.operators);
        const bool can_rescan_probe =
            probe_stream.source != nullptr && probe_stream.source->CanReset() &&
            AreOperatorsRescannable(probe_stream.operators);
        join_ctx->semi_probe_rescan = can_rescan_probe;
        auto semi_sink = std::make_shared<OocSemiProbeIntakeSink>(
            join_ctx, "SemiProbeIntake");
        const size_t semi_stage_id = graph->stages.size();
        if (can_rescan_probe) {
          graph->stages.push_back(PipelineStage{
              .id = semi_stage_id,
              .name = semi_sink->Describe(),
              .source = probe_stream.source,
              .operators = probe_stream.operators,
              .sink = std::move(semi_sink),
              .output_binding = nullptr,
          });
        } else {
          graph->stages.push_back(PipelineStage{
              .id = semi_stage_id,
              .name = semi_sink->Describe(),
              .source = std::move(probe_stream.source),
              .operators = std::move(probe_stream.operators),
              .sink = std::move(semi_sink),
              .output_binding = nullptr,
          });
        }
        auto build_sink = make_build_sink();
        const size_t build_stage_id = graph->stages.size();
        graph->stages.push_back(PipelineStage{
            .id = build_stage_id,
            .name = build_sink->Describe(),
            .source = std::move(build_stream.source),
            .operators = std::move(build_stream.operators),
            .sink = std::move(build_sink),
            .output_binding = nullptr,
        });
      }

      if (use_semi_reduction && !join_ctx->semi_probe_rescan) {
        out->source = std::make_shared<OocAdaptiveHashProbeSource>(
            std::move(join_ctx), nullptr,
            std::vector<std::shared_ptr<PipelineOperator>>{}, "HashJoin");
      } else {
        out->source = std::make_shared<OocAdaptiveHashProbeSource>(
            std::move(join_ctx), std::move(probe_stream.source),
            std::move(probe_stream.operators), "HashJoin");
      }
      out->operators.clear();
      out->schema = prod->GetSchema();
      out->scan_origin.reset();
      // Propagate per-column leaf origins through INNER/SEMI hash joins
      // (without semi-reduction) so downstream joins in a 3+ table chain can
      // push dynamic filters down to either the inner-probe OR inner-build
      // leaf scan (safe because outer HashBuild is scheduled before inner
      // HashBuild). Outer/anti joins intentionally do NOT propagate origins.
      if (!use_semi_reduction &&
          (prod->Kind() == JoinKind::kInner ||
           (prod->Kind() == JoinKind::kSemi && !build_left))) {
        LoweredStream::ScanOrigin next_origin;
        next_origin.output_to_leaf_idx.assign(out->schema.ColumnCount(), 0U);
        next_origin.output_to_leaf_col.assign(out->schema.ColumnCount(),
                                              ColumnName{});
        auto merge_side = [&](const std::optional<LoweredStream::ScanOrigin>& s,
                              size_t col_offset) {
          if (!s.has_value()) {
            return;
          }
          const size_t leaf_base = next_origin.leaves.size();
          for (const auto& lr : s->leaves) {
            next_origin.leaves.push_back(lr);
          }
          for (size_t i = 0; i < s->output_to_leaf_col.size(); ++i) {
            const size_t dst = col_offset + i;
            if (dst < next_origin.output_to_leaf_col.size() &&
                i < s->output_to_leaf_idx.size() &&
                !s->output_to_leaf_col[i].name.empty()) {
              next_origin.output_to_leaf_idx[dst] =
                  leaf_base + s->output_to_leaf_idx[i];
              next_origin.output_to_leaf_col[dst] = s->output_to_leaf_col[i];
            }
          }
        };
        const size_t probe_offset =
            build_left ? prod->Left()->GetSchema().ColumnCount() : 0;
        const size_t build_offset =
            build_left ? 0 : prod->Left()->GetSchema().ColumnCount();
        merge_side(probe_stream.scan_origin, probe_offset);
        if (prod->Kind() == JoinKind::kInner) {
          merge_side(build_stream.scan_origin, build_offset);
        }
        if (!next_origin.leaves.empty()) {
          out->scan_origin = std::move(next_origin);
        }
      }
      return Status::kSuccess;
    }

    // 11b. Non-equi / Cross Join / Block Nested Loop (`ProductPlan` with empty
    // join keys and no lookup seek), plus keyed `kSingle`/`kMark` via residual.
    const bool empty_key_cross =
        prod->Right() != nullptr && !prod->Lookup().has_value() &&
        prod->LeftKeys().empty() && prod->RightKeys().empty();
    const bool keyed_single_or_mark =
        prod->Right() != nullptr && !prod->Lookup().has_value() &&
        (prod->Kind() == JoinKind::kSingle ||
         prod->Kind() == JoinKind::kMark) &&
        !prod->LeftKeys().empty() && !prod->RightKeys().empty();
    if (empty_key_cross || keyed_single_or_mark) {
      if (prod->Kind() == JoinKind::kNullAwareAnti && empty_key_cross) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Cross/BNL join does not support NullAwareAnti");
      }
      LoweredStream left_stream;
      RETURN_IF_FAIL(
          LowerNode(prod->Left(), ctx, custom_hook, graph, &left_stream));
      LoweredStream right_stream;
      RETURN_IF_FAIL(
          LowerNode(prod->Right(), ctx, custom_hook, graph, &right_stream));

      auto cross_ctx = std::make_shared<OocCrossJoinContext>();
      cross_ctx->kind = prod->Kind();
      cross_ctx->left_width = prod->Left()->GetSchema().ColumnCount();
      cross_ctx->right_width = prod->Right()->GetSchema().ColumnCount();
      cross_ctx->left_schema = prod->Left()->GetSchema();
      cross_ctx->right_schema = prod->Right()->GetSchema();
      cross_ctx->combined_schema =
          cross_ctx->left_schema + cross_ctx->right_schema;
      cross_ctx->output_schema = prod->GetSchema();
      Expression combined_residual = prod->ResidualNote();
      if (keyed_single_or_mark) {
        if (prod->LeftKeys().size() != prod->RightKeys().size()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "Mismatched ProductPlan join key count");
        }
        for (size_t i = 0; i < prod->LeftKeys().size(); ++i) {
          const bool null_safe =
              i < prod->KeyNullSafe().size() && prod->KeyNullSafe()[i];
          const Expression eq = BinaryExpressionExp(
              ColumnValueExp(prod->LeftKeys()[i]),
              null_safe ? BinaryOperation::kIsNotDistinctFrom
                        : BinaryOperation::kEquals,
              ColumnValueExp(prod->RightKeys()[i]));
          combined_residual =
              combined_residual ? BinaryExpressionExp(eq, BinaryOperation::kAnd,
                                                      combined_residual)
                                : eq;
        }
      }
      cross_ctx->residual = std::move(combined_residual);
      cross_ctx->residual_conjuncts = SplitConjuncts(cross_ctx->residual);
      cross_ctx->prefer_bnl = prod->PrefersBatchNestedLoop() ||
                              cross_ctx->residual != nullptr ||
                              cross_ctx->kind != JoinKind::kInner;
      cross_ctx->SetRightExplain(right_stream.source, right_stream.operators);

      OocSetOpInputStream left_input{
          .source = std::move(left_stream.source),
          .operators = std::move(left_stream.operators),
          .schema = std::move(left_stream.schema),
      };
      if (prod->Kind() == JoinKind::kRightOuter ||
          prod->Kind() == JoinKind::kFullOuter) {
        auto build_sink = std::make_shared<OocCrossJoinBuildSink>(cross_ctx);
        const size_t build_stage_id = graph->stages.size();
        graph->stages.push_back(PipelineStage{
            .id = build_stage_id,
            .name = build_sink->Describe(),
            .source = std::move(right_stream.source),
            .operators = std::move(right_stream.operators),
            .sink = std::move(build_sink),
            .output_binding = nullptr,
        });
        out->source = std::make_shared<OocCrossJoinProbeSource>(
            std::move(cross_ctx), std::move(left_input));
      } else {
        OocSetOpInputStream right_input{
            .source = std::move(right_stream.source),
            .operators = std::move(right_stream.operators),
            .schema = std::move(right_stream.schema),
        };
        out->source = std::make_shared<OocLazyCrossJoinSource>(
            std::move(cross_ctx), std::move(left_input),
            std::move(right_input));
      }
      out->operators.clear();
      out->schema = prod->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }

    // 11c. Index Nested Loop / Lookup (`ProductPlan` with `Lookup()`),
    // or full-scan hash/cross fallback over `RightTable()`.
    if (prod->RightTable() != nullptr) {
      std::vector<slot_t> lkeys;
      std::vector<slot_t> rkeys;
      const bool ok_keys = ResolveKeyOffsets(prod->Left()->GetSchema(),
                                             prod->LeftKeys(), &lkeys) &&
                           ResolveKeyOffsets(prod->RightTable()->GetSchema(),
                                             prod->RightKeys(), &rkeys);
      const bool any_null_safe =
          std::ranges::any_of(prod->KeyNullSafe(), [](bool s) { return s; });
      if (prod->RightIndex() != nullptr && ok_keys &&
          !ctx.txn_.IndexKeysMayBeStale(prod->RightIndex()->Root()) &&
          !any_null_safe && prod->Lookup().has_value()) {
        // Resolve lookup probe offsets BEFORE lowering prod->Left() so a failed
        // lookup resolution does not leave orphaned stages in `graph->stages`
        // before falling through to the hash-join fallback (PIPE-10).
        const LookupSeek seek = *prod->Lookup();
        std::vector<slot_t> probe_left;
        std::vector<slot_t> probe_right;
        if (ResolveKeyOffsets(prod->Left()->GetSchema(), seek.left_columns,
                              &probe_left) &&
            ResolveKeyOffsets(prod->RightTable()->GetSchema(),
                              seek.right_columns, &probe_right)) {
          LoweredStream left_stream;
          RETURN_IF_FAIL(
              LowerNode(prod->Left(), ctx, custom_hook, graph, &left_stream));
          std::optional<slot_t> second_range_col;
          if (seek.second_range_left_column.has_value()) {
            const int off = prod->Left()->GetSchema().Offset(
                *seek.second_range_left_column);
            if (off >= 0) {
              second_range_col = static_cast<slot_t>(off);
            }
          }
          auto lsrc = std::move(left_stream.source);
          auto lops = std::move(left_stream.operators);
          const Table* rtbl = prod->RightTable();
          const Index* ridx = prod->RightIndex();
          const std::string right_table_name(rtbl->GetSchema().Name());
          const std::string right_index_name =
              ridx != nullptr ? ridx->sc_.name_ : std::string();
          auto explain_lsrc = lsrc;
          auto explain_lops = lops;
          out->source = std::make_shared<LazyAdaptedPipelineSource>(
              [lsrc = std::move(lsrc), lops = std::move(lops),
               lkeys = std::move(lkeys), rkeys = std::move(rkeys),
               kind = prod->Kind(), key_null_safe = prod->KeyNullSafe(),
               residual = prod->ResidualNote(),
               left_schema = prod->Left()->GetSchema(),
               probe_left = std::move(probe_left), rtbl, ridx,
               probe_right = std::move(probe_right),
               range_pos = seek.range_position, range_op = seek.range_operation,
               second_range_col, second_op = seek.second_range_operation](
                  PipelineContext* pctx) -> StatusOr<Executor> {
                auto guard =
                    pctx->txn->txn_.AcquireIndexReadGuard(ridx->Root());
                if (!guard.HoldsLock() ||
                    pctx->txn->txn_.IndexKeysMayBeStale(ridx->Root())) {
                  guard = TransactionManager::IndexReadGuard{};
                  OocHashJoinSpec spec;
                  spec.left_cols = lkeys;
                  spec.right_cols = rkeys;
                  spec.left_schema = left_schema;
                  spec.right_schema = rtbl->GetSchema();
                  spec.kind = kind;
                  spec.key_null_safe = key_null_safe;
                  spec.residual_predicate = residual;
                  spec.residual_schema = left_schema + rtbl->GetSchema();
                  spec.build_left = false;
                  auto join_ctx =
                      std::make_shared<OocHashJoinContext>(std::move(spec));
                  auto build_sink =
                      std::make_shared<OocHashBuildSink>(join_ctx, "HashBuild");
                  RETURN_IF_FAIL(build_sink->Init(pctx, 1));
                  auto full_right =
                      std::make_shared<FullScan>(pctx->txn->txn_, *rtbl);
                  DataChunk build_chunk(rtbl->GetSchema(), kDefaultVectorSize);
                  while (full_right->NextBatch(&build_chunk,
                                               kDefaultVectorSize) > 0) {
                    RETURN_IF_FAIL(build_sink->Consume(pctx, 0, build_chunk));
                    build_chunk.Reset();
                  }
                  if (const Status st = full_right->GetStatus(); !st.ok()) {
                    return st;
                  }
                  RETURN_IF_FAIL(build_sink->Finalize(pctx).GetStatus());
                  auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
                      std::move(join_ctx), lsrc, lops, "HashJoin");
                  return Executor(std::make_shared<PipelineStreamExecutor>(
                      pctx, std::move(probe_src),
                      std::vector<std::shared_ptr<PipelineOperator>>{},
                      "LookupHashFallback"));
                }
                Executor left_exec = std::make_shared<PipelineStreamExecutor>(
                    pctx, lsrc, lops, "PipelineLeft");
                return Executor(std::make_shared<LookupJoin>(
                    pctx->txn->txn_, std::move(left_exec), probe_left, *rtbl,
                    *ridx, probe_right, range_pos, range_op, second_range_col,
                    second_op, std::move(guard)));
              },
              "LookupJoin",
              [right_table_name, right_index_name,
               explain_lsrc = std::move(explain_lsrc),
               explain_lops = std::move(explain_lops)](std::ostream& os,
                                                       int indent) {
                const std::string pad(static_cast<size_t>(std::max(0, indent)),
                                      ' ');
                os << pad << "LookupJoin: right=" << right_table_name;
                if (!right_index_name.empty()) {
                  os << " index=" << right_index_name;
                }
                os << "\n";
                int cur = indent + 2;
                for (size_t i = explain_lops.size(); i > 0; --i) {
                  explain_lops[i - 1]->DumpExplain(os, cur);
                  cur += 2;
                }
                if (explain_lsrc != nullptr) {
                  explain_lsrc->DumpExplain(os, cur);
                }
              });
          out->operators.clear();
          out->schema = prod->GetSchema();
          out->scan_origin.reset();
          return Status::kSuccess;
        }
      }
      if (ok_keys && !lkeys.empty()) {
        // Fallback for stale/null-safe/degenerate Lookup: OOC Hash Join over
        // FullScan(RightTable).
        OocHashJoinSpec spec;
        spec.left_cols = std::move(lkeys);
        spec.right_cols = std::move(rkeys);
        spec.left_schema = prod->Left()->GetSchema();
        spec.right_schema = prod->RightTable()->GetSchema();
        spec.kind = prod->Kind();
        spec.key_null_safe = prod->KeyNullSafe();
        spec.residual_predicate = prod->ResidualNote();
        spec.residual_schema = spec.left_schema + spec.right_schema;
        spec.build_left = false;
        spec.estimated_probe_rows = std::max<size_t>(
            1, prod->Left() ? prod->Left()->EmitRowCount() : 1);
        LoweredStream probe_stream;
        RETURN_IF_FAIL(
            LowerNode(prod->Left(), ctx, custom_hook, graph, &probe_stream));
        Executor full_right =
            std::make_shared<FullScan>(ctx.txn_, *prod->RightTable());
        auto build_src = std::make_shared<StreamingExecutorSource>(
            std::move(full_right), "FullScan");
        auto join_ctx = std::make_shared<OocHashJoinContext>(std::move(spec));
        auto build_sink =
            std::make_shared<OocHashBuildSink>(join_ctx, "HashBuild");
        const size_t bsid = graph->stages.size();
        graph->stages.push_back(PipelineStage{
            .id = bsid,
            .name = build_sink->Describe(),
            .source = std::move(build_src),
            .operators = {},
            .sink = std::move(build_sink),
            .output_binding = nullptr,
        });
        out->source = std::make_shared<OocAdaptiveHashProbeSource>(
            std::move(join_ctx), std::move(probe_stream.source),
            std::move(probe_stream.operators), "HashJoin");
        out->operators.clear();
        out->schema = prod->GetSchema();
        out->scan_origin.reset();
        return Status::kSuccess;
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "Unresolved ProductPlan right-table join keys");
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "Unsupported ProductPlan join shape");
  }

  // 12. Window functions (`WindowPlan`).
  if (base->NodeKind() == PlanKind::kWindow) {
    const auto* win = static_cast<const WindowPlan*>(base);
    RETURN_IF_FAIL(LowerNode(win->GetSource(), ctx, custom_hook, graph, out));
    const bool preserve_order =
        !win->SpillCapable() && ChildHasAnyOrder(win->GetSource());
    bool input_partition_ordered = false;
    if (win->CallsShareOnePartitionKey() && !win->WindowOutputs().empty()) {
      const Expression& first_expr = win->WindowOutputs()[0].expression;
      if (first_expr && first_expr->Type() == TypeTag::kWindowFunctionExp) {
        const auto& part_by =
            first_expr->AsWindowFunctionCallExpression().partition_by;
        if (!part_by.empty()) {
          input_partition_ordered =
              ChildOrderedOnExpressions(win->GetSource(), part_by);
        }
      }
    }
    auto sink = std::make_shared<OocWindowSink>(
        win->GetSource()->GetSchema(), win->GetSchema(), win->WindowOutputs(),
        preserve_order, win->SpillCapable(), win->Memory().memory_budget_bytes,
        input_partition_ordered);
    return BreakWithSink(graph, out, std::move(sink), "Window",
                         win->GetSchema());
  }

  // 13. IncrementalSort (`IncrementalSortPlan`).
  if (base->NodeKind() == PlanKind::kIncrementalSort) {
    const auto* inc = static_cast<const IncrementalSortPlan*>(base);
    RETURN_IF_FAIL(LowerNode(inc->Child(), ctx, custom_hook, graph, out));
    auto to_specs = [](const std::vector<SortKey>& keys) {
      std::vector<OocSortSink::KeySpec> specs;
      specs.reserve(keys.size());
      for (const SortKey& k : keys) {
        specs.push_back(OocSortSink::KeySpec{
            .expression = k.expression,
            .ascending = k.ascending,
            .nulls_first = k.nulls_first,
            .collation = k.collation,
        });
      }
      return specs;
    };
    out->source = std::make_shared<IncrementalSortSource>(
        std::move(out->source), std::move(out->operators), inc->GetSchema(),
        to_specs(inc->PrefixKeys()), to_specs(inc->SuffixKeys()));
    out->operators.clear();
    out->schema = inc->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  // 14. SetOperation (`SetOperationPlan`).
  if (base->NodeKind() == PlanKind::kSetOperation) {
    const auto* setop = static_cast<const SetOperationPlan*>(base);
    const auto& children = setop->Children();
    if (children.empty()) {
      out->source = std::make_shared<RowVectorSource>(std::vector<Row>{},
                                                      "SetOperationEmpty");
      out->operators.clear();
      out->schema = setop->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    if (setop->Operation() == SetOperationKind::kUnionAll) {
      std::vector<OocSetOpInputStream> streams;
      streams.reserve(children.size());
      for (const Plan& child : children) {
        LoweredStream cs;
        RETURN_IF_FAIL(LowerNode(child, ctx, custom_hook, graph, &cs));
        streams.push_back(OocSetOpInputStream{
            .source = std::move(cs.source),
            .operators = std::move(cs.operators),
            .schema = std::move(cs.schema),
        });
      }
      if (setop->OrderKeys().empty()) {
        out->source = std::make_shared<OocConcatSource>(std::move(streams),
                                                        setop->GetSchema());
      } else {
        std::vector<OocSortSink::KeySpec> specs;
        specs.reserve(setop->OrderKeys().size());
        for (const SortKey& k : setop->OrderKeys()) {
          specs.push_back(OocSortSink::KeySpec{
              .expression = k.expression,
              .ascending = k.ascending,
              .nulls_first = k.nulls_first,
              .collation = k.collation,
          });
        }
        out->source = std::make_shared<OocMergeAppendSource>(
            std::move(streams), std::move(specs), setop->GetSchema());
      }
      out->operators.clear();
      out->schema = setop->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    std::vector<Schema> child_schemas;
    child_schemas.reserve(children.size());
    for (const Plan& child : children) {
      child_schemas.push_back(child->GetSchema());
    }
    auto coord = std::make_shared<OocSetOpCoordinator>(
        setop->Operation(), setop->GetSchema(), std::move(child_schemas));
    for (size_t c = 0; c + 1 < children.size(); ++c) {
      LoweredStream cs;
      RETURN_IF_FAIL(LowerNode(children[c], ctx, custom_hook, graph, &cs));
      auto stage_sink = std::make_shared<OocSetOpInputSink>(
          coord, c, /*is_final=*/false, nullptr);
      RETURN_IF_FAIL(BreakWithSink(graph, &cs, std::move(stage_sink),
                                   "SetOperationInput", setop->GetSchema()));
      coord->RegisterExplainSource(cs.source);
    }
    LoweredStream last_cs;
    RETURN_IF_FAIL(
        LowerNode(children.back(), ctx, custom_hook, graph, &last_cs));
    auto final_sink = std::make_shared<OocSetOpInputSink>(
        coord, children.size() - 1, /*is_final=*/true, nullptr);
    RETURN_IF_FAIL(BreakWithSink(graph, &last_cs, std::move(final_sink),
                                 "SetOperation", setop->GetSchema()));
    *out = std::move(last_cs);
    return Status::kSuccess;
  }

  // 15. Multi-Index & Leaf Scans (`IndexSkipScanPlan`, `MinMaxIndexPlan`,
  //     `BitmapScanPlan`, `MultiIndexCoveringScanPlan`).
  if (base->NodeKind() == PlanKind::kIndexSkipScan) {
    const auto* skip = static_cast<const IndexSkipScanPlan*>(base);
    RETURN_IF_FAIL(LowerNode(skip->GetSource(), ctx, custom_hook, graph, out));
    out->source = std::make_shared<IndexSkipScanSource>(
        std::move(out->source), std::move(out->operators), skip->GetSchema());
    out->operators.clear();
    out->schema = skip->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  if (base->NodeKind() == PlanKind::kMinMaxIndex) {
    const auto* mm = static_cast<const MinMaxIndexPlan*>(base);
    RETURN_IF_FAIL(LowerNode(mm->Child(), ctx, custom_hook, graph, out));
    out->source = std::make_shared<MinMaxIndexSource>(
        std::move(out->source), std::move(out->operators), mm->GetSchema(),
        mm->ValueSlot());
    out->operators.clear();
    out->schema = mm->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  if (base->NodeKind() == PlanKind::kBitmapScan) {
    const auto* bms = static_cast<const BitmapScanPlan*>(base);
    if (ContainsParameterSlot(bms->Where())) {
      Executor scan = std::make_shared<FullScan>(ctx.txn_, bms->GetTable());
      out->source = std::make_shared<StreamingExecutorSource>(std::move(scan),
                                                              "FullScan");
      out->operators.clear();
      if (bms->Where()) {
        out->operators.push_back(std::make_shared<FilterOp>(
            bms->Where(), bms->GetTable().GetSchema()));
      }
      out->schema = bms->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    std::vector<OocIndexRange> ranges;
    ranges.reserve(bms->Ranges().size());
    for (const BitmapIndexRange& r : bms->Ranges()) {
      ranges.push_back(OocIndexRange{
          .index = r.index, .begin_key = r.begin_key, .end_key = r.end_key});
    }
    OocScanFallbackFactory fallback_factory =
        [table = &bms->GetTable(), where = bms->Where()](
            PipelineContext* pctx) -> std::shared_ptr<PipelineSource> {
      Executor scan = std::make_shared<FullScan>(pctx->txn->txn_, *table);
      if (where) {
        scan = std::make_shared<Selection>(where, table->GetSchema(),
                                           std::move(scan));
      }
      return std::make_shared<StreamingExecutorSource>(std::move(scan),
                                                       "FullScan");
    };
    out->source = std::make_shared<OocBitmapScanSource>(
        &bms->GetTable(), std::move(ranges),
        bms->Combine() == BitmapCombine::kAnd, bms->Where(), bms->GetSchema(),
        std::move(fallback_factory));
    out->operators.clear();
    out->schema = bms->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  if (base->NodeKind() == PlanKind::kMultiIndexCoveringScan) {
    const auto* mic = static_cast<const MultiIndexCoveringScanPlan*>(base);
    std::vector<BitmapIndexRange> raw_participants = mic->Ranges();
    bool force_fallback = false;
    if (ContainsParameterSlot(mic->Where())) {
      raw_participants.clear();
      for (const BitmapIndexRange& range : mic->Ranges()) {
        ReboundIndexKeys rebound = ReboundIndexKeysFromPredicate(
            mic->Where(), mic->GetTable().GetSchema(), *range.index,
            /*want_points=*/false);
        if (rebound.begin_key.empty() && rebound.end_key.empty()) {
          force_fallback = true;
          break;
        }
        BitmapIndexRange part;
        part.index = range.index;
        part.begin_key = std::move(rebound.begin_key);
        part.end_key = std::move(rebound.end_key);
        raw_participants.push_back(std::move(part));
      }
    }
    std::vector<OocIndexRange> participants;
    participants.reserve(raw_participants.size());
    for (BitmapIndexRange& r : raw_participants) {
      participants.push_back(OocIndexRange{.index = r.index,
                                           .begin_key = std::move(r.begin_key),
                                           .end_key = std::move(r.end_key)});
    }
    OocScanFallbackFactory fallback_factory =
        [table = &mic->GetTable(), where = mic->Where(),
         out_schema = mic->GetSchema()](
            PipelineContext* pctx) -> std::shared_ptr<PipelineSource> {
      Executor scan = std::make_shared<FullScan>(pctx->txn->txn_, *table);
      if (where) {
        scan = std::make_shared<Selection>(where, table->GetSchema(),
                                           std::move(scan));
      }
      std::vector<NamedExpression> columns;
      columns.reserve(out_schema.ColumnCount());
      for (size_t i = 0; i < out_schema.ColumnCount(); ++i) {
        columns.emplace_back(out_schema.GetColumn(i).Name());
      }
      bool same_layout = columns.size() == table->GetSchema().ColumnCount();
      for (size_t i = 0; same_layout && i < columns.size(); ++i) {
        same_layout = columns[i].expression->Type() == TypeTag::kColumnValue &&
                      columns[i].expression->AsColumnValue().GetColumnName() ==
                          table->GetSchema().GetColumn(i).Name();
      }
      if (!same_layout) {
        scan = std::make_shared<Projection>(
            std::move(columns), table->GetSchema(), std::move(scan));
      }
      return std::make_shared<StreamingExecutorSource>(std::move(scan),
                                                       "FullScan");
    };
    out->source = std::make_shared<OocMultiIndexCoveringSource>(
        &mic->GetTable(), std::move(participants), mic->Where(),
        mic->CoveredSlots(), mic->GetSchema(), force_fallback,
        std::move(fallback_factory));
    out->operators.clear();
    out->schema = mic->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  // 16. MergeJoin (`MergeJoinPlan`).
  if (base->NodeKind() == PlanKind::kMergeJoin) {
    const auto* mj = static_cast<const MergeJoinPlan*>(base);
    std::vector<slot_t> lcols;
    std::vector<slot_t> rcols;
    if (ResolveKeyOffsets(mj->Left()->GetSchema(), mj->LeftKeys(), &lcols) &&
        ResolveKeyOffsets(mj->Right()->GetSchema(), mj->RightKeys(), &rcols)) {
      LoweredStream lstream;
      RETURN_IF_FAIL(LowerNode(mj->Left(), ctx, custom_hook, graph, &lstream));
      LoweredStream rstream;
      RETURN_IF_FAIL(LowerNode(mj->Right(), ctx, custom_hook, graph, &rstream));
      Schema residual_schema =
          mj->Residual() ? mj->Left()->GetSchema() + mj->Right()->GetSchema()
                         : Schema();
      OocSetOpInputStream l_in{.source = std::move(lstream.source),
                               .operators = std::move(lstream.operators),
                               .schema = std::move(lstream.schema)};
      OocSetOpInputStream r_in{.source = std::move(rstream.source),
                               .operators = std::move(rstream.operators),
                               .schema = std::move(rstream.schema)};
      out->source = std::make_shared<OocMergeJoinSource>(
          std::move(l_in), std::move(r_in), std::move(lcols), std::move(rcols),
          mj->Kind(), mj->Left()->GetSchema().ColumnCount(),
          mj->Right()->GetSchema().ColumnCount(), mj->Residual(),
          std::move(residual_schema), mj->GetSchema());
      out->operators.clear();
      out->schema = mj->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "Unresolved MergeJoin keys");
  }

  // 17. BandJoin (`BandJoinPlan`).
  if (base->NodeKind() == PlanKind::kBandJoin) {
    const auto* bj = static_cast<const BandJoinPlan*>(base);
    std::vector<slot_t> lcols;
    std::vector<slot_t> rcols;
    if (ResolveKeyOffsets(bj->Left()->GetSchema(), bj->LeftKeys(), &lcols) &&
        ResolveKeyOffsets(bj->Right()->GetSchema(), bj->RightKeys(), &rcols) &&
        lcols.size() == 1 && rcols.size() == 1) {
      LoweredStream lstream;
      RETURN_IF_FAIL(LowerNode(bj->Left(), ctx, custom_hook, graph, &lstream));
      LoweredStream rstream;
      RETURN_IF_FAIL(LowerNode(bj->Right(), ctx, custom_hook, graph, &rstream));
      const Schema combined =
          bj->Left()->GetSchema() + bj->Right()->GetSchema();
      OocSetOpInputStream l_in{.source = std::move(lstream.source),
                               .operators = std::move(lstream.operators),
                               .schema = std::move(lstream.schema)};
      OocSetOpInputStream r_in{.source = std::move(rstream.source),
                               .operators = std::move(rstream.operators),
                               .schema = std::move(rstream.schema)};
      out->source = std::make_shared<OocBandJoinSource>(
          std::move(l_in), std::move(r_in), lcols.front(), rcols.front(),
          bj->Comparison(), bj->Predicate(), combined, bj->Kind(),
          bj->Left()->GetSchema().ColumnCount(),
          bj->Right()->GetSchema().ColumnCount(), bj->GetSchema());
      out->operators.clear();
      out->schema = bj->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    return StatusError(StatusCode::kInvalidArgument, "Invalid BandJoin keys");
  }

  // 18. RecursiveCTE (`RecursiveCtePlan`).
  if (base->NodeKind() == PlanKind::kRecursiveCte) {
    const auto* rec = static_cast<const RecursiveCtePlan*>(base);
    out->source = std::make_shared<OocRecursiveCteSource>(
        rec->CteName(), rec->Body(), rec->DepthSpec(), rec->GetSchema());
    out->operators.clear();
    out->schema = rec->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  // 19. Correlated Apply / Lateral Join (`ApplyPlan`).
  if (base->NodeKind() == PlanKind::kApply) {
    const auto* app = static_cast<const ApplyPlan*>(base);
    LoweredStream outer_stream;
    if (app->Child() != nullptr) {
      RETURN_IF_FAIL(
          LowerNode(app->Child(), ctx, custom_hook, graph, &outer_stream));
    } else {
      Executor single_row =
          std::make_shared<ValuesExecutor>(std::vector<Row>{Row({})});
      outer_stream.source = std::make_shared<StreamingExecutorSource>(
          std::move(single_row), "Values");
      outer_stream.schema = Schema();
    }
    OocSetOpInputStream outer_in{
        .source = std::move(outer_stream.source),
        .operators = std::move(outer_stream.operators),
        .schema = app->Child() ? app->Child()->GetSchema() : Schema(),
    };
    std::optional<OocSetOpInputStream> inner_in;
    if (app->InnerChild() != nullptr && app->InnerQuery() == nullptr) {
      LoweredStream inner_stream;
      RETURN_IF_FAIL(
          LowerNode(app->InnerChild(), ctx, custom_hook, graph, &inner_stream));
      inner_in = OocSetOpInputStream{
          .source = std::move(inner_stream.source),
          .operators = std::move(inner_stream.operators),
          .schema = app->InnerChild()->GetSchema(),
      };
    }
    out->source = std::make_shared<OocApplySource>(
        std::move(outer_in), std::move(inner_in),
        app->Child() ? app->Child()->GetSchema() : Schema(), app->InnerQuery(),
        app->Alias(), app->Predicate(), app->Kind(), app->GetSchema());
    out->operators.clear();
    out->schema = app->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  // 20. LateMaterializationJoin (`LateMaterializationJoinPlan`) and
  //     ZigZagJoin (`ZigZagJoinPlan`).
  if (base->NodeKind() == PlanKind::kLateMaterializationJoin) {
    const auto* lm = static_cast<const LateMaterializationJoinPlan*>(base);
    const bool use_lookup =
        lm->RightTable() != nullptr &&
        (lm->Identity() == LateMaterializationIdentity::kRowId ||
         (lm->RightIndex() != nullptr &&
          !ctx.txn_.IndexKeysMayBeStale(lm->RightIndex()->Root())));
    if (use_lookup) {
      const Table* rtbl = lm->RightTable();
      const Index* ridx = lm->RightIndex();
      std::vector<slot_t> lcols;
      std::vector<slot_t> rcols;
      if (lm->Identity() != LateMaterializationIdentity::kRowId &&
          (!ResolveKeyOffsets(lm->Left()->GetSchema(), lm->LeftKeys(),
                              &lcols) ||
           !ResolveKeyOffsets(rtbl->GetSchema(), lm->RightKeys(), &rcols) ||
           lcols.empty() || lcols.size() != rcols.size())) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Unresolved late materialization join keys");
      }
      LoweredStream left_stream;
      RETURN_IF_FAIL(
          LowerNode(lm->Left(), ctx, custom_hook, graph, &left_stream));
      auto lsrc = std::move(left_stream.source);
      auto lops = std::move(left_stream.operators);
      const std::string lm_header = lm->ToString();
      const std::string right_table_name(rtbl->GetSchema().Name());
      const std::string right_index_name =
          ridx != nullptr ? ridx->sc_.name_ : std::string();
      auto explain_lsrc = lsrc;
      auto explain_lops = lops;
      out->source = std::make_shared<LazyAdaptedPipelineSource>(
          [lsrc = std::move(lsrc), lops = std::move(lops), rtbl, ridx,
           lcols = std::move(lcols), rcols = std::move(rcols),
           ident = lm->Identity(), rowid = lm->RowId(),
           rproj = lm->RightProjection(), pred = lm->Predicate(),
           unique = lm->UniqueWinner(), left_schema = lm->Left()->GetSchema(),
           out_schema =
               lm->GetSchema()](PipelineContext* pctx) -> StatusOr<Executor> {
            if (ident == LateMaterializationIdentity::kRowId) {
              Executor left_exec = std::make_shared<PipelineStreamExecutor>(
                  pctx, lsrc, lops, "PipelineLeft");
              return Executor(std::make_shared<LateMaterializationJoin>(
                  pctx->txn->txn_, std::move(left_exec), *rtbl, out_schema,
                  rowid, rproj, pred));
            }
            auto guard = pctx->txn->txn_.AcquireIndexReadGuard(ridx->Root());
            if (!guard.HoldsLock() ||
                pctx->txn->txn_.IndexKeysMayBeStale(ridx->Root())) {
              guard = TransactionManager::IndexReadGuard{};
              const Schema& right_phys = rtbl->GetSchema();
              std::vector<Column> rcols_def;
              rcols_def.reserve(out_schema.ColumnCount() -
                                left_schema.ColumnCount());
              for (size_t i = left_schema.ColumnCount();
                   i < out_schema.ColumnCount(); ++i) {
                rcols_def.push_back(out_schema.GetColumn(i));
              }
              const Schema right_out("", std::move(rcols_def));
              Executor right_scan =
                  std::make_shared<FullScan>(pctx->txn->txn_, *rtbl);
              std::vector<NamedExpression> proj_items;
              proj_items.reserve(right_out.ColumnCount());
              for (size_t i = 0; i < right_out.ColumnCount(); ++i) {
                proj_items.emplace_back(
                    right_out.GetColumn(i).Name().ToString(),
                    ColumnValueExp(right_phys.GetColumn(rproj[i]).Name()));
              }
              right_scan = std::make_shared<Projection>(
                  std::move(proj_items), right_phys, std::move(right_scan));
              auto right_src = std::make_shared<StreamingExecutorSource>(
                  std::move(right_scan), "RightScan");
              auto cross_ctx = std::make_shared<OocCrossJoinContext>();
              cross_ctx->kind = JoinKind::kInner;
              cross_ctx->left_width = left_schema.ColumnCount();
              cross_ctx->right_width = right_out.ColumnCount();
              cross_ctx->left_schema = left_schema;
              cross_ctx->right_schema = right_out;
              cross_ctx->combined_schema = left_schema + right_out;
              cross_ctx->output_schema = out_schema;
              cross_ctx->residual = pred;
              cross_ctx->residual_conjuncts = SplitConjuncts(pred);
              cross_ctx->prefer_bnl = true;
              cross_ctx->SetRightExplain(right_src, {});
              auto cross_src = std::make_shared<OocLazyCrossJoinSource>(
                  std::move(cross_ctx),
                  OocSetOpInputStream{
                      .source = lsrc, .operators = lops, .schema = left_schema},
                  OocSetOpInputStream{.source = std::move(right_src),
                                      .operators = {},
                                      .schema = right_out});
              return Executor(std::make_shared<PipelineStreamExecutor>(
                  pctx, std::move(cross_src),
                  std::vector<std::shared_ptr<PipelineOperator>>{},
                  "LateMatCrossFallback"));
            }
            Executor left_exec = std::make_shared<PipelineStreamExecutor>(
                pctx, lsrc, lops, "PipelineLeft");
            return Executor(std::make_shared<LateMaterializationJoin>(
                pctx->txn->txn_, std::move(left_exec), lcols, *rtbl, *ridx,
                rcols, out_schema, pred, unique, rproj, std::move(guard)));
          },
          "LateMaterializationJoin",
          [lm_header, right_table_name, right_index_name,
           explain_lsrc = std::move(explain_lsrc),
           explain_lops = std::move(explain_lops)](std::ostream& os,
                                                   int indent) {
            const std::string pad(static_cast<size_t>(std::max(0, indent)),
                                  ' ');
            os << pad << lm_header << "\n";
            int cur = indent + 2;
            for (size_t i = explain_lops.size(); i > 0; --i) {
              explain_lops[i - 1]->DumpExplain(os, cur);
              cur += 2;
            }
            if (explain_lsrc != nullptr) {
              explain_lsrc->DumpExplain(os, cur);
            }
            os << std::string(static_cast<size_t>(std::max(0, indent + 2)), ' ')
               << "LateMaterializePayload: " << right_table_name;
            if (!right_index_name.empty()) {
              os << " via " << right_index_name;
            }
            os << "\n";
          });
      out->operators.clear();
      out->schema = lm->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    if (lm->RightTable() != nullptr) {
      // Stale/null index fallback: OOC block-nested-loop join over FullScan.
      const Schema& right_phys = lm->RightTable()->GetSchema();
      std::vector<Column> rcols_def;
      rcols_def.reserve(lm->GetSchema().ColumnCount() -
                        lm->Left()->GetSchema().ColumnCount());
      for (size_t i = lm->Left()->GetSchema().ColumnCount();
           i < lm->GetSchema().ColumnCount(); ++i) {
        rcols_def.push_back(lm->GetSchema().GetColumn(i));
      }
      const Schema right_out("", std::move(rcols_def));
      LoweredStream lstream;
      RETURN_IF_FAIL(LowerNode(lm->Left(), ctx, custom_hook, graph, &lstream));
      Executor right_scan =
          std::make_shared<FullScan>(ctx.txn_, *lm->RightTable());
      std::vector<NamedExpression> proj_items;
      proj_items.reserve(right_out.ColumnCount());
      for (size_t i = 0; i < right_out.ColumnCount(); ++i) {
        proj_items.emplace_back(
            right_out.GetColumn(i).Name().ToString(),
            ColumnValueExp(
                right_phys.GetColumn(lm->RightProjection()[i]).Name()));
      }
      right_scan = std::make_shared<Projection>(
          std::move(proj_items), right_phys, std::move(right_scan));
      auto rsrc = std::make_shared<StreamingExecutorSource>(
          std::move(right_scan), "FullScan");

      auto cross_ctx = std::make_shared<OocCrossJoinContext>();
      cross_ctx->kind = JoinKind::kInner;
      cross_ctx->left_width = lm->Left()->GetSchema().ColumnCount();
      cross_ctx->right_width = right_out.ColumnCount();
      cross_ctx->left_schema = lm->Left()->GetSchema();
      cross_ctx->right_schema = right_out;
      cross_ctx->combined_schema = lm->Left()->GetSchema() + right_out;
      cross_ctx->output_schema = lm->GetSchema();
      cross_ctx->residual = lm->Predicate();
      cross_ctx->residual_conjuncts = SplitConjuncts(lm->Predicate());
      cross_ctx->prefer_bnl = true;
      cross_ctx->SetRightExplain(rsrc, {});

      out->source = std::make_shared<OocLazyCrossJoinSource>(
          std::move(cross_ctx),
          OocSetOpInputStream{.source = std::move(lstream.source),
                              .operators = std::move(lstream.operators),
                              .schema = std::move(lstream.schema)},
          OocSetOpInputStream{
              .source = std::move(rsrc), .operators = {}, .schema = right_out});
      out->operators.clear();
      out->schema = lm->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "LateMaterializationJoinPlan missing right table");
  }

  if (base->NodeKind() == PlanKind::kZigZagJoin) {
    const auto* zz = static_cast<const ZigZagJoinPlan*>(base);
    std::vector<slot_t> lcols;
    std::vector<slot_t> rcols;
    if (ResolveKeyOffsets(zz->Left()->GetSchema(), zz->LeftKeys(), &lcols) &&
        ResolveKeyOffsets(zz->Right()->GetSchema(), zz->RightKeys(), &rcols) &&
        !lcols.empty() && !rcols.empty()) {
      const Index* li = ZigZagIndexOf(zz->Left());
      const Index* ri = ZigZagIndexOf(zz->Right());
      const bool stale =
          (li != nullptr && ctx.txn_.IndexKeysMayBeStale(li->Root())) ||
          (ri != nullptr && ctx.txn_.IndexKeysMayBeStale(ri->Root()));
      LoweredStream lstream;
      RETURN_IF_FAIL(LowerNode(zz->Left(), ctx, custom_hook, graph, &lstream));
      LoweredStream rstream;
      RETURN_IF_FAIL(LowerNode(zz->Right(), ctx, custom_hook, graph, &rstream));
      if (!stale) {
        out->source = std::make_shared<LazyAdaptedPipelineSource>(
            [lsrc = std::move(lstream.source),
             lops = std::move(lstream.operators),
             rsrc = std::move(rstream.source),
             rops = std::move(rstream.operators), lcol = lcols.front(),
             rcol = rcols.front(), op = zz->Operation(), pred = zz->Predicate(),
             // T3510: residual predicates are compiled against the
             // concatenated input schemas, not the output schema.
             residual_schema =
                 zz->Left()->GetSchema() + zz->Right()->GetSchema(),
             out_schema =
                 zz->GetSchema()](PipelineContext* pctx) -> StatusOr<Executor> {
              Executor lex = std::make_shared<PipelineStreamExecutor>(
                  pctx, lsrc, lops, "PipelineLeft");
              Executor rex = std::make_shared<PipelineStreamExecutor>(
                  pctx, rsrc, rops, "PipelineRight");
              return Executor(std::make_shared<ZigZagJoin>(
                  std::move(lex), lcol, std::move(rex), rcol, op, pred,
                  residual_schema, out_schema));
            },
            "ZigZagJoin");
      } else {
        auto cross_ctx = std::make_shared<OocCrossJoinContext>();
        cross_ctx->kind = JoinKind::kInner;
        cross_ctx->left_width = zz->Left()->GetSchema().ColumnCount();
        cross_ctx->right_width = zz->Right()->GetSchema().ColumnCount();
        cross_ctx->left_schema = zz->Left()->GetSchema();
        cross_ctx->right_schema = zz->Right()->GetSchema();
        cross_ctx->combined_schema =
            cross_ctx->left_schema + cross_ctx->right_schema;
        cross_ctx->output_schema = zz->GetSchema();
        cross_ctx->residual = zz->Predicate();
        cross_ctx->residual_conjuncts = SplitConjuncts(zz->Predicate());
        cross_ctx->prefer_bnl = true;
        cross_ctx->SetRightExplain(rstream.source, rstream.operators);

        out->source = std::make_shared<OocLazyCrossJoinSource>(
            std::move(cross_ctx),
            OocSetOpInputStream{.source = std::move(lstream.source),
                                .operators = std::move(lstream.operators),
                                .schema = std::move(lstream.schema)},
            OocSetOpInputStream{.source = std::move(rstream.source),
                                .operators = std::move(rstream.operators),
                                .schema = std::move(rstream.schema)});
      }
      out->operators.clear();
      out->schema = zz->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "Unresolved ZigZagJoin keys");
  }

  // 21. Sample (`SamplePlan`).
  if (base->NodeKind() == PlanKind::kSample &&
      static_cast<const SamplePlan*>(base)->Child() != nullptr) {
    const auto* samp = static_cast<const SamplePlan*>(base);
    LoweredStream child_stream;
    RETURN_IF_FAIL(
        LowerNode(samp->Child(), ctx, custom_hook, graph, &child_stream));
    auto csrc = std::move(child_stream.source);
    auto cops = std::move(child_stream.operators);
    const Schema child_schema = samp->Child()->GetSchema();
    const TableSampleSpec spec = samp->Spec();
    const bool requires_grant = spec.method == TableSampleMethod::kReservoir;
    std::string spec_desc;
    {
      std::ostringstream oss;
      oss << "Sample: ";
      spec.Dump(oss);
      spec_desc = oss.str();
    }
    auto explain_csrc = csrc;
    auto explain_cops = cops;
    out->source = std::make_shared<LazyAdaptedPipelineSource>(
        [csrc = std::move(csrc), cops = std::move(cops), child_schema,
         spec](PipelineContext* pctx) -> StatusOr<Executor> {
          if (pctx == nullptr || pctx->txn == nullptr) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "Sample pipeline source requires transaction context");
          }
          Executor child_exec = std::make_shared<PipelineStreamExecutor>(
              pctx, csrc, cops, "PipelineSampleChild");
          return Executor(std::make_shared<TableSampleExecutor>(
              *pctx->txn, std::move(child_exec), child_schema, spec));
        },
        "TableSample",
        [spec_desc = std::move(spec_desc),
         explain_csrc = std::move(explain_csrc),
         explain_cops = std::move(explain_cops)](std::ostream& os, int indent) {
          const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
          os << pad << spec_desc << "\n";
          int cur = indent + 2;
          for (size_t i = explain_cops.size(); i > 0; --i) {
            explain_cops[i - 1]->DumpExplain(os, cur);
            cur += 2;
          }
          if (explain_csrc != nullptr) {
            explain_csrc->DumpExplain(os, cur);
          }
        },
        requires_grant);
    out->operators.clear();
    out->schema = samp->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  // 22. Unnest (`UnnestPlan`).
  if (base->NodeKind() == PlanKind::kUnnest) {
    const auto* unnest = static_cast<const UnnestPlan*>(base);
    LoweredStream child_stream;
    Schema child_schema;
    if (unnest->Child() != nullptr) {
      RETURN_IF_FAIL(
          LowerNode(unnest->Child(), ctx, custom_hook, graph, &child_stream));
      child_schema = unnest->Child()->GetSchema();
    } else {
      Executor single_row =
          std::make_shared<ValuesExecutor>(std::vector<Row>{Row({})});
      child_stream.source = std::make_shared<StreamingExecutorSource>(
          std::move(single_row), "Values");
      child_schema = Schema();
    }
    auto csrc = std::move(child_stream.source);
    auto cops = std::move(child_stream.operators);
    const Expression unnest_expr = unnest->UnnestExpr();
    const std::string alias = unnest->Alias();
    const std::string offset_alias = unnest->OffsetAlias();
    const Schema unnest_section = unnest->UnnestSection();
    std::string unnest_header =
        "Unnest: " + (unnest_expr ? unnest_expr->ToString() : std::string());
    if (!alias.empty()) {
      unnest_header += " AS " + alias;
    }
    if (!offset_alias.empty()) {
      unnest_header += " WITH OFFSET " + offset_alias;
    }
    auto explain_csrc = csrc;
    auto explain_cops = cops;
    out->source = std::make_shared<LazyAdaptedPipelineSource>(
        [csrc = std::move(csrc), cops = std::move(cops), child_schema,
         unnest_expr, alias, offset_alias,
         unnest_section](PipelineContext* pctx) -> StatusOr<Executor> {
          if (pctx == nullptr || pctx->txn == nullptr) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "Unnest pipeline source requires transaction context");
          }
          Executor child_exec = std::make_shared<PipelineStreamExecutor>(
              pctx, csrc, cops, "PipelineUnnestChild");
          return Executor(std::make_shared<UnnestExecutor>(
              *pctx->txn, child_schema, std::move(child_exec), unnest_expr,
              alias, offset_alias, /*left_outer=*/false, unnest_section));
        },
        "Unnest",
        [unnest_header = std::move(unnest_header),
         explain_csrc = std::move(explain_csrc),
         explain_cops = std::move(explain_cops)](std::ostream& os, int indent) {
          const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
          os << pad << unnest_header << "\n";
          int cur = indent + 2;
          for (size_t i = explain_cops.size(); i > 0; --i) {
            explain_cops[i - 1]->DumpExplain(os, cur);
            cur += 2;
          }
          if (explain_csrc != nullptr) {
            explain_csrc->DumpExplain(os, cur);
          }
        });
    out->operators.clear();
    out->schema = unnest->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }

  // 23. Fallback: wrap unmigrated operators cleanly in `LegacySource`.
  Executor fallback = plan->EmitExecutor(ctx);
  out->source =
      std::make_shared<LegacySource>(std::move(fallback), plan->ToString());
  out->operators.clear();
  out->schema = plan->GetSchema();
  out->scan_origin.reset();
  return Status::kSuccess;
}

Status PipelineLowering::LowerRootStream(const Plan& plan,
                                         TransactionContext& ctx,
                                         const CustomPlanLowerer& custom_hook,
                                         PipelineGraph* graph,
                                         LoweredStream* out) {
  if (graph == nullptr || out == nullptr) {
    return Status::kInvalidArgument;
  }
  RptLoweringTracker rpt_tracker;
  struct StandaloneSinkRecord {
    std::shared_ptr<OocTransferFilterBuildSink> sink;
    const PlanBase* dst_leaf{nullptr};
  };
  std::vector<StandaloneSinkRecord> standalone_sinks;
  RptTransferPlan rpt_plan;
  if (plan != nullptr &&
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_RPT")) {
    RptTransferOptions rpt_opts;
    if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_RPT_BACKWARD")) {
      rpt_opts.enable_backward = false;
    }
    rpt_plan = ExtractRptForwardPlan(plan, rpt_opts);
  }

  {
    ScopedRptTracker tracker_guard(rpt_plan.empty() ? nullptr : &rpt_tracker);
    for (const RptTransferEdge& edge : rpt_plan.edges) {
      if (edge.producer_join != nullptr || !edge.src_subtree ||
          edge.src_leaf == nullptr || edge.dst_leaf == nullptr ||
          edge.src_key_slots.empty()) {
        continue;
      }
      rpt_tracker.recording_transfer_scan = true;
      rpt_tracker.transfer_leaf_sources.clear();
      LoweredStream xfer_stream;
      RETURN_IF_FAIL(
          LowerNode(edge.src_subtree, ctx, custom_hook, graph, &xfer_stream));
      rpt_tracker.recording_transfer_scan = false;
      if (auto it = rpt_tracker.transfer_leaf_sources.find(edge.src_leaf);
          it != rpt_tracker.transfer_leaf_sources.end()) {
        for (const auto& prev : standalone_sinks) {
          if (prev.dst_leaf == edge.src_leaf) {
            for (const auto& src : it->second) {
              prev.sink->AddTarget(src);
            }
          }
        }
      }
      const char* const stage_label =
          edge.direction == RptTransferDirection::kBackward
              ? "RptTransferBuildBwd"
              : "RptTransferBuild";
      auto sink = std::make_shared<OocTransferFilterBuildSink>(
          edge.src_key_slots, edge.dst_key_slots, edge.key_types, stage_label);
      const size_t xfer_stage_id = graph->stages.size();
      graph->stages.push_back(PipelineStage{
          .id = xfer_stage_id,
          .name = sink->Describe(),
          .source = std::move(xfer_stream.source),
          .operators = std::move(xfer_stream.operators),
          .sink = sink,
          .output_binding = nullptr,
      });
      standalone_sinks.push_back(StandaloneSinkRecord{
          .sink = std::move(sink),
          .dst_leaf = edge.dst_leaf,
      });
    }

    RETURN_IF_FAIL(LowerNode(plan, ctx, custom_hook, graph, out));
  }

  for (const auto& rec : standalone_sinks) {
    if (auto it = rpt_tracker.main_leaf_sources.find(rec.dst_leaf);
        it != rpt_tracker.main_leaf_sources.end()) {
      for (const auto& target : it->second) {
        rec.sink->AddTarget(target);
      }
    }
  }
  for (const RptTransferEdge& edge : rpt_plan.edges) {
    if (edge.producer_join == nullptr || edge.dst_leaf == nullptr ||
        edge.src_key_slots.empty()) {
      continue;
    }
    const auto jb_it = rpt_tracker.join_builds.find(edge.producer_join);
    const auto dst_it = rpt_tracker.main_leaf_sources.find(edge.dst_leaf);
    const auto stage_it = rpt_tracker.main_leaf_first_stage.find(edge.dst_leaf);
    if (jb_it == rpt_tracker.join_builds.end() ||
        dst_it == rpt_tracker.main_leaf_sources.end() ||
        stage_it == rpt_tracker.main_leaf_first_stage.end()) {
      continue;
    }
    const auto& jb = jb_it->second;
    if (jb.build_stage_id >= stage_it->second || jb.join_ctx == nullptr ||
        jb.join_ctx->any_null_safe ||
        jb.join_ctx->spec.build_left != edge.producer_builds_left) {
      continue;
    }
    OocHashJoinSpec& spec = jb.join_ctx->spec;
    const std::vector<slot_t>& build_cols =
        spec.build_left ? spec.left_cols : spec.right_cols;
    bool any_added = false;
    for (size_t k = 0;
         k < edge.src_key_slots.size() && k < edge.dst_key_slots.size() &&
         k < edge.key_types.size();
         ++k) {
      size_t key_idx = build_cols.size();
      for (size_t bi = 0; bi < build_cols.size(); ++bi) {
        if (build_cols[bi] == edge.src_key_slots[k]) {
          key_idx = bi;
          break;
        }
      }
      if (key_idx >= build_cols.size()) {
        continue;
      }
      for (const auto& dst_src : dst_it->second) {
        if (!dst_src) {
          continue;
        }
        const bool dup = std::ranges::any_of(
            spec.runtime_filter_bindings,
            [&](const OocHashJoinSpec::RuntimeFilterBinding& b) {
              return b.key_index == key_idx &&
                     b.probe_leaf_col == edge.dst_key_slots[k] &&
                     b.probe_target == dst_src;
            });
        if (dup) {
          continue;
        }
        spec.runtime_filter_bindings.push_back(
            OocHashJoinSpec::RuntimeFilterBinding{
                .key_index = key_idx,
                .probe_leaf_col = edge.dst_key_slots[k],
                .probe_type = edge.key_types[k],
                .probe_target = dst_src,
            });
        any_added = true;
      }
    }
    if (any_added) {
      spec.dynamic_filter = true;
      if (!spec.runtime_filter_probe_target &&
          !spec.runtime_filter_bindings.empty()) {
        spec.runtime_filter_probe_target =
            spec.runtime_filter_bindings[0].probe_target;
        if (build_cols.size() == 1) {
          spec.runtime_filter_probe_col =
              spec.runtime_filter_bindings[0].probe_leaf_col;
          spec.runtime_filter_probe_type =
              spec.runtime_filter_bindings[0].probe_type;
        }
      }
    }
  }
  return Status::kSuccess;
}

void PipelineLowering::FinalizeGraphPasses(const Plan& plan,
                                           PipelineGraph* graph,
                                           size_t extra_est_bytes,
                                           size_t min_grant_bytes,
                                           bool force_blocking_grant) {
  if (graph == nullptr) {
    return;
  }
  FusePipelineStageOperators(graph);

  const bool has_blocking_stage =
      force_blocking_grant || graph->stages.size() > 1 ||
      (!graph->stages.empty() && graph->stages.back().source != nullptr &&
       graph->stages.back().source->RequiresBufferMemoryGrant());
  if (has_blocking_stage) {
    size_t raw_est =
        SaturatingAdd(EstimatePlanMemoryBytes(plan), extra_est_bytes);
    raw_est = std::max(raw_est, EstimateStreamMemoryBytes(plan));
    if (raw_est == 0 && !IsKnownZeroRowPlan(plan)) {
      raw_est = kUnknownCardinalityGrantFloor;
    }
    if (graph->requested_dop > 1 && !IsKnownZeroRowPlan(plan)) {
      size_t parallel_grant_floor = 0;
      for (const PipelineStage& stage : graph->stages) {
        if (stage.sink == nullptr || !stage.sink->SupportsParallelConsume()) {
          continue;
        }
        const size_t wmin = std::max<size_t>(
            size_t{64} << 10, stage.sink->MinWorkerBudgetBytes());
        // Multiply by 4x headroom so multi-stage active consumers (e.g.
        // ChunkVectorSource holding a guard) never drop DOP below requested.
        const size_t needed =
            wmin <= std::numeric_limits<size_t>::max() / graph->requested_dop
                ? wmin * graph->requested_dop
                : std::numeric_limits<size_t>::max();
        const size_t with_headroom =
            needed <= std::numeric_limits<size_t>::max() / 4
                ? needed * 4
                : std::numeric_limits<size_t>::max();
        parallel_grant_floor = std::max(parallel_grant_floor, with_headroom);
      }
      raw_est = std::max(raw_est, parallel_grant_floor);
    }
    for (const PipelineStage& stage : graph->stages) {
      if (const auto* sort =
              dynamic_cast<const OocSortSink*>(stage.sink.get())) {
        raw_est = std::max(raw_est, sort->PreferredColumnarGrantBytes());
      }
    }
    graph->estimated_grant_bytes = PipelineGrantRequestBytes(raw_est);
    graph->min_grant_bytes =
        std::max<size_t>(size_t{64} << 10, min_grant_bytes);
  } else {
    // ADR 0004 item 3: sink-less streaming queries (e.g. point lookups) run
    // without acquiring a query memory grant or waiting in the admission queue.
    graph->estimated_grant_bytes = 0;
    graph->min_grant_bytes = 0;
  }
}

StatusOr<PipelineGraph> PipelineLowering::Lower(
    const Plan& plan, TransactionContext& ctx,
    const PipelineLoweringOptions& options) {
  PipelineGraph graph;
  graph.requested_dop = std::max<size_t>(1, options.requested_dop);
  graph.capture_explain = options.capture_explain;
  graph.subquery_executor = options.subquery_executor;
  if (options.keep_plan_explain_text && plan != nullptr) {
    std::ostringstream oss;
    plan->Dump(oss, 0);
    graph.plan_explain_text = oss.str();
  }

  LoweredStream stream;
  RETURN_IF_FAIL(
      LowerRootStream(plan, ctx, options.custom_plan_lowerer, &graph, &stream));

  if (options.apply_post_distinct &&
      (plan == nullptr || !plan->EnforcesDistinct())) {
    if (options.post_distinct_key_cols.empty() &&
        ChildOrderedOnAllColumns(plan)) {
      stream.operators.push_back(std::make_shared<AdjacentDistinctOp>());
      stream.scan_origin.reset();
    } else {
      // Same contract as case 9: when no post sort follows, the caller relies
      // on the plan's own ordering surviving the distinct, spilled or not.
      auto dist_sink = std::make_shared<OocDistinctSink>(
          stream.schema, options.post_distinct_key_cols, "Distinct",
          std::vector<Expression>{},
          options.post_sort_keys.empty() && ChildHasAnyOrder(plan));
      RETURN_IF_FAIL(BreakWithSink(&graph, &stream, std::move(dist_sink),
                                   "Distinct", stream.schema));
    }
  }

  if (!options.post_sort_keys.empty()) {
    const std::string sort_label =
        options.post_limit.has_value() ? "TopN" : "Sort";
    TryPushTopNHintToGroupAgg(&graph, stream, options.post_sort_keys,
                              options.post_limit, options.post_offset,
                              /*with_ties=*/false);
    auto sort_sink = std::make_shared<OocSortSink>(
        options.post_sort_keys, stream.schema, options.post_limit,
        options.post_offset, sort_label);
    RETURN_IF_FAIL(BreakWithSink(&graph, &stream, std::move(sort_sink),
                                 sort_label, stream.schema));
  } else if (options.post_limit.has_value() || options.post_offset > 0) {
    stream.operators.push_back(std::make_shared<LimitOp>(
        options.post_limit.value_or(0), options.post_offset,
        options.post_limit.has_value()));
  }

  if (!options.post_projection.empty()) {
    if (!TryFuseSortOutputProjection(&graph, &stream, options.post_projection,
                                     stream.schema,
                                     options.post_projection_schema) &&
        !TryFuseFilterProjectIntoRange(
            &stream.operators, stream.operators.size(), options.post_projection,
            stream.schema, &options.post_projection_schema)) {
      stream.operators.push_back(
          std::make_shared<ProjectOp>(options.post_projection, stream.schema));
    }
    stream.schema = options.post_projection_schema;
  }

  const size_t root_id = graph.stages.size();
  graph.stages.push_back(PipelineStage{
      .id = root_id,
      .name = "Output",
      .source = std::move(stream.source),
      .operators = std::move(stream.operators),
      .sink = nullptr,
      .output_binding = nullptr,
  });
  graph.output_schema = std::move(stream.schema);
  size_t extra_est_bytes = 0;
  if (options.apply_post_distinct || !options.post_sort_keys.empty()) {
    extra_est_bytes = EstimateStreamMemoryBytes(plan);
  }
  FinalizeGraphPasses(plan, &graph, extra_est_bytes, size_t{64} << 10,
                      /*force_blocking_grant=*/false);
  return graph;
}

StatusOr<Executor> PipelineLowering::LowerToExecutor(
    const Plan& plan, TransactionContext& ctx,
    const PipelineLoweringOptions& options) {
  ASSIGN_OR_RETURN(PipelineGraph, graph, Lower(plan, ctx, options));
  return Executor(std::make_shared<PipelineExecutor>(&ctx, std::move(graph)));
}

void PipelineLowering::SetSemiReductionMaxDomainKeysForTest(size_t keys) {
  g_semi_reduction_max_domain_keys.store(keys, std::memory_order_relaxed);
}

size_t PipelineLowering::SemiReductionMaxDomainKeysForTest() {
  return g_semi_reduction_max_domain_keys.load(std::memory_order_relaxed);
}

}  // namespace tinylamb
