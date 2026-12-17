/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/pipeline_lowering.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/search_predicate.hpp"
#include "executor/full_scan.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/index_scan.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/lookup_join.hpp"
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

using PK = PlanKind;
using TT = TypeTag;
using VT = ValueType;
using JK = JoinKind;
using BO = BinaryOperation;
using AT = AggregationType;
using SC = StatusCode;
using SrcPtr = std::shared_ptr<PipelineSource>;
using SinkPtr = std::shared_ptr<PipelineSink>;
using OpPtr = std::shared_ptr<PipelineOperator>;
using OpVec = std::vector<OpPtr>;
using InStream = OocSetOpInputStream;
using KeySpec = OocSortSink::KeySpec;
using relational_detail::ContainsQuery;
using std::make_shared;
namespace rg = std::ranges;
using std::nullopt;
using std::optional;
using std::shared_ptr;
using std::string;
using std::vector;
inline Status Err(SC c, const char* msg) { return StatusError(c, msg); }
struct LowerCtx {
  TransactionContext& ctx;
  const CustomPlanLowerer& hook;
  PipelineGraph* graph;
  Status operator()(const Plan& p, LoweredStream* o) const {
    return PipelineLowering::LowerNode(p, ctx, hook, graph, o);
  }
};
template <typename T>
const T* As(const PlanBase* b) noexcept {
  return static_cast<const T*>(b);
}
template <typename T, typename U>
T* Dyn(U* p) noexcept {
  return dynamic_cast<T*>(p);
}
bool EnvOff(const char* name) { return platform::EnvTruthy(name); }
Executor MakeStreamExec(PipelineContext* pctx, SrcPtr src, OpVec ops,
                        const char* name);

std::atomic<size_t> g_semi_reduction_max_domain_keys{size_t{1} << 20};
constexpr size_t kUnknownCardinalityGrantFloor = size_t{64} << 20;
constexpr size_t kMaxSizeT = std::numeric_limits<size_t>::max();

struct RptLoweringTracker {
  struct JoinBuildRecord {
    shared_ptr<OocHashJoinContext> join_ctx;
    size_t build_stage_id{0};
  };
  bool recording_transfer_scan{false};
  std::unordered_map<const PlanBase*, vector<SrcPtr>> main_leaf_sources;
  std::unordered_map<const PlanBase*, size_t> main_leaf_first_stage;
  std::unordered_map<const PlanBase*, vector<SrcPtr>> transfer_leaf_sources;
  std::unordered_map<const ProductPlan*, JoinBuildRecord> join_builds;
  void RecordLeafSource(const PlanBase* leaf, const SrcPtr& src,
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

size_t SaturatingAdd(size_t a, size_t b) noexcept {
  return a > kMaxSizeT - b ? kMaxSizeT : a + b;
}

size_t SaturatingMul(size_t a, size_t b) noexcept {
  return b != 0 && a > kMaxSizeT / b ? kMaxSizeT : a * b;
}

bool IsStreamingLeafPlan(const PlanBase* base) noexcept {
  if (base == nullptr) {
    return false;
  }
  switch (base->NodeKind()) {
    case PK::kFullScan:
    case PK::kIndexScan:
    case PK::kIndexOnlyScan:
    case PK::kValues:
    case PK::kEmpty:
    case PK::kDummyScan:
    case PK::kSkipScanDistinct:
      return true;
    default:
      return false;
  }
}  // namespace

bool SupportsScanFilterOrigin(const PlanBase* base) noexcept {
  if (base == nullptr) {
    return false;
  }
  const PlanKind k = base->NodeKind();
  return k == PK::kFullScan || k == PK::kIndexScan || k == PK::kIndexOnlyScan;
}

optional<size_t> ResolveColumnOffset(const Schema& schema,
                                     const ColumnName& name) {
  const int off = schema.Offset(name);
  if (off < 0 || std::cmp_greater_equal(off, schema.ColumnCount())) {
    return nullopt;
  }
  return static_cast<size_t>(off);
}

optional<size_t> ResolveColumnExprOffset(const Schema& schema,
                                         const Expression& expr) {
  if (!expr || expr->Type() != TT::kColumnValue) {
    return nullopt;
  }
  return ResolveColumnOffset(schema, expr->AsColumnValue().GetColumnName());
}

bool TryResolveSimpleColumns(const Schema& schema,
                             const vector<NamedExpression>& cols,
                             vector<size_t>* out) {
  out->clear();
  out->reserve(cols.size());
  for (const NamedExpression& ne : cols) {
    const auto off = ResolveColumnExprOffset(schema, ne.expression);
    if (!off.has_value()) {
      return false;
    }
    out->push_back(*off);
  }
  return !cols.empty();
}

bool ResolveKeyOffsets(const Schema& schema, const vector<ColumnName>& cols,
                       vector<slot_t>* out) {
  out->clear();
  out->reserve(cols.size());
  for (const ColumnName& col : cols) {
    const auto off = ResolveColumnOffset(schema, col);
    if (!off.has_value()) {
      return false;
    }
    out->push_back(static_cast<slot_t>(*off));
  }
  return true;
}

bool SameColumnNames(const Schema& a, const Schema& b) {
  if (a.ColumnCount() != b.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < a.ColumnCount(); ++i) {
    if (a.GetColumn(i).Name() != b.GetColumn(i).Name()) {
      return false;
    }
  }
  return true;
}

bool SchemasMatchColumns(const Schema& a, const Schema& b) {
  if (!SameColumnNames(a, b)) {
    return false;
  }
  for (size_t i = 0; i < a.ColumnCount(); ++i) {
    if (a.GetColumn(i).Type() != b.GetColumn(i).Type() ||
        a.GetColumn(i).IsUnsigned() != b.GetColumn(i).IsUnsigned()) {
      return false;
    }
  }
  return true;
}

void SetStreamSource(LoweredStream* out, SrcPtr src, Schema schema) {
  out->source = std::move(src);
  out->operators.clear();
  out->schema = std::move(schema);
  out->scan_origin.reset();
}
Status ReturnSource(LoweredStream* out, SrcPtr src, Schema schema) {
  SetStreamSource(out, std::move(src), std::move(schema));
  return Status::kSuccess;
}

void RecordSingleLeafOrigin(const PlanBase* base, SrcPtr src,
                            const PipelineGraph* graph, LoweredStream* out) {
  if (!SupportsScanFilterOrigin(base)) {
    return;
  }
  if (g_rpt_tracker != nullptr) {
    g_rpt_tracker->RecordLeafSource(base, src, graph->stages.size());
  }
  LoweredStream::ScanOrigin origin;
  origin.leaves.push_back(LoweredStream::LeafRef{.leaf_source = std::move(src),
                                                 .leaf_schema = out->schema});
  origin.output_to_leaf_idx.assign(out->schema.ColumnCount(), 0U);
  origin.output_to_leaf_col.reserve(out->schema.ColumnCount());
  for (size_t i = 0; i < out->schema.ColumnCount(); ++i) {
    origin.output_to_leaf_col.push_back(out->schema.GetColumn(i).Name());
  }
  out->scan_origin = std::move(origin);
}

InStream ToInputStream(LoweredStream s, optional<Schema> override_schema = {}) {
  return InStream{
      .source = std::move(s.source),
      .operators = std::move(s.operators),
      .schema = override_schema.has_value() ? std::move(*override_schema)
                                            : std::move(s.schema),
  };
}

template <typename KeyT>
vector<KeySpec> ToSortKeySpecs(const vector<KeyT>& keys) {
  vector<KeySpec> specs;
  specs.reserve(keys.size());
  for (const KeyT& k : keys) {
    specs.push_back(KeySpec{
        .expression = k.expression,
        .ascending = k.ascending,
        .nulls_first = k.nulls_first,
        .collation = k.collation,
        .column_slot = nullopt,
    });
  }
  return specs;
}

size_t PushStage(PipelineGraph* graph, string name, SrcPtr src, OpVec ops,
                 SinkPtr sink,
                 shared_ptr<DeferredPipelineSource> binding = nullptr) {
  const size_t id = graph->stages.size();
  string stage_name =
      (name.empty() && sink != nullptr) ? sink->Describe() : std::move(name);
  graph->stages.push_back(PipelineStage{
      .id = id,
      .name = std::move(stage_name),
      .source = std::move(src),
      .operators = std::move(ops),
      .sink = std::move(sink),
      .output_binding = std::move(binding),
  });
  return id;
}

PipelineSink* FindUpstreamSinkRaw(const PipelineGraph* graph,
                                  const LoweredStream& stream) {
  if (graph == nullptr || stream.source == nullptr) {
    return nullptr;
  }
  const auto* deferred = Dyn<const DeferredPipelineSource>(stream.source.get());
  const auto stage_id =
      deferred != nullptr ? deferred->UpstreamStageId() : nullopt;
  if (!stage_id.has_value() || *stage_id >= graph->stages.size()) {
    return nullptr;
  }
  return graph->stages[*stage_id].sink.get();
}

template <typename SinkT>
SinkT* FindUpstreamSink(const PipelineGraph* graph,
                        const LoweredStream& stream) {
  return Dyn<SinkT>(FindUpstreamSinkRaw(graph, stream));
}

OocGroupAggSink* FindUpstreamGroupAgg(const PipelineGraph* graph,
                                      const LoweredStream& stream) {
  PipelineSink* raw = FindUpstreamSinkRaw(graph, stream);
  if (auto* agg = Dyn<OocGroupAggSink>(raw)) {
    return agg;
  }
  if (auto* fused = Dyn<OocFusedHashProbeAggSink>(raw)) {
    return fused->AggSink();
  }
  return nullptr;
}

void SetPrimaryRfBinding(OocHashJoinSpec* spec, size_t key_count) {
  if (spec->runtime_filter_probe_target ||
      spec->runtime_filter_bindings.empty()) {
    return;
  }
  const auto& b0 = spec->runtime_filter_bindings[0];
  spec->runtime_filter_probe_target = b0.probe_target;
  if (key_count == 1) {
    spec->runtime_filter_probe_col = b0.probe_leaf_col;
    spec->runtime_filter_probe_type = b0.probe_type;
  }
}

void AttachJoinDynamicFilter(const ProductPlan& prod,
                             const vector<slot_t>& probe_cols,
                             const LoweredStream& probe_stream,
                             OocHashJoinSpec* spec) {
  if (!prod.PrefersDynamicFilter() || probe_cols.empty() ||
      !probe_stream.scan_origin.has_value() ||
      rg::any_of(spec->key_null_safe, [](bool s) { return s; })) {
    return;
  }
  const bool drops_unmatched_probe =
      spec->kind == JK::kInner || spec->kind == JK::kSemi ||
      (spec->kind == JK::kRightOuter && !spec->build_left) ||
      (spec->kind == JK::kLeftOuter && spec->build_left);
  if (!drops_unmatched_probe) {
    return;
  }
  const LoweredStream::ScanOrigin& origin = *probe_stream.scan_origin;
  spec->runtime_filter_bindings.clear();
  for (size_t ki = 0; ki < probe_cols.size(); ++ki) {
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
    const auto leaf_off = leaf.leaf_source
                              ? ResolveColumnOffset(leaf.leaf_schema, leaf_col)
                              : nullopt;
    if (!leaf_off.has_value()) {
      continue;
    }
    const Column& col_def = leaf.leaf_schema.GetColumn(*leaf_off);
    if (col_def.IsUnsigned() ||
        (col_def.Type() != VT::kInt64 && col_def.Type() != VT::kDate &&
         col_def.Type() != VT::kVarChar)) {
      continue;
    }
    spec->runtime_filter_bindings.push_back(
        OocHashJoinSpec::RuntimeFilterBinding{
            .key_index = ki,
            .probe_leaf_col = static_cast<slot_t>(*leaf_off),
            .probe_type = col_def.Type(),
            .probe_target = leaf.leaf_source,
        });
  }
  SetPrimaryRfBinding(spec, probe_cols.size());
}

size_t EstimateRowSetMemoryBytes(size_t rows, size_t cols,
                                 size_t extra_per_row = 0) noexcept {
  if (rows == 0) {
    return 0;
  }
  constexpr size_t kEstCellBytes = 48;
  constexpr size_t kEstRowOverhead = 64;
  const size_t per_row = SaturatingAdd(
      SaturatingAdd(SaturatingMul(std::max<size_t>(1, cols), kEstCellBytes),
                    kEstRowOverhead),
      extra_per_row);
  return SaturatingMul(rows, per_row);
}

size_t EstimateStreamMemoryBytes(const PlanBase* plan,
                                 size_t extra_per_row = 0) noexcept {
  return plan == nullptr ? 0
                         : EstimateRowSetMemoryBytes(
                               plan->EmitRowCount(),
                               plan->GetSchema().ColumnCount(), extra_per_row);
}

const PlanBase* StreamingUnaryChild(const PlanBase* base) noexcept {
  switch (base->NodeKind()) {
    case PK::kRelationRename:
      return As<RelationRenamePlan>(base)->GetSource().get();
    case PK::kSelection:
      return As<SelectionPlan>(base)->Src().get();
    case PK::kProjection:
      return As<ProjectionPlan>(base)->GetSource().get();
    case PK::kLimit:
      return As<LimitPlan>(base)->Src().get();
    case PK::kSortDistinct:
      return As<SortDistinctPlan>(base)->Child().get();
    default:
      return nullptr;
  }
}

const PlanBase* WholeChildBufferedInput(const PlanBase* base) noexcept {
  switch (base->NodeKind()) {
    case PK::kSort:
      return As<SortPlan>(base)->Child().get();
    case PK::kWindow:
      return As<WindowPlan>(base)->GetSource().get();
    case PK::kIncrementalSort:
      return As<IncrementalSortPlan>(base)->Child().get();
    default:
      return nullptr;
  }
}

bool IsKnownZeroRowPlan(  // NOLINT(misc-no-recursion)
    const PlanBase* base, size_t depth = 0) noexcept {
  if (base == nullptr || depth >= 64) {
    return base == nullptr;
  }
  if (const PlanBase* c = StreamingUnaryChild(base)) {
    return IsKnownZeroRowPlan(c, depth + 1);
  }
  if (const PlanBase* c = WholeChildBufferedInput(base)) {
    return IsKnownZeroRowPlan(c, depth + 1);
  }
  switch (base->NodeKind()) {
    case PK::kEmpty:
      return true;
    case PK::kValues:
      return base->EmitRowCount() == 0;
    case PK::kTopN:
      return IsKnownZeroRowPlan(As<TopNPlan>(base)->Child().get(), depth + 1);
    case PK::kDistinct:
      return IsKnownZeroRowPlan(As<DistinctPlan>(base)->Child().get(),
                                depth + 1);
    case PK::kSample:
      return IsKnownZeroRowPlan(As<SamplePlan>(base)->Child().get(), depth + 1);
    case PK::kUnnest: {
      const auto* u = As<UnnestPlan>(base);
      return u->Child() != nullptr &&
             IsKnownZeroRowPlan(u->Child().get(), depth + 1);
    }
    case PK::kAggregation: {
      const auto* agg = As<AggregationPlan>(base);
      // Scalar aggregation always emits 1 row even on 0 input rows.
      return !agg->GroupKeys().empty() &&
             IsKnownZeroRowPlan(agg->Child().get(), depth + 1);
    }
    case PK::kGroupBy: {
      const auto* gb = As<GroupByPlan>(base);
      return gb->EmitRowCount() == 0 &&
             IsKnownZeroRowPlan(gb->Child().get(), depth + 1);
    }
    default:
      return false;
  }
}

bool HasOpaqueExecutorPlan(  // NOLINT(misc-no-recursion)
    const PlanBase* base, size_t depth = 0) noexcept {
  if (base == nullptr || depth >= 64) {
    return false;
  }
  if (const PlanBase* c = StreamingUnaryChild(base)) {
    return HasOpaqueExecutorPlan(c, depth + 1);
  }
  if (const PlanBase* c = WholeChildBufferedInput(base)) {
    return HasOpaqueExecutorPlan(c, depth + 1);
  }
  switch (base->NodeKind()) {
    case PK::kOther:
      return true;
    case PK::kSetOperation:
      return rg::any_of(As<SetOperationPlan>(base)->Children(),
                        [depth](const Plan& ch) {
                          return HasOpaqueExecutorPlan(ch.get(), depth + 1);
                        });
    case PK::kTopN:
      return HasOpaqueExecutorPlan(As<TopNPlan>(base)->Child().get(),
                                   depth + 1);
    case PK::kDistinct:
      return HasOpaqueExecutorPlan(As<DistinctPlan>(base)->Child().get(),
                                   depth + 1);
    default:
      return false;
  }
}

size_t FloorIfUnknown(size_t own, const PlanBase* child) noexcept {
  if (HasOpaqueExecutorPlan(child)) {
    return std::max(own, kUnknownCardinalityGrantFloor);
  }
  return own == 0 && !IsKnownZeroRowPlan(child) ? kUnknownCardinalityGrantFloor
                                                : own;
}

// Recursively sums blocking working-set estimates across `base` so outer scalar
// aggregates or LIMIT wrappers do not crush the memory grant.
size_t EstimatePlanMemoryBytes(  // NOLINT(misc-no-recursion)
    const PlanBase* base, size_t depth = 0) noexcept {
  if (base == nullptr || depth >= 256) {
    return 0;
  }
  if (const PlanBase* c = StreamingUnaryChild(base)) {
    return EstimatePlanMemoryBytes(c, depth + 1);
  }
  if (const PlanBase* c = WholeChildBufferedInput(base)) {
    return SaturatingAdd(EstimatePlanMemoryBytes(c, depth + 1),
                         FloorIfUnknown(EstimateStreamMemoryBytes(c), c));
  }
  switch (base->NodeKind()) {
    case PK::kTopN: {
      const auto* topn = As<TopNPlan>(base);
      const PlanBase* child = topn->Child().get();
      const bool opaque_child = HasOpaqueExecutorPlan(child);
      const size_t child_rows = child != nullptr ? child->EmitRowCount() : 0;
      const size_t keep_cap = SaturatingAdd(topn->Limit(), topn->Offset());
      const size_t buffered =
          topn->WithTies()
              ? child_rows
              : (opaque_child ? keep_cap : std::min(child_rows, keep_cap));
      const size_t cols =
          (child != nullptr ? child : base)->GetSchema().ColumnCount();
      size_t own = EstimateRowSetMemoryBytes(buffered, cols);
      if (topn->WithTies()) {
        own = FloorIfUnknown(own, child);
      } else if (opaque_child) {
        // Opaque child executors (e.g. PreparedExecutorPlan) report dummy
        // cardinality; give bounded TopN enough headroom for wide VARCHAR rows.
        own = std::max<size_t>(own, size_t{4} << 20);
      }
      return SaturatingAdd(EstimatePlanMemoryBytes(child, depth + 1), own);
    }
    case PK::kDistinct: {
      const PlanBase* child = As<DistinctPlan>(base)->Child().get();
      const size_t own =
          FloorIfUnknown(std::max(EstimateStreamMemoryBytes(base, 32),
                                  EstimateStreamMemoryBytes(child, 32)),
                         child);
      return SaturatingAdd(EstimatePlanMemoryBytes(child, depth + 1), own);
    }
    case PK::kAggregation: {
      const auto* agg = As<AggregationPlan>(base);
      const PlanBase* child = agg->Child().get();
      const size_t child_mem = EstimatePlanMemoryBytes(child, depth + 1);
      const bool needs_full_buf =
          rg::any_of(agg->Aggregates(), [](const NamedExpression& ne) {
            if (!ne.expression || ne.expression->Type() != TT::kAggregateExp) {
              return false;
            }
            const auto& ae = ne.expression->AsAggregateExpression();
            return ae.Distinct() || ae.NeedsGroupContext();
          });
      size_t own = 0;
      if (!agg->GroupKeys().empty() || needs_full_buf) {
        size_t est = EstimateStreamMemoryBytes(base, 64);
        if (needs_full_buf) {
          const size_t full_est = EstimateStreamMemoryBytes(child, 128);
          est =
              std::max(est, full_est > (std::numeric_limits<size_t>::max() / 4)
                                ? std::numeric_limits<size_t>::max()
                                : full_est * 4);
        } else if (agg->Having() != nullptr && child != nullptr &&
                   child->EmitRowCount() > 0) {
          // HAVING filters after building the full pre-HAVING group table.
          const size_t pre_having_groups =
              std::max<size_t>(1, child->EmitRowCount() / 4);
          est = std::max(
              est, EstimateRowSetMemoryBytes(
                       pre_having_groups, base->GetSchema().ColumnCount(), 64));
        }
        own = FloorIfUnknown(est, child);
        const bool has_varchar_key =
            rg::any_of(agg->GroupKeys(), [&](const NamedExpression& ne) {
              if (!ne.expression) {
                return false;
              }
              const Schema& cs = base->GetSchema();
              for (size_t i = 0;
                   i < agg->GroupKeys().size() && i < cs.ColumnCount(); ++i) {
                if (cs.GetColumn(i).Type() == ValueType::kVarChar) {
                  return true;
                }
              }
              return false;
            });
        if (has_varchar_key) {
          const size_t acc_rows =
              child != nullptr ? child->AccessRowCount() : 0;
          if (acc_rows > 0) {
            const size_t vc_bpr =
                std::max<size_t>(128, base->GetSchema().ColumnCount() * 48);
            own = std::max(own, SaturatingMul(acc_rows, vc_bpr));
          } else {
            own = std::max<size_t>(own, size_t{256U} << 20U);
          }
        }
      }
      return SaturatingAdd(child_mem, own);
    }
    case PK::kGroupBy: {
      const PlanBase* child = As<GroupByPlan>(base)->Child().get();
      return SaturatingAdd(
          EstimatePlanMemoryBytes(child, depth + 1),
          FloorIfUnknown(EstimateStreamMemoryBytes(base, 64), child));
    }
    case PK::kProduct: {
      const auto* prod = As<ProductPlan>(base);
      size_t total = SaturatingAdd(
          EstimatePlanMemoryBytes(prod->Left().get(), depth + 1),
          EstimatePlanMemoryBytes(prod->Right().get(), depth + 1));
      if (prod->Right() != nullptr) {
        const bool is_equi =
            !prod->LeftKeys().empty() &&
            prod->LeftKeys().size() == prod->RightKeys().size();
        const PlanBase* side = (is_equi && prod->BuildLeft())
                                   ? prod->Left().get()
                                   : prod->Right().get();
        // OocHashBuildSink spills at budget_bytes_ / 2 and join build inputs
        // can exceed cardinality / VARCHAR-width estimates; request 4x headroom
        // (clamped by QueryMemoryCoordinator to available query pool capacity).
        size_t build_est = FloorIfUnknown(
            EstimateStreamMemoryBytes(side, is_equi ? 32 : 0), side);
        if (side != nullptr && side->NodeKind() != PK::kFullScan &&
            side->EmitRowCount() <= 16 && !IsKnownZeroRowPlan(side)) {
          build_est = std::max(build_est, kUnknownCardinalityGrantFloor);
        }
        const size_t headroom =
            (side != nullptr && side->NodeKind() == PK::kProduct) ? 16 : 4;
        total = SaturatingAdd(total, SaturatingMul(build_est, headroom));
      }
      return total;
    }
    case PK::kSetOperation: {
      const auto* setop = As<SetOperationPlan>(base);
      const bool buffers = setop->Operation() != SetOperationKind::kUnionAll;
      size_t total = 0;
      for (const Plan& child : setop->Children()) {
        total = SaturatingAdd(total,
                              EstimatePlanMemoryBytes(child.get(), depth + 1));
        if (buffers) {
          total = SaturatingAdd(
              total, FloorIfUnknown(EstimateStreamMemoryBytes(child.get(), 32),
                                    child.get()));
        }
      }
      return total;
    }
    case PK::kMergeJoin: {
      const auto* mj = As<MergeJoinPlan>(base);
      return SaturatingAdd(
          EstimatePlanMemoryBytes(mj->Left().get(), depth + 1),
          EstimatePlanMemoryBytes(mj->Right().get(), depth + 1));
    }
    case PK::kBandJoin: {
      const auto* bj = As<BandJoinPlan>(base);
      return SaturatingAdd(
          EstimatePlanMemoryBytes(bj->Left().get(), depth + 1),
          EstimatePlanMemoryBytes(bj->Right().get(), depth + 1));
    }
    case PK::kLateMaterializationJoin:
      return EstimatePlanMemoryBytes(
          As<LateMaterializationJoinPlan>(base)->Left().get(), depth + 1);
    case PK::kZigZagJoin: {
      const auto* zz = As<ZigZagJoinPlan>(base);
      return SaturatingAdd(
          EstimatePlanMemoryBytes(zz->Left().get(), depth + 1),
          EstimatePlanMemoryBytes(zz->Right().get(), depth + 1));
    }
    case PK::kApply: {
      const auto* app = As<ApplyPlan>(base);
      const size_t total = SaturatingAdd(
          EstimatePlanMemoryBytes(app->Child().get(), depth + 1),
          EstimatePlanMemoryBytes(app->InnerChild().get(), depth + 1));
      return SaturatingAdd(
          total,
          FloorIfUnknown(EstimateStreamMemoryBytes(base), app->Child().get()));
    }
    case PK::kRecursiveCte: {
      const size_t est = EstimateStreamMemoryBytes(base, 32);
      return est == 0 ? kUnknownCardinalityGrantFloor : est;
    }
    case PK::kBitmapScan:
    case PK::kMultiIndexCoveringScan:
      return EstimateRowSetMemoryBytes(base->EmitRowCount(), 1);
    case PK::kSample: {
      const auto* samp = As<SamplePlan>(base);
      const PlanBase* child = samp->Child().get();
      const size_t child_mem = EstimatePlanMemoryBytes(child, depth + 1);
      if (samp->Spec().method != TableSampleMethod::kReservoir) {
        return child_mem;
      }
      return SaturatingAdd(
          child_mem,
          FloorIfUnknown(EstimateStreamMemoryBytes(base, 32), child));
    }
    case PK::kUnnest:
      return EstimatePlanMemoryBytes(As<UnnestPlan>(base)->Child().get(),
                                     depth + 1);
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
    const Expression col = ColumnValueExp(schema.GetColumn(i).Name());
    if (child->IsOrderedBy({col}, {true}) ||
        child->IsOrderedBy({col}, {false})) {
      return true;
    }
  }
  return false;
}

bool ChildOrderedOnPermutation(const Plan& child,
                               const vector<Expression>& keys) {
  const size_t n = keys.size();
  vector<bool> used(n, false);
  vector<Expression> prefix;
  vector<bool> dirs;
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

bool ChildOrderedOnAllColumns(const Plan& child) {
  if (!child || child->OrderCollation() != Collation::kBinary) {
    return false;
  }
  const Schema& schema = child->GetSchema();
  const size_t n = schema.ColumnCount();
  if (n == 0 || n > 16) {
    return false;
  }
  vector<Expression> col_exprs;
  col_exprs.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    const ColumnName& name = schema.GetColumn(i).Name();
    if (schema.Offset(name) != static_cast<int>(i)) {
      return false;
    }
    col_exprs.push_back(ColumnValueExp(name));
  }
  return ChildOrderedOnPermutation(child, col_exprs);
}

bool ChildOrderedOnExpressions(const Plan& child,
                               const vector<Expression>& keys) {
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
      continue;
    }
    if (const auto off = ResolveColumnExprOffset(schema, k);
        off.has_value() &&
        static_cast<Collation>(schema.GetColumn(*off).GetCollation()) ==
            Collation::kCaseInsensitive) {
      any_ci = true;
    }
  }
  const bool child_ci = child->OrderCollation() == Collation::kCaseInsensitive;
  return any_ci == child_ci && ChildOrderedOnPermutation(child, keys);
}

bool CanStreamCombineAggregates(const vector<Expression>& agg_owners,
                                const Schema& input_schema) {
  for (const Expression& expr : agg_owners) {
    if (!expr || expr->Type() != TT::kAggregateExp) {
      return false;
    }
    const AggregateExpression& ae = expr->AsAggregateExpression();
    if (ae.Distinct() || ae.NeedsGroupContext() || ae.HasInnerGroupBy() ||
        !ae.InnerOrderBy().empty()) {
      return false;
    }
    const auto shape = relational_detail::AggregateAccumulator::AnalyzeShape(
        &ae, &input_schema);
    if (!relational_detail::AggregateAccumulator(&ae, shape)
             .CanSerializePartial()) {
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
  if (expr->Type() == TT::kQueryExp || expr->Type() == TT::kLambdaExp) {
    return true;
  }
  return rg::any_of(ExpressionChildren(expr), ContainsOpaqueCapture);
}

Schema BuildSimpleProjectionSchema(const Schema& src_schema,
                                   const vector<NamedExpression>& projections,
                                   const vector<size_t>& proj_cols) {
  vector<Column> cols;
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

bool TryFuseFilterProjectIntoRange(OpVec* operators, size_t end_idx,
                                   const vector<NamedExpression>& projections,
                                   const Schema& src_schema,
                                   const Schema* out_schema_opt) {
  if (end_idx == 0 || projections.empty() ||
      EnvOff("TINYLAMB_DISABLE_FUSED_FILTER_PROJECT")) {
    return false;
  }
  size_t filter_idx = end_idx;
  bool crossed_limit = false;
  for (size_t i = end_idx; i > 0; --i) {
    const auto* op = (*operators)[i - 1].get();
    if (Dyn<const RenameOp>(op) != nullptr) {
      continue;
    }
    if (Dyn<const LimitOp>(op) != nullptr) {
      crossed_limit = true;
      continue;
    }
    if (Dyn<const FilterOp>(op) != nullptr) {
      filter_idx = i - 1;
    }
    break;
  }
  if (filter_idx == end_idx) {
    return false;
  }
  const auto* filter_op = Dyn<const FilterOp>((*operators)[filter_idx].get());
  if (filter_op == nullptr ||
      filter_op->InputSchema().ColumnCount() != src_schema.ColumnCount()) {
    return false;
  }
  vector<size_t> proj_cols;
  if (TryResolveSimpleColumns(src_schema, projections, &proj_cols)) {
    Expression pred = filter_op->Predicate();
    Schema f_in_schema = filter_op->InputSchema();
    Schema out_schema =
        out_schema_opt != nullptr
            ? *out_schema_opt
            : BuildSimpleProjectionSchema(src_schema, projections, proj_cols);
    (*operators)[filter_idx] = make_shared<FusedFilterProjectOp>(
        std::move(pred), projections, std::move(proj_cols),
        std::move(f_in_schema), std::move(out_schema));
    return true;
  }
  // Expression projections must not cross LimitOp (fallible expressions).
  if (crossed_limit) {
    return false;
  }
  vector<size_t> needed_cols;
  vector<std::pair<ColumnName, size_t>> touched_offsets;
  for (const auto& named : projections) {
    if (!named.expression || ContainsOpaqueCapture(named.expression)) {
      return false;
    }
    for (const ColumnName& col_name : named.expression->TouchedColumns()) {
      const auto off = ResolveColumnOffset(src_schema, col_name);
      if (!off.has_value()) {
        return false;
      }
      needed_cols.push_back(*off);
      touched_offsets.emplace_back(col_name, *off);
    }
  }
  rg::sort(needed_cols);
  needed_cols.erase(std::unique(needed_cols.begin(), needed_cols.end()),
                    needed_cols.end());
  if (needed_cols.size() >= src_schema.ColumnCount()) {
    bool can_stage_jit =
        BytecodeEnabled() && !EnvOff("TINYLAMB_DISABLE_STAGE_JIT");
    if (can_stage_jit) {
      vector<Expression> proj_exprs;
      proj_exprs.reserve(projections.size());
      for (const auto& named : projections) {
        if (!named.expression) {
          can_stage_jit = false;
          break;
        }
        proj_exprs.push_back(named.expression);
      }
      can_stage_jit =
          can_stage_jit && JitStageProgram::TryCompileFilterProject(
                               filter_op->Predicate(), proj_exprs, src_schema)
                               .has_value();
    }
    if (!can_stage_jit) {
      return false;
    }
  }
  vector<Column> narrow_cols;
  narrow_cols.reserve(needed_cols.size());
  for (const size_t c : needed_cols) {
    narrow_cols.push_back(src_schema.GetColumn(c));
  }
  Schema narrow_schema(string(src_schema.Name()), std::move(narrow_cols));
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
  (*operators)[filter_idx] = make_shared<FusedFilterProjectOp>(
      std::move(pred), projections, std::move(needed_cols),
      std::move(f_in_schema), std::move(narrow_schema), std::move(out_schema),
      /*evaluate_expressions=*/true);
  return true;
}

void FusePipelineStageOperators(PipelineGraph* graph) {
  if (graph == nullptr || EnvOff("TINYLAMB_DISABLE_FUSED_FILTER_PROJECT")) {
    return;
  }
  for (PipelineStage& stage : graph->stages) {
    for (size_t i = 0; i < stage.operators.size();) {
      const auto* proj_op = Dyn<const ProjectOp>(stage.operators[i].get());
      if (proj_op != nullptr && TryFuseFilterProjectIntoRange(
                                    &stage.operators, i, proj_op->Expressions(),
                                    proj_op->InputSchema(), nullptr)) {
        stage.operators.erase(stage.operators.begin() +
                              static_cast<std::ptrdiff_t>(i));
      } else {
        ++i;
      }
    }
  }
}

bool TryFuseSortOutputProjection(PipelineGraph* graph, LoweredStream* stream,
                                 const vector<NamedExpression>& columns,
                                 const Schema& src_schema,
                                 const Schema& out_schema) {
  if (stream == nullptr || !stream->operators.empty() || columns.empty()) {
    return false;
  }
  auto* sort_sink = FindUpstreamSink<OocSortSink>(graph, *stream);
  if (sort_sink == nullptr ||
      !SameColumnNames(sort_sink->OutputSchema(), src_schema)) {
    return false;
  }
  vector<size_t> raw_slots;
  if (!TryResolveSimpleColumns(src_schema, columns, &raw_slots)) {
    return false;
  }
  vector<slot_t> slots;
  slots.reserve(raw_slots.size());
  const auto& existing_proj = sort_sink->OutputProjection();
  for (const size_t off : raw_slots) {
    if (off > std::numeric_limits<slot_t>::max()) {
      return false;
    }
    if (existing_proj.has_value()) {
      if (off >= existing_proj->size()) {
        return false;
      }
      slots.push_back((*existing_proj)[off]);
    } else {
      slots.push_back(static_cast<slot_t>(off));
    }
  }
  sort_sink->SetOutputProjection(std::move(slots), out_schema);
  return true;
}

bool AreOperatorsRescannable(const OpVec& ops) {
  return rg::all_of(ops, [](const auto& op) {
    const PipelineOperator* p = op.get();
    return p != nullptr && (Dyn<const FilterOp>(p) != nullptr ||
                            Dyn<const ProjectOp>(p) != nullptr ||
                            Dyn<const FusedFilterProjectOp>(p) != nullptr ||
                            Dyn<const RenameOp>(p) != nullptr);
  });
}

const Index* ZigZagIndexOf(const Plan& plan) {
  if (!plan) {
    return nullptr;
  }
  switch (plan->NodeKind()) {
    case PK::kIndexScan:
      return &As<IndexScanPlan>(plan.get())->GetIndex();
    case PK::kIndexOnlyScan:
      return &As<IndexOnlyScanPlan>(plan.get())->GetIndex();
    case PK::kIndexSkipScan:
      return ZigZagIndexOf(As<IndexSkipScanPlan>(plan.get())->GetSource());
    default:
      return nullptr;
  }
}

void DumpWrappedStreamExplain(std::ostream& os, int indent,
                              std::string_view header, const SrcPtr& src,
                              const OpVec& ops) {
  os << string(static_cast<size_t>(std::max(0, indent)), ' ') << header << "\n";
  int cur = indent + 2;
  for (size_t i = ops.size(); i > 0; --i) {
    ops[i - 1]->DumpExplain(os, cur);
    cur += 2;
  }
  if (src != nullptr) {
    src->DumpExplain(os, cur);
  }
}

SrcPtr MakeSingleRowSource() {
  return make_shared<StreamingExecutorSource>(
      make_shared<ValuesExecutor>(vector<Row>{Row({})}), "Values");
}

class PipelineStreamExecutor final : public ExecutorBase {
 public:
  PipelineStreamExecutor(PipelineContext* pctx, SrcPtr source, OpVec ops,
                         string explain_name)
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
      if (const Status st = OpenStreamChain(pctx_, source_, ops_);
          st != Status::kSuccess) {
        FailWith(st);
        return 0;
      }
    }
    const StatusOr<bool> got = PullStreamChunk(pctx_, source_.get(), ops_,
                                               destination, max_rows, &eof_);
    if (!got.HasValue()) {
      FailWith(got.GetStatus());
      return 0;
    }
    return got.Value() ? destination->Size() : 0;
  }
  void Dump(std::ostream& output, int indent) const override {
    DumpStreamChain(output, indent, /*is_dump=*/true, source_, ops_);
    if (source_ == nullptr) {
      output << string(static_cast<size_t>(std::max(0, indent)), ' ')
             << explain_name_ << "\n";
    }
  }

 private:
  PipelineContext* pctx_{nullptr};
  SrcPtr source_;
  OpVec ops_;
  string explain_name_;
  bool opened_{false};
  bool eof_{false};
};

Executor MakeStreamExec(PipelineContext* pctx, SrcPtr src, OpVec ops,
                        const char* name) {
  return make_shared<PipelineStreamExecutor>(pctx, std::move(src),
                                             std::move(ops), name);
}

std::function<void(std::ostream&, int)> MakeWrappedExplain(string header,
                                                           SrcPtr src,
                                                           OpVec ops,
                                                           string tail = {}) {
  return [h = std::move(header), s = std::move(src), o = std::move(ops),
          t = std::move(tail)](std::ostream& os, int indent) {
    DumpWrappedStreamExplain(os, indent, h, s, o);
    if (!t.empty()) {
      os << string(static_cast<size_t>(std::max(0, indent + 2)), ' ') << t
         << "\n";
    }
  };
}

class LazyAdaptedPipelineSource final : public PipelineSource {
 public:
  LazyAdaptedPipelineSource(
      std::function<StatusOr<Executor>(PipelineContext*)> factory, string label,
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
      return Err(SC::kRuntimeError,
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
      out << string(static_cast<size_t>(std::max(0, indent)), ' ') << label_
          << "\n";
    }
  }
  [[nodiscard]] string Describe() const override { return label_; }

 private:
  std::function<StatusOr<Executor>(PipelineContext*)> factory_;
  string label_;
  std::function<void(std::ostream&, int)> explain_fn_;
  bool requires_buffer_memory_grant_{false};
  Executor exec_;
};

Expression SubstituteProjectColumns(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& proj_schema,
    const vector<NamedExpression>& proj_cols) {
  if (!expr) {
    return nullptr;
  }
  switch (expr->Type()) {
    case TT::kConstantValue:
      return expr;
    case TT::kColumnValue: {
      const int off = proj_schema.Offset(expr->AsColumnValue().GetColumnName());
      return (off >= 0 && static_cast<size_t>(off) < proj_cols.size())
                 ? proj_cols[static_cast<size_t>(off)].expression
                 : nullptr;
    }
    case TT::kBinaryExp: {
      const auto& bin = expr->AsBinaryExpression();
      Expression lhs =
          SubstituteProjectColumns(bin.Left(), proj_schema, proj_cols);
      Expression rhs =
          SubstituteProjectColumns(bin.Right(), proj_schema, proj_cols);
      return (lhs && rhs)
                 ? BinaryExpressionExp(std::move(lhs), bin.Op(), std::move(rhs))
                 : nullptr;
    }
    case TT::kUnaryExp: {
      const auto& un = expr->AsUnaryExpression();
      Expression child =
          SubstituteProjectColumns(un.Child(), proj_schema, proj_cols);
      return child ? UnaryExpressionExp(std::move(child), un.Op()) : nullptr;
    }
    case TT::kCastExp: {
      const auto& cast = expr->AsCastExpression();
      Expression child =
          SubstituteProjectColumns(cast.Child(), proj_schema, proj_cols);
      return child ? make_shared<CastExpression>(std::move(child),
                                                 cast.TargetTypeName(),
                                                 cast.ReturnNullOnError())
                   : nullptr;
    }
    default:
      return nullptr;
  }
}

SinkPtr TryFuseFilterStageAggregate(const AggregationPlan& plan,
                                    const vector<Expression>& agg_owners,
                                    LoweredStream* stream) {
  if (EnvOff("TINYLAMB_DISABLE_FUSED_FILTER_AGG") || !BytecodeEnabled() ||
      !plan.GroupKeys().empty() || plan.Aggregates().empty() ||
      plan.Aggregates().size() > 32 || plan.Child() == nullptr) {
    return nullptr;
  }
  const Schema agg_input_schema = plan.Child()->GetSchema();
  const Schema& out_schema = plan.GetSchema();
  if (out_schema.ColumnCount() != plan.Aggregates().size()) {
    return nullptr;
  }
  bool all_out_jit_ok = true;
  for (size_t i = 0; i < out_schema.ColumnCount(); ++i) {
    const Column& col = out_schema.GetColumn(i);
    if ((col.Type() == VT::kInt64 && !col.IsUnsigned()) ||
        col.Type() == VT::kDouble) {
      continue;
    }
    all_out_jit_ok = false;
    if (col.Type() != VT::kDate) {
      return nullptr;
    }
  }
  size_t op_count = stream->operators.size();
  while (op_count > 0 &&
         Dyn<const RenameOp>(stream->operators[op_count - 1].get()) !=
             nullptr) {
    --op_count;
  }
  const size_t skipped_renames = stream->operators.size() - op_count;
  size_t tail = 0;
  Expression predicate;
  const vector<NamedExpression>* proj_exprs = nullptr;
  Schema raw_schema = agg_input_schema;
  OpPtr fallback_filter;
  OpPtr fallback_project;
  if (op_count > 0) {
    const PipelineOperator* last = stream->operators[op_count - 1].get();
    if (const auto* fused_fp = Dyn<const FusedFilterProjectOp>(last)) {
      tail = 1 + skipped_renames;
      predicate = fused_fp->Predicate();
      proj_exprs = &fused_fp->Expressions();
      raw_schema = fused_fp->InputSchema();
      fallback_filter = make_shared<FilterOp>(predicate, raw_schema);
      fallback_project = make_shared<ProjectOp>(*proj_exprs, raw_schema);
    } else if (const auto* proj_op = Dyn<const ProjectOp>(last)) {
      proj_exprs = &proj_op->Expressions();
      raw_schema = proj_op->InputSchema();
      fallback_project = stream->operators[op_count - 1];
      tail = 1 + skipped_renames;
      if (op_count >= 2) {
        if (const auto* filter_op =
                Dyn<const FilterOp>(stream->operators[op_count - 2].get());
            filter_op != nullptr &&
            SchemasMatchColumns(filter_op->InputSchema(),
                                proj_op->InputSchema())) {
          tail = 2 + skipped_renames;
          predicate = filter_op->Predicate();
          raw_schema = filter_op->InputSchema();
          fallback_filter = stream->operators[op_count - 2];
        }
      }
    } else if (const auto* filter_op = Dyn<const FilterOp>(last);
               filter_op != nullptr &&
               SchemasMatchColumns(filter_op->InputSchema(),
                                   agg_input_schema)) {
      tail = 1 + skipped_renames;
      predicate = filter_op->Predicate();
      raw_schema = filter_op->InputSchema();
      fallback_filter = stream->operators[op_count - 1];
    }
  }
  if (predicate && ContainsQuery(predicate)) {
    return nullptr;
  }
  optional<BytecodeProgram> pred_bc;
  if (predicate) {
    pred_bc = BytecodeCompiler::Compile(predicate, raw_schema);
    if (!pred_bc || pred_bc->ResultType() != VT::kInt64) {
      return nullptr;
    }
  }
  vector<JitStageAggKind> agg_kinds;
  vector<optional<BytecodeProgram>> agg_bcs;
  vector<OocFusedFilterAggSink::ColumnarAggInput> columnar_inputs;
  agg_kinds.reserve(plan.Aggregates().size());
  agg_bcs.reserve(plan.Aggregates().size());
  columnar_inputs.reserve(plan.Aggregates().size());
  bool all_count_star = true;
  bool jit_capable = !EnvOff("TINYLAMB_DISABLE_STAGE_JIT") && all_out_jit_ok;
  for (const NamedExpression& named : plan.Aggregates()) {
    if (!named.expression || named.expression->Type() != TT::kAggregateExp) {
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
    const bool count_star =
        agg_type == AT::kCount &&
        (ae.Child() == nullptr ||
         (ae.Child()->Type() == TT::kColumnValue &&
          ae.Child()->AsColumnValue().GetColumnName().name == "*"));
    JitStageAggKind kind = JitStageAggKind::kCountStar;
    switch (agg_type) {
      case AT::kCount:
        kind = count_star ? JitStageAggKind::kCountStar
                          : JitStageAggKind::kCountExpr;
        break;
      case AT::kSum:
        kind = JitStageAggKind::kSumInt64;
        break;
      case AT::kAvg:
        kind = JitStageAggKind::kAvgDouble;
        break;
      case AT::kMin:
        kind = JitStageAggKind::kMinInt64;
        break;
      case AT::kMax:
        kind = JitStageAggKind::kMaxInt64;
        break;
      default:
        return nullptr;
    }
    if (!count_star && ae.Child() == nullptr) {
      return nullptr;
    }
    OocFusedFilterAggSink::ColumnarAggInput col_in;
    col_in.type = agg_type;
    col_in.is_count_star = count_star;
    agg_kinds.push_back(kind);
    if (count_star) {
      agg_bcs.emplace_back(nullopt);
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
    auto set_slot_if_valid = [&](const Expression& e, bool check_numeric) {
      const auto off = ResolveColumnExprOffset(raw_schema, e);
      if (!off.has_value() || *off > std::numeric_limits<slot_t>::max()) {
        return;
      }
      if (check_numeric) {
        const Column& cdef = raw_schema.GetColumn(*off);
        if (cdef.IsBool() ||
            (cdef.Type() != VT::kInt64 && cdef.Type() != VT::kDouble)) {
          return;
        }
      }
      col_in.direct_slot = static_cast<slot_t>(*off);
    };
    if (arg->Type() == TT::kColumnValue) {
      set_slot_if_valid(arg, /*check_numeric=*/false);
    } else if (agg_type == AT::kAvg && arg->Type() == TT::kCastExp) {
      const auto& cast = arg->AsCastExpression();
      if (cast.TargetValueType() == VT::kDouble) {
        set_slot_if_valid(cast.Child(), /*check_numeric=*/true);
      }
    }
    optional<BytecodeProgram> bc;
    if (jit_capable || !col_in.direct_slot.has_value()) {
      bc = BytecodeCompiler::Compile(arg, raw_schema);
      if (!bc) {
        if (!col_in.direct_slot.has_value()) {
          return nullptr;
        }
        jit_capable = false;
      } else {
        const ValueType rtype = bc->ResultType();
        if (rtype == VT::kDouble) {
          if (agg_type == AT::kSum) {
            agg_kinds.back() = JitStageAggKind::kSumDouble;
          } else if (agg_type == AT::kMin) {
            agg_kinds.back() = JitStageAggKind::kMinDouble;
          } else if (agg_type == AT::kMax) {
            agg_kinds.back() = JitStageAggKind::kMaxDouble;
          }
          jit_capable =
              jit_capable && (agg_type == AT::kSum || agg_type == AT::kAvg ||
                              agg_type == AT::kMin || agg_type == AT::kMax ||
                              agg_type == AT::kCount);
        } else if (rtype == VT::kInt64) {
          jit_capable = jit_capable && true;
        } else {
          jit_capable = false;
        }
        if (!col_in.direct_slot.has_value()) {
          if (rtype != VT::kInt64 && rtype != VT::kDouble &&
              rtype != VT::kDate) {
            return nullptr;
          }
          col_in.eval_bytecode = BytecodeProgram(*bc);
        }
      }
    }
    agg_bcs.push_back(std::move(bc));
    columnar_inputs.push_back(std::move(col_in));
  }
  // Keep unfiltered COUNT(*) on OocGroupAggSink::TryConsumeExactRowCount.
  if (tail == 0 && all_count_star) {
    return nullptr;
  }
  if (jit_capable) {
    vector<JitStageAggSpec> specs;
    specs.reserve(agg_kinds.size());
    for (size_t i = 0; i < agg_kinds.size(); ++i) {
      specs.push_back(JitStageAggSpec{
          .kind = agg_kinds[i],
          .expr = agg_bcs[i].has_value() ? &*agg_bcs[i] : nullptr,
      });
    }
    if (auto compiled = JitStageProgram::CompileFilterAggregate(
            pred_bc ? &*pred_bc : nullptr, specs, raw_schema)) {
      stream->operators.resize(stream->operators.size() - tail);
      return make_shared<OocFusedFilterAggSink>(
          std::move(*compiled), std::move(agg_kinds),
          std::move(fallback_filter), std::move(fallback_project),
          std::move(raw_schema), agg_input_schema, agg_owners, plan.Having(),
          out_schema, "FusedFilterAgg", plan.ToString());
    }
  }
  stream->operators.resize(stream->operators.size() - tail);
  return make_shared<OocFusedFilterAggSink>(
      std::move(pred_bc), std::move(columnar_inputs),
      std::move(fallback_filter), std::move(fallback_project),
      std::move(raw_schema), agg_input_schema, agg_owners, plan.Having(),
      out_schema, "FusedFilterAgg", plan.ToString());
}

optional<size_t> TraceColumnThroughOperators(const OpVec& ops, size_t col_idx,
                                             bool allow_filter_and_fused) {
  auto trace_proj = [&](const vector<NamedExpression>& exprs,
                        const Schema& in_schema) -> optional<size_t> {
    if (col_idx >= exprs.size()) {
      return nullopt;
    }
    return ResolveColumnExprOffset(in_schema, exprs[col_idx].expression);
  };
  for (size_t oi = ops.size(); oi > 0; --oi) {
    const PipelineOperator* op = ops[oi - 1].get();
    if (Dyn<const RenameOp>(op) != nullptr ||
        (allow_filter_and_fused && Dyn<const FilterOp>(op) != nullptr)) {
      continue;
    }
    optional<size_t> next;
    if (const auto* proj = Dyn<const ProjectOp>(op)) {
      next = trace_proj(proj->Expressions(), proj->InputSchema());
    } else if (const auto* fused = allow_filter_and_fused
                                       ? Dyn<const FusedFilterProjectOp>(op)
                                       : nullptr) {
      next = trace_proj(fused->Expressions(), fused->InputSchema());
    }
    if (!next.has_value()) {
      return nullopt;
    }
    col_idx = *next;
  }
  return col_idx;
}

void TryPushSelectionRowNumberLimit(const SelectionPlan& sel,
                                    const PipelineGraph& graph,
                                    const LoweredStream& stream) {
  if (sel.Src() == nullptr || sel.Predicate() == nullptr) {
    return;
  }
  auto* win_sink = FindUpstreamSink<OocWindowSink>(&graph, stream);
  if (win_sink == nullptr) {
    return;
  }
  const Schema& sel_src_schema = sel.Src()->GetSchema();
  const size_t win_input_cols = win_sink->InputSchema().ColumnCount();
  auto read_signed_const = [](const Expression& e, int64_t* out) {
    if (!e || e->Type() != TT::kConstantValue) {
      return false;
    }
    const Value& v = e->AsConstantValue().GetValue();
    if (v.type != VT::kInt64 || v.IsUnsigned()) {
      return false;
    }
    *out = v.value.int_value;
    return true;
  };
  for (const Expression& conjunct : SplitConjuncts(sel.Predicate())) {
    if (!conjunct || conjunct->Type() != TT::kBinaryExp) {
      continue;
    }
    const auto& bin = conjunct->AsBinaryExpression();
    const BinaryOperation op = bin.Op();
    const ColumnValue* col_expr = nullptr;
    int64_t bound = 0;
    bool col_left = true;
    if (bin.Left() && bin.Left()->Type() == TT::kColumnValue &&
        read_signed_const(bin.Right(), &bound)) {
      col_expr = &bin.Left()->AsColumnValue();
    } else if (bin.Right() && bin.Right()->Type() == TT::kColumnValue &&
               read_signed_const(bin.Left(), &bound)) {
      col_expr = &bin.Right()->AsColumnValue();
      col_left = false;
    } else {
      continue;
    }
    optional<size_t> upper;
    if ((col_left && op == BO::kLessThanEquals) ||
        (!col_left && op == BO::kGreaterThanEquals)) {
      upper = bound < 0 ? size_t{0} : static_cast<size_t>(bound);
    } else if ((col_left && op == BO::kLessThan) ||
               (!col_left && op == BO::kGreaterThan)) {
      upper = bound <= 1 ? size_t{0} : static_cast<size_t>(bound - 1);
    } else if (op == BO::kEquals) {
      upper = bound < 1 ? size_t{0} : static_cast<size_t>(bound);
    }
    if (!upper.has_value()) {
      continue;
    }
    const auto start =
        ResolveColumnOffset(sel_src_schema, col_expr->GetColumnName());
    const auto traced = start.has_value() ? TraceColumnThroughOperators(
                                                stream.operators, *start,
                                                /*allow_filter_and_fused=*/true)
                                          : nullopt;
    if (traced.has_value() && *traced >= win_input_cols) {
      (void)win_sink->TryEnableRowNumberLimit(*traced - win_input_cols, *upper);
    }
  }
}

void TryPushTopNHintToGroupAgg(PipelineGraph* graph,
                               const LoweredStream& stream,
                               const vector<KeySpec>& keys,
                               optional<size_t> limit, size_t offset,
                               bool with_ties) {
  if (with_ties || !limit.has_value() || keys.empty()) {
    return;
  }
  auto* agg_sink = FindUpstreamGroupAgg(graph, stream);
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
  hint.keep_count = SaturatingAdd(*limit, offset);
  hint.keys.reserve(keys.size());
  for (const KeySpec& ks : keys) {
    const auto start =
        ks.column_slot.has_value()
            ? ks.column_slot
            : ResolveColumnExprOffset(stream.schema, ks.expression);
    const auto traced =
        start.has_value()
            ? TraceColumnThroughOperators(stream.operators, *start,
                                          /*allow_filter_and_fused=*/false)
            : nullopt;
    if (!traced.has_value() || *traced >= agg_schema.ColumnCount()) {
      return;
    }
    hint.keys.push_back(OocGroupAggSink::TopKHintKey{
        .agg_output_slot = *traced,
        .ascending = ks.ascending,
        .nulls_first = ks.nulls_first.value_or(ks.ascending),
        .collation = ks.collation,
    });
  }
  agg_sink->SetTopKHint(std::move(hint));
}

bool TryBuildSplitVectorScan(const SelectionPlan& sel, TransactionContext& ctx,
                             PipelineGraph* graph, LoweredStream* out) {
  if (sel.ChildAppliesPredicate() ||
      EnvOff("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN")) {
    return false;
  }
  Plan scan_ref = sel.Src();
  const PlanBase* scan_node = scan_ref.get();
  if (scan_node != nullptr && scan_node->NodeKind() == PK::kRelationRename) {
    if (const auto& inner = As<RelationRenamePlan>(scan_node)->GetSource()) {
      scan_ref = inner;
      scan_node = scan_ref.get();
    }
  }
  if (scan_node == nullptr || scan_node->NodeKind() != PK::kFullScan) {
    return false;
  }
  const auto* fsp = As<FullScanPlan>(scan_node);
  CosineRangeFilter vrf;
  if (fsp->ScanSource() == nullptr ||
      !TryExtractCosineRangeFilter(sel.Predicate(), sel.Src()->GetSchema(),
                                   &vrf)) {
    return false;
  }
  slot_t table_col = vrf.schema_col;
  if (const auto& proj = fsp->Projection(); proj.has_value()) {
    if (vrf.schema_col >= proj->size()) {
      return false;
    }
    table_col = (*proj)[vrf.schema_col];
  }
  auto build_scan = [src_plan = scan_ref, table_col, query = vrf.query,
                     threshold = vrf.threshold, strict_less = vrf.strict_less](
                        TransactionContext& tctx) -> Executor {
    const auto* sp = As<FullScanPlan>(src_plan.get());
    optional<ColumnName> clustered_order;
    if (const slot_t c = sp->ClusteredColumn(); c != kNoClusteredColumn) {
      clustered_order = sp->ScanSource()->GetSchema().GetColumn(c).Name();
    }
    auto full_scan = make_shared<FullScan>(
        tctx.txn_, *sp->ScanSource(), sp->MaxRows(), sp->LockRows(),
        sp->WaitForWriteIntent(), std::move(clustered_order), sp->Projection());
    full_scan->SetVectorRangeFilter(table_col, query, threshold, strict_less);
    return full_scan;
  };
  auto src = make_shared<StreamingExecutorSource>(
      build_scan(ctx), sel.Src()->ToString(),
      [build_scan](PipelineContext* pctx) -> Executor {
        return (pctx != nullptr && pctx->txn != nullptr)
                   ? build_scan(*pctx->txn)
                   : nullptr;
      });
  SetStreamSource(out, src, sel.Src()->GetSchema());
  RecordSingleLeafOrigin(fsp, std::move(src), graph, out);
  out->operators.push_back(
      make_shared<FilterOp>(sel.Predicate(), sel.Src()->GetSchema()));
  out->schema = sel.GetSchema();
  return true;
}

OocHashJoinSpec BuildEquiHashJoinSpec(const ProductPlan& prod,
                                      vector<slot_t> left_slots,
                                      vector<slot_t> right_slots,
                                      bool allow_semi_reduction) {
  OocHashJoinSpec spec;
  spec.left_cols = std::move(left_slots);
  spec.right_cols = std::move(right_slots);
  spec.left_schema = prod.Left()->GetSchema();
  spec.right_schema = prod.Right()->GetSchema();
  spec.kind = prod.Kind();
  spec.key_null_safe = prod.KeyNullSafe();
  spec.semi_reduction = allow_semi_reduction && prod.PrefersSemiReduction();
  if (spec.semi_reduction) {
    spec.semi_reduction_max_domain_keys =
        PipelineLowering::SemiReductionMaxDomainKeysForTest();
  }
  const bool any_null_safe =
      rg::any_of(spec.key_null_safe, [](bool s) { return s; });
  spec.dynamic_filter = prod.PrefersDynamicFilter() &&
                        spec.kind == JK::kInner && !any_null_safe &&
                        !spec.left_cols.empty() &&
                        spec.left_cols.size() == spec.right_cols.size();
  if (prod.ResidualNote() &&
      (spec.kind == JK::kLeftOuter || spec.kind == JK::kRightOuter ||
       spec.kind == JK::kFullOuter || spec.kind == JK::kInner ||
       spec.kind == JK::kSemi || spec.kind == JK::kAnti ||
       spec.kind == JK::kNullAwareAnti)) {
    spec.residual_predicate = prod.ResidualNote();
    spec.residual_schema = spec.left_schema + spec.right_schema;
  }
  spec.build_left = prod.BuildLeft();
  const Plan& build_plan = spec.build_left ? prod.Left() : prod.Right();
  const Plan& probe_plan = spec.build_left ? prod.Right() : prod.Left();
  spec.estimated_build_bytes =
      EstimateStreamMemoryBytes(build_plan.get(), /*extra_per_row=*/32);
  spec.estimated_probe_rows =
      std::max<size_t>(1, probe_plan ? probe_plan->EmitRowCount() : 1);
  return spec;
}

void ScheduleHashBuild(PipelineGraph* graph, const ProductPlan* prod,
                       const shared_ptr<OocHashJoinContext>& join_ctx,
                       SrcPtr src, OpVec ops, bool record_rpt) {
  const char* label = join_ctx->spec.build_left ? "HashBuildLeft" : "HashBuild";
  const bool is_leaf_scan =
      Dyn<const ParallelTableScanSource>(src.get()) != nullptr ||
      Dyn<const StreamingExecutorSource>(src.get()) != nullptr;
  auto sink = make_shared<OocHashBuildSink>(join_ctx, label);
  const size_t sid =
      PushStage(graph, "", std::move(src), std::move(ops), std::move(sink));
  if (is_leaf_scan && join_ctx->semi_probe_domain == nullptr) {
    graph->stages[sid].independent_build = true;
  }
  if (record_rpt && prod != nullptr && g_rpt_tracker != nullptr &&
      !g_rpt_tracker->recording_transfer_scan) {
    g_rpt_tracker->join_builds[prod] = RptLoweringTracker::JoinBuildRecord{
        .join_ctx = join_ctx, .build_stage_id = sid};
  }
}

vector<Expression> ExtractGroupKeyExprs(
    const vector<NamedExpression>& group_keys) {
  vector<Expression> exprs;
  exprs.reserve(group_keys.size());
  for (const NamedExpression& gk : group_keys) {
    exprs.push_back(gk.expression);
  }
  return exprs;
}

shared_ptr<OocGroupAggSink> MakeAggSink(const AggregationPlan& agg,
                                        vector<Expression> group_key_exprs,
                                        vector<Expression> agg_owners,
                                        const Schema& agg_schema) {
  auto sink = make_shared<OocGroupAggSink>(
      agg.Child()->GetSchema(), std::move(group_key_exprs),
      std::move(agg_owners), agg_schema, agg.StrategyName());
  sink->SetExplainHeader(agg.ToString());
  if (agg.Having()) {
    sink->SetHavingPredicate(agg.Having());
  }
  return sink;
}

void TryFoldTrailingFilterIntoAgg(OpVec* ops, const Schema& child_schema,
                                  OocGroupAggSink* agg_sink) {
  if (EnvOff("TINYLAMB_DISABLE_FUSED_FILTER_AGG") || ops->empty()) {
    return;
  }
  const auto* filter_op = Dyn<const FilterOp>(ops->back().get());
  if (filter_op != nullptr && filter_op->Predicate() != nullptr &&
      !ContainsQuery(filter_op->Predicate()) &&
      SameColumnNames(filter_op->InputSchema(), child_schema)) {
    agg_sink->SetInputFilter(filter_op->Predicate());
    ops->pop_back();
  }
}

Status AppendAggOrderSortIfNeeded(PipelineGraph* graph, LoweredStream* out,
                                  const AggregationPlan& agg,
                                  const Schema& agg_schema) {
  if (agg.GroupKeys().empty() || agg.Strategy() == AggregationStrategy::kHash) {
    return Status::kSuccess;
  }
  // SortAggregate/StreamAggregate promise ascending NULLS FIRST by group keys.
  vector<KeySpec> order_keys;
  order_keys.reserve(agg.GroupKeys().size());
  for (size_t i = 0; i < agg.GroupKeys().size(); ++i) {
    order_keys.push_back(KeySpec{
        .expression = ColumnValueExp(agg_schema.GetColumn(i).Name()),
        .ascending = true,
        .nulls_first = true,
        .collation = Collation::kNone,
        .column_slot = i,
    });
  }
  auto sort_sink = make_shared<OocSortSink>(std::move(order_keys), agg_schema,
                                            nullopt, 0, "AggregateOrder");
  return PipelineLowering::BreakWithSink(graph, out, std::move(sort_sink),
                                         "AggregateOrder", agg_schema);
}

optional<LoweredStream::ScanOrigin> ProjectGroupKeyScanOrigin(
    const AggregationPlan& agg, const vector<Expression>& group_key_exprs,
    const Schema& agg_schema,
    const optional<LoweredStream::ScanOrigin>& child_origin) {
  if (group_key_exprs.empty() || !child_origin.has_value() ||
      agg.Child() == nullptr ||
      agg.OrderCollation() == Collation::kCaseInsensitive) {
    return nullopt;
  }
  const Schema& child_schema = agg.Child()->GetSchema();
  const size_t out_cols = agg_schema.ColumnCount();
  LoweredStream::ScanOrigin next_origin;
  next_origin.leaves = child_origin->leaves;
  next_origin.output_to_leaf_idx.assign(out_cols, 0U);
  next_origin.output_to_leaf_col.assign(out_cols, ColumnName{});
  bool any_mapped = false;
  for (size_t i = 0; i < group_key_exprs.size() && i < out_cols; ++i) {
    if (CollationOfExpression(group_key_exprs[i]) ==
        Collation::kCaseInsensitive) {
      continue;
    }
    const auto off = ResolveColumnExprOffset(child_schema, group_key_exprs[i]);
    if (off.has_value() && *off < child_origin->output_to_leaf_col.size() &&
        *off < child_origin->output_to_leaf_idx.size() &&
        !child_origin->output_to_leaf_col[*off].name.empty()) {
      next_origin.output_to_leaf_idx[i] =
          child_origin->output_to_leaf_idx[*off];
      next_origin.output_to_leaf_col[i] =
          child_origin->output_to_leaf_col[*off];
      any_mapped = true;
    }
  }
  return any_mapped
             ? optional<LoweredStream::ScanOrigin>(std::move(next_origin))
             : nullopt;
}

shared_ptr<OocCrossJoinContext> MakeCrossJoinContext(
    JoinKind kind, const Schema& left_schema, const Schema& right_schema,
    const Schema& output_schema, Expression residual, bool prefer_bnl,
    const SrcPtr& right_src, const OpVec& right_ops) {
  auto ctx = make_shared<OocCrossJoinContext>();
  ctx->kind = kind;
  ctx->left_width = left_schema.ColumnCount();
  ctx->right_width = right_schema.ColumnCount();
  ctx->left_schema = left_schema;
  ctx->right_schema = right_schema;
  ctx->combined_schema = left_schema + right_schema;
  ctx->output_schema = output_schema;
  ctx->residual = std::move(residual);
  ctx->residual_conjuncts = SplitConjuncts(ctx->residual);
  ctx->prefer_bnl = prefer_bnl;
  ctx->SetRightExplain(right_src, right_ops);
  return ctx;
}

shared_ptr<OocLazyCrossJoinSource> BuildLateMatCrossFallback(
    Transaction& txn, const Table& rtbl, const vector<slot_t>& rproj,
    const Schema& left_schema, const Schema& out_schema, const Expression& pred,
    SrcPtr lsrc, OpVec lops, const char* scan_label) {
  const Schema& right_phys = rtbl.GetSchema();
  vector<Column> rcols_def;
  rcols_def.reserve(out_schema.ColumnCount() - left_schema.ColumnCount());
  for (size_t i = left_schema.ColumnCount(); i < out_schema.ColumnCount();
       ++i) {
    rcols_def.push_back(out_schema.GetColumn(i));
  }
  const Schema right_out("", std::move(rcols_def));
  vector<NamedExpression> proj_items;
  proj_items.reserve(right_out.ColumnCount());
  for (size_t i = 0; i < right_out.ColumnCount(); ++i) {
    proj_items.emplace_back(
        right_out.GetColumn(i).Name().ToString(),
        ColumnValueExp(right_phys.GetColumn(rproj[i]).Name()));
  }
  Executor right_scan = make_shared<Projection>(
      std::move(proj_items), right_phys, make_shared<FullScan>(txn, rtbl));
  auto rsrc =
      make_shared<StreamingExecutorSource>(std::move(right_scan), scan_label);
  auto cross_ctx =
      MakeCrossJoinContext(JK::kInner, left_schema, right_out, out_schema, pred,
                           /*prefer_bnl=*/true, rsrc, {});
  return make_shared<OocLazyCrossJoinSource>(
      std::move(cross_ctx),
      InStream{.source = std::move(lsrc),
               .operators = std::move(lops),
               .schema = left_schema},
      InStream{
          .source = std::move(rsrc), .operators = {}, .schema = right_out});
}

OocScanFallbackFactory MakeFullScanFallbackFactory(
    const Table* table, Expression where,
    optional<Schema> project_to = nullopt) {
  return [table, where = std::move(where),
          project_to = std::move(project_to)](PipelineContext* pctx) -> SrcPtr {
    Executor scan = make_shared<FullScan>(pctx->txn->txn_, *table);
    if (where) {
      scan = make_shared<Selection>(where, table->GetSchema(), std::move(scan));
    }
    if (project_to.has_value()) {
      vector<NamedExpression> columns;
      columns.reserve(project_to->ColumnCount());
      for (size_t i = 0; i < project_to->ColumnCount(); ++i) {
        columns.emplace_back(project_to->GetColumn(i).Name());
      }
      if (!SameColumnNames(*project_to, table->GetSchema())) {
        scan = make_shared<Projection>(std::move(columns), table->GetSchema(),
                                       std::move(scan));
      }
    }
    return make_shared<StreamingExecutorSource>(std::move(scan), "FullScan");
  };
}

OocHashJoinSpec BuildRightTableHashSpec(
    const vector<slot_t>& lkeys, const vector<slot_t>& rkeys,
    const Schema& left_schema, const Schema& right_schema, JoinKind kind,
    const vector<bool>& key_null_safe, const Expression& residual) {
  OocHashJoinSpec spec;
  spec.left_cols = lkeys;
  spec.right_cols = rkeys;
  spec.left_schema = left_schema;
  spec.right_schema = right_schema;
  spec.kind = kind;
  spec.key_null_safe = key_null_safe;
  spec.residual_predicate = residual;
  spec.residual_schema = left_schema + right_schema;
  spec.build_left = false;
  return spec;
}

bool TryBuildHashProbeAgg(const AggregationPlan& agg,
                          vector<Expression>* agg_owners,
                          TransactionContext& ctx,
                          const CustomPlanLowerer& custom_hook,
                          PipelineGraph* graph, LoweredStream* out,
                          Status* status_out) {
  if (EnvOff("TINYLAMB_DISABLE_FUSED_HASH_PROBE_AGG")) {
    return false;
  }
  const PlanBase* cur = agg.Child().get();
  OpVec rev_post_ops;
  while (cur != nullptr) {
    if (cur->NodeKind() == PK::kRelationRename) {
      const auto* rename = As<RelationRenamePlan>(cur);
      if (rename->IsSharedCte()) {
        return false;
      }
      if (!rename->RelationName().empty() || !rename->PhysicalName().empty()) {
        rev_post_ops.push_back(make_shared<RenameOp>(rename->PhysicalName(),
                                                     rename->RelationName()));
      }
      cur = rename->GetSource().get();
    } else if (cur->NodeKind() == PK::kSelection) {
      const auto* sel = As<SelectionPlan>(cur);
      if (!sel->Predicate() || ContainsQuery(sel->Predicate())) {
        return false;
      }
      rev_post_ops.push_back(
          make_shared<FilterOp>(sel->Predicate(), sel->Src()->GetSchema()));
      cur = sel->Src().get();
    } else if (cur->NodeKind() == PK::kProjection) {
      const auto* proj = As<ProjectionPlan>(cur);
      if (rg::any_of(proj->Columns(), [](const NamedExpression& ne) {
            return ne.expression && ContainsQuery(ne.expression);
          })) {
        return false;
      }
      rev_post_ops.push_back(make_shared<ProjectOp>(
          proj->Columns(), proj->GetSource()->GetSchema()));
      cur = proj->GetSource().get();
    } else {
      break;
    }
  }
  if (cur == nullptr || cur->NodeKind() != PK::kProduct) {
    return false;
  }
  const auto* prod = As<ProductPlan>(cur);
  const JoinKind jk = prod->Kind();
  vector<slot_t> left_slots;
  vector<slot_t> right_slots;
  const bool eligible =
      (jk == JK::kInner || jk == JK::kLeftOuter || jk == JK::kSemi ||
       jk == JK::kAnti) &&
      prod->Right() != nullptr && !prod->Lookup().has_value() &&
      !prod->LeftKeys().empty() && !prod->RightKeys().empty() &&
      (!prod->PrefersSemiReduction() || (jk != JK::kSemi && jk != JK::kAnti)) &&
      (!prod->ResidualNote() || !ContainsQuery(prod->ResidualNote())) &&
      (jk == JK::kInner || !prod->BuildLeft()) &&
      ResolveKeyOffsets(prod->Left()->GetSchema(), prod->LeftKeys(),
                        &left_slots) &&
      ResolveKeyOffsets(prod->Right()->GetSchema(), prod->RightKeys(),
                        &right_slots);
  if (!eligible) {
    return false;
  }
  *status_out = [&]() -> Status {
    OocHashJoinSpec spec = BuildEquiHashJoinSpec(
        *prod, std::move(left_slots), std::move(right_slots),
        /*allow_semi_reduction=*/false);
    const Plan& build_plan = spec.build_left ? prod->Left() : prod->Right();
    const Plan& probe_plan = spec.build_left ? prod->Right() : prod->Left();
    LoweredStream build_stream;
    RETURN_IF_FAIL(PipelineLowering::LowerNode(build_plan, ctx, custom_hook,
                                               graph, &build_stream));
    auto join_ctx = make_shared<OocHashJoinContext>(std::move(spec));
    join_ctx->build_source_weak = build_stream.source;
    join_ctx->SetBuildOpsExplain(build_stream.operators);
    ScheduleHashBuild(graph, prod, join_ctx, std::move(build_stream.source),
                      std::move(build_stream.operators), /*record_rpt=*/true);
    LoweredStream probe_stream;
    RETURN_IF_FAIL(PipelineLowering::LowerNode(probe_plan, ctx, custom_hook,
                                               graph, &probe_stream));
    AttachJoinDynamicFilter(*prod,
                            join_ctx->spec.build_left
                                ? join_ctx->spec.right_cols
                                : join_ctx->spec.left_cols,
                            probe_stream, &join_ctx->spec);
    const Schema& agg_schema = agg.GetSchema();
    auto agg_sink = MakeAggSink(agg, ExtractGroupKeyExprs(agg.GroupKeys()),
                                std::move(*agg_owners), agg_schema);
    OpVec post_join_ops(std::make_move_iterator(rev_post_ops.rbegin()),
                        std::make_move_iterator(rev_post_ops.rend()));
    TryFoldTrailingFilterIntoAgg(&post_join_ops, agg.Child()->GetSchema(),
                                 agg_sink.get());
    auto fused_sink = make_shared<OocFusedHashProbeAggSink>(
        std::move(join_ctx), std::move(post_join_ops), std::move(agg_sink),
        "FusedHashProbeAgg");
    *out = std::move(probe_stream);
    RETURN_IF_FAIL(PipelineLowering::BreakWithSink(
        graph, out, std::move(fused_sink), "FusedHashProbeAgg", agg_schema));
    RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, agg, agg_schema));
    out->schema = agg_schema;
    return Status::kSuccess;
  }();
  return true;
}

}  // namespace

Status PipelineLowering::BreakWithSink(PipelineGraph* graph,
                                       LoweredStream* stream, SinkPtr sink,
                                       const string& stage_name,
                                       const Schema& out_schema,
                                       bool preserve_scan_origin) {
  auto binding = make_shared<DeferredPipelineSource>(stage_name + "Output");
  binding->SetUpstreamStageId(graph->stages.size());
  PushStage(graph, stage_name, std::move(stream->source),
            std::move(stream->operators), std::move(sink), binding);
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
    return ReturnSource(out, make_shared<EmptyPipelineSource>(), Schema());
  }
  if (custom_hook) {
    ASSIGN_OR_RETURN(bool, handled, custom_hook(plan, ctx, graph, out));
    if (handled) {
      return Status::kSuccess;
    }
  }
  const PlanBase* base = plan.get();
  // 1. Streaming leaf sources.
  if (base->NodeKind() == PK::kFullScan) {
    const auto* fsp = As<FullScanPlan>(base);
    if (fsp->ScanSource() != nullptr && !fsp->LockRows() &&
        fsp->MaxRows() == kMaxSizeT && !fsp->ReportsClusteredOrder() &&
        !EnvOff("TINYLAMB_DISABLE_PARALLEL_SCAN")) {
      const bool explain_as_parallel =
          fsp->GetStats().Rows() >= kParallelScanMinRows;
      const bool fresh_stats = fsp->GetStats().Rows() > 0 &&
                               fsp->GetStats().LayoutGeneration() ==
                                   fsp->ScanSource()->LayoutGeneration();
      auto src = make_shared<ParallelTableScanSource>(
          fsp->ScanSource(), fsp->GetSchema(), fsp->Projection(),
          explain_as_parallel ? fsp->PeekCompares()
                              : vector<IntegerPeekCompare>{},
          /*pages_per_morsel=*/8, explain_as_parallel,
          fresh_stats ? optional<size_t>(fsp->GetStats().Rows()) : nullopt,
          fsp->ToString());
      SetStreamSource(out, src, plan->GetSchema());
      RecordSingleLeafOrigin(base, std::move(src), graph, out);
      return Status::kSuccess;
    }
  }
  if (IsStreamingLeafPlan(base)) {
    optional<uint64_t> exact_leaf_rows;
    if (base->NodeKind() == PK::kEmpty) {
      exact_leaf_rows = 0;
    } else if (base->NodeKind() == PK::kDummyScan) {
      exact_leaf_rows = 1;
    } else if (base->NodeKind() == PK::kValues) {
      exact_leaf_rows = As<ValuesPlan>(base)->EmitRowCount();
    }
    auto src = make_shared<StreamingExecutorSource>(
        plan->EmitExecutor(ctx), plan->ToString(),
        [plan](PipelineContext* pctx) -> Executor {
          return (pctx != nullptr && pctx->txn != nullptr)
                     ? plan->EmitExecutor(*pctx->txn)
                     : nullptr;
        },
        exact_leaf_rows);
    SetStreamSource(out, src, plan->GetSchema());
    RecordSingleLeafOrigin(base, std::move(src), graph, out);
    return Status::kSuccess;
  }
  const LowerCtx lower{.ctx = ctx, .hook = custom_hook, .graph = graph};
  const PK kind = base->NodeKind();
  if (kind == PK::kRelationRename) {
    const auto* rename = As<RelationRenamePlan>(base);
    if (rename->IsSharedCte() && rename->GetSource() != nullptr) {
      const void* cte_key = rename->GetSource().get();
      shared_ptr<OocSharedCteState> cte_state;
      if (auto it = graph->shared_cte_states.find(cte_key);
          it != graph->shared_cte_states.end()) {
        cte_state = static_pointer_cast<OocSharedCteState>(it->second);
      } else {
        cte_state =
            make_shared<OocSharedCteState>(rename->GetSource()->GetSchema());
        graph->shared_cte_states.emplace(cte_key, cte_state);
        LoweredStream cte_stream;
        RETURN_IF_FAIL(lower(rename->GetSource(), &cte_stream));
        PushStage(graph, "SharedCteMaterialize", std::move(cte_stream.source),
                  std::move(cte_stream.operators),
                  make_shared<OocSharedCteSink>(cte_state));
      }
      SetStreamSource(out, make_shared<OocSharedCteSource>(cte_state),
                      rename->GetSchema());
      if (!rename->RelationName().empty() || !rename->PhysicalName().empty()) {
        out->operators.push_back(make_shared<RenameOp>(rename->PhysicalName(),
                                                       rename->RelationName()));
      }
      out->schema = rename->GetSchema();
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(lower(rename->GetSource(), out));
    if (!rename->RelationName().empty() || !rename->PhysicalName().empty()) {
      out->operators.push_back(make_shared<RenameOp>(rename->PhysicalName(),
                                                     rename->RelationName()));
    }
    out->schema = rename->GetSchema();
    return Status::kSuccess;
  }
  if (kind == PK::kSelection) {
    const auto* sel = As<SelectionPlan>(base);
    if (TryBuildSplitVectorScan(*sel, ctx, graph, out)) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(lower(sel->Src(), out));
    bool enforced = sel->ChildAppliesPredicate();
    if (!enforced && sel->Predicate() != nullptr) {
      const bool only_renames = rg::all_of(out->operators, [](const auto& op) {
        return Dyn<const RenameOp>(op.get()) != nullptr;
      });
      if (only_renames) {
        if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
            ptss != nullptr && ptss->TablePtr() != nullptr &&
            ptss->TablePtr()->SearchIndexCount() > 0 &&
            !EnvOff("TINYLAMB_DISABLE_SEARCH_INDEX")) {
          const Table& tbl = *ptss->TablePtr();
          const Schema& filter_sc = sel->Src()->GetSchema();
          const auto& proj = ptss->ProjectionSlots();
          for (const Expression& conj : SplitConjuncts(sel->Predicate())) {
            const auto matched =
                relational_detail::MatchSearchIndexPredicate(conj);
            if (!matched) {
              continue;
            }
            const int off = filter_sc.Offset(matched->column);
            if (off < 0 || (proj.has_value() &&
                            static_cast<size_t>(off) >= proj->size())) {
              continue;
            }
            const slot_t tcol = proj.has_value()
                                    ? (*proj)[static_cast<size_t>(off)]
                                    : static_cast<slot_t>(off);
            if (!matched->exact &&
                tbl.GetSchema().GetColumn(tcol).GetCollation() != 0) {
              continue;
            }
            bool bound = false;
            for (size_t i = 0; i < tbl.SearchIndexCount(); ++i) {
              if (tbl.GetSearchIndex(i).sc_.key_.front() == tcol) {
                ptss->SetSearchIndexHint(i, matched->query, matched->exact);
                bound = true;
                break;
              }
            }
            if (bound) {
              break;
            }
          }
        }
      }
    }
    if (!enforced && out->operators.empty()) {
      if (auto* ses = Dyn<StreamingExecutorSource>(out->source.get())) {
        if (const auto* idx = Dyn<const IndexScan>(ses->Underlying().get())) {
          enforced = idx->EnforcesIntegerPredicate(sel->Predicate());
        }
      } else if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
                 ptss != nullptr && ptss->ExplainAsParallel() &&
                 !EnvOff("TINYLAMB_DISABLE_WORKER_SCAN_FILTER") &&
                 !ContainsQuery(sel->Predicate()) && BytecodeEnabled()) {
        vector<Expression> conjuncts = SplitConjuncts(sel->Predicate());
        if (ptss->HasRowFilter()) {
          const auto& existing = ptss->RowFilterConjuncts();
          const bool all_covered =
              rg::all_of(conjuncts, [&](const Expression& c) {
                if (!c) {
                  return true;
                }
                const string cs = c->ToString();
                return rg::any_of(existing, [&](const Expression& e) {
                  return e && e->ToString() == cs;
                });
              });
          if (all_covered) {
            enforced = true;
          }
        } else {
          auto filter = relational_detail::CompileScanFilter(
              conjuncts, sel->Src()->GetSchema());
          auto programs = relational_detail::CompileWorkerFilter(
              filter, sel->Src()->GetSchema());
          if (programs.complete) {
            ptss->SetRowFilter(std::move(conjuncts), std::move(filter),
                               std::move(programs));
            enforced = true;
          }
        }
      }
    }
    if (!enforced && out->operators.empty() && sel->Predicate() != nullptr) {
      if (auto* agg_sink = FindUpstreamGroupAgg(graph, *out);
          agg_sink != nullptr && !agg_sink->OutputLimit().has_value() &&
          SameColumnNames(sel->Src()->GetSchema(), agg_sink->OutputSchema())) {
        agg_sink->SetHavingPredicate(
            agg_sink->HavingPredicate()
                ? BinaryExpressionExp(agg_sink->HavingPredicate(), BO::kAnd,
                                      sel->Predicate())
                : sel->Predicate());
        enforced = true;
      }
    }
    if (!enforced && sel->Predicate() != nullptr) {
      TryPushSelectionRowNumberLimit(*sel, *graph, *out);
    }
    if (!enforced) {
      out->operators.push_back(
          make_shared<FilterOp>(sel->Predicate(), sel->Src()->GetSchema()));
    }
    out->schema = sel->GetSchema();
    return Status::kSuccess;
  }
  if (kind == PK::kProjection) {
    const auto* proj = As<ProjectionPlan>(base);
    RETURN_IF_FAIL(lower(proj->GetSource(), out));
    if (auto* ses = Dyn<StreamingExecutorSource>(out->source.get())) {
      if (auto* idx = Dyn<IndexScan>(ses->Underlying().get())) {
        if (out->operators.empty()) {
          if (idx->TrySetSparseProjection(proj->Columns())) {
            ses->DisableReset();
          }
        } else if (out->operators.size() == 1) {
          if (const auto* fop = Dyn<const FilterOp>(out->operators[0].get());
              fop != nullptr &&
              idx->TrySetSparseProjection(proj->Columns(), fop->Predicate())) {
            ses->DisableReset();
          }
        }
      }
    }
    const Schema& src_schema = proj->GetSource()->GetSchema();
    if (out->scan_origin.has_value()) {
      LoweredStream::ScanOrigin next_origin = std::move(*out->scan_origin);
      vector<size_t> remapped_idx(proj->Columns().size(), 0U);
      vector<ColumnName> remapped_col(proj->Columns().size());
      for (size_t i = 0; i < proj->Columns().size(); ++i) {
        const auto off =
            ResolveColumnExprOffset(src_schema, proj->Columns()[i].expression);
        if (off.has_value() && *off < next_origin.output_to_leaf_col.size() &&
            *off < next_origin.output_to_leaf_idx.size()) {
          remapped_idx[i] = next_origin.output_to_leaf_idx[*off];
          remapped_col[i] = next_origin.output_to_leaf_col[*off];
        }
      }
      next_origin.output_to_leaf_idx = std::move(remapped_idx);
      next_origin.output_to_leaf_col = std::move(remapped_col);
      out->scan_origin = std::move(next_origin);
    }
    bool fused = TryFuseSortOutputProjection(graph, out, proj->Columns(),
                                             src_schema, proj->GetSchema()) ||
                 TryFuseFilterProjectIntoRange(
                     &out->operators, out->operators.size(), proj->Columns(),
                     src_schema, &proj->GetSchema());
    if (!fused && out->operators.empty()) {
      if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
          ptss != nullptr && ptss->HasRowFilter() &&
          !ptss->RowFilterConjuncts().empty()) {
        vector<size_t> dummy;
        if (!TryResolveSimpleColumns(src_schema, proj->Columns(), &dummy)) {
          Expression pred = ptss->RowFilterConjuncts()[0];
          for (size_t ci = 1; ci < ptss->RowFilterConjuncts().size(); ++ci) {
            pred = (pred && ptss->RowFilterConjuncts()[ci])
                       ? BinaryExpressionExp(std::move(pred), BO::kAnd,
                                             ptss->RowFilterConjuncts()[ci])
                       : nullptr;
          }
          if (pred) {
            OpVec probe_ops{make_shared<FilterOp>(std::move(pred), src_schema)};
            if (TryFuseFilterProjectIntoRange(&probe_ops, 1, proj->Columns(),
                                              src_schema, &proj->GetSchema())) {
              ptss->ClearRowFilter();
              out->operators.push_back(std::move(probe_ops[0]));
              fused = true;
            }
          }
        }
      }
    }
    if (!fused) {
      out->operators.push_back(
          make_shared<ProjectOp>(proj->Columns(), src_schema));
    }
    out->schema = proj->GetSchema();
    return Status::kSuccess;
  }
  if (kind == PK::kLimit) {
    const auto* lim = As<LimitPlan>(base);
    RETURN_IF_FAIL(lower(lim->Src(), out));
    const bool has_limit = lim->LimitCount() > 0;
    if (has_limit && lim->LimitOffset() == 0 && out->operators.empty()) {
      if (auto* agg_sink = FindUpstreamGroupAgg(graph, *out)) {
        agg_sink->SetOutputLimit(
            agg_sink->OutputLimit().has_value()
                ? std::min(*agg_sink->OutputLimit(), lim->LimitCount())
                : lim->LimitCount());
      }
    }
    out->operators.push_back(
        make_shared<LimitOp>(lim->LimitCount(), lim->LimitOffset(), has_limit));
    out->schema = lim->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }
  if (kind == PK::kSortDistinct) {
    const auto* sd = As<SortDistinctPlan>(base);
    RETURN_IF_FAIL(lower(sd->Child(), out));
    out->operators.push_back(make_shared<AdjacentDistinctOp>());
    out->schema = sd->GetSchema();
    out->scan_origin.reset();
    return Status::kSuccess;
  }
  if (kind == PK::kSort) {
    const auto* sort = As<SortPlan>(base);
    RETURN_IF_FAIL(lower(sort->Child(), out));
    auto sink = make_shared<OocSortSink>(ToSortKeySpecs(sort->Keys()),
                                         sort->Child()->GetSchema(), nullopt, 0,
                                         sort->StrategyName());
    return BreakWithSink(graph, out, std::move(sink), sort->StrategyName(),
                         sort->GetSchema());
  }
  if (kind == PK::kTopN) {
    const auto* topn = As<TopNPlan>(base);
    RETURN_IF_FAIL(lower(topn->Child(), out));
    auto keys = ToSortKeySpecs(topn->Keys());
    const char* label = topn->WithTies() ? "TopNWithTies" : "TopN";
    TryPushTopNHintToGroupAgg(graph, *out, keys, topn->Limit(), topn->Offset(),
                              topn->WithTies());
    auto sink = make_shared<OocSortSink>(
        std::move(keys), topn->Child()->GetSchema(), topn->Limit(),
        topn->Offset(), label, topn->WithTies());
    return BreakWithSink(graph, out, std::move(sink), label, topn->GetSchema());
  }
  if (kind == PK::kDistinct) {
    const auto* dist = As<DistinctPlan>(base);
    RETURN_IF_FAIL(lower(dist->Child(), out));
    if (!dist->HasDistinctOn() && ChildOrderedOnAllColumns(dist->Child())) {
      out->operators.push_back(make_shared<AdjacentDistinctOp>());
      out->schema = dist->GetSchema();
      out->scan_origin.reset();
      return Status::kSuccess;
    }
    // Preserve child order across spilled hash partitioning when ordered.
    auto sink = make_shared<OocDistinctSink>(
        dist->Child()->GetSchema(), vector<slot_t>{}, "Distinct",
        dist->DistinctOn(), ChildHasAnyOrder(dist->Child()));
    return BreakWithSink(graph, out, std::move(sink), "Distinct",
                         dist->GetSchema());
  }
  if (kind == PK::kAggregation) {
    const auto* agg = As<AggregationPlan>(base);
    const bool has_compound_agg =
        rg::any_of(agg->Aggregates(), [](const NamedExpression& ne) {
          return !ne.expression || ne.expression->Type() != TT::kAggregateExp;
        });
    if (has_compound_agg) {
      vector<Expression> agg_owners;
      vector<NamedExpression> post_proj;
      const size_t gk_count = agg->GroupKeys().size();
      const Schema& final_schema = agg->GetSchema();
      vector<Column> raw_cols;
      raw_cols.reserve(gk_count + agg->Aggregates().size());
      post_proj.reserve(gk_count + agg->Aggregates().size());
      for (size_t i = 0; i < gk_count && i < final_schema.ColumnCount(); ++i) {
        const Column& col = final_schema.GetColumn(i);
        raw_cols.push_back(col);
        post_proj.emplace_back(col.Name().name, ColumnValueExp(col.Name()));
      }
      auto extract_aggs = [&](auto&& self,
                              const Expression& expr) -> StatusOr<Expression> {
        if (!expr) {
          return Err(SC::kNotImplemented,
                     "Unsupported aggregate expression shape");
        }
        if (expr->Type() == TT::kAggregateExp) {
          if (expr->AsAggregateExpression().HasInnerGroupBy()) {
            return Err(SC::kNotImplemented,
                       "Unsupported aggregate expression shape");
          }
          const size_t idx = agg_owners.size();
          agg_owners.push_back(expr);
          const string syn_name = "__agg_" + std::to_string(idx);
          raw_cols.emplace_back(syn_name, ValueType::kNull);
          return ColumnValueExp(ColumnName("", syn_name));
        }
        if (expr->Type() == TT::kQueryExp) {
          return expr;
        }
        const vector<Expression> kids = ExpressionChildren(expr);
        if (kids.empty()) {
          return expr;
        }
        vector<Expression> new_kids;
        new_kids.reserve(kids.size());
        for (const Expression& k : kids) {
          ASSIGN_OR_RETURN(Expression, nk, self(self, k));
          new_kids.push_back(std::move(nk));
        }
        return WithExpressionChildren(expr, std::move(new_kids));
      };
      for (const NamedExpression& ne : agg->Aggregates()) {
        ASSIGN_OR_RETURN(Expression, rewritten,
                         extract_aggs(extract_aggs, ne.expression));
        post_proj.emplace_back(ne.name, std::move(rewritten));
      }
      Expression rewritten_having;
      if (agg->Having()) {
        ASSIGN_OR_RETURN(Expression, rh,
                         extract_aggs(extract_aggs, agg->Having()));
        rewritten_having = std::move(rh);
      }
      const Schema raw_schema(final_schema.Name(), std::move(raw_cols));
      RETURN_IF_FAIL(lower(agg->Child(), out));
      if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
          ptss != nullptr && AreOperatorsRescannable(out->operators)) {
        ptss->SetCapturePositions(false);
      }
      auto group_key_exprs = ExtractGroupKeyExprs(agg->GroupKeys());
      auto group_key_origin = ProjectGroupKeyScanOrigin(
          *agg, group_key_exprs, final_schema, out->scan_origin);
      auto sink = make_shared<OocGroupAggSink>(
          agg->Child()->GetSchema(), std::move(group_key_exprs),
          std::move(agg_owners), raw_schema, agg->StrategyName());
      sink->SetExplainHeader(agg->ToString());
      TryFoldTrailingFilterIntoAgg(&out->operators, agg->Child()->GetSchema(),
                                   sink.get());
      RETURN_IF_FAIL(BreakWithSink(graph, out, std::move(sink),
                                   agg->StrategyName(), raw_schema));
      RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, *agg, raw_schema));
      if (rewritten_having) {
        out->operators.push_back(
            make_shared<FilterOp>(std::move(rewritten_having), raw_schema));
      }
      out->operators.push_back(
          make_shared<ProjectOp>(std::move(post_proj), raw_schema));
      out->schema = final_schema;
      out->scan_origin = std::move(group_key_origin);
      return Status::kSuccess;
    }
    vector<Expression> agg_owners;
    agg_owners.reserve(agg->Aggregates().size());
    for (const NamedExpression& ne : agg->Aggregates()) {
      if (!ne.expression || ne.expression->Type() != TT::kAggregateExp ||
          ne.expression->AsAggregateExpression().HasInnerGroupBy()) {
        return Err(SC::kNotImplemented,
                   "Unsupported aggregate expression shape");
      }
      agg_owners.push_back(ne.expression);
    }
    Status fused_status = Status::kSuccess;
    if (TryBuildHashProbeAgg(*agg, &agg_owners, ctx, custom_hook, graph, out,
                             &fused_status)) {
      return fused_status;
    }
    RETURN_IF_FAIL(lower(agg->Child(), out));
    if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
        ptss != nullptr && AreOperatorsRescannable(out->operators)) {
      ptss->SetCapturePositions(false);
    }
    auto group_key_exprs = ExtractGroupKeyExprs(agg->GroupKeys());
    const Schema& agg_schema = agg->GetSchema();
    auto group_key_origin = ProjectGroupKeyScanOrigin(
        *agg, group_key_exprs, agg_schema, out->scan_origin);
    if (auto fused_stage = TryFuseFilterStageAggregate(*agg, agg_owners, out)) {
      RETURN_IF_FAIL(BreakWithSink(graph, out, std::move(fused_stage),
                                   "FusedFilterAgg", agg_schema));
      out->scan_origin = std::move(group_key_origin);
      return Status::kSuccess;
    }
    if (agg->GroupKeys().empty() && agg->Aggregates().size() == 1 &&
        agg->Child()->GetSchema().ColumnCount() == 1 &&
        out->operators.empty()) {
      const auto& ae = agg->Aggregates()[0].expression->AsAggregateExpression();
      if (ae.GetType() == AT::kCount && ae.Distinct() &&
          ResolveColumnExprOffset(agg->Child()->GetSchema(), ae.Child()) == 0) {
        if (auto* ses = Dyn<StreamingExecutorSource>(out->source.get())) {
          if (auto* cov = Dyn<IndexOnlyScan>(ses->Underlying().get());
              cov != nullptr && cov->TryEnableKeyDeduplication()) {
            ses->DisableReset();
          }
        }
      }
    }
    if (!group_key_exprs.empty() &&
        agg->Strategy() == AggregationStrategy::kStream &&
        agg->Child() != nullptr &&
        CanStreamCombineAggregates(agg_owners, agg->Child()->GetSchema())) {
      const bool agg_ci = agg->OrderCollation() == Collation::kCaseInsensitive;
      const bool child_ci =
          agg->Child()->OrderCollation() == Collation::kCaseInsensitive;
      if (agg_ci == child_ci &&
          agg->Child()->IsOrderedBy(
              group_key_exprs, vector<bool>(group_key_exprs.size(), true),
              vector<optional<bool>>(group_key_exprs.size(), true))) {
        RETURN_IF_FAIL(ReturnSource(
            out,
            make_shared<OocStreamGroupAggSource>(
                std::move(out->source), std::move(out->operators),
                agg->Child()->GetSchema(), std::move(group_key_exprs),
                std::move(agg_owners), agg->Having(), agg_schema,
                agg->StrategyName(), agg->ToString(),
                /*require_ordered_input=*/true),
            agg_schema));
        out->scan_origin = std::move(group_key_origin);
        return Status::kSuccess;
      }
    }
    auto sink = MakeAggSink(*agg, std::move(group_key_exprs),
                            std::move(agg_owners), agg_schema);
    TryFoldTrailingFilterIntoAgg(&out->operators, agg->Child()->GetSchema(),
                                 sink.get());
    RETURN_IF_FAIL(BreakWithSink(graph, out, std::move(sink),
                                 agg->StrategyName(), agg_schema));
    RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, *agg, agg_schema));
    out->schema = agg_schema;
    out->scan_origin = std::move(group_key_origin);
    return Status::kSuccess;
  }
  if (kind == PK::kProduct) {
    const auto* prod = As<ProductPlan>(base);
    vector<slot_t> left_slots;
    vector<slot_t> right_slots;
    if (prod->Right() != nullptr && !prod->Lookup().has_value() &&
        prod->Kind() != JK::kSingle && prod->Kind() != JK::kMark &&
        !prod->LeftKeys().empty() && !prod->RightKeys().empty() &&
        ResolveKeyOffsets(prod->Left()->GetSchema(), prod->LeftKeys(),
                          &left_slots) &&
        ResolveKeyOffsets(prod->Right()->GetSchema(), prod->RightKeys(),
                          &right_slots)) {
      OocHashJoinSpec spec = BuildEquiHashJoinSpec(
          *prod, std::move(left_slots), std::move(right_slots),
          /*allow_semi_reduction=*/true);
      const bool build_left = spec.build_left;
      const bool use_semi = spec.semi_reduction &&
                            (spec.kind == JK::kSemi || spec.kind == JK::kAnti ||
                             spec.kind == JK::kNullAwareAnti);
      const Plan& build_plan = build_left ? prod->Left() : prod->Right();
      const Plan& probe_plan = build_left ? prod->Right() : prod->Left();
      LoweredStream build_stream;
      RETURN_IF_FAIL(lower(build_plan, &build_stream));
      auto join_ctx = make_shared<OocHashJoinContext>(std::move(spec));
      join_ctx->build_source_weak = build_stream.source;
      join_ctx->SetBuildOpsExplain(build_stream.operators);
      if (!use_semi) {
        // Schedule outer HashBuild before lowering probe_plan so dynamic
        // filters publish before any inner HashBuild scans its leaf.
        ScheduleHashBuild(graph, prod, join_ctx, std::move(build_stream.source),
                          std::move(build_stream.operators),
                          /*record_rpt=*/true);
      }
      LoweredStream probe_stream;
      RETURN_IF_FAIL(lower(probe_plan, &probe_stream));
      AttachJoinDynamicFilter(
          *prod,
          build_left ? join_ctx->spec.right_cols : join_ctx->spec.left_cols,
          probe_stream, &join_ctx->spec);
      if (use_semi) {
        const auto& bcols =
            build_left ? join_ctx->spec.left_cols : join_ctx->spec.right_cols;
        if (join_ctx->spec.kind != JK::kNullAwareAnti && bcols.size() == 1 &&
            build_stream.scan_origin.has_value() &&
            !rg::any_of(join_ctx->spec.key_null_safe,
                        [](bool s) { return s; })) {
          const LoweredStream::ScanOrigin& borig = *build_stream.scan_origin;
          const slot_t bslot = bcols[0];
          if (bslot < borig.output_to_leaf_col.size() &&
              bslot < borig.output_to_leaf_idx.size()) {
            const ColumnName& lcol = borig.output_to_leaf_col[bslot];
            const size_t lidx = borig.output_to_leaf_idx[bslot];
            if (!lcol.name.empty() && lidx < borig.leaves.size() &&
                borig.leaves[lidx].leaf_source) {
              const auto loff =
                  ResolveColumnOffset(borig.leaves[lidx].leaf_schema, lcol);
              if (loff.has_value()) {
                const Column& cdef =
                    borig.leaves[lidx].leaf_schema.GetColumn(*loff);
                if (!cdef.IsUnsigned() &&
                    (cdef.Type() == VT::kInt64 || cdef.Type() == VT::kDate)) {
                  join_ctx->spec.semi_build_rf_target =
                      borig.leaves[lidx].leaf_source;
                  join_ctx->spec.semi_build_rf_col = static_cast<slot_t>(*loff);
                  join_ctx->spec.semi_build_rf_type = cdef.Type();
                }
              }
            }
          }
        }
        join_ctx->probe_source_weak = probe_stream.source;
        join_ctx->SetProbeOpsExplain(probe_stream.operators);
        const bool rescan = probe_stream.source != nullptr &&
                            probe_stream.source->CanReset() &&
                            AreOperatorsRescannable(probe_stream.operators);
        join_ctx->semi_probe_rescan = rescan;
        auto semi_sink =
            make_shared<OocSemiProbeIntakeSink>(join_ctx, "SemiProbeIntake");
        PushStage(
            graph, "",
            rescan ? probe_stream.source : std::move(probe_stream.source),
            rescan ? probe_stream.operators : std::move(probe_stream.operators),
            std::move(semi_sink));
        ScheduleHashBuild(graph, prod, join_ctx, std::move(build_stream.source),
                          std::move(build_stream.operators),
                          /*record_rpt=*/false);
      }
      const bool pass_probe = !use_semi || join_ctx->semi_probe_rescan;
      SetStreamSource(
          out,
          make_shared<OocAdaptiveHashProbeSource>(
              std::move(join_ctx),
              pass_probe ? std::move(probe_stream.source) : nullptr,
              pass_probe ? std::move(probe_stream.operators) : OpVec{},
              "HashJoin"),
          prod->GetSchema());
      if (!use_semi && (prod->Kind() == JK::kInner ||
                        (prod->Kind() == JK::kSemi && !build_left))) {
        LoweredStream::ScanOrigin next_origin;
        const size_t ncols = out->schema.ColumnCount();
        next_origin.output_to_leaf_idx.assign(ncols, 0U);
        next_origin.output_to_leaf_col.assign(ncols, ColumnName{});
        auto merge_side = [&](const optional<LoweredStream::ScanOrigin>& s,
                              size_t col_offset) {
          if (!s.has_value()) {
            return;
          }
          const size_t leaf_base = next_origin.leaves.size();
          next_origin.leaves.insert(next_origin.leaves.end(), s->leaves.begin(),
                                    s->leaves.end());
          for (size_t i = 0; i < s->output_to_leaf_col.size(); ++i) {
            const size_t dst = col_offset + i;
            if (dst < ncols && i < s->output_to_leaf_idx.size() &&
                !s->output_to_leaf_col[i].name.empty()) {
              next_origin.output_to_leaf_idx[dst] =
                  leaf_base + s->output_to_leaf_idx[i];
              next_origin.output_to_leaf_col[dst] = s->output_to_leaf_col[i];
            }
          }
        };
        const size_t lw = prod->Left()->GetSchema().ColumnCount();
        merge_side(probe_stream.scan_origin, build_left ? lw : 0);
        if (prod->Kind() == JK::kInner) {
          merge_side(build_stream.scan_origin, build_left ? 0 : lw);
        }
        if (!next_origin.leaves.empty()) {
          out->scan_origin = std::move(next_origin);
        }
      }
      return Status::kSuccess;
    }
    const bool empty_key_cross =
        prod->Right() != nullptr && !prod->Lookup().has_value() &&
        prod->LeftKeys().empty() && prod->RightKeys().empty();
    const bool keyed_single_or_mark =
        prod->Right() != nullptr && !prod->Lookup().has_value() &&
        (prod->Kind() == JK::kSingle || prod->Kind() == JK::kMark) &&
        !prod->LeftKeys().empty() && !prod->RightKeys().empty();
    if (empty_key_cross || keyed_single_or_mark) {
      if (prod->Kind() == JK::kNullAwareAnti && empty_key_cross) {
        return Err(SC::kInvalidArgument,
                   "Cross/BNL join does not support NullAwareAnti");
      }
      if (keyed_single_or_mark &&
          prod->LeftKeys().size() != prod->RightKeys().size()) {
        return Err(SC::kInvalidArgument,
                   "Mismatched ProductPlan join key count");
      }
      LoweredStream left_stream;
      RETURN_IF_FAIL(lower(prod->Left(), &left_stream));
      LoweredStream right_stream;
      RETURN_IF_FAIL(lower(prod->Right(), &right_stream));
      Expression residual = prod->ResidualNote();
      if (keyed_single_or_mark) {
        for (size_t i = 0; i < prod->LeftKeys().size(); ++i) {
          const bool ns =
              i < prod->KeyNullSafe().size() && prod->KeyNullSafe()[i];
          const Expression eq =
              BinaryExpressionExp(ColumnValueExp(prod->LeftKeys()[i]),
                                  ns ? BO::kIsNotDistinctFrom : BO::kEquals,
                                  ColumnValueExp(prod->RightKeys()[i]));
          residual =
              residual ? BinaryExpressionExp(eq, BO::kAnd, residual) : eq;
        }
      }
      const bool prefer_bnl = prod->PrefersBatchNestedLoop() ||
                              residual != nullptr || prod->Kind() != JK::kInner;
      auto cross_ctx = MakeCrossJoinContext(
          prod->Kind(), prod->Left()->GetSchema(), prod->Right()->GetSchema(),
          prod->GetSchema(), std::move(residual), prefer_bnl,
          right_stream.source, right_stream.operators);
      if (prod->Kind() == JK::kRightOuter || prod->Kind() == JK::kFullOuter) {
        auto build_sink = make_shared<OocCrossJoinBuildSink>(cross_ctx);
        PushStage(graph, "", std::move(right_stream.source),
                  std::move(right_stream.operators), std::move(build_sink));
        SetStreamSource(
            out,
            make_shared<OocCrossJoinProbeSource>(
                std::move(cross_ctx), ToInputStream(std::move(left_stream))),
            prod->GetSchema());
      } else {
        SetStreamSource(
            out,
            make_shared<OocLazyCrossJoinSource>(
                std::move(cross_ctx), ToInputStream(std::move(left_stream)),
                ToInputStream(std::move(right_stream))),
            prod->GetSchema());
      }
      return Status::kSuccess;
    }
    if (prod->RightTable() != nullptr) {
      vector<slot_t> lkeys;
      vector<slot_t> rkeys;
      const bool ok_keys = ResolveKeyOffsets(prod->Left()->GetSchema(),
                                             prod->LeftKeys(), &lkeys) &&
                           ResolveKeyOffsets(prod->RightTable()->GetSchema(),
                                             prod->RightKeys(), &rkeys);
      const bool any_ns =
          rg::any_of(prod->KeyNullSafe(), [](bool s) { return s; });
      if (prod->RightIndex() != nullptr && ok_keys && !any_ns &&
          !ctx.txn_.IndexKeysMayBeStale(prod->RightIndex()->Root()) &&
          prod->Lookup().has_value()) {
        const LookupSeek seek = *prod->Lookup();
        vector<slot_t> probe_left;
        vector<slot_t> probe_right;
        if (ResolveKeyOffsets(prod->Left()->GetSchema(), seek.left_columns,
                              &probe_left) &&
            ResolveKeyOffsets(prod->RightTable()->GetSchema(),
                              seek.right_columns, &probe_right)) {
          LoweredStream left_stream;
          RETURN_IF_FAIL(lower(prod->Left(), &left_stream));
          optional<slot_t> second_range_col;
          if (seek.second_range_left_column.has_value()) {
            if (const auto off =
                    ResolveColumnOffset(prod->Left()->GetSchema(),
                                        *seek.second_range_left_column)) {
              second_range_col = static_cast<slot_t>(*off);
            }
          }
          const Table* rtbl = prod->RightTable();
          const Index* ridx = prod->RightIndex();
          string header =
              "LookupJoin: right=" + string(rtbl->GetSchema().Name());
          if (!ridx->sc_.name_.empty()) {
            header += " index=" + ridx->sc_.name_;
          }
          auto lsrc = std::move(left_stream.source);
          auto lops = std::move(left_stream.operators);
          auto explain_lsrc = lsrc;
          auto explain_lops = lops;
          return ReturnSource(
              out,
              make_shared<LazyAdaptedPipelineSource>(
                  [lsrc = std::move(lsrc), lops = std::move(lops),
                   lkeys = std::move(lkeys), rkeys = std::move(rkeys),
                   kind = prod->Kind(), key_null_safe = prod->KeyNullSafe(),
                   residual = prod->ResidualNote(),
                   left_schema = prod->Left()->GetSchema(),
                   probe_left = std::move(probe_left), rtbl, ridx,
                   probe_right = std::move(probe_right), seek,
                   second_range_col](
                      PipelineContext* pctx) -> StatusOr<Executor> {
                    auto guard =
                        pctx->txn->txn_.AcquireIndexReadGuard(ridx->Root());
                    if (!guard.HoldsLock() ||
                        pctx->txn->txn_.IndexKeysMayBeStale(ridx->Root())) {
                      guard = {};
                      auto join_ctx = make_shared<OocHashJoinContext>(
                          BuildRightTableHashSpec(lkeys, rkeys, left_schema,
                                                  rtbl->GetSchema(), kind,
                                                  key_null_safe, residual));
                      auto build_sink =
                          make_shared<OocHashBuildSink>(join_ctx, "HashBuild");
                      RETURN_IF_FAIL(build_sink->Init(pctx, 1));
                      FullScan full_right(pctx->txn->txn_, *rtbl);
                      DataChunk chunk(rtbl->GetSchema(), kDefaultVectorSize);
                      while (full_right.NextBatch(&chunk, kDefaultVectorSize) >
                             0) {
                        RETURN_IF_FAIL(build_sink->Consume(pctx, 0, chunk));
                        chunk.Reset();
                      }
                      RETURN_IF_FAIL(full_right.GetStatus());
                      RETURN_IF_FAIL(build_sink->Finalize(pctx).GetStatus());
                      return MakeStreamExec(
                          pctx,
                          make_shared<OocAdaptiveHashProbeSource>(
                              std::move(join_ctx), lsrc, lops, "HashJoin"),
                          OpVec{}, "LookupHashFallback");
                    }
                    return Executor(make_shared<LookupJoin>(
                        pctx->txn->txn_,
                        MakeStreamExec(pctx, lsrc, lops, "PipelineLeft"),
                        probe_left, *rtbl, *ridx, probe_right,
                        seek.range_position, seek.range_operation,
                        second_range_col, seek.second_range_operation,
                        std::move(guard)));
                  },
                  "LookupJoin",
                  MakeWrappedExplain(std::move(header), std::move(explain_lsrc),
                                     std::move(explain_lops))),
              prod->GetSchema());
        }
      }
      if (ok_keys && !lkeys.empty()) {
        OocHashJoinSpec spec = BuildRightTableHashSpec(
            lkeys, rkeys, prod->Left()->GetSchema(),
            prod->RightTable()->GetSchema(), prod->Kind(), prod->KeyNullSafe(),
            prod->ResidualNote());
        spec.estimated_probe_rows = std::max<size_t>(
            1, prod->Left() ? prod->Left()->EmitRowCount() : 1);
        LoweredStream probe_stream;
        RETURN_IF_FAIL(lower(prod->Left(), &probe_stream));
        auto join_ctx = make_shared<OocHashJoinContext>(std::move(spec));
        ScheduleHashBuild(
            graph, nullptr, join_ctx,
            make_shared<StreamingExecutorSource>(
                make_shared<FullScan>(ctx.txn_, *prod->RightTable()),
                "FullScan"),
            {}, /*record_rpt=*/false);
        return ReturnSource(
            out,
            make_shared<OocAdaptiveHashProbeSource>(
                std::move(join_ctx), std::move(probe_stream.source),
                std::move(probe_stream.operators), "HashJoin"),
            prod->GetSchema());
      }
      return Err(SC::kInvalidArgument,
                 "Unresolved ProductPlan right-table join keys");
    }
    return Err(SC::kInvalidArgument, "Unsupported ProductPlan join shape");
  }
  if (kind == PK::kWindow) {
    const auto* win = As<WindowPlan>(base);
    RETURN_IF_FAIL(lower(win->GetSource(), out));
    bool part_ordered = false;
    if (win->CallsShareOnePartitionKey() && !win->WindowOutputs().empty()) {
      const Expression& first = win->WindowOutputs()[0].expression;
      if (first && first->Type() == TT::kWindowFunctionExp) {
        part_ordered = ChildOrderedOnExpressions(
            win->GetSource(),
            first->AsWindowFunctionCallExpression().partition_by);
      }
    }
    auto sink = make_shared<OocWindowSink>(
        win->GetSource()->GetSchema(), win->GetSchema(), win->WindowOutputs(),
        !win->SpillCapable() && ChildHasAnyOrder(win->GetSource()),
        win->SpillCapable(), win->Memory().memory_budget_bytes, part_ordered);
    return BreakWithSink(graph, out, std::move(sink), "Window",
                         win->GetSchema());
  }
  if (kind == PK::kIncrementalSort) {
    const auto* inc = As<IncrementalSortPlan>(base);
    RETURN_IF_FAIL(lower(inc->Child(), out));
    return ReturnSource(out,
                        make_shared<IncrementalSortSource>(
                            std::move(out->source), std::move(out->operators),
                            inc->GetSchema(), ToSortKeySpecs(inc->PrefixKeys()),
                            ToSortKeySpecs(inc->SuffixKeys())),
                        inc->GetSchema());
  }
  if (kind == PK::kSetOperation) {
    const auto* setop = As<SetOperationPlan>(base);
    const auto& children = setop->Children();
    if (children.empty()) {
      return ReturnSource(
          out, make_shared<RowVectorSource>(vector<Row>{}, "SetOperationEmpty"),
          setop->GetSchema());
    }
    if (setop->Operation() == SetOperationKind::kUnionAll) {
      vector<InStream> streams;
      streams.reserve(children.size());
      for (const Plan& child : children) {
        LoweredStream cs;
        RETURN_IF_FAIL(lower(child, &cs));
        streams.push_back(ToInputStream(std::move(cs)));
      }
      SrcPtr src =
          setop->OrderKeys().empty()
              ? std::static_pointer_cast<PipelineSource>(
                    make_shared<OocConcatSource>(std::move(streams),
                                                 setop->GetSchema()))
              : make_shared<OocMergeAppendSource>(
                    std::move(streams), ToSortKeySpecs(setop->OrderKeys()),
                    setop->GetSchema());
      return ReturnSource(out, std::move(src), setop->GetSchema());
    }
    vector<Schema> child_schemas;
    child_schemas.reserve(children.size());
    for (const Plan& child : children) {
      child_schemas.push_back(child->GetSchema());
    }
    auto coord = make_shared<OocSetOpCoordinator>(
        setop->Operation(), setop->GetSchema(), std::move(child_schemas));
    for (size_t c = 0; c < children.size(); ++c) {
      const bool is_final = c + 1 == children.size();
      LoweredStream cs;
      RETURN_IF_FAIL(lower(children[c], &cs));
      auto sink = make_shared<OocSetOpInputSink>(coord, c, is_final, nullptr);
      RETURN_IF_FAIL(BreakWithSink(
          graph, &cs, std::move(sink),
          is_final ? "SetOperation" : "SetOperationInput", setop->GetSchema()));
      if (!is_final) {
        coord->RegisterExplainSource(cs.source);
      } else {
        *out = std::move(cs);
      }
    }
    if (!setop->OrderKeys().empty()) {
      auto sort_sink =
          make_shared<OocSortSink>(ToSortKeySpecs(setop->OrderKeys()),
                                   setop->GetSchema(), nullopt, 0, "Sort");
      RETURN_IF_FAIL(BreakWithSink(graph, out, std::move(sort_sink), "Sort",
                                   setop->GetSchema()));
    }
    return Status::kSuccess;
  }
  if (kind == PK::kIndexSkipScan) {
    const auto* skip = As<IndexSkipScanPlan>(base);
    RETURN_IF_FAIL(lower(skip->GetSource(), out));
    return ReturnSource(out,
                        make_shared<IndexSkipScanSource>(
                            std::move(out->source), std::move(out->operators),
                            skip->GetSchema()),
                        skip->GetSchema());
  }
  if (kind == PK::kMinMaxIndex) {
    const auto* mm = As<MinMaxIndexPlan>(base);
    RETURN_IF_FAIL(lower(mm->Child(), out));
    return ReturnSource(out,
                        make_shared<MinMaxIndexSource>(
                            std::move(out->source), std::move(out->operators),
                            mm->GetSchema(), mm->ValueSlot()),
                        mm->GetSchema());
  }
  if (kind == PK::kBitmapScan) {
    const auto* bms = As<BitmapScanPlan>(base);
    if (ContainsParameterSlot(bms->Where())) {
      SetStreamSource(
          out,
          make_shared<StreamingExecutorSource>(
              make_shared<FullScan>(ctx.txn_, bms->GetTable()), "FullScan"),
          bms->GetSchema());
      if (bms->Where()) {
        out->operators.push_back(
            make_shared<FilterOp>(bms->Where(), bms->GetTable().GetSchema()));
      }
      return Status::kSuccess;
    }
    vector<OocIndexRange> ranges;
    ranges.reserve(bms->Ranges().size());
    for (const BitmapIndexRange& r : bms->Ranges()) {
      ranges.push_back(OocIndexRange{
          .index = r.index, .begin_key = r.begin_key, .end_key = r.end_key});
    }
    return ReturnSource(
        out,
        make_shared<OocBitmapScanSource>(
            &bms->GetTable(), std::move(ranges),
            bms->Combine() == BitmapCombine::kAnd, bms->Where(),
            bms->GetSchema(),
            MakeFullScanFallbackFactory(&bms->GetTable(), bms->Where())),
        bms->GetSchema());
  }
  if (kind == PK::kMultiIndexCoveringScan) {
    const auto* mic = As<MultiIndexCoveringScanPlan>(base);
    vector<OocIndexRange> participants;
    bool force_fallback = false;
    const bool has_param = ContainsParameterSlot(mic->Where());
    participants.reserve(mic->Ranges().size());
    for (const BitmapIndexRange& r : mic->Ranges()) {
      if (has_param) {
        ReboundIndexKeys rebound = ReboundIndexKeysFromPredicate(
            mic->Where(), mic->GetTable().GetSchema(), *r.index,
            /*want_points=*/false);
        if (rebound.begin_key.empty() && rebound.end_key.empty()) {
          force_fallback = true;
          participants.clear();
          break;
        }
        participants.push_back(
            OocIndexRange{.index = r.index,
                          .begin_key = std::move(rebound.begin_key),
                          .end_key = std::move(rebound.end_key)});
      } else {
        participants.push_back(OocIndexRange{
            .index = r.index, .begin_key = r.begin_key, .end_key = r.end_key});
      }
    }
    return ReturnSource(
        out,
        make_shared<OocMultiIndexCoveringSource>(
            &mic->GetTable(), std::move(participants), mic->Where(),
            mic->CoveredSlots(), mic->GetSchema(), force_fallback,
            MakeFullScanFallbackFactory(&mic->GetTable(), mic->Where(),
                                        mic->GetSchema())),
        mic->GetSchema());
  }
  if (kind == PK::kMergeJoin) {
    const auto* mj = As<MergeJoinPlan>(base);
    vector<slot_t> lcols;
    vector<slot_t> rcols;
    if (!ResolveKeyOffsets(mj->Left()->GetSchema(), mj->LeftKeys(), &lcols) ||
        !ResolveKeyOffsets(mj->Right()->GetSchema(), mj->RightKeys(), &rcols)) {
      return Err(SC::kInvalidArgument, "Unresolved MergeJoin keys");
    }
    LoweredStream lstream;
    RETURN_IF_FAIL(lower(mj->Left(), &lstream));
    LoweredStream rstream;
    RETURN_IF_FAIL(lower(mj->Right(), &rstream));
    return ReturnSource(
        out,
        make_shared<OocMergeJoinSource>(
            ToInputStream(std::move(lstream)),
            ToInputStream(std::move(rstream)), std::move(lcols),
            std::move(rcols), mj->Kind(), mj->Left()->GetSchema().ColumnCount(),
            mj->Right()->GetSchema().ColumnCount(), mj->Residual(),
            mj->Residual() ? mj->Left()->GetSchema() + mj->Right()->GetSchema()
                           : Schema(),
            mj->GetSchema()),
        mj->GetSchema());
  }
  if (kind == PK::kBandJoin) {
    const auto* bj = As<BandJoinPlan>(base);
    vector<slot_t> lcols;
    vector<slot_t> rcols;
    if (!ResolveKeyOffsets(bj->Left()->GetSchema(), bj->LeftKeys(), &lcols) ||
        !ResolveKeyOffsets(bj->Right()->GetSchema(), bj->RightKeys(), &rcols) ||
        lcols.size() != 1 || rcols.size() != 1) {
      return Err(SC::kInvalidArgument, "Invalid BandJoin keys");
    }
    LoweredStream lstream;
    RETURN_IF_FAIL(lower(bj->Left(), &lstream));
    LoweredStream rstream;
    RETURN_IF_FAIL(lower(bj->Right(), &rstream));
    return ReturnSource(
        out,
        make_shared<OocBandJoinSource>(
            ToInputStream(std::move(lstream)),
            ToInputStream(std::move(rstream)), lcols.front(), rcols.front(),
            bj->Comparison(), bj->Predicate(),
            bj->Left()->GetSchema() + bj->Right()->GetSchema(), bj->Kind(),
            bj->Left()->GetSchema().ColumnCount(),
            bj->Right()->GetSchema().ColumnCount(), bj->GetSchema()),
        bj->GetSchema());
  }
  if (kind == PK::kRecursiveCte) {
    const auto* rec = As<RecursiveCtePlan>(base);
    return ReturnSource(
        out,
        make_shared<OocRecursiveCteSource>(rec->CteName(), rec->Body(),
                                           rec->DepthSpec(), rec->GetSchema()),
        rec->GetSchema());
  }
  if (kind == PK::kApply) {
    const auto* app = As<ApplyPlan>(base);
    const Schema outer_schema =
        app->Child() ? app->Child()->GetSchema() : Schema();
    LoweredStream outer_stream;
    if (app->Child() != nullptr) {
      RETURN_IF_FAIL(lower(app->Child(), &outer_stream));
    } else {
      outer_stream.source = MakeSingleRowSource();
    }
    optional<InStream> inner_in;
    if (app->InnerChild() != nullptr && app->InnerQuery() == nullptr) {
      LoweredStream inner_stream;
      RETURN_IF_FAIL(lower(app->InnerChild(), &inner_stream));
      inner_in = ToInputStream(std::move(inner_stream),
                               app->InnerChild()->GetSchema());
    }
    return ReturnSource(
        out,
        make_shared<OocApplySource>(
            ToInputStream(std::move(outer_stream), outer_schema),
            std::move(inner_in), outer_schema, app->InnerQuery(), app->Alias(),
            app->Predicate(), app->Kind(), app->GetSchema()),
        app->GetSchema());
  }
  if (kind == PK::kLateMaterializationJoin) {
    const auto* lm = As<LateMaterializationJoinPlan>(base);
    if (lm->RightTable() == nullptr) {
      return Err(SC::kInvalidArgument,
                 "LateMaterializationJoinPlan missing right table");
    }
    const Table* rtbl = lm->RightTable();
    const Index* ridx = lm->RightIndex();
    const bool use_lookup =
        lm->Identity() == LateMaterializationIdentity::kRowId ||
        (ridx != nullptr && !ctx.txn_.IndexKeysMayBeStale(ridx->Root()));
    if (!use_lookup) {
      LoweredStream lstream;
      RETURN_IF_FAIL(lower(lm->Left(), &lstream));
      return ReturnSource(
          out,
          BuildLateMatCrossFallback(ctx.txn_, *rtbl, lm->RightProjection(),
                                    lm->Left()->GetSchema(), lm->GetSchema(),
                                    lm->Predicate(), std::move(lstream.source),
                                    std::move(lstream.operators), "FullScan"),
          lm->GetSchema());
    }
    vector<slot_t> lcols;
    vector<slot_t> rcols;
    if (lm->Identity() != LateMaterializationIdentity::kRowId &&
        (!ResolveKeyOffsets(lm->Left()->GetSchema(), lm->LeftKeys(), &lcols) ||
         !ResolveKeyOffsets(rtbl->GetSchema(), lm->RightKeys(), &rcols) ||
         lcols.empty() || lcols.size() != rcols.size())) {
      return Err(SC::kInvalidArgument,
                 "Unresolved late materialization join keys");
    }
    LoweredStream lstream;
    RETURN_IF_FAIL(lower(lm->Left(), &lstream));
    auto lsrc = std::move(lstream.source);
    auto lops = std::move(lstream.operators);
    string tail = "LateMaterializePayload: " + string(rtbl->GetSchema().Name());
    if (ridx != nullptr && !ridx->sc_.name_.empty()) {
      tail += " via " + ridx->sc_.name_;
    }
    auto explain_lsrc = lsrc;
    auto explain_lops = lops;
    SetStreamSource(
        out,
        make_shared<LazyAdaptedPipelineSource>(
            [lsrc = std::move(lsrc), lops = std::move(lops), rtbl, ridx,
             lcols = std::move(lcols), rcols = std::move(rcols),
             ident = lm->Identity(), rowid = lm->RowId(),
             rproj = lm->RightProjection(), pred = lm->Predicate(),
             unique = lm->UniqueWinner(), left_schema = lm->Left()->GetSchema(),
             out_schema =
                 lm->GetSchema()](PipelineContext* pctx) -> StatusOr<Executor> {
              if (ident == LateMaterializationIdentity::kRowId) {
                return Executor(make_shared<LateMaterializationJoin>(
                    pctx->txn->txn_,
                    MakeStreamExec(pctx, lsrc, lops, "PipelineLeft"), *rtbl,
                    out_schema, rowid, rproj, pred));
              }
              auto guard = pctx->txn->txn_.AcquireIndexReadGuard(ridx->Root());
              if (!guard.HoldsLock() ||
                  pctx->txn->txn_.IndexKeysMayBeStale(ridx->Root())) {
                guard = {};
                return MakeStreamExec(
                    pctx,
                    BuildLateMatCrossFallback(pctx->txn->txn_, *rtbl, rproj,
                                              left_schema, out_schema, pred,
                                              lsrc, lops, "RightScan"),
                    OpVec{}, "LateMatCrossFallback");
              }
              return Executor(make_shared<LateMaterializationJoin>(
                  pctx->txn->txn_,
                  MakeStreamExec(pctx, lsrc, lops, "PipelineLeft"), lcols,
                  *rtbl, *ridx, rcols, out_schema, pred, unique, rproj,
                  std::move(guard)));
            },
            "LateMaterializationJoin",
            MakeWrappedExplain(lm->ToString(), std::move(explain_lsrc),
                               std::move(explain_lops), std::move(tail))),
        lm->GetSchema());
    return Status::kSuccess;
  }
  if (kind == PK::kZigZagJoin) {
    const auto* zz = As<ZigZagJoinPlan>(base);
    vector<slot_t> lcols;
    vector<slot_t> rcols;
    if (!ResolveKeyOffsets(zz->Left()->GetSchema(), zz->LeftKeys(), &lcols) ||
        !ResolveKeyOffsets(zz->Right()->GetSchema(), zz->RightKeys(), &rcols) ||
        lcols.empty() || rcols.empty()) {
      return Err(SC::kInvalidArgument, "Unresolved ZigZagJoin keys");
    }
    const Index* li = ZigZagIndexOf(zz->Left());
    const Index* ri = ZigZagIndexOf(zz->Right());
    const bool stale =
        (li != nullptr && ctx.txn_.IndexKeysMayBeStale(li->Root())) ||
        (ri != nullptr && ctx.txn_.IndexKeysMayBeStale(ri->Root()));
    LoweredStream lstream;
    RETURN_IF_FAIL(lower(zz->Left(), &lstream));
    LoweredStream rstream;
    RETURN_IF_FAIL(lower(zz->Right(), &rstream));
    if (!stale) {
      SetStreamSource(
          out,
          make_shared<LazyAdaptedPipelineSource>(
              [lsrc = std::move(lstream.source),
               lops = std::move(lstream.operators),
               rsrc = std::move(rstream.source),
               rops = std::move(rstream.operators), lcol = lcols.front(),
               rcol = rcols.front(), op = zz->Operation(),
               pred = zz->Predicate(),
               residual_schema =
                   zz->Left()->GetSchema() + zz->Right()->GetSchema(),
               out_schema = zz->GetSchema()](
                  PipelineContext* pctx) -> StatusOr<Executor> {
                return Executor(make_shared<ZigZagJoin>(
                    MakeStreamExec(pctx, lsrc, lops, "PipelineLeft"), lcol,
                    MakeStreamExec(pctx, rsrc, rops, "PipelineRight"), rcol, op,
                    pred, residual_schema, out_schema));
              },
              "ZigZagJoin"),
          zz->GetSchema());
    } else {
      auto cross_ctx = MakeCrossJoinContext(
          JK::kInner, zz->Left()->GetSchema(), zz->Right()->GetSchema(),
          zz->GetSchema(), zz->Predicate(), /*prefer_bnl=*/true, rstream.source,
          rstream.operators);
      SetStreamSource(
          out,
          make_shared<OocLazyCrossJoinSource>(
              std::move(cross_ctx), ToInputStream(std::move(lstream)),
              ToInputStream(std::move(rstream))),
          zz->GetSchema());
    }
    return Status::kSuccess;
  }
  if (kind == PK::kSample && As<SamplePlan>(base)->Child() != nullptr) {
    const auto* samp = As<SamplePlan>(base);
    LoweredStream cs;
    RETURN_IF_FAIL(lower(samp->Child(), &cs));
    std::ostringstream oss;
    oss << "Sample: ";
    samp->Spec().Dump(oss);
    auto csrc = std::move(cs.source);
    auto cops = std::move(cs.operators);
    auto explain_csrc = csrc;
    auto explain_cops = cops;
    return ReturnSource(
        out,
        make_shared<LazyAdaptedPipelineSource>(
            [csrc = std::move(csrc), cops = std::move(cops),
             child_schema = samp->Child()->GetSchema(),
             spec = samp->Spec()](PipelineContext* pctx) -> StatusOr<Executor> {
              if (pctx == nullptr || pctx->txn == nullptr) {
                return Err(
                    SC::kInvalidArgument,
                    "Sample pipeline source requires transaction context");
              }
              return Executor(make_shared<TableSampleExecutor>(
                  *pctx->txn,
                  MakeStreamExec(pctx, csrc, cops, "PipelineSampleChild"),
                  child_schema, spec));
            },
            "TableSample",
            MakeWrappedExplain(oss.str(), std::move(explain_csrc),
                               std::move(explain_cops)),
            samp->Spec().method == TableSampleMethod::kReservoir),
        samp->GetSchema());
  }
  if (kind == PK::kUnnest) {
    const auto* unnest = As<UnnestPlan>(base);
    LoweredStream cs;
    const Schema child_schema =
        unnest->Child() ? unnest->Child()->GetSchema() : Schema();
    if (unnest->Child() != nullptr) {
      RETURN_IF_FAIL(lower(unnest->Child(), &cs));
    } else {
      cs.source = MakeSingleRowSource();
    }
    string header =
        "Unnest: " +
        (unnest->UnnestExpr() ? unnest->UnnestExpr()->ToString() : string());
    if (!unnest->Alias().empty()) {
      header += " AS " + unnest->Alias();
    }
    if (!unnest->OffsetAlias().empty()) {
      header += " WITH OFFSET " + unnest->OffsetAlias();
    }
    auto csrc = std::move(cs.source);
    auto cops = std::move(cs.operators);
    auto explain_csrc = csrc;
    auto explain_cops = cops;
    return ReturnSource(
        out,
        make_shared<LazyAdaptedPipelineSource>(
            [csrc = std::move(csrc), cops = std::move(cops), child_schema,
             expr = unnest->UnnestExpr(), alias = unnest->Alias(),
             offset_alias = unnest->OffsetAlias(),
             left_outer = unnest->LeftOuter(),
             section = unnest->UnnestSection()](
                PipelineContext* pctx) -> StatusOr<Executor> {
              if (pctx == nullptr || pctx->txn == nullptr) {
                return Err(
                    SC::kInvalidArgument,
                    "Unnest pipeline source requires transaction context");
              }
              return Executor(make_shared<UnnestExecutor>(
                  *pctx->txn, child_schema,
                  MakeStreamExec(pctx, csrc, cops, "PipelineUnnestChild"), expr,
                  alias, offset_alias, left_outer, section));
            },
            "Unnest",
            MakeWrappedExplain(std::move(header), std::move(explain_csrc),
                               std::move(explain_cops))),
        unnest->GetSchema());
  }
  return ReturnSource(
      out, make_shared<LegacySource>(plan->EmitExecutor(ctx), plan->ToString()),
      plan->GetSchema());
}

Status PipelineLowering::LowerRootStream(const Plan& plan,
                                         TransactionContext& ctx,
                                         const CustomPlanLowerer& custom_hook,
                                         PipelineGraph* graph,
                                         LoweredStream* out) {
  if (graph == nullptr || out == nullptr) {
    return Status::kInvalidArgument;
  }
  RptTransferPlan rpt_plan;
  if (plan != nullptr && !EnvOff("TINYLAMB_DISABLE_RPT")) {
    RptTransferOptions rpt_opts;
    if (EnvOff("TINYLAMB_DISABLE_RPT_BACKWARD")) {
      rpt_opts.enable_backward = false;
    }
    rpt_plan = ExtractRptForwardPlan(plan, rpt_opts);
  }
  RptLoweringTracker tracker;
  vector<std::pair<shared_ptr<OocTransferFilterBuildSink>, const PlanBase*>>
      standalone_sinks;
  {
    RptLoweringTracker* prev = g_rpt_tracker;
    g_rpt_tracker = rpt_plan.empty() ? nullptr : &tracker;
    const ScopeExit restore([prev] { g_rpt_tracker = prev; });
    for (const RptTransferEdge& edge : rpt_plan.edges) {
      if (edge.producer_join != nullptr || !edge.src_subtree ||
          edge.src_leaf == nullptr || edge.dst_leaf == nullptr ||
          edge.src_key_slots.empty()) {
        continue;
      }
      tracker.recording_transfer_scan = true;
      tracker.transfer_leaf_sources.clear();
      LoweredStream xfer;
      RETURN_IF_FAIL(
          LowerNode(edge.src_subtree, ctx, custom_hook, graph, &xfer));
      tracker.recording_transfer_scan = false;
      if (const auto it = tracker.transfer_leaf_sources.find(edge.src_leaf);
          it != tracker.transfer_leaf_sources.end()) {
        for (const auto& [prev_sink, dst_leaf] : standalone_sinks) {
          if (dst_leaf == edge.src_leaf) {
            for (const auto& src : it->second) {
              prev_sink->AddTarget(src);
            }
          }
        }
      }
      auto sink = make_shared<OocTransferFilterBuildSink>(
          edge.src_key_slots, edge.dst_key_slots, edge.key_types,
          edge.direction == RptTransferDirection::kBackward
              ? "RptTransferBuildBwd"
              : "RptTransferBuild");
      PushStage(graph, "", std::move(xfer.source), std::move(xfer.operators),
                sink);
      standalone_sinks.emplace_back(std::move(sink), edge.dst_leaf);
    }
    RETURN_IF_FAIL(LowerNode(plan, ctx, custom_hook, graph, out));
  }
  for (const auto& [sink, dst_leaf] : standalone_sinks) {
    if (const auto it = tracker.main_leaf_sources.find(dst_leaf);
        it != tracker.main_leaf_sources.end()) {
      for (const auto& target : it->second) {
        sink->AddTarget(target);
      }
    }
  }
  for (const RptTransferEdge& edge : rpt_plan.edges) {
    if (edge.producer_join == nullptr || edge.dst_leaf == nullptr ||
        edge.src_key_slots.empty()) {
      continue;
    }
    const auto jb_it = tracker.join_builds.find(edge.producer_join);
    const auto dst_it = tracker.main_leaf_sources.find(edge.dst_leaf);
    const auto st_it = tracker.main_leaf_first_stage.find(edge.dst_leaf);
    if (jb_it == tracker.join_builds.end() ||
        dst_it == tracker.main_leaf_sources.end() ||
        st_it == tracker.main_leaf_first_stage.end()) {
      continue;
    }
    const auto& jb = jb_it->second;
    if (jb.build_stage_id >= st_it->second || jb.join_ctx == nullptr ||
        jb.join_ctx->any_null_safe ||
        jb.join_ctx->spec.build_left != edge.producer_builds_left) {
      continue;
    }
    OocHashJoinSpec& spec = jb.join_ctx->spec;
    const vector<slot_t>& build_cols =
        spec.build_left ? spec.left_cols : spec.right_cols;
    bool any_added = false;
    for (size_t k = 0;
         k < edge.src_key_slots.size() && k < edge.dst_key_slots.size() &&
         k < edge.key_types.size();
         ++k) {
      const auto bit = rg::find(build_cols, edge.src_key_slots[k]);
      if (bit == build_cols.end()) {
        continue;
      }
      const size_t key_idx = static_cast<size_t>(bit - build_cols.begin());
      for (const auto& dst_src : dst_it->second) {
        if (!dst_src ||
            rg::any_of(spec.runtime_filter_bindings, [&](const auto& b) {
              return b.key_index == key_idx &&
                     b.probe_leaf_col == edge.dst_key_slots[k] &&
                     b.probe_target == dst_src;
            })) {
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
      SetPrimaryRfBinding(&spec, build_cols.size());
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
  const bool has_blocking =
      force_blocking_grant || graph->stages.size() > 1 ||
      (!graph->stages.empty() && graph->stages.back().source != nullptr &&
       graph->stages.back().source->RequiresBufferMemoryGrant());
  if (!has_blocking) {
    graph->estimated_grant_bytes = 0;
    graph->min_grant_bytes = 0;
    return;
  }
  size_t raw_est = std::max(
      SaturatingAdd(EstimatePlanMemoryBytes(plan.get()), extra_est_bytes),
      EstimateStreamMemoryBytes(plan.get()));
  raw_est = FloorIfUnknown(raw_est, plan.get());
  if (graph->requested_dop > 1 && !IsKnownZeroRowPlan(plan.get())) {
    for (const PipelineStage& stage : graph->stages) {
      if (stage.sink != nullptr && stage.sink->SupportsParallelConsume()) {
        const size_t wmin = std::max<size_t>(
            size_t{64} << 10, stage.sink->MinWorkerBudgetBytes());
        // 4x headroom keeps active-consumer splits from dropping DOP.
        raw_est = std::max(
            raw_est,
            SaturatingMul(SaturatingMul(wmin, graph->requested_dop), 4));
      }
    }
  }
  for (const PipelineStage& stage : graph->stages) {
    if (const auto* sort = Dyn<const OocSortSink>(stage.sink.get())) {
      raw_est = std::max(raw_est, sort->PreferredColumnarGrantBytes());
    }
  }
  graph->estimated_grant_bytes = PipelineGrantRequestBytes(raw_est);
  graph->min_grant_bytes = std::max<size_t>(size_t{64} << 10, min_grant_bytes);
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
      stream.operators.push_back(make_shared<AdjacentDistinctOp>());
      stream.scan_origin.reset();
    } else {
      auto dist_sink = make_shared<OocDistinctSink>(
          stream.schema, options.post_distinct_key_cols, "Distinct",
          vector<Expression>{},
          options.post_sort_keys.empty() && ChildHasAnyOrder(plan));
      RETURN_IF_FAIL(BreakWithSink(&graph, &stream, std::move(dist_sink),
                                   "Distinct", stream.schema));
    }
  }
  if (!options.post_sort_keys.empty()) {
    const string sort_label = options.post_limit.has_value() ? "TopN" : "Sort";
    TryPushTopNHintToGroupAgg(&graph, stream, options.post_sort_keys,
                              options.post_limit, options.post_offset,
                              /*with_ties=*/false);
    auto sort_sink = make_shared<OocSortSink>(options.post_sort_keys,
                                              stream.schema, options.post_limit,
                                              options.post_offset, sort_label);
    RETURN_IF_FAIL(BreakWithSink(&graph, &stream, std::move(sort_sink),
                                 sort_label, stream.schema));
  } else if (options.post_limit.has_value() || options.post_offset > 0) {
    stream.operators.push_back(make_shared<LimitOp>(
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
          make_shared<ProjectOp>(options.post_projection, stream.schema));
    }
    stream.schema = options.post_projection_schema;
  }
  PushStage(&graph, "Output", std::move(stream.source),
            std::move(stream.operators), nullptr);
  graph.output_schema = std::move(stream.schema);
  size_t extra_est =
      (options.apply_post_distinct || !options.post_sort_keys.empty())
          ? EstimateStreamMemoryBytes(plan.get())
          : 0;
  if ((options.apply_post_distinct || !options.post_sort_keys.empty()) &&
      HasOpaqueExecutorPlan(plan.get())) {
    const size_t opaque_floor =
        (!options.apply_post_distinct && options.post_limit.has_value())
            ? size_t{4} << 20
            : kUnknownCardinalityGrantFloor;
    extra_est = std::max(extra_est, opaque_floor);
  }
  FinalizeGraphPasses(plan, &graph, extra_est, size_t{64} << 10,
                      /*force_blocking_grant=*/false);
  graph.shared_cte_states.clear();
  return graph;
}

StatusOr<Executor> PipelineLowering::LowerToExecutor(
    const Plan& plan, TransactionContext& ctx,
    const PipelineLoweringOptions& options) {
  ASSIGN_OR_RETURN(PipelineGraph, graph, Lower(plan, ctx, options));
  return Executor(make_shared<PipelineExecutor>(&ctx, std::move(graph)));
}

void PipelineLowering::SetSemiReductionMaxDomainKeysForTest(size_t keys) {
  g_semi_reduction_max_domain_keys.store(keys, std::memory_order_relaxed);
}

size_t PipelineLowering::SemiReductionMaxDomainKeysForTest() {
  return g_semi_reduction_max_domain_keys.load(std::memory_order_relaxed);
}

}  // namespace tinylamb
