/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/pipeline_lowering.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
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
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/lowering_admission.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/pipeline_state.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/search_predicate.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/full_scan.hpp"
#include "executor/high_lowering.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/index_scan.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/lookup_join.hpp"
#include "executor/projection.hpp"
#include "executor/selection.hpp"
#include "executor/table_sample.hpp"
#include "executor/unnest.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/scan_access.hpp"
#include "expression/stage_opt.hpp"
#include "expression/unary_expression.hpp"
#include "plan/parallel_thresholds.hpp"
#include "table/parachute.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/collation.hpp"

namespace tinylamb {
using namespace high_detail;
namespace {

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
struct RptLoweringTracker;
struct PendingPartitionChainStage {
  uint32_t chain_id{0};
  uint32_t stage_index{0};
  size_t stage_id{0};
  Schema input_schema;
  vector<PartitionKeyColumn> in_keys;
  vector<PartitionKeyColumn> out_keys;
  size_t working_set_bytes{0};
  PipelinePartitionChain::SinkFactory factory;
};
struct PendingTopKHint {
  size_t stage_id{0};
  shared_ptr<const HighTopKHint> hint;
  uint64_t state_producer{0};
};
struct PendingDirectTopN {
  size_t up_stage{0};
  shared_ptr<OocSortSink> sink;
  shared_ptr<DeferredPipelineSource> binding;
  vector<HighTopKHint::Key> distinct_hint_keys;
  size_t distinct_keep{0};
  bool is_distinct{false};
  uint64_t state_producer{0};
};
struct PendingHavingPushdown {
  size_t up_stage{0};
  Expression predicate;
  uint64_t state_producer{0};
};
// All references are scoped to one lowering call. Nested bodies start
// with their own bindings and never register leaves in the caller.
struct LowerCtx {
  TransactionContext& ctx;
  PipelineGraph* graph;
  const HighProgram& high;
  RptLoweringTracker* rpt{};
  const LambOp* consumer{};
  const LambExecutionFrame* frame{};
  vector<PendingPartitionChainStage>* chain_stages{};
  vector<PendingTopKHint>* topk_hints{};
  vector<PendingDirectTopN>* direct_topn{};
  vector<PendingHavingPushdown>* having_pushdowns{};
  Status Output(LoweredStream* out) const;
  Status Emit(size_t id, LoweredStream* out,
              vector<size_t>* output_slots = nullptr) const;
  Status EmitImpl(size_t id, LoweredStream* out,
                  vector<size_t>* output_slots = nullptr) const;
  Status BindInputColumns(const HighInput& input, LoweredStream& stream,
                          vector<size_t>& layout, bool binds_columns) const;
  Status Input(LoweredStream* stream, vector<size_t>* layout = nullptr,
               size_t edge = 0) const;
};
template <typename T, typename U>
T* Dyn(U* p) noexcept {
  return dynamic_cast<T*>(p);
}
template <class T, class F>
shared_ptr<T> RegisterState(PipelineGraph* graph, shared_ptr<T> object,
                            F create) {
  if (graph->state_plan) {
    const size_t slot = graph->state_plan->Declare(object);
    graph->state_plan->Add(
        [slot, create = std::move(create)](PipelineSlots& slots) {
          slots.values[slot] = create(slots);
        });
  }
  return object;
}

// The same constructors describe both single-use stages and repeatable
// region state. Freeze constructor operands only for a repeatable body.
template <class T, class... Args>
shared_ptr<T> MakeState(PipelineGraph* graph, Args&&... args) {
  if (!graph->state_plan) return make_shared<T>(std::forward<Args>(args)...);
  auto object = make_shared<T>(args...);
  return RegisterState(
      graph, std::move(object),
      [... values = std::forward<Args>(args)](PipelineSlots& slots) {
        return make_shared<T>(slots.Bind(values)...);
      });
}

template <class F, class... Args>
auto BuildState(PipelineGraph* graph, F factory, Args... args) {
  if (!graph->state_plan) return factory(std::move(args)...);
  auto prototype = factory(args...);
  return RegisterState(
      graph, std::move(prototype),
      [factory = std::move(factory), ... values = std::move(args)](
          PipelineSlots& slots) { return factory(slots.Bind(values)...); });
}

// Settings established after construction must apply to every activation,
// in the same order as the optimizer selected them on the prototype.
template <class T, class Configure>
void ConfigureState(const PipelineGraph& graph, const shared_ptr<T>& object,
                    Configure configure) {
  if (graph.state_plan)
    graph.state_plan->Add([object, configure](PipelineSlots& slots) {
      if (auto local = slots.Get(object)) configure(*local);
    });
  configure(*object);
}

template <class Open>
shared_ptr<StreamingExecutorSource> ScanState(PipelineGraph* graph,
                                              TransactionContext& txn,
                                              string label, Open open,
                                              bool rescannable = false) {
  auto create = [open = std::move(open), label = std::move(label),
                 rescannable](TransactionContext* ctx) {
    StreamingExecutorSource::ResetFactory reset;
    if (rescannable)
      reset = [open](PipelineContext* pctx) -> Executor {
        return pctx && pctx->txn ? open(*pctx->txn) : nullptr;
      };
    return make_shared<StreamingExecutorSource>(ctx ? open(*ctx) : nullptr,
                                                label, std::move(reset));
  };
  return RegisterState(
      graph, create(graph->state_plan ? nullptr : &txn),
      [create](PipelineSlots& slots) { return create(&slots.txn); });
}

bool EnvOff(const char* name) { return platform::EnvTruthy(name); }
Executor MakeStreamExec(PipelineContext* pctx, SrcPtr src, OpVec ops,
                        const char* name);

std::atomic<size_t> g_semi_reduction_max_domain_keys{size_t{1} << 20};

struct RptLoweringTracker {
  struct JoinBuildRecord {
    shared_ptr<OocHashJoinContext> join_ctx;
    size_t build_stage_id{0};
    std::span<const slot_t> logical_keys;
  };
  bool recording_transfer_scan{false};
  std::unordered_map<uint64_t, vector<SrcPtr>> main_leaf_sources;
  std::unordered_map<uint64_t, size_t> main_leaf_first_stage;
  std::unordered_map<uint64_t, vector<SrcPtr>> transfer_leaf_sources;
  std::unordered_map<uint64_t, JoinBuildRecord> join_builds;
  // Transfer edges name the scan's original output, which can itself
  // already be a projection of the table. Compose successive restrictions.
  std::unordered_map<const PipelineSource*, vector<size_t>> scan_layouts;
  void Restrict(const SrcPtr& src, const vector<size_t>& physical) {
    auto& layout = scan_layouts[src.get()];
    if (layout.empty()) {
      layout = physical;
      return;
    }
    vector<size_t> next;
    next.reserve(physical.size());
    for (size_t i : physical) next.push_back(layout[i]);
    layout = std::move(next);
  }
  optional<slot_t> TargetSlot(const SrcPtr& src, slot_t original) const {
    const auto it = scan_layouts.find(src.get());
    if (it == scan_layouts.end()) return original;
    const auto& layout = it->second;
    const auto pos = rg::find(layout, original);
    if (pos == layout.end()) return {};
    return static_cast<slot_t>(pos - layout.begin());
  }
  void AddTarget(OocTransferFilterBuildSink& sink, const HighTransfer& edge,
                 const SrcPtr& src, PipelineStage* writer_stage) const {
    vector<slot_t> slots;
    for (slot_t key : edge.dst_key_slots) {
      const auto slot = TargetSlot(src, key);
      if (!slot) return;
      slots.push_back(*slot);
    }
    const bool valid_target = src != nullptr &&
                              slots.size() == edge.src_key_slots.size() &&
                              slots.size() == edge.key_types.size();
    sink.AddTarget(src, std::move(slots));
    if (writer_stage != nullptr && valid_target) {
      writer_stage->transfer_filter_targets.push_back(src);
    }
  }
  void RecordLeafSource(uint64_t leaf, const SrcPtr& src,
                        size_t cur_stage_count) {
    if (!leaf || src == nullptr) {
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

bool IsStreamingLeaf(HighOp kind) noexcept {
  switch (kind) {
    case HighOp::kScan:
    case HighOp::kIndexScan:
    case HighOp::kIndexOnlyScan:
    case HighOp::kSkipScanDistinct:
      return true;
    default:
      return false;
  }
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

void SetStreamSource(LoweredStream* out, SrcPtr src, Schema schema) {
  out->source = std::move(src);
  out->operators.clear();
  out->schema = std::move(schema);
  out->scan_origin.reset();
  out->scan_origin_complete = true;
}
Status ReturnSource(LoweredStream* out, SrcPtr src, Schema schema) {
  SetStreamSource(out, std::move(src), std::move(schema));
  return Status::kSuccess;
}

void RecordSingleLeafOrigin(const LambOp& ins, SrcPtr src,
                            const PipelineGraph* graph, LoweredStream* out,
                            RptLoweringTracker* rpt) {
  if (ins.op != HighOp::kScan && ins.op != HighOp::kIndexScan &&
      ins.op != HighOp::kIndexOnlyScan) {
    return;
  }
  if (rpt != nullptr) {
    rpt->RecordLeafSource(ins.resource_id, src, graph->stages.size());
  }
  auto& origin = out->scan_origin.emplace(out->schema.ColumnCount());
  for (slot_t i = 0; i < origin.size(); ++i) {
    const auto& col = out->schema.GetColumn(i);
    if (!col.IsUnsigned() &&
        (col.Type() == VT::kInt64 || col.Type() == VT::kDate ||
         col.Type() == VT::kTime || col.Type() == VT::kVarChar))
      origin[i].push_back({src, i, col.Type()});
  }
}

// Routing a filter below concatenation must not suppress errors or
// side effects from the branch. Only cross transparent scan projections.
bool CanFilterUnionInput(const LoweredStream& input) {
  if (!input.scan_origin) return false;
  const auto* scan = Dyn<const ParallelTableScanSource>(input.source.get());
  if (scan ? scan->HasRowFilter()
           : !Dyn<const OocConcatSource>(input.source.get()))
    return false;
  return rg::all_of(input.operators, [](const auto& op) {
    if (Dyn<const RenameOp>(op.get())) return true;
    const auto* project = Dyn<const ProjectOp>(op.get());
    return project && rg::all_of(project->Expressions(), [&](const auto& col) {
             return SafeToReduceEvaluationCountWithSchema(
                 col.expression, project->InputSchema());
           });
  });
}

InStream ToInputStream(LoweredStream s, optional<Schema> override_schema = {}) {
  return InStream{
      .source = std::move(s.source),
      .operators = std::move(s.operators),
      .schema = override_schema.has_value() ? std::move(*override_schema)
                                            : std::move(s.schema),
  };
}

// Translate a verified logical slot exactly once at its physical boundary.
StatusOr<slot_t> PhysicalSlot(size_t logical, const vector<size_t>* layout) {
  if (!layout || layout->empty()) return static_cast<slot_t>(logical);
  const auto it = rg::lower_bound(*layout, logical);
  if (it == layout->end() || *it != logical)
    return Err(SC::kInvalidArgument, "HighIR lost a required key");
  return static_cast<slot_t>(it - layout->begin());
}
StatusOr<vector<KeySpec>> ToSortKeySpecs(
    std::span<const HighOrderKey> keys,
    const vector<size_t>* layout = nullptr) {
  vector<KeySpec> specs;
  specs.reserve(keys.size());
  for (const auto& k : keys) {
    auto slot = k.column_slot;
    if (slot) {
      ASSIGN_OR_RETURN(slot_t, physical, PhysicalSlot(*slot, layout));
      slot = physical;
    }
    specs.push_back(
        {k.expression, k.ascending, k.nulls_first, k.collation, slot});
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
  if (graph->state_plan) graph->state_plan->BindStage(graph->stages.back());
  return id;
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

void AttachJoinDynamicFilter(const LoweredStream& probe_stream,
                             OocHashJoinSpec* spec) {
  if (!spec->dynamic_filter || !probe_stream.scan_origin) return;
  const auto& probe_cols =
      spec->build_left ? spec->right_cols : spec->left_cols;
  const LoweredStream::ScanOrigin& origin = *probe_stream.scan_origin;
  spec->runtime_filter_bindings.clear();
  for (size_t ki = 0; ki < probe_cols.size(); ++ki) {
    const slot_t pslot = probe_cols[ki];
    if (pslot >= origin.size()) continue;
    for (const auto& leaf : origin[pslot]) {
      spec->runtime_filter_bindings.push_back(
          OocHashJoinSpec::RuntimeFilterBinding{
              .key_index = ki,
              .probe_leaf_col = leaf.column,
              .probe_type = leaf.type,
              .probe_target = leaf.source,
          });
    }
  }
  SetPrimaryRfBinding(spec, probe_cols.size());
}

bool FlipParachuteCompareOp(BinaryOperation op, BinaryOperation* out) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
      *out = op;
      return true;
    case BinaryOperation::kLessThan:
      *out = BinaryOperation::kGreaterThan;
      return true;
    case BinaryOperation::kLessThanEquals:
      *out = BinaryOperation::kGreaterThanEquals;
      return true;
    case BinaryOperation::kGreaterThan:
      *out = BinaryOperation::kLessThan;
      return true;
    case BinaryOperation::kGreaterThanEquals:
      *out = BinaryOperation::kLessThanEquals;
      return true;
    default:
      return false;
  }
}

bool IsParachuteCompareOp(BinaryOperation op) noexcept {
  BinaryOperation dummy = BinaryOperation::kEquals;
  return FlipParachuteCompareOp(op, &dummy);
}

bool HasEnforcedFkEdge(const Table& child_table, slot_t child_fk_col,
                       const Table& parent_table,
                       slot_t parent_pk_col) noexcept {
  const Schema& child_schema = child_table.GetSchema();
  const Schema& parent_schema = parent_table.GetSchema();
  if (child_fk_col >= child_schema.ColumnCount() ||
      parent_pk_col >= parent_schema.ColumnCount() ||
      child_table.FirstPageId() == parent_table.FirstPageId()) {
    return false;
  }
  const Column& fk_col = child_schema.GetColumn(child_fk_col);
  const Column& pk_col = parent_schema.GetColumn(parent_pk_col);
  if (!IsParachuteSupportedType(fk_col.Type()) ||
      fk_col.Type() != pk_col.Type() || fk_col.IsBool() != pk_col.IsBool() ||
      fk_col.IsUnsigned() != pk_col.IsUnsigned()) {
    return false;
  }
  const std::string_view parent_name = parent_schema.Name();
  for (const TableForeignKey& fk : child_table.EnforcedForeignKeys()) {
    if (!fk.enforced || fk.child_columns.size() != 1 ||
        fk.parent_columns.size() != 1) {
      continue;
    }
    if (!IdentifierEquals(fk.parent_table, parent_name)) {
      continue;
    }
    if (child_schema.Offset(ColumnName("", fk.child_columns[0])) ==
            static_cast<int>(child_fk_col) &&
        parent_schema.Offset(ColumnName("", fk.parent_columns[0])) ==
            static_cast<int>(parent_pk_col)) {
      return true;
    }
  }
  return false;
}

bool ExtractParachutePredFromExpr(const Expression& expr,
                                  const ParallelTableScanSource& parent_scan,
                                  const Table& parent_table,
                                  slot_t* attr_col_out,
                                  ParachutePredicate* pred_out) {
  if (!expr) {
    return false;
  }
  const Schema& out_schema = parent_scan.OutputSchema();
  const Schema& tbl_schema = parent_table.GetSchema();
  auto resolve_col = [&](const Expression& node, slot_t* tcol_out) -> bool {
    if (!node || node->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const int off = out_schema.Offset(node->AsColumnValue().GetColumnName());
    if (off < 0) {
      return false;
    }
    const slot_t tcol = parent_scan.OutputToTableSlot(static_cast<size_t>(off));
    if (tcol >= tbl_schema.ColumnCount()) {
      return false;
    }
    *tcol_out = tcol;
    return true;
  };
  if (expr->Type() == TypeTag::kUnaryExp) {
    const auto& unary = expr->AsUnaryExpression();
    if (unary.Op() != UnaryOperation::kIsNull &&
        unary.Op() != UnaryOperation::kIsNotNull) {
      return false;
    }
    slot_t tcol = 0;
    if (!resolve_col(unary.Child(), &tcol)) {
      return false;
    }
    const Column& col = tbl_schema.GetColumn(tcol);
    if (!IsParachuteSupportedType(col.Type())) {
      return false;
    }
    *attr_col_out = tcol;
    *pred_out = ParachutePredicate{
        .kind = unary.Op() == UnaryOperation::kIsNull
                    ? ParachutePredKind::kIsNull
                    : ParachutePredKind::kIsNotNull,
        .op = BinaryOperation::kEquals,
        .value = 0,
        .is_unsigned = col.IsUnsigned(),
    };
    return true;
  }
  if (expr->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const auto& bin = expr->AsBinaryExpression();
  if (!IsParachuteCompareOp(bin.Op())) {
    return false;
  }
  slot_t tcol = 0;
  const Value* lit = nullptr;
  BinaryOperation op = bin.Op();
  if (resolve_col(bin.Left(), &tcol) &&
      bin.Right()->Type() == TypeTag::kConstantValue) {
    lit = &bin.Right()->AsConstantValue().GetValue();
  } else if (resolve_col(bin.Right(), &tcol) &&
             bin.Left()->Type() == TypeTag::kConstantValue &&
             FlipParachuteCompareOp(bin.Op(), &op)) {
    lit = &bin.Left()->AsConstantValue().GetValue();
  } else {
    return false;
  }
  if (lit == nullptr || lit->IsNull()) {
    return false;
  }
  const Column& col = tbl_schema.GetColumn(tcol);
  if (!IsParachuteSupportedType(col.Type()) || lit->type != col.Type() ||
      lit->IsUnsigned() != col.IsUnsigned() || col.IsBool()) {
    return false;
  }
  *attr_col_out = tcol;
  *pred_out = ParachutePredicate{
      .kind = ParachutePredKind::kCompare,
      .op = op,
      .value = lit->value.int_value,
      .is_unsigned = col.IsUnsigned(),
  };
  return true;
}

void AttachParachuteDirection(const PipelineGraph& graph,
                              const LoweredStream& target_stream,
                              const std::vector<slot_t>& target_cols,
                              const LoweredStream& parent_stream,
                              const std::vector<slot_t>& parent_cols,
                              const std::vector<bool>& key_null_safe) {
  if (!target_stream.scan_origin || !parent_stream.scan_origin ||
      !parent_stream.scan_origin_complete) {
    return;
  }
  const LoweredStream::ScanOrigin& target_origin = *target_stream.scan_origin;
  const LoweredStream::ScanOrigin& parent_origin = *parent_stream.scan_origin;
  const size_t nkeys = std::min(target_cols.size(), parent_cols.size());
  for (size_t ki = 0; ki < nkeys; ++ki) {
    if (ki < key_null_safe.size() && key_null_safe[ki]) {
      continue;
    }
    const slot_t tslot = target_cols[ki];
    const slot_t pslot = parent_cols[ki];
    if (tslot >= target_origin.size() || pslot >= parent_origin.size() ||
        target_origin[tslot].size() != 1 || parent_origin[pslot].size() != 1) {
      continue;
    }
    const auto& tleaf = target_origin[tslot].front();
    const auto& pleaf = parent_origin[pslot].front();
    auto* target_scan =
        dynamic_cast<ParallelTableScanSource*>(tleaf.source.get());
    auto* parent_scan =
        dynamic_cast<ParallelTableScanSource*>(pleaf.source.get());
    if (target_scan == nullptr || parent_scan == nullptr ||
        target_scan->TablePtr() == nullptr ||
        parent_scan->TablePtr() == nullptr ||
        parent_scan->TablePtr()->FirstPageId() == 0) {
      continue;
    }
    const Table& target_tbl = *target_scan->TablePtr();
    const Table& parent_tbl = *parent_scan->TablePtr();
    if (tleaf.column >= target_scan->OutputSchema().ColumnCount() ||
        pleaf.column >= parent_scan->OutputSchema().ColumnCount()) {
      continue;
    }
    const slot_t child_fk_col = target_scan->OutputToTableSlot(tleaf.column);
    const slot_t parent_pk_col = parent_scan->OutputToTableSlot(pleaf.column);
    if (!HasEnforcedFkEdge(target_tbl, child_fk_col, parent_tbl,
                           parent_pk_col)) {
      continue;
    }
    const Schema& target_schema = target_tbl.GetSchema();
    const Schema& parent_schema = parent_tbl.GetSchema();
    const bool fk_unsigned = target_schema.GetColumn(child_fk_col).IsUnsigned();
    const bool pk_unsigned =
        parent_schema.GetColumn(parent_pk_col).IsUnsigned();
    auto emit_pred = [&](slot_t attr_col, const ParachutePredicate& pred) {
      if (attr_col == parent_pk_col ||
          attr_col >= parent_schema.ColumnCount()) {
        return;
      }
      const Column& acol = parent_schema.GetColumn(attr_col);
      if (!IsParachuteSupportedType(acol.Type())) {
        return;
      }
      auto target_scan_sp =
          std::static_pointer_cast<ParallelTableScanSource>(tleaf.source);
      ParallelTableScanSource::ParachuteScanSpec spec{
          .child_fk_col = child_fk_col,
          .parent_table = &parent_tbl,
          .parent_first_pid = parent_tbl.FirstPageId(),
          .parent_pk_col = parent_pk_col,
          .parent_attr_col = attr_col,
          .fk_is_unsigned = fk_unsigned,
          .pk_is_unsigned = pk_unsigned,
          .attr_is_unsigned = acol.IsUnsigned(),
          .predicates = {pred},
      };
      ConfigureState(graph, target_scan_sp,
                     [spec = std::move(spec)](auto& scan) {
                       scan.AddParachuteFilterSpec(spec);
                     });
    };
    for (const IntegerPeekCompare& peek : parent_scan->PeekCompares()) {
      if (peek.column >= parent_schema.ColumnCount() ||
          !IsParachuteCompareOp(peek.op)) {
        continue;
      }
      const Column& acol = parent_schema.GetColumn(peek.column);
      if (!IsParachuteSupportedType(acol.Type()) || acol.IsUnsigned() ||
          acol.IsBool()) {
        continue;
      }
      emit_pred(peek.column, ParachutePredicate{
                                 .kind = ParachutePredKind::kCompare,
                                 .op = peek.op,
                                 .value = peek.constant,
                                 .is_unsigned = false,
                             });
    }
    for (const Expression& conj : parent_scan->RowFilterConjuncts()) {
      slot_t attr_col = 0;
      ParachutePredicate pred;
      if (ExtractParachutePredFromExpr(conj, *parent_scan, parent_tbl,
                                       &attr_col, &pred)) {
        emit_pred(attr_col, pred);
      }
    }
  }
}

void AttachJoinParachuteFilters(const PipelineGraph& graph,
                                const LoweredStream& left_stream,
                                const LoweredStream& right_stream,
                                const OocHashJoinSpec& spec) {
  if (spec.kind == JK::kInner) {
    AttachParachuteDirection(graph, left_stream, spec.left_cols, right_stream,
                             spec.right_cols, spec.key_null_safe);
    AttachParachuteDirection(graph, right_stream, spec.right_cols, left_stream,
                             spec.left_cols, spec.key_null_safe);
  } else if (spec.kind == JK::kSemi) {
    AttachParachuteDirection(graph, left_stream, spec.left_cols, right_stream,
                             spec.right_cols, spec.key_null_safe);
  }
}

// An empty map means identity. Otherwise each physical slot names its
// original logical ordinal. Consumers bind expressions against stream.schema.
Schema SelectSchema(const Schema& source, const vector<size_t>& slots) {
  if (slots.empty()) return source;
  vector<Column> cols;
  cols.reserve(slots.size());
  for (size_t slot : slots) cols.push_back(source.GetColumn(slot));
  return Schema(source.Name(), std::move(cols));
}

// Only consumers which can rebind their inputs request a layout. Opaque
// boundaries (including external hooks) keep their declared positional ABI.
Status LowerCtx::Input(LoweredStream* stream, vector<size_t>* layout,
                       size_t edge) const {
  if (edge >= consumer->inputs.size())
    return Err(SC::kInvalidArgument, "missing High IR operand");
  const auto& input = consumer->inputs[edge];
  const auto count = LambColumnDemand::Count(input.required);
  if (layout) layout->clear();
  const bool narrow = layout && count && count != input.required.size();
  RETURN_IF_FAIL(Emit(input.producer, stream, narrow ? layout : nullptr));
  if (!narrow) return Status::kSuccess;
  // A consumer with its own column/state bindings reads an arbitrary
  // input layout directly. Do not compact the batch solely for that edge.
  const bool binds_columns =
      consumer->op == HighOp::kMap || consumer->op == HighOp::kReduce;
  return BindInputColumns(input, *stream, *layout, binds_columns);
}

bool AreOperatorsRescannable(const OpVec& ops) {
  return rg::all_of(ops, [](const auto& op) {
    const PipelineOperator* p = op.get();
    return p != nullptr && (Dyn<const FilterOp>(p) != nullptr ||
                            Dyn<const ProjectOp>(p) != nullptr ||
                            Dyn<const RenameOp>(p) != nullptr);
  });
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

SrcPtr MakeSingleRowSource(PipelineGraph* graph) {
  return BuildState(graph, [] {
    return make_shared<StreamingExecutorSource>(
        make_shared<ValuesExecutor>(vector<Row>{Row({})}), "Values");
  });
}

// R4a singleton kReduce sink: when input upper_bound <= 1, evaluates group
// keys and canonical AggregateAccumulators directly without building any hash
// table, partitioner, or post-aggregate sort stage. Always drains its input
// to EOF so errors are never suppressed (G4).
class OocSingletonReduceSink final : public PipelineSink {
 public:
  OocSingletonReduceSink(Schema input_schema, vector<Expression> group_keys,
                         vector<Expression> agg_owners, string label)
      : input_schema_(std::move(input_schema)),
        group_keys_(std::move(group_keys)),
        agg_owners_(std::move(agg_owners)),
        label_(std::move(label)) {}

  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
    return false;
  }
  [[nodiscard]] size_t MinWorkerBudgetBytes() const noexcept override {
    return 0;
  }
  Status Init(PipelineContext* /*ctx*/, size_t /*worker_count*/) override {
    rows_consumed_ = 0;
    groups_emitted_ = 0;
    group_values_.clear();
    accs_.clear();
    shapes_.clear();
    shapes_.reserve(agg_owners_.size());
    for (const Expression& expr : agg_owners_) {
      if (!expr || expr->Type() != TT::kAggregateExp) {
        return Err(SC::kInvalidArgument,
                   "singleton reduce expects aggregate expression");
      }
      shapes_.push_back(relational_detail::AggregateAccumulator::AnalyzeShape(
          &expr->AsAggregateExpression(), &input_schema_));
    }
    if (group_keys_.empty()) {
      EnsureAccumulators();
    }
    return Status::kSuccess;
  }
  Status ConsumeTile(PipelineContext* ctx, size_t /*worker_id*/,
                     const TileView& input) override {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    const uint32_t n_rows = input.Size();
    for (uint32_t r = 0; r < n_rows; ++r) {
      ++rows_consumed_;
      if (rows_consumed_ > 1) {
        return Err(SC::kInvalidArgument,
                   "R4a singleton reduce received more than 1 row");
      }
      const Row row = input.RowAt(r);
      group_values_.clear();
      group_values_.reserve(group_keys_.size());
      for (const Expression& key : group_keys_) {
        ASSIGN_OR_RETURN(Value, kv, key->TryEvaluate(row, input_schema_));
        group_values_.push_back(std::move(kv));
      }
      EnsureAccumulators();
      for (size_t i = 0; i < agg_owners_.size(); ++i) {
        const AggregateExpression& agg =
            agg_owners_[i]->AsAggregateExpression();
        if (accs_[i].IsDone()) {
          continue;
        }
        if (agg.WhereFilter()) {
          ASSIGN_OR_RETURN(Value, keep,
                           agg.WhereFilter()->TryEvaluate(row, input_schema_));
          if (!relational_detail::Truthy(keep)) {
            continue;
          }
        }
        relational_detail::AggregateInput agg_in;
        if (LambAggregateTraits::CountStar(agg)) {
          agg_in.value = Value(1);
        } else if (agg.Child()) {
          ASSIGN_OR_RETURN(Value, val,
                           agg.Child()->TryEvaluate(row, input_schema_));
          agg_in.value = std::move(val);
        }
        if (agg.Having() != AggregateHavingModifier::kNone &&
            agg.HavingCondition()) {
          ASSIGN_OR_RETURN(
              Value, cond,
              agg.HavingCondition()->TryEvaluate(row, input_schema_));
          agg_in.condition = std::move(cond);
        }
        for (const auto& term : agg.InnerOrderBy()) {
          ASSIGN_OR_RETURN(Value, ok,
                           term.expression->TryEvaluate(row, input_schema_));
          agg_in.order_keys.push_back(std::move(ok));
        }
        if (agg.SecondaryArg()) {
          ASSIGN_OR_RETURN(Value, aux,
                           agg.SecondaryArg()->TryEvaluate(row, input_schema_));
          agg_in.auxiliary = std::move(aux);
        }
        for (const Expression& extra : agg.TrailingArgs()) {
          if (!extra) continue;
          ASSIGN_OR_RETURN(Value, tv, extra->TryEvaluate(row, input_schema_));
          agg_in.trailing_values.push_back(std::move(tv));
        }
        RETURN_IF_FAIL(accs_[i].Add(std::move(agg_in)));
      }
    }
    return Status::kSuccess;
  }
  Status Combine(PipelineContext* /*ctx*/) override { return Status::kSuccess; }
  StatusOr<SrcPtr> Finalize(PipelineContext* /*ctx*/) override {
    if (rows_consumed_ == 0 && !group_keys_.empty()) {
      groups_emitted_ = 0;
      return make_shared<StreamingExecutorSource>(
          make_shared<ValuesExecutor>(vector<Row>{}), label_);
    }
    EnsureAccumulators();
    vector<Value> cells;
    cells.reserve(group_values_.size() + accs_.size());
    for (Value& gv : group_values_) {
      cells.push_back(std::move(gv));
    }
    for (auto& acc : accs_) {
      ASSIGN_OR_RETURN(Value, fin, acc.TryFinish());
      cells.push_back(std::move(fin));
    }
    groups_emitted_ = 1;
    return make_shared<StreamingExecutorSource>(
        make_shared<ValuesExecutor>(vector<Row>{Row(std::move(cells))}),
        label_);
  }
  [[nodiscard]] string Describe() const override { return label_; }
  void DumpExplain(std::ostream& out, int indent) const override {
    out << string(static_cast<size_t>(std::max(0, indent)), ' ') << label_
        << " Aggregate strategy=singleton_reduce input_rows=" << rows_consumed_
        << " groups=" << groups_emitted_ << "\n";
  }

 private:
  void EnsureAccumulators() {
    if (accs_.size() == agg_owners_.size()) {
      return;
    }
    accs_.clear();
    accs_.reserve(agg_owners_.size());
    for (size_t i = 0; i < agg_owners_.size(); ++i) {
      accs_.emplace_back(&agg_owners_[i]->AsAggregateExpression(), shapes_[i]);
    }
  }

  Schema input_schema_;
  vector<Expression> group_keys_;
  vector<Expression> agg_owners_;
  string label_;
  vector<relational_detail::AggregateAccumulator::Shape> shapes_;
  vector<relational_detail::AggregateAccumulator> accs_;
  vector<Value> group_values_;
  uint64_t rows_consumed_{0};
  size_t groups_emitted_{0};
};

// Streaming 1-row-per-group reduction operator for a grouped `HighOp::kReduce`
// whose input is already proven unique on a subset of the grouping keys under
// matching collations (e.g. `from_self` ROLLUP/CUBE lattice branches reading a
// shared CTE solely to finalize `kBytes` partial-state blobs).
class UniqueReduceOp final : public PipelineOperator {
 public:
  UniqueReduceOp(Schema input_schema, Schema output_schema,
                 vector<size_t> group_slots, vector<Expression> agg_owners,
                 vector<optional<size_t>> agg_child_slots, string label,
                 string explain_header = {})
      : input_schema_(std::move(input_schema)),
        output_schema_(std::move(output_schema)),
        group_slots_(std::move(group_slots)),
        agg_owners_(std::move(agg_owners)),
        agg_child_slots_(std::move(agg_child_slots)),
        label_(std::move(label)),
        explain_header_(std::move(explain_header)) {
    shapes_.reserve(agg_owners_.size());
    for (const Expression& expr : agg_owners_) {
      shapes_.push_back(relational_detail::AggregateAccumulator::AnalyzeShape(
          &expr->AsAggregateExpression(), &input_schema_));
    }
  }

  Status ProcessTile(PipelineContext* ctx, const TileView& input,
                     TileArena& arena, TileView* output,
                     bool* /*exhausted*/) override {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    output->Reset();
    const uint32_t n = input.Size();
    const size_t ng = group_slots_.size();
    const size_t na = agg_owners_.size();
    vector<TileColumnView> cols;
    cols.reserve(ng + na);
    if (n == 0) {
      for (size_t c = 0; c < output_schema_.ColumnCount(); ++c) {
        const Column& sc = output_schema_.GetColumn(c);
        ASSIGN_OR_RETURN(
            TileColumnView, empty_col,
            TileColumnView::MakeConstNull(
                sc.Type(), PhysType::FromLogical(sc.Type(), sc.IsUnsigned()), 0,
                arena));
        cols.push_back(empty_col);
      }
      output->SetColumns(0, std::move(cols));
      return Status::kSuccess;
    }
    const TileArena::Watermark arena_mark = arena.Mark();
    ScopeExit rollback_out([&]() noexcept {
      output->Reset();
      arena.Rewind(arena_mark);
    });
    for (const auto& pin : input.Pins()) {
      output->AddPin(pin);
    }
    for (size_t k = 0; k < ng; ++k) {
      cols.push_back(input.Col(group_slots_[k]));
    }
    auto emit_via_acc = [&](size_t a,
                            const Column& sc) -> StatusOr<TileColumnView> {
      const auto& agg = agg_owners_[a]->AsAggregateExpression();
      const bool is_star = !agg_child_slots_[a].has_value();
      TileBuilder b;
      b.Reset(arena, Schema("", {sc}), n, /*keep_positions=*/false,
              /*exact_capacity=*/true);
      ScopeExit abort_b([&]() noexcept { b.Abort(); });
      Row one;
      one.values_.resize(1);
      for (uint32_t r = 0; r < n; ++r) {
        if ((r & 4095U) == 0U) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        relational_detail::AggregateAccumulator acc(&agg, shapes_[a]);
        relational_detail::AggregateInput agg_in;
        agg_in.value = is_star ? Value(int64_t{1})
                               : input.ValueAt(*agg_child_slots_[a], r);
        RETURN_IF_FAIL(acc.Add(std::move(agg_in)));
        ASSIGN_OR_RETURN(Value, fin, acc.TryFinish());
        one.values_[0] = std::move(fin);
        RETURN_IF_FAIL(b.AppendRow(one));
      }
      TileView tmp;
      RETURN_IF_FAIL(b.Finish(&tmp));
      abort_b.Release();
      return tmp.Col(0);
    };
    for (size_t a = 0; a < na; ++a) {
      const auto& agg = agg_owners_[a]->AsAggregateExpression();
      const Column& sc = output_schema_.GetColumn(ng + a);
      const AT at = agg.GetType();
      const PartialAggMode pmode = agg.GetPartialMode();
      const bool is_star = !agg_child_slots_[a].has_value();
      const bool sc_signed_i64 = sc.Type() == VT::kNull ||
                                 (sc.Type() == VT::kInt64 && !sc.IsUnsigned());
      if (is_star && at == AT::kCount && sc_signed_i64) {
        ASSIGN_OR_RETURN(
            TileColumnWriter, w,
            TileColumnWriter::BeginFlat(
                arena, VT::kInt64, PhysType::FromLogical(VT::kInt64, false), n,
                /*has_nulls=*/false));
        std::fill_n(w.DataAs<int64_t>(), n, int64_t{1});
        ASSIGN_OR_RETURN(TileColumnView, cv, w.Commit(n, 0));
        cols.push_back(cv);
        continue;
      }
      if (!is_star) {
        const TileColumnView& src = input.Col(*agg_child_slots_[a]);
        const bool same_type =
            !src.is_heterogeneous &&
            (sc.Type() == VT::kNull || (sc.Type() == src.logical_type &&
                                        (sc.Type() != VT::kInt64 ||
                                         sc.IsUnsigned() == src.IsUnsigned())));
        if (pmode == PartialAggMode::kNone && at == AT::kCount &&
            sc_signed_i64) {
          ASSIGN_OR_RETURN(
              TileColumnWriter, w,
              TileColumnWriter::BeginFlat(
                  arena, VT::kInt64, PhysType::FromLogical(VT::kInt64, false),
                  n, /*has_nulls=*/false));
          int64_t* dst = w.DataAs<int64_t>();
          if (!src.HasNulls()) {
            std::fill_n(dst, n, int64_t{1});
          } else {
            for (uint32_t r = 0; r < n; ++r) {
              dst[r] = src.IsNullPhysical(r) ? int64_t{0} : int64_t{1};
            }
          }
          ASSIGN_OR_RETURN(TileColumnView, cv, w.Commit(n, 0));
          cols.push_back(cv);
          continue;
        }
        if (pmode == PartialAggMode::kNone && same_type &&
            (((at == AT::kMin || at == AT::kMax) &&
              src.logical_type != VT::kArray &&
              src.logical_type != VT::kDouble) ||
             at == AT::kAnyValue ||
             (at == AT::kSum &&
              ((src.logical_type == VT::kInt64 && !src.is_bool) ||
               src.logical_type == VT::kDouble)))) {
          cols.push_back(src);
          continue;
        }
        if (pmode == PartialAggMode::kFinal &&
            (at == AT::kSum || at == AT::kAvg) && !src.is_heterogeneous &&
            ((src.logical_type == VT::kNull || src.IsAllNull()) ||
             (src.logical_type == VT::kBytes &&
              src.phys_type.kind == PhysTypeKind::kSlice16))) {
          const bool sc_dbl =
              sc.Type() == VT::kDouble || sc.Type() == VT::kNull;
          const bool sc_u64 = sc.Type() == VT::kInt64 && sc.IsUnsigned();
          if (src.logical_type == VT::kNull || src.IsAllNull()) {
            const VT out_vt =
                at == AT::kAvg
                    ? (sc.Type() == VT::kNumeric ? VT::kNumeric : VT::kDouble)
                    : (sc.Type() == VT::kNull ? VT::kInt64 : sc.Type());
            const PhysType out_pt = PhysType::FromLogical(
                out_vt, out_vt == VT::kInt64 && sc.IsUnsigned());
            ASSIGN_OR_RETURN(
                TileColumnView, cv,
                TileColumnView::MakeConstNull(out_vt, out_pt, n, arena));
            cols.push_back(cv);
            continue;
          }
          TileColumnView flat = src;
          if (flat.encoding != TileEncoding::kFlat) {
            ASSIGN_OR_RETURN(TileColumnView, flattened,
                             TileView::FlattenColumn(src, nullptr, n, arena,
                                                     /*copy_strings=*/false));
            flat = flattened;
          }
          const auto* slices = flat.As<StringSlice>();
          bool all_signed_i64 =
              slices != nullptr && (at == AT::kAvg ? sc_dbl : sc_signed_i64);
          bool all_uint64 = slices != nullptr && at == AT::kSum && sc_u64;
          bool all_double = slices != nullptr && sc_dbl;
          uint32_t null_count = 0;
          for (uint32_t r = 0;
               (all_signed_i64 || all_uint64 || all_double) && r < n; ++r) {
            if (flat.IsNullPhysical(r)) {
              ++null_count;
              continue;
            }
            PartialSumAvgHeader hdr;
            if (!TryDecodePartialSumAvgHeader(slices[r].View(), &hdr)) {
              all_signed_i64 = all_uint64 = all_double = false;
              break;
            }
            if (hdr.count == 0) {
              ++null_count;
              continue;
            }
            if (!IsValidSignedInt64Partial(hdr)) {
              all_signed_i64 = false;
            }
            if (!(hdr.flags == PartialSumAvgHeader::kFlagUint64 &&
                  hdr.tail.empty() && hdr.int_total >= 0 &&
                  hdr.int_total <= platform::Int128{UINT64_MAX} * hdr.count)) {
              all_uint64 = false;
            }
            constexpr uint8_t kDblAllowed =
                PartialSumAvgHeader::kFlagDouble |
                PartialSumAvgHeader::kFlagInfiniteInput |
                PartialSumAvgHeader::kFlagHasExact;
            if (!((hdr.flags & ~kDblAllowed) == 0U &&
                  (hdr.flags & PartialSumAvgHeader::kFlagHasExact) != 0U &&
                  hdr.int_total == 0 && hdr.tail.size() >= 3U)) {
              all_double = false;
            }
          }
          if (all_signed_i64 || all_uint64 || all_double) {
            const VT out_vt =
                (all_double || at == AT::kAvg) ? VT::kDouble : VT::kInt64;
            const bool out_uns = (!all_double && all_uint64 && !all_signed_i64);
            const PhysType out_pt = PhysType::FromLogical(out_vt, out_uns);
            if (null_count == n) {
              ASSIGN_OR_RETURN(
                  TileColumnView, cv,
                  TileColumnView::MakeConstNull(out_vt, out_pt, n, arena));
              cols.push_back(cv);
              continue;
            }
            TileColumnWriter::Options opts;
            opts.zero_null_bitmap = (null_count > 0);
            ASSIGN_OR_RETURN(
                TileColumnWriter, w,
                TileColumnWriter::BeginFlat(arena, out_vt, out_pt, n,
                                            null_count > 0, opts));
            uint64_t* bm = w.NullBitmap();
            bool fallback_needed = false;
            if (all_signed_i64) {
              if (at == AT::kAvg) {
                double* dst = w.DataAs<double>();
                for (uint32_t r = 0; r < n; ++r) {
                  if (flat.IsNullPhysical(r)) {
                    tile_detail::SetNullBit(bm, r);
                    dst[r] = 0.0;
                    continue;
                  }
                  PartialSumAvgHeader hdr;
                  (void)TryDecodePartialSumAvgHeader(slices[r].View(), &hdr);
                  if (hdr.count == 0) {
                    tile_detail::SetNullBit(bm, r);
                    dst[r] = 0.0;
                  } else {
                    dst[r] = relational_detail::FinalizeInt128Avg(hdr.int_total,
                                                                  hdr.count);
                  }
                }
              } else {
                int64_t* dst = w.DataAs<int64_t>();
                for (uint32_t r = 0; r < n; ++r) {
                  if (flat.IsNullPhysical(r)) {
                    tile_detail::SetNullBit(bm, r);
                    dst[r] = 0;
                    continue;
                  }
                  PartialSumAvgHeader hdr;
                  (void)TryDecodePartialSumAvgHeader(slices[r].View(), &hdr);
                  if (hdr.count == 0) {
                    tile_detail::SetNullBit(bm, r);
                    dst[r] = 0;
                  } else {
                    ASSIGN_OR_RETURN(
                        Value, fin,
                        relational_detail::FinalizeInt64Sum(hdr.int_total));
                    dst[r] = fin.value.int_value;
                  }
                }
              }
            } else if (all_uint64) {
              int64_t* dst = w.DataAs<int64_t>();
              for (uint32_t r = 0; r < n; ++r) {
                if (flat.IsNullPhysical(r)) {
                  tile_detail::SetNullBit(bm, r);
                  dst[r] = 0;
                  continue;
                }
                PartialSumAvgHeader hdr;
                (void)TryDecodePartialSumAvgHeader(slices[r].View(), &hdr);
                if (hdr.count == 0) {
                  tile_detail::SetNullBit(bm, r);
                  dst[r] = 0;
                } else {
                  if (hdr.int_total > platform::Int128{UINT64_MAX}) {
                    return StatusError(SC::kIsInfinity,
                                       "uint64 overflow in SUM");
                  }
                  dst[r] = static_cast<int64_t>(
                      static_cast<uint64_t>(hdr.int_total));
                }
              }
            } else {
              double* dst = w.DataAs<double>();
              ExactF64Sum ex;
              for (uint32_t r = 0; r < n; ++r) {
                if (flat.IsNullPhysical(r)) {
                  tile_detail::SetNullBit(bm, r);
                  dst[r] = 0.0;
                  continue;
                }
                PartialSumAvgHeader hdr;
                (void)TryDecodePartialSumAvgHeader(slices[r].View(), &hdr);
                if (hdr.count == 0) {
                  tile_detail::SetNullBit(bm, r);
                  dst[r] = 0.0;
                  continue;
                }
                std::string_view rem = hdr.tail;
                try {
                  if (!ex.Read(&rem) || !rem.empty()) {
                    fallback_needed = true;
                    break;
                  }
                } catch (const std::bad_alloc&) {
                  return Status::kMemoryLimitExceeded;
                }
                const double sum = ex.Round();
                if (at == AT::kAvg) {
                  dst[r] = sum / static_cast<double>(hdr.count);
                } else {
                  const bool inf_in =
                      (hdr.flags & PartialSumAvgHeader::kFlagInfiniteInput) !=
                          0U ||
                      ex.InfiniteInput();
                  if (!inf_in && std::isinf(sum)) {
                    return StatusError(SC::kIsInfinity,
                                       "SUM overflow: result is infinite");
                  }
                  dst[r] = sum;
                }
              }
            }
            if (!fallback_needed) {
              ASSIGN_OR_RETURN(TileColumnView, cv, w.Commit(n, null_count));
              cols.push_back(cv);
              continue;
            }
          }
        }
      }
      ASSIGN_OR_RETURN(TileColumnView, cv, emit_via_acc(a, sc));
      cols.push_back(cv);
    }
    output->SetColumns(n, std::move(cols));
    rollback_out.Release();
    return Status::kSuccess;
  }

  [[nodiscard]] string Describe() const override { return label_; }
  [[nodiscard]] bool IsRowPreserving() const noexcept override { return true; }
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return false;
  }
  [[nodiscard]] bool IsParallelSafe() const noexcept override { return true; }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return true;
  }
  void DumpExplain(std::ostream& out, int indent) const override {
    out << string(static_cast<size_t>(std::max(0, indent)), ' ')
        << (explain_header_.empty() ? label_ : explain_header_)
        << " Aggregate strategy=unique_reduce\n";
  }

 private:
  Schema input_schema_;
  Schema output_schema_;
  vector<size_t> group_slots_;
  vector<Expression> agg_owners_;
  vector<optional<size_t>> agg_child_slots_;
  vector<relational_detail::AggregateAccumulator::Shape> shapes_;
  string label_;
  string explain_header_;
};

enum class StaticBoolVal : uint8_t { kUnknown = 0, kTrue, kFalseOrNull };

StaticBoolVal TryEvalStaticBool(const Expression& expr,
                                int depth = 0) {  // NOLINT(misc-no-recursion)
  if (!expr || depth > 8) return StaticBoolVal::kUnknown;
  switch (expr->Type()) {
    case TT::kConstantValue: {
      if (dynamic_cast<const ParameterSlot*>(expr.get()) != nullptr) {
        return StaticBoolVal::kUnknown;
      }
      const Value& v = expr->AsConstantValue().GetValue();
      if (v.IsNull()) return StaticBoolVal::kFalseOrNull;
      return v.Truthy() ? StaticBoolVal::kTrue : StaticBoolVal::kFalseOrNull;
    }
    case TT::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      if (u.Op() != UnaryOperation::kNot) return StaticBoolVal::kUnknown;
      if (!u.Child() || u.Child()->Type() != TT::kConstantValue ||
          dynamic_cast<const ParameterSlot*>(u.Child().get()) != nullptr) {
        return StaticBoolVal::kUnknown;
      }
      const Value& v = u.Child()->AsConstantValue().GetValue();
      if (v.IsNull()) return StaticBoolVal::kFalseOrNull;
      return v.Truthy() ? StaticBoolVal::kFalseOrNull : StaticBoolVal::kTrue;
    }
    case TT::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      if (b.Op() == BO::kAnd) {
        const StaticBoolVal l = TryEvalStaticBool(b.Left(), depth + 1);
        const StaticBoolVal r = TryEvalStaticBool(b.Right(), depth + 1);
        if (l == StaticBoolVal::kFalseOrNull ||
            r == StaticBoolVal::kFalseOrNull) {
          return StaticBoolVal::kFalseOrNull;
        }
        return (l == StaticBoolVal::kTrue && r == StaticBoolVal::kTrue)
                   ? StaticBoolVal::kTrue
                   : StaticBoolVal::kUnknown;
      }
      if (b.Op() == BO::kOr) {
        const StaticBoolVal l = TryEvalStaticBool(b.Left(), depth + 1);
        const StaticBoolVal r = TryEvalStaticBool(b.Right(), depth + 1);
        if (l == StaticBoolVal::kTrue || r == StaticBoolVal::kTrue) {
          return StaticBoolVal::kTrue;
        }
        return (l == StaticBoolVal::kFalseOrNull &&
                r == StaticBoolVal::kFalseOrNull)
                   ? StaticBoolVal::kFalseOrNull
                   : StaticBoolVal::kUnknown;
      }
      if (!b.Left() || !b.Right() || b.Left()->Type() != TT::kConstantValue ||
          b.Right()->Type() != TT::kConstantValue ||
          dynamic_cast<const ParameterSlot*>(b.Left().get()) != nullptr ||
          dynamic_cast<const ParameterSlot*>(b.Right().get()) != nullptr) {
        return StaticBoolVal::kUnknown;
      }
      const Value& lv = b.Left()->AsConstantValue().GetValue();
      const Value& rv = b.Right()->AsConstantValue().GetValue();
      if (lv.IsNull() || rv.IsNull()) {
        return IsComparison(b.Op()) ? StaticBoolVal::kFalseOrNull
                                    : StaticBoolVal::kUnknown;
      }
      if (lv.type != VT::kInt64 || rv.type != VT::kInt64 ||
          lv.IsUnsigned() != rv.IsUnsigned()) {
        return StaticBoolVal::kUnknown;
      }
      auto run_cmp = [&](auto op) {
        return lv.IsUnsigned() ? op(static_cast<uint64_t>(lv.value.int_value),
                                    static_cast<uint64_t>(rv.value.int_value))
                               : op(lv.value.int_value, rv.value.int_value);
      };
      bool res = false;
      switch (b.Op()) {
        case BO::kEquals:
          res = run_cmp(std::equal_to<>{});
          break;
        case BO::kNotEquals:
          res = run_cmp(std::not_equal_to<>{});
          break;
        case BO::kLessThan:
          res = run_cmp(std::less<>{});
          break;
        case BO::kLessThanEquals:
          res = run_cmp(std::less_equal<>{});
          break;
        case BO::kGreaterThan:
          res = run_cmp(std::greater<>{});
          break;
        case BO::kGreaterThanEquals:
          res = run_cmp(std::greater_equal<>{});
          break;
        default:
          return StaticBoolVal::kUnknown;
      }
      return res ? StaticBoolVal::kTrue : StaticBoolVal::kFalseOrNull;
    }
    default:
      return StaticBoolVal::kUnknown;
  }
}

// True iff every non-error evaluation of `expr` is statically guaranteed to
// return NULL. Never returns true for ParameterSlots or dynamic expressions.
template <typename ColNullFn>
bool IsProvablyNullExpr(const Expression& expr, const ColNullFn& is_col_null,
                        int depth = 0) {  // NOLINT(misc-no-recursion)
  if (!expr || depth > 16) return false;
  switch (expr->Type()) {
    case TT::kConstantValue:
      return dynamic_cast<const ParameterSlot*>(expr.get()) == nullptr &&
             expr->AsConstantValue().GetValue().IsNull();
    case TT::kColumnValue:
      return is_col_null(expr);
    case TT::kCastExp:
      return IsProvablyNullExpr(expr->AsCastExpression().Child(), is_col_null,
                                depth + 1);
    case TT::kCaseExp: {
      const auto& ce = expr->AsCaseExpression();
      bool guaranteed_when = false;
      for (const auto& [cond, res] : ce.when_clauses_) {
        const StaticBoolVal cb = TryEvalStaticBool(cond);
        if (cb == StaticBoolVal::kFalseOrNull) {
          continue;
        }
        if (!IsProvablyNullExpr(res, is_col_null, depth + 1)) {
          return false;
        }
        if (cb == StaticBoolVal::kTrue) {
          guaranteed_when = true;
          break;
        }
      }
      if (guaranteed_when || !ce.else_clause_) {
        return true;
      }
      return IsProvablyNullExpr(ce.else_clause_, is_col_null, depth + 1);
    }
    case TT::kFunctionCallExp: {
      const auto& fn = expr->AsFunctionCallExpression();
      const auto& args = fn.Args();
      switch (fn.FuncId()) {
        case ScalarFunctionId::kIf: {
          if (args.size() != 3) return false;
          const StaticBoolVal cb = TryEvalStaticBool(args[0]);
          if (cb == StaticBoolVal::kTrue) {
            return IsProvablyNullExpr(args[1], is_col_null, depth + 1);
          }
          if (cb == StaticBoolVal::kFalseOrNull) {
            return IsProvablyNullExpr(args[2], is_col_null, depth + 1);
          }
          return IsProvablyNullExpr(args[1], is_col_null, depth + 1) &&
                 IsProvablyNullExpr(args[2], is_col_null, depth + 1);
        }
        case ScalarFunctionId::kCoalesce:
          return !args.empty() && rg::all_of(args, [&](const Expression& a) {
            return IsProvablyNullExpr(a, is_col_null, depth + 1);
          });
        case ScalarFunctionId::kIfnull:
          return args.size() == 2 &&
                 IsProvablyNullExpr(args[0], is_col_null, depth + 1) &&
                 IsProvablyNullExpr(args[1], is_col_null, depth + 1);
        case ScalarFunctionId::kNullif:
          return args.size() == 2 &&
                 IsProvablyNullExpr(args[0], is_col_null, depth + 1);
        default:
          return false;
      }
    }
    default:
      return false;
  }
}

bool IsProvablyNullHighOutput(std::span<const LambOp> code, size_t producer_id,
                              size_t slot,
                              int depth = 0) {  // NOLINT(misc-no-recursion)
  if (depth > 16 || producer_id >= code.size()) return false;
  const LambOp& node = code[producer_id];
  if (slot >= node.schema.ColumnCount()) return false;
  switch (node.op) {
    case HighOp::kEmpty:
      return true;
    case HighOp::kValues: {
      const auto& rows = node.Values();
      if (!rows) return false;
      return rg::all_of(*rows, [&](const Row& r) {
        return slot >= r.Count() || r[slot].IsNull();
      });
    }
    case HighOp::kAlias:
    case HighOp::kFilter:
    case HighOp::kSlice:
    case HighOp::kOrder:
    case HighOp::kIncrementalSort:
    case HighOp::kTopN:
    case HighOp::kDistinct:
    case HighOp::kUniqueAdjacent:
    case HighOp::kSkipScanDistinct:
    case HighOp::kSample: {
      if (node.inputs.size() != 1) return false;
      const size_t src = node.inputs[0].producer;
      if (src >= code.size()) return false;
      const size_t src_slot =
          !node.projection.empty()
              ? (slot < node.projection.size() ? node.projection[slot]
                                               : code[src].schema.ColumnCount())
              : (code[src].schema.ColumnCount() == node.schema.ColumnCount()
                     ? slot
                     : code[src].schema.ColumnCount());
      return IsProvablyNullHighOutput(code, src, src_slot, depth + 1);
    }
    case HighOp::kMap: {
      const size_t src =
          node.inputs.size() == 1 ? node.inputs[0].producer : code.size();
      if (!node.projection.empty() && slot < node.projection.size()) {
        return IsProvablyNullHighOutput(code, src, node.projection[slot],
                                        depth + 1);
      }
      if (slot >= node.columns.size()) return false;
      const auto is_col_null = [&](const Expression& col_expr) {
        if (src >= code.size()) return false;
        const auto off = ResolveColumnExprOffset(code[src].schema, col_expr);
        return off.has_value() &&
               IsProvablyNullHighOutput(code, src, *off, depth + 1);
      };
      return IsProvablyNullExpr(node.columns[slot].expression, is_col_null, 0);
    }
    case HighOp::kReduce: {
      const auto rspec = node.ReduceSpec();
      if (!rspec) return false;
      const size_t gk = rspec->groups.size();
      if (gk + rspec->outputs.size() != node.schema.ColumnCount()) return false;
      const auto no_col = [](const Expression&) { return false; };
      if (slot < gk) {
        return IsProvablyNullExpr(rspec->groups[slot].expression, no_col, 0);
      }
      return IsProvablyNullExpr(rspec->outputs[slot - gk].expression, no_col,
                                0);
    }
    case HighOp::kSet: {
      if (node.inputs.empty()) return false;
      return rg::all_of(node.inputs, [&](const HighInput& in) {
        return IsProvablyNullHighOutput(code, in.producer, slot, depth + 1);
      });
    }
    default:
      return false;
  }
}

bool InputProvenUniqueOn(std::span<const LambOp> code, size_t start_id,
                         std::span<const size_t> key_slots,
                         std::span<const Collation> key_collations) {
  if (start_id >= code.size() || key_slots.empty() ||
      key_slots.size() != key_collations.size()) {
    return false;
  }
  vector<std::pair<size_t, Collation>> tracked;
  tracked.reserve(key_slots.size());
  for (size_t i = 0; i < key_slots.size(); ++i) {
    tracked.emplace_back(key_slots[i], key_collations[i]);
  }
  auto covers_slot = [&](size_t target, Collation req) {
    return rg::any_of(tracked, [&](const auto& p) {
      return p.first == target && p.second == req;
    });
  };
  size_t cur = start_id;
  for (int depth = 0; depth < 16 && cur < code.size(); ++depth) {
    const LambOp& node = code[cur];
    if (!node.regions.empty() || node.Repeat().has_value()) {
      return false;
    }
    switch (node.op) {
      case HighOp::kAlias:
      case HighOp::kFilter:
      case HighOp::kSlice:
      case HighOp::kOrder:
      case HighOp::kIncrementalSort:
      case HighOp::kTopN:
      case HighOp::kSample: {
        if (node.inputs.size() != 1) return false;
        const size_t src = node.inputs[0].producer;
        if (src >= code.size() ||
            code[src].schema.ColumnCount() != node.schema.ColumnCount()) {
          return false;
        }
        cur = src;
        continue;
      }
      case HighOp::kMap: {
        if (node.inputs.size() != 1) return false;
        const size_t src = node.inputs[0].producer;
        if (src >= code.size()) return false;
        const Schema& src_schema = code[src].schema;
        vector<std::pair<size_t, Collation>> next;
        for (const auto& [slot, coll] : tracked) {
          if (slot >= node.columns.size()) continue;
          if (const auto off = ResolveColumnExprOffset(
                  src_schema, node.columns[slot].expression);
              off.has_value() && *off < src_schema.ColumnCount()) {
            next.emplace_back(*off, coll);
          }
        }
        if (next.empty()) return false;
        tracked = std::move(next);
        cur = src;
        continue;
      }
      case HighOp::kReduce: {
        const auto rspec = node.ReduceSpec();
        if (!rspec || rspec->groups.empty() ||
            rspec->groups.size() > node.schema.ColumnCount()) {
          return false;
        }
        for (size_t g = 0; g < rspec->groups.size(); ++g) {
          const Column& gc = node.schema.GetColumn(g);
          const Collation prod_coll =
              (rspec->case_insensitive && gc.Type() == VT::kVarChar)
                  ? Collation::kCaseInsensitive
                  : CollationOf(gc.GetCollation());
          if (!covers_slot(g, prod_coll)) {
            return false;
          }
        }
        return true;
      }
      case HighOp::kDistinct:
      case HighOp::kUniqueAdjacent:
      case HighOp::kSkipScanDistinct: {
        const auto* d = node.Distinct();
        if (d == nullptr) return false;
        if (!d->KeySlots().empty()) {
          for (slot_t ks : d->KeySlots()) {
            if (ks >= node.schema.ColumnCount()) return false;
            if (!covers_slot(
                    ks,
                    CollationOf(node.schema.GetColumn(ks).GetCollation()))) {
              return false;
            }
          }
          return true;
        }
        if (d->Readers().empty()) {
          for (size_t c = 0; c < node.schema.ColumnCount(); ++c) {
            if (!covers_slot(
                    c, CollationOf(node.schema.GetColumn(c).GetCollation()))) {
              return false;
            }
          }
          return true;
        }
        return false;
      }
      default:
        return false;
    }
  }
  return false;
}

bool TryBuildUniqueReduceSlots(const LambOp& ins, std::span<const LambOp> code,
                               size_t in_prod, const LambReduceSpec& spec,
                               const vector<Expression>& group_key_exprs,
                               const vector<Expression>& agg_owners,
                               const Schema& stream_schema,
                               const Schema& agg_schema,
                               vector<size_t>* group_slots_out,
                               vector<optional<size_t>>* agg_child_slots_out) {
  if (spec.groups.empty() || spec.case_insensitive ||
      (spec.stream_aggregate && spec.ordered) || !ins.regions.empty() ||
      ins.ContainsParameterSlots() || in_prod >= code.size() ||
      group_key_exprs.size() > agg_schema.ColumnCount()) {
    return false;
  }
  const Schema& prod_schema = code[in_prod].schema;
  vector<size_t> prod_slots;
  vector<Collation> colls;
  group_slots_out->clear();
  prod_slots.reserve(group_key_exprs.size());
  colls.reserve(group_key_exprs.size());
  group_slots_out->reserve(group_key_exprs.size());
  for (size_t k = 0; k < group_key_exprs.size(); ++k) {
    const auto p_off = ResolveColumnExprOffset(prod_schema, group_key_exprs[k]);
    const auto s_off =
        ResolveColumnExprOffset(stream_schema, group_key_exprs[k]);
    if (!p_off.has_value() || !s_off.has_value() ||
        *p_off >= prod_schema.ColumnCount() ||
        *s_off >= stream_schema.ColumnCount()) {
      return false;
    }
    const Collation kc = CollationOf(agg_schema.GetColumn(k).GetCollation());
    if (CollationOf(stream_schema.GetColumn(*s_off).GetCollation()) != kc ||
        CollationOfExpression(group_key_exprs[k], stream_schema) != kc) {
      return false;
    }
    prod_slots.push_back(*p_off);
    colls.push_back(kc);
    group_slots_out->push_back(*s_off);
  }
  if (!InputProvenUniqueOn(code, in_prod, prod_slots, colls)) {
    return false;
  }
  agg_child_slots_out->clear();
  agg_child_slots_out->reserve(agg_owners.size());
  for (const Expression& expr : agg_owners) {
    if (!expr || expr->Type() != TT::kAggregateExp) {
      return false;
    }
    const auto& ae = expr->AsAggregateExpression();
    if (ae.Distinct() || ae.HasWhereFilter() || ae.NeedsGroupContext() ||
        ae.HasInnerGroupBy() || ae.InnerLimit().has_value() ||
        ae.Having() != AggregateHavingModifier::kNone ||
        !ae.TrailingArgs().empty() || ae.SecondaryArg()) {
      return false;
    }
    if (LambAggregateTraits::CountStar(ae)) {
      agg_child_slots_out->push_back(nullopt);
      continue;
    }
    const auto c_off = ResolveColumnExprOffset(stream_schema, ae.Child());
    if (!c_off.has_value() || *c_off >= stream_schema.ColumnCount()) {
      return false;
    }
    agg_child_slots_out->push_back(*c_off);
  }
  return true;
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
    if (pctx_ != nullptr && pctx_->grant.SpillRequested()) {
      wire_arena_.ReleaseAll();
    } else {
      wire_arena_.Reset();
    }
    TileView tile;
    const StatusOr<bool> got = PullStreamTile(
        pctx_, source_.get(), ops_, wire_arena_, &tile, max_rows, &eof_);
    if (!got.HasValue()) {
      wire_arena_.ReleaseAll();
      FailWith(got.GetStatus());
      return 0;
    }
    if (!got.Value() || tile.Empty()) {
      if (eof_) wire_arena_.ReleaseAll();
      return 0;
    }
    const Status mat_st = MaterializeTileToDataChunk(
        tile, destination, nullptr, /*populate_zone_maps=*/false);
    tile.Reset();
    if (eof_ || !mat_st.ok()) {
      wire_arena_.ReleaseAll();
    }
    if (!mat_st.ok()) {
      destination->Reset();
      FailWith(mat_st);
      return 0;
    }
    return destination->Size();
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
  TileArena wire_arena_{MakePipelineWireArena()};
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
    scratch_.Reset();
    if (!exec_) {
      ASSIGN_OR_RETURN(Executor, built, factory_(ctx));
      exec_ = std::move(built);
    }
    return Status::kSuccess;
  }
  StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& arena,
                          TileView* out, size_t max_rows) override {
    return PullExecutorIntoTile(exec_, nullptr, arena, out, max_rows,
                                "LazyAdaptedPipelineSource read before Open",
                                &scratch_);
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
  ExecutorChunkScratch scratch_;
};

bool MarkColumnIsNullAware(const LambOp& ins) noexcept {
  return ins.Join() && ins.Join()->kind == JK::kMark &&
         ins.schema.ColumnCount() > 0 &&
         !ins.schema.GetColumn(ins.schema.ColumnCount() - 1).IsNotNull();
}

bool IsCompositeJoinKeySlot(const Schema& sc, slot_t slot) noexcept {
  if (slot >= sc.ColumnCount()) return false;
  const ValueType vt = sc.GetColumn(slot).Type();
  return vt == ValueType::kArray || vt == ValueType::kStruct;
}

// Mirrors ooc_hash_join_sink.cpp ValidateMarkSingleSpec so unsupported 3VL
// mark / null-aware anti key shapes (including ARRAY/STRUCT single plain keys,
// where `probe = build` can be FALSE or UNKNOWN per-pair) fall back to
// OocLazyCrossJoinSource instead of failing.
bool CanHashMarkNullAware(const OocHashJoinSpec& spec) noexcept {
  const auto has_composite_key0 = [&]() noexcept {
    return (!spec.left_cols.empty() &&
            IsCompositeJoinKeySlot(spec.left_schema, spec.left_cols[0])) ||
           (!spec.right_cols.empty() &&
            IsCompositeJoinKeySlot(spec.right_schema, spec.right_cols[0]));
  };
  if (spec.kind == JK::kNullAwareAnti) {
    const bool safe0 = !spec.key_null_safe.empty() && spec.key_null_safe[0];
    return spec.left_cols.size() == 1 && !safe0 && !spec.residual_predicate &&
           !spec.build_left && !has_composite_key0();
  }
  if (!spec.mark_null_aware) return true;
  if (spec.kind != JK::kMark) return false;
  const size_t keys = spec.left_cols.size();
  const auto safe = [&](size_t i) {
    return i < spec.key_null_safe.size() && spec.key_null_safe[i];
  };
  bool all_safe = keys > 0;
  for (size_t i = 0; i < keys; ++i) all_safe = all_safe && safe(i);
  const bool single_plain_key = keys == 1 && !safe(0) &&
                                !spec.residual_predicate &&
                                !has_composite_key0();
  return all_safe || single_plain_key;
}

OocHashJoinSpec BuildEquiHashJoinSpec(const LambOp& ins, const Schema& left,
                                      const Schema& right,
                                      vector<slot_t> left_slots,
                                      vector<slot_t> right_slots) {
  OocHashJoinSpec spec;
  spec.left_cols = std::move(left_slots);
  spec.right_cols = std::move(right_slots);
  const auto& prod = *ins.Join();
  spec.left_schema = left;
  spec.right_schema = right;
  spec.kind = prod.kind;
  spec.repeat = ins.Repeat();
  spec.key_null_safe = prod.null_safe;
  spec.mark_null_aware = MarkColumnIsNullAware(ins);
  spec.semi_reduction = prod.semi_reduction;
  if (spec.semi_reduction) {
    spec.semi_reduction_max_domain_keys =
        HighLowering::SemiReductionMaxDomainKeysForTest();
  }
  spec.dynamic_filter = ins.HasProbeFilter();
  const bool lift_inner_residual =
      ins.predicate && spec.kind == JK::kInner && !ContainsQuery(ins.predicate);
  if (ins.predicate && !lift_inner_residual &&
      (spec.kind == JK::kLeftOuter || spec.kind == JK::kRightOuter ||
       spec.kind == JK::kFullOuter || spec.kind == JK::kInner ||
       spec.kind == JK::kSemi || spec.kind == JK::kAnti ||
       spec.kind == JK::kNullAwareAnti || spec.kind == JK::kSingle ||
       spec.kind == JK::kMark)) {
    spec.residual_predicate = ins.predicate;
    spec.residual_schema = spec.left_schema + spec.right_schema;
  }
  spec.build_left = prod.build_left;
  spec.allow_build_side_flip =
      prod.allow_build_side_flip && prod.safe_key_guards.empty();
  if (!prod.safe_key_guards.empty()) {
    spec.dynamic_filter = false;
    spec.semi_reduction = false;
    spec.safe_key_guards.reserve(prod.safe_key_guards.size());
    for (const JoinSafeKeyGuard& g : prod.safe_key_guards) {
      const Schema& side_sc = g.on_left ? spec.left_schema : spec.right_schema;
      const int safe_off = side_sc.Offset(g.safe_col);
      if (safe_off < 0) continue;
      OocHashJoinSpec::SafeKeyGuard og;
      og.on_left = g.on_left;
      og.key_index = g.key_index;
      og.safe_slot = static_cast<slot_t>(safe_off);
      og.orig_side_expr = g.orig_side_expr;
      og.check_residual_first = g.check_residual_first;
      og.src_slots.reserve(g.src_cols.size());
      bool all_src_ok = true;
      for (const ColumnName& cn : g.src_cols) {
        const int src_off = side_sc.Offset(cn);
        if (src_off < 0) {
          all_src_ok = false;
          break;
        }
        og.src_slots.push_back(static_cast<slot_t>(src_off));
      }
      if (all_src_ok) {
        spec.safe_key_guards.push_back(std::move(og));
      }
    }
  }
  if (spec.kind == JK::kSingle) {
    spec.build_left = false;
    spec.dynamic_filter = false;
    spec.allow_build_side_flip = false;
  } else if (spec.kind == JK::kMark) {
    if (spec.mark_null_aware) {
      spec.build_left = false;
      spec.dynamic_filter = false;
    } else if (!spec.build_left) {
      spec.dynamic_filter = false;
    }
    spec.allow_build_side_flip = false;
  }
  spec.estimated_probe_rows =
      std::max<size_t>(1, spec.build_left ? prod.right_rows : prod.left_rows);
  return spec;
}

shared_ptr<OocHashJoinContext> MakeHashState(PipelineGraph* graph,
                                             OocHashJoinSpec spec) {
  auto join = make_shared<OocHashJoinContext>(std::move(spec));
  return RegisterState(graph, join, [join](PipelineSlots& slots) {
    auto local = join->spec;
    local.residual_predicate = slots.Bind(local.residual_predicate);
    for (auto& g : local.safe_key_guards) {
      g.orig_side_expr = slots.Bind(g.orig_side_expr);
    }
    // Probe slots are produced later than the build context.
    auto state = make_shared<OocHashJoinContext>(std::move(local));
    if (join->tuple_residual) {
      state->TryBindTupleResidual(state->spec.residual_predicate,
                                  state->spec.residual_schema);
    }
    state->publication = join->publication;
    state->semi_probe_rescan = join->semi_probe_rescan;
    return state;
  });
}

void ScheduleHashBuild(PipelineGraph* graph, const LambOp& producer,
                       const shared_ptr<OocHashJoinContext>& join_ctx,
                       SrcPtr src, OpVec ops, RptLoweringTracker* rpt) {
  if (producer.resource_id && join_ctx != nullptr &&
      (rpt == nullptr || !rpt->recording_transfer_scan)) {
    join_ctx->spec.join_resource_id = producer.resource_id;
  }
  const char* label = join_ctx->spec.build_left ? "HashBuildLeft" : "HashBuild";
  const bool is_leaf_scan =
      Dyn<const ParallelTableScanSource>(src.get()) != nullptr ||
      Dyn<const StreamingExecutorSource>(src.get()) != nullptr;
  auto sink = MakeState<OocHashBuildSink>(graph, join_ctx, label);
  const size_t sid =
      PushStage(graph, "", std::move(src), std::move(ops), std::move(sink));
  if (producer.Join()) {
    const auto& prod = *producer.Join();
    const uint64_t est_build =
        join_ctx->spec.build_left ? prod.left_rows : prod.right_rows;
    if (est_build > 0) graph->stages[sid].estimated_input_rows = est_build;
  }
  if (join_ctx->publication) {
    join_ctx->publication->writer = sid;
    graph->stages[sid].completion = join_ctx->publication->build.Done();
  }
  if (is_leaf_scan && join_ctx->semi_probe_domain == nullptr) {
    graph->stages[sid].ready_after = 0;
  }
  if (producer.resource_id && rpt != nullptr && !rpt->recording_transfer_scan) {
    rpt->join_builds[producer.resource_id] =
        RptLoweringTracker::JoinBuildRecord{
            .join_ctx = join_ctx,
            .build_stage_id = sid,
            .logical_keys =
                producer.inputs[join_ctx->spec.build_left ? 0 : 1].keys};
  }
}

struct DhjLookupRewrite {
  shared_ptr<OocDhjState> state;
  shared_ptr<OocDhjExpandSource> existing_expand;
  SrcPtr upstream_src;
  Schema eff_left_schema;
  Schema dhj_probe_schema;
  Schema dhj_build_schema;
  vector<size_t> inner_output_slots;
  vector<slot_t> probe_left;
  vector<slot_t> lkeys;
  optional<slot_t> second_range_col;
};

optional<DhjLookupRewrite> TryWireDhj(
    const SrcPtr& lsrc, const OpVec& lops, JK kind,
    const Expression& lookup_residual, const Expression& residual,
    const Schema& left_schema, const Schema& lookup_schema,
    const vector<slot_t>& probe_left, const vector<slot_t>& lkeys,
    optional<slot_t> second_range_col) {
  if (!lops.empty() || kind != JK::kInner || lookup_residual || residual) {
    return nullopt;
  }
  if (auto* inner_probe = Dyn<OocAdaptiveHashProbeSource>(lsrc.get());
      inner_probe != nullptr && inner_probe->State() != nullptr &&
      !inner_probe->HasIdEmission() &&
      inner_probe->ProbeSourcePtr() != nullptr) {
    auto jc_mut = inner_probe->MutableState();
    const auto& jc = *jc_mut;
    const auto& jspec = jc.spec;
    const size_t pw = jspec.left_schema.ColumnCount();
    const auto& layout = jc.output_layout.slots;
    const size_t expected_w = layout.empty()
                                  ? (pw + jspec.right_schema.ColumnCount())
                                  : layout.size();
    if (jc.finalized || jspec.build_left || jspec.preserve_probe_order ||
        jspec.kind != JK::kInner || jc.any_null_safe ||
        jspec.residual_predicate || jc.tuple_residual ||
        !jspec.safe_key_guards.empty() || jspec.repeat.has_value() ||
        jspec.semi_reduction || jspec.surrogate_dim_spec.has_value() ||
        left_schema.ColumnCount() != expected_w) {
      return nullopt;
    }
    auto map_slot = [&](slot_t c) -> optional<slot_t> {
      const size_t raw = layout.empty()
                             ? size_t{c}
                             : (c < layout.size() ? layout[c] : SIZE_MAX);
      if (raw >= pw) return nullopt;
      return static_cast<slot_t>(raw);
    };
    DhjLookupRewrite rw;
    rw.probe_left.reserve(probe_left.size());
    for (const slot_t c : probe_left) {
      const auto m = map_slot(c);
      if (!m.has_value()) return nullopt;
      rw.probe_left.push_back(*m);
    }
    rw.lkeys.reserve(lkeys.size());
    for (const slot_t c : lkeys) {
      const auto m = map_slot(c);
      if (!m.has_value()) return nullopt;
      rw.lkeys.push_back(*m);
    }
    if (second_range_col.has_value()) {
      const auto m = map_slot(*second_range_col);
      if (!m.has_value()) return nullopt;
      rw.second_range_col = *m;
    }
    jc_mut->spec.allow_build_side_flip = false;
    rw.dhj_probe_schema = jspec.left_schema;
    rw.dhj_build_schema = jspec.right_schema;
    rw.inner_output_slots = layout;
    rw.state = make_shared<OocDhjState>(jc_mut, inner_probe->RequiredReady(),
                                        pw, rw.dhj_build_schema.ColumnCount(),
                                        lookup_schema.ColumnCount());
    rw.state->inner_output_slots = rw.inner_output_slots;
    rw.upstream_src = make_shared<OocDhjLookupSource>(
        rw.state, inner_probe->ProbeSourcePtr(), inner_probe->ProbeOps());
    rw.eff_left_schema =
        rw.dhj_probe_schema +
        Schema("__dhj", {Column(kDhjRefColName, ValueType::kInt64)});
    return rw;
  }
  if (auto* expand = Dyn<OocDhjExpandSource>(lsrc.get());
      expand != nullptr && !expand->IsOpened() &&
      expand->UpstreamSource() != nullptr) {
    if (left_schema.ColumnCount() !=
        expand->InnerOutputWidth() + expand->LookupSchema().ColumnCount()) {
      return nullopt;
    }
    DhjLookupRewrite rw;
    rw.probe_left.reserve(probe_left.size());
    for (const slot_t c : probe_left) {
      const auto m = expand->MapOutputSlotToUpstream(c);
      if (!m.has_value()) return nullopt;
      rw.probe_left.push_back(*m);
    }
    rw.lkeys.reserve(lkeys.size());
    for (const slot_t c : lkeys) {
      const auto m = expand->MapOutputSlotToUpstream(c);
      if (!m.has_value()) return nullopt;
      rw.lkeys.push_back(*m);
    }
    if (second_range_col.has_value()) {
      const auto m = expand->MapOutputSlotToUpstream(*second_range_col);
      if (!m.has_value()) return nullopt;
      rw.second_range_col = *m;
    }
    rw.existing_expand = std::static_pointer_cast<OocDhjExpandSource>(lsrc);
    rw.upstream_src = expand->UpstreamSource();
    rw.eff_left_schema =
        expand->ProbeSchema() +
        Schema("__dhj", {Column(kDhjRefColName, ValueType::kInt64)}) +
        expand->LookupSchema();
    return rw;
  }
  return nullopt;
}

bool TryWireGroupJoinFuse(PipelineGraph* graph, const LoweredStream& stream,
                          const LambReduceSpec& spec,
                          const shared_ptr<OocGroupAggSink>& sink) {
  if (spec.groups.empty() || spec.stream_aggregate ||
      stream.source == nullptr || !stream.operators.empty()) {
    return false;
  }
  auto* probe = Dyn<OocAdaptiveHashProbeSource>(stream.source.get());
  if (probe == nullptr) {
    return false;
  }
  auto probe_sp =
      std::static_pointer_cast<OocAdaptiveHashProbeSource>(stream.source);
  auto jc = probe->MutableState();
  if (!jc || jc->spec.surrogate_dim_spec.has_value() ||
      jc->spec.semi_reduction || jc->spec.residual_predicate ||
      jc->any_null_safe) {
    return false;
  }
  const JK kind = jc->spec.kind;
  if (kind != JK::kInner && kind != JK::kLeftOuter && kind != JK::kRightOuter &&
      kind != JK::kFullOuter) {
    return false;
  }
  const auto& bkeys =
      jc->spec.build_left ? jc->spec.left_cols : jc->spec.right_cols;
  const auto& pkeys =
      jc->spec.build_left ? jc->spec.right_cols : jc->spec.left_cols;
  if (bkeys.empty() || bkeys.size() != pkeys.size() ||
      spec.groups.size() != bkeys.size()) {
    return false;
  }
  const Schema& bschema =
      jc->spec.build_left ? jc->spec.left_schema : jc->spec.right_schema;
  const Schema& pschema =
      jc->spec.build_left ? jc->spec.right_schema : jc->spec.left_schema;
  const size_t lw = jc->spec.left_schema.ColumnCount();
  const auto& layout = jc->output_layout.slots;
  vector<slot_t> build_cols;
  build_cols.reserve(spec.groups.size());
  vector<uint8_t> matched_key(bkeys.size(), 0);
  for (const auto& ne : spec.groups) {
    const auto slot = ResolveColumnExprOffset(stream.schema, ne.expression);
    if (!slot.has_value()) {
      return false;
    }
    const size_t raw_slot =
        layout.empty() ? *slot
                       : (*slot < layout.size() ? layout[*slot] : SIZE_MAX);
    if (raw_slot == SIZE_MAX) {
      return false;
    }
    const bool in_left = raw_slot < lw;
    if (in_left != jc->spec.build_left) {
      return false;
    }
    const size_t bcol = in_left ? raw_slot : (raw_slot - lw);
    if (bcol >= bschema.ColumnCount()) {
      return false;
    }
    size_t ki = 0;
    for (; ki < bkeys.size(); ++ki) {
      if (bkeys[ki] == static_cast<slot_t>(bcol)) break;
    }
    if (ki == bkeys.size() || matched_key[ki] != 0) {
      return false;
    }
    const Column& cdef = bschema.GetColumn(bcol);
    const ValueType vt = cdef.Type();
    if (vt == VT::kArray || vt == VT::kStruct) {
      return false;
    }
    const Collation expr_coll =
        CollationOfExpression(ne.expression, stream.schema);
    const Collation build_coll = CollationOf(cdef.GetCollation());
    if (expr_coll != build_coll) {
      return false;
    }
    if (pkeys[ki] >= pschema.ColumnCount() ||
        CollationOf(pschema.GetColumn(pkeys[ki]).GetCollation()) !=
            build_coll) {
      return false;
    }
    matched_key[ki] = 1;
    build_cols.push_back(static_cast<slot_t>(bcol));
  }
  const bool is_inner = (kind == JK::kInner);
  const bool allow_null_pad =
      kind == JK::kFullOuter ||
      (kind == JK::kLeftOuter && !jc->spec.build_left) ||
      (kind == JK::kRightOuter && jc->spec.build_left);
  if (graph->state_plan) {
    graph->state_plan->Add([jc, build_cols, is_inner, allow_null_pad, sink,
                            probe_sp](PipelineSlots& slots) {
      auto local_jc = slots.Get(jc);
      auto local_sink = slots.Get(sink);
      auto local_probe = slots.Get(probe_sp);
      if (local_jc && local_sink && local_probe) {
        local_probe->EnableBuildRowIdEmission(true);
        local_sink->SetGroupJoinSource(std::move(local_jc),
                                       std::move(local_probe), build_cols,
                                       is_inner, allow_null_pad);
      }
    });
  }
  probe_sp->EnableBuildRowIdEmission(true);
  sink->SetGroupJoinSource(std::move(jc), std::move(probe_sp),
                           std::move(build_cols), is_inner, allow_null_pad);
  return true;
}

bool TryWireSurrogateDim(PipelineGraph* graph, const LoweredStream& stream,
                         const LambReduceSpec& spec,
                         const shared_ptr<OocGroupAggSink>& sink) {
  if (spec.groups.empty() || spec.stream_aggregate ||
      stream.source == nullptr || !stream.operators.empty()) {
    return false;
  }
  auto* probe = Dyn<OocAdaptiveHashProbeSource>(stream.source.get());
  if (probe == nullptr) {
    return false;
  }
  auto probe_sp =
      std::static_pointer_cast<OocAdaptiveHashProbeSource>(stream.source);
  auto jc = probe->MutableState();
  if (!jc || jc->spec.surrogate_dim_spec.has_value()) {
    return false;
  }
  const JK kind = jc->spec.kind;
  if (kind != JK::kInner && kind != JK::kLeftOuter && kind != JK::kRightOuter &&
      kind != JK::kFullOuter) {
    return false;
  }
  const size_t lw = jc->spec.left_schema.ColumnCount();
  const auto& layout = jc->output_layout.slots;
  vector<slot_t> build_cols;
  vector<Collation> collations;
  build_cols.reserve(spec.groups.size());
  collations.reserve(spec.groups.size());
  for (const auto& ne : spec.groups) {
    const auto slot = ResolveColumnExprOffset(stream.schema, ne.expression);
    if (!slot.has_value()) {
      return false;
    }
    const size_t raw_slot =
        layout.empty() ? *slot
                       : (*slot < layout.size() ? layout[*slot] : SIZE_MAX);
    if (raw_slot == SIZE_MAX) {
      return false;
    }
    const bool in_left = raw_slot < lw;
    if (in_left != jc->spec.build_left) {
      return false;
    }
    const size_t bcol = in_left ? raw_slot : (raw_slot - lw);
    const Schema& bschema =
        jc->spec.build_left ? jc->spec.left_schema : jc->spec.right_schema;
    if (bcol >= bschema.ColumnCount()) {
      return false;
    }
    const Column& cdef = bschema.GetColumn(bcol);
    const ValueType vt = cdef.Type();
    if (vt == VT::kArray || vt == VT::kStruct) {
      return false;
    }
    const Collation expr_coll =
        CollationOfExpression(ne.expression, stream.schema);
    const Collation build_coll = CollationOf(cdef.GetCollation());
    if (expr_coll != build_coll) {
      return false;
    }
    build_cols.push_back(static_cast<slot_t>(bcol));
    collations.push_back(build_coll);
  }
  const bool allow_null_pad =
      kind == JK::kFullOuter ||
      (kind == JK::kLeftOuter && !jc->spec.build_left) ||
      (kind == JK::kRightOuter && jc->spec.build_left);
  OocHashJoinSpec::SurrogateDimSpec sspec;
  sspec.build_cols = std::move(build_cols);
  sspec.collations = std::move(collations);
  sspec.allow_null_pad_slot = allow_null_pad;
  if (graph->state_plan) {
    graph->state_plan->Add([jc, sspec, sink, probe_sp](PipelineSlots& slots) {
      auto local_jc = slots.Get(jc);
      auto local_sink = slots.Get(sink);
      auto local_probe = slots.Get(probe_sp);
      if (local_jc && local_sink && local_probe) {
        local_jc->spec.surrogate_dim_spec = sspec;
        local_probe->EnableSurrogateIdEmission(true);
        local_sink->SetSurrogateDimSource(std::move(local_jc),
                                          std::move(local_probe));
      }
    });
  }
  jc->spec.surrogate_dim_spec = std::move(sspec);
  probe_sp->EnableSurrogateIdEmission(true);
  sink->SetSurrogateDimSource(std::move(jc), std::move(probe_sp));
  return true;
}

bool TryBuildIdentityChainKeys(const LambPartitionChain& chain,
                               const vector<size_t>* in_layout,
                               const Schema& in_schema,
                               const Schema& out_schema,
                               vector<PartitionKeyColumn>* in_keys,
                               vector<PartitionKeyColumn>* out_keys) {
  if (chain.spec.keys.empty()) return false;
  in_keys->clear();
  out_keys->clear();
  in_keys->reserve(chain.spec.keys.size());
  out_keys->reserve(chain.spec.keys.size());
  for (const auto& key : chain.spec.keys) {
    const auto phys = PhysicalSlot(key.slot, in_layout);
    if (!phys.HasValue()) return false;
    const slot_t p = phys.Value();
    if (p >= in_schema.ColumnCount() || p >= out_schema.ColumnCount()) {
      return false;
    }
    const Column& ic = in_schema.GetColumn(p);
    const Column& oc = out_schema.GetColumn(p);
    if (ic.Type() != key.type || ic.IsUnsigned() != key.is_unsigned ||
        oc.Type() != key.type || oc.IsUnsigned() != key.is_unsigned) {
      return false;
    }
    const PartitionKeyColumn col{p, key.type, key.is_unsigned, key.collation};
    in_keys->push_back(col);
    out_keys->push_back(col);
  }
  return true;
}

bool TryBuildReduceChainKeys(const LambPartitionChain& chain,
                             const LambReduceSpec& spec,
                             const vector<size_t>& input_slots,
                             const Schema& in_schema, const Schema& out_schema,
                             bool compound, vector<PartitionKeyColumn>* in_keys,
                             vector<PartitionKeyColumn>* out_keys) {
  if (spec.groups.empty() || chain.spec.keys.size() != spec.groups.size() ||
      out_schema.ColumnCount() < spec.groups.size() ||
      (!compound &&
       out_schema.ColumnCount() != spec.groups.size() + spec.outputs.size())) {
    return false;
  }
  in_keys->clear();
  out_keys->clear();
  in_keys->reserve(spec.groups.size());
  out_keys->reserve(spec.groups.size());
  const vector<size_t>* layout = input_slots.empty() ? nullptr : &input_slots;
  for (size_t k = 0; k < spec.groups.size(); ++k) {
    const auto& key = chain.spec.keys[k];
    const auto in_phys = PhysicalSlot(key.slot, layout);
    if (!in_phys.HasValue()) return false;
    const slot_t p = in_phys.Value();
    if (p >= in_schema.ColumnCount()) {
      return false;
    }
    const Column& ic = in_schema.GetColumn(p);
    const Column& oc = out_schema.GetColumn(k);
    if (ic.Type() != key.type || ic.IsUnsigned() != key.is_unsigned ||
        oc.Type() != key.type || oc.IsUnsigned() != key.is_unsigned) {
      return false;
    }
    in_keys->push_back(
        PartitionKeyColumn{p, key.type, key.is_unsigned, key.collation});
    out_keys->push_back(PartitionKeyColumn{static_cast<slot_t>(k), key.type,
                                           key.is_unsigned, key.collation});
  }
  return true;
}

size_t CountExternalDeferredReaders(const PipelineGraph& graph,
                                    const DeferredPipelineSource* target,
                                    size_t range_begin, size_t range_end) {
  size_t count = 0;
  for (size_t u = 0; u < graph.stages.size(); ++u) {
    if (u >= range_begin && u < range_end) continue;
    const PipelineSource* src = graph.stages[u].source.get();
    while (src != nullptr) {
      if (src == target) ++count;
      const auto* probe = Dyn<const OocAdaptiveHashProbeSource>(src);
      src = probe ? probe->ProbeInput() : nullptr;
    }
  }
  return count;
}

bool MapKeysBackwardThroughOps(std::span<const OpPtr> ops,
                               std::span<const PartitionKeyColumn> in_keys,
                               std::span<const PartitionKeyColumn> expected) {
  if (in_keys.size() != expected.size()) return false;
  vector<PartitionKeyColumn> cur(in_keys.begin(), in_keys.end());
  for (size_t oi = ops.size(); oi > 0; --oi) {
    const PipelineOperator* op = ops[oi - 1].get();
    if (op == nullptr) return false;
    if (op->IsPassThrough() || Dyn<const RenameOp>(op) != nullptr) continue;
    const auto* proj = Dyn<const ProjectOp>(op);
    if (proj == nullptr || !proj->IsParallelSafe()) return false;
    const auto& exprs = proj->Expressions();
    if (rg::any_of(exprs, [](const NamedExpression& col) {
          return col.expression && ContainsVolatileCall(col.expression);
        })) {
      return false;
    }
    const Schema& in_schema = proj->InputSchema();
    for (PartitionKeyColumn& key : cur) {
      if (key.slot >= exprs.size()) return false;
      const Expression& expr = exprs[key.slot].expression;
      if (!expr || expr->Type() != TT::kColumnValue) return false;
      const auto resolved = ResolveColumnExprOffset(in_schema, expr);
      if (!resolved || *resolved >= in_schema.ColumnCount()) return false;
      const Column& col = in_schema.GetColumn(*resolved);
      if (col.Type() != key.type || col.IsUnsigned() != key.is_unsigned) {
        return false;
      }
      key.slot = static_cast<slot_t>(*resolved);
    }
  }
  return rg::equal(cur, expected);
}

void FinalizePartitionChains(
    PipelineGraph* graph, const vector<PendingPartitionChainStage>& pending) {
  if (graph == nullptr || graph->state_plan || pending.size() < 2) return;
  vector<const PendingPartitionChainStage*> ordered;
  ordered.reserve(pending.size());
  for (const auto& entry : pending) ordered.push_back(&entry);
  rg::sort(ordered, [](const PendingPartitionChainStage* a,
                       const PendingPartitionChainStage* b) {
    if (a->chain_id != b->chain_id) return a->chain_id < b->chain_id;
    if (a->stage_index != b->stage_index)
      return a->stage_index < b->stage_index;
    return a->stage_id < b->stage_id;
  });

  vector<std::pair<size_t, size_t>> used;
  for (const auto& existing : graph->partition_chains) {
    if (existing) used.emplace_back(existing->stage_begin, existing->stage_end);
  }
  auto overlaps = [&](size_t begin, size_t end) {
    return rg::any_of(
        used, [&](const auto& r) { return begin < r.second && r.first < end; });
  };

  size_t g_begin = 0;
  while (g_begin < ordered.size()) {
    const uint32_t cid = ordered[g_begin]->chain_id;
    size_t g_end = g_begin + 1;
    bool dup_index = false;
    while (g_end < ordered.size() && ordered[g_end]->chain_id == cid) {
      if (ordered[g_end]->stage_index == ordered[g_end - 1]->stage_index) {
        dup_index = true;
      }
      ++g_end;
    }
    if (dup_index || g_end - g_begin < 2) {
      g_begin = g_end;
      continue;
    }
    size_t r = g_begin;
    while (r < g_end) {
      size_t r_end = r + 1;
      while (r_end < g_end) {
        const auto& prev = *ordered[r_end - 1];
        const auto& cur = *ordered[r_end];
        if (cur.stage_index != prev.stage_index + 1 ||
            cur.stage_id != prev.stage_id + 1 ||
            cur.stage_id >= graph->stages.size() ||
            !MapKeysBackwardThroughOps(graph->stages[cur.stage_id].operators,
                                       cur.in_keys, prev.out_keys) ||
            !graph->stages[prev.stage_id].output_binding ||
            graph->stages[cur.stage_id].source !=
                graph->stages[prev.stage_id].output_binding) {
          break;
        }
        ++r_end;
      }
      if (r_end - r >= 2) {
        const size_t first_sid = ordered[r]->stage_id;
        const size_t last_sid = ordered[r_end - 1]->stage_id;
        const size_t stage_end = last_sid + 1;
        bool ok = first_sid < graph->stages.size() &&
                  stage_end <= graph->stages.size() &&
                  !overlaps(first_sid, stage_end) &&
                  !ordered[r]->in_keys.empty() &&
                  ordered[r]->input_schema.ColumnCount() > 0 &&
                  graph->stages[first_sid].source != nullptr;
        if (ok) {
          const auto* d = Dyn<const DeferredPipelineSource>(
              graph->stages[first_sid].source.get());
          if ((d && d->OnDemand()) ||
              (graph->stages[first_sid].ready_after &&
               *graph->stages[first_sid].ready_after > first_sid)) {
            ok = false;
          }
        }
        for (size_t j = r; ok && j < r_end; ++j) {
          if (!ordered[j]->factory) {
            ok = false;
            break;
          }
          const size_t sid = ordered[j]->stage_id;
          const auto& st = graph->stages[sid];
          if (sid > first_sid) {
            if (st.ready_after && *st.ready_after > sid) {
              ok = false;
              break;
            }
            for (const auto& pub : st.publications) {
              if (pub.writer >= first_sid && pub.writer != sid - 1) {
                ok = false;
                break;
              }
            }
          }
          if (sid < last_sid) {
            if (!st.output_binding || st.output_binding->OnDemand() ||
                CountExternalDeferredReaders(*graph, st.output_binding.get(),
                                             first_sid, stage_end) != 0) {
              ok = false;
            }
          }
        }
        if (ok && stage_end < graph->stages.size()) {
          const auto& out_b = graph->stages[last_sid].output_binding;
          if (!out_b || out_b->OnDemand() ||
              CountExternalDeferredReaders(*graph, out_b.get(), first_sid,
                                           stage_end) > 1) {
            ok = false;
          }
        }
        if (ok) {
          auto chain = make_shared<PipelinePartitionChain>();
          chain->stage_begin = first_sid;
          chain->stage_end = stage_end;
          chain->input_schema = ordered[r]->input_schema;
          chain->key_spec = ordered[r]->in_keys;
          chain->only_when_constrained = true;
          chain->telemetry = make_shared<PipelinePartitionChain::Telemetry>();
          chain->stage_sinks.reserve(r_end - r);
          for (size_t j = r; j < r_end; ++j) {
            chain->estimated_working_set_bytes =
                SaturatingAdd(chain->estimated_working_set_bytes,
                              ordered[j]->working_set_bytes);
            chain->stage_sinks.push_back(ordered[j]->factory);
          }
          graph->partition_chains.push_back(std::move(chain));
          used.emplace_back(first_sid, stage_end);
        }
      }
      r = r_end;
    }
    g_begin = g_end;
  }
}

bool StageInUnconditionalPartitionChain(const PipelineGraph& graph,
                                        size_t stage_id) {
  return rg::any_of(graph.partition_chains, [&](const auto& chain) {
    return chain &&
           (!chain->only_when_constrained || chain->force_spill ||
            chain->partition_budget_bytes > 0) &&
           stage_id >= chain->stage_begin && stage_id < chain->stage_end;
  });
}

uint64_t CurrentStateProducer(const PipelineGraph* graph) noexcept {
  return (graph != nullptr && graph->state_plan != nullptr)
             ? graph->state_plan->current_producer
             : 0;
}

void WireTopKHint(PipelineGraph* graph, const PendingTopKHint& pending) {
  if (graph == nullptr || pending.stage_id >= graph->stages.size() ||
      !pending.hint ||
      StageInUnconditionalPartitionChain(*graph, pending.stage_id)) {
    return;
  }
  auto* plan = graph->state_plan.get();
  const uint64_t previous =
      plan ? std::exchange(plan->current_producer, pending.state_producer) : 0;
  const ScopeExit restore([&] {
    if (plan) plan->current_producer = previous;
  });
  if (auto agg = std::dynamic_pointer_cast<OocGroupAggSink>(
          graph->stages[pending.stage_id].sink)) {
    ConfigureState(*graph, agg, [hint = *pending.hint](OocGroupAggSink& state) {
      state.SetTopKHint(hint);
    });
  }
}

void RecordOrWireTopKHint(PipelineGraph* graph,
                          vector<PendingTopKHint>* pending_list,
                          size_t stage_id,
                          const shared_ptr<const HighTopKHint>& hint) {
  if (!hint) return;
  PendingTopKHint pending{
      .stage_id = stage_id,
      .hint = hint,
      .state_producer = CurrentStateProducer(graph),
  };
  if (pending_list != nullptr) {
    pending_list->push_back(std::move(pending));
  } else {
    WireTopKHint(graph, pending);
  }
}

void WireDirectTopNConsumer(PipelineGraph* graph,
                            const PendingDirectTopN& pending) {
  if (graph == nullptr || pending.up_stage >= graph->stages.size() ||
      pending.sink == nullptr ||
      StageInUnconditionalPartitionChain(*graph, pending.up_stage)) {
    return;
  }
  auto* plan = graph->state_plan.get();
  const uint64_t previous =
      plan ? std::exchange(plan->current_producer, pending.state_producer) : 0;
  const ScopeExit restore([&] {
    if (plan) plan->current_producer = previous;
  });
  const auto& up_sink = graph->stages[pending.up_stage].sink;
  if (!pending.is_distinct) {
    if (auto agg = std::dynamic_pointer_cast<OocGroupAggSink>(up_sink)) {
      if (graph->state_plan) {
        graph->state_plan->Add([agg, sink = pending.sink,
                                binding =
                                    pending.binding](PipelineSlots& slots) {
          auto l_agg = slots.Get(agg);
          auto l_sink = slots.Get(sink);
          auto l_bind = slots.Get(binding);
          if (l_agg && l_sink) {
            l_agg->SetDirectTopNConsumer(std::move(l_sink), std::move(l_bind));
          }
        });
      }
      agg->SetDirectTopNConsumer(pending.sink, pending.binding);
    }
    return;
  }
  if (auto dist = std::dynamic_pointer_cast<OocDistinctSink>(up_sink);
      dist != nullptr && dist->UsingGroupAgg()) {
    if (graph->state_plan) {
      graph->state_plan->Add([dist, sink = pending.sink,
                              hint_keys = pending.distinct_hint_keys,
                              keep = pending.distinct_keep,
                              binding = pending.binding](PipelineSlots& slots) {
        auto l_dist = slots.Get(dist);
        auto l_sink = slots.Get(sink);
        auto l_bind = slots.Get(binding);
        if (l_dist && l_sink) {
          l_dist->SetDirectTopNConsumer(std::move(l_sink), hint_keys, keep,
                                        std::move(l_bind));
        }
      });
    }
    dist->SetDirectTopNConsumer(pending.sink, pending.distinct_hint_keys,
                                pending.distinct_keep, pending.binding);
  }
}

void WireHavingPushdown(PipelineGraph* graph,
                        const PendingHavingPushdown& pending) {
  if (graph == nullptr || pending.up_stage >= graph->stages.size() ||
      !pending.predicate ||
      StageInUnconditionalPartitionChain(*graph, pending.up_stage)) {
    return;
  }
  auto* plan = graph->state_plan.get();
  const uint64_t previous =
      plan ? std::exchange(plan->current_producer, pending.state_producer) : 0;
  const ScopeExit restore([&] {
    if (plan) plan->current_producer = previous;
  });
  if (auto agg = std::dynamic_pointer_cast<OocGroupAggSink>(
          graph->stages[pending.up_stage].sink);
      agg != nullptr && !agg->HavingPredicate() &&
      !agg->GetTopKHint().has_value() && !agg->OutputLimit().has_value()) {
    ConfigureState(*graph, agg,
                   [pred = pending.predicate](OocGroupAggSink& state) {
                     state.SetHavingPredicate(pred);
                   });
  }
}

void FinalizePostChainHints(
    PipelineGraph* graph, const vector<PendingTopKHint>& topk_hints,
    const vector<PendingDirectTopN>& direct_topn,
    const vector<PendingHavingPushdown>& having_pushdowns) {
  // Attach L16 top-K, direct-TopN, and R16 HAVING pushdown hints only after
  // `FinalizePartitionChains` so `topk_hint_` is never set before chain
  // finalization, dropped 1-stage orphans are not suppressed, unconditional
  // chains omit hints on bypassed prototype sinks, and `only_when_constrained`
  // chains keep L16/R16 on the original stage sink (when an L12 chain
  // activates at runtime, `PipelineRunner` skips the original stage range and
  // runs fresh per-partition sinks without `topk_hint_` or
  // `direct_topn_consumer_`, while the trailing `FilterOp` stays in place for
  // R16). Wire `topk_hints` before `having_pushdowns` so R16 sees the final
  // `GetTopKHint()` state.
  for (const auto& entry : topk_hints) {
    WireTopKHint(graph, entry);
  }
  for (const auto& entry : direct_topn) {
    WireDirectTopNConsumer(graph, entry);
  }
  for (const auto& entry : having_pushdowns) {
    WireHavingPushdown(graph, entry);
  }
}

shared_ptr<OocGroupAggSink> MakeAggSink(
    PipelineGraph* graph, const LambOp& agg, const Schema& input_schema,
    vector<Expression> group_key_exprs, vector<Expression> agg_owners,
    const Schema& agg_schema, vector<size_t> input_slots, bool compound = false,
    PipelinePartitionChain::SinkFactory* factory_out = nullptr) {
  const auto reduce = agg.Reduction();
  const auto bindings = reduce->bindings;
  Expression having = compound ? Expression{} : reduce->spec->having;
  auto build = [input_schema, agg_schema, label = agg.label,
                domain = reduce->spec->group_domain, rows = reduce->input_rows,
                explain = reduce->spec->explain,
                row_map = agg.inputs.front().Rows(),
                weight = agg.inputs.front().Multiplicity(bindings->use),
                bindings, children = reduce->child_stages,
                keys = reduce->key_stages,
                input_slots = std::move(input_slots)](vector<Expression> groups,
                                                      vector<Expression> owners,
                                                      Expression having_expr) {
    auto sink = make_shared<OocGroupAggSink>(
        input_schema, std::move(groups), std::move(owners), agg_schema, label);
    sink->BindReduction(row_map, weight, bindings, children, input_slots, keys);
    sink->SetGroupEstimate(domain, rows);
    sink->SetExplainHeader(explain);
    if (having_expr) sink->SetHavingPredicate(std::move(having_expr));
    return sink;
  };
  if (factory_out != nullptr && !graph->state_plan) {
    *factory_out = [build, group_key_exprs, agg_owners, having](
                       PipelineContext*, size_t, bool) -> StatusOr<SinkPtr> {
      // `topk_hint` is attached only in `FinalizePostChainHints` on the
      // original stage sink, so per-partition L12 chain sinks emit exact
      // grouped output to downstream stages (including TopN).
      return SinkPtr(build(group_key_exprs, agg_owners, having));
    };
  }
  return BuildState(graph, std::move(build), std::move(group_key_exprs),
                    std::move(agg_owners), std::move(having));
}

Status AppendAggOrderSortIfNeeded(PipelineGraph* graph, LoweredStream* out,
                                  const LambOp& agg, const Schema& agg_schema) {
  if (agg.ReduceSpec()->groups.empty() || !agg.ReduceSpec()->ordered) {
    return Status::kSuccess;
  }
  // StreamAggregate promises ascending NULLS FIRST by group keys.
  vector<KeySpec> order_keys;
  order_keys.reserve(agg.ReduceSpec()->groups.size());
  for (size_t i = 0; i < agg.ReduceSpec()->groups.size(); ++i) {
    order_keys.push_back(KeySpec{
        .expression = ColumnValueExp(agg_schema.GetColumn(i).Name()),
        .ascending = true,
        .nulls_first = true,
        .collation = CollationOf(agg_schema.GetColumn(i).GetCollation()),
        .column_slot = i,
    });
  }
  auto sort_sink = MakeState<OocSortSink>(
      graph, std::move(order_keys), agg_schema, nullopt, 0, "AggregateOrder");
  return HighLowering::BreakWithSink(graph, out, std::move(sort_sink),
                                     "AggregateOrder", agg_schema);
}

// Consult the current snapshot only at activation. Never retain a storage
// bound in an optimized program shared across transactions.
optional<uint64_t> InputRowBound(const HighProgram& high, size_t id,
                                 const Transaction& txn) {
  const auto& fact = high.Cardinality(id);
  if (fact.upper_bound) return *fact.upper_bound;
  if (!fact.snapshot_source) return nullopt;
  const auto& scan = high.Instructions()[fact.snapshot_source->producer].Scan();
  if (!scan || !scan->table) return nullopt;
  if (const auto exact = relational_detail::SnapshotRowCount(*scan->table, txn))
    return exact;
  // A single physical base table (32-bit page_id_t row pages, plus TLCS if
  // present below INT64_MAX/2) cannot reach INT64_MAX rows in COUNT(*).
  if (const auto store = scan->table->GetBackingTlcsStore();
      store && store->TotalRows() > static_cast<uint64_t>(INT64_MAX) / 2U) {
    return nullopt;
  }
  return static_cast<uint64_t>(INT64_MAX);
}

optional<LoweredStream::ScanOrigin> ProjectGroupKeyScanOrigin(
    const LowerCtx& lower, size_t id, const LambOp& op,
    const vector<Expression>& group_key_exprs, const Schema& out_schema,
    const Schema& child_schema,
    const optional<LoweredStream::ScanOrigin>& child_origin) {
  if (!child_origin.has_value() || op.inputs.empty()) return nullopt;
  const bool is_distinct = op.op == HighOp::kDistinct;
  if (is_distinct) {
    // Full-row DISTINCT removes whole equivalence classes cleanly only when
    // there is no DISTINCT ON projection/expression, shared CTE, or region, and
    // output slots align 1-to-1 with input slots.
    const auto* distinct = op.Distinct();
    if (distinct == nullptr || op.shared_cte || !op.regions.empty() ||
        !distinct->KeySlots().empty() || !distinct->Readers().empty() ||
        child_schema.ColumnCount() == 0 ||
        child_schema.ColumnCount() != out_schema.ColumnCount()) {
      return nullopt;
    }
  } else {
    if (group_key_exprs.empty() || !op.ReduceSpec() ||
        op.ReduceSpec()->case_insensitive) {
      return nullopt;
    }
    const auto effects = lower.high.Effects(id, op, child_schema);
    optional<uint64_t> upper;
    if (effects.needs_count_bound)
      upper =
          InputRowBound(lower.high, op.inputs.front().producer, lower.ctx.txn_);
    if (!effects.CanDiscard(LambEvaluation::Scope::kWholeGroup, upper))
      return nullopt;
  }
  const size_t out_cols = out_schema.ColumnCount();
  const size_t key_cols =
      is_distinct ? child_schema.ColumnCount() : group_key_exprs.size();
  LoweredStream::ScanOrigin next_origin(out_cols);
  bool any_mapped = false;
  for (size_t i = 0; i < key_cols && i < out_cols; ++i) {
    optional<size_t> off;
    if (is_distinct) {
      off = i;
    } else {
      if (CollationOfExpression(group_key_exprs[i], child_schema) ==
          Collation::kCaseInsensitive) {
        continue;
      }
      off = ResolveColumnExprOffset(child_schema, group_key_exprs[i]);
    }
    if (!off || *off >= child_schema.ColumnCount() ||
        *off >= child_origin->size() || (*child_origin)[*off].empty()) {
      continue;
    }
    const Column& in_col = child_schema.GetColumn(*off);
    const Column& out_col = out_schema.GetColumn(i);
    const uint8_t in_tag = in_col.GetCollation();
    const uint8_t out_tag = out_col.GetCollation();
    if (in_tag != out_tag ||
        in_tag > static_cast<uint8_t>(Collation::kBinary) ||
        CollationOf(in_tag) == Collation::kCaseInsensitive ||
        in_col.IsUnsigned() || in_col.IsVector()) {
      continue;
    }
    if (is_distinct) {
      const ValueType vt = in_col.Type();
      if (vt != out_col.Type() || in_col.IsUnsigned() != out_col.IsUnsigned() ||
          in_col.IsBool() != out_col.IsBool() ||
          in_col.IsVector() != out_col.IsVector() ||
          (vt != VT::kInt64 && vt != VT::kDate && vt != VT::kTime &&
           vt != VT::kVarChar)) {
        continue;
      }
    }
    next_origin[i] = (*child_origin)[*off];
    any_mapped = true;
  }
  return any_mapped
             ? optional<LoweredStream::ScanOrigin>(std::move(next_origin))
             : nullopt;
}

shared_ptr<OocCrossJoinContext> MakeCrossJoinContext(
    PipelineGraph* graph, JoinKind kind, const Schema& left_schema,
    const Schema& right_schema, const Schema& output_schema,
    Expression residual, bool prefer_bnl, const SrcPtr& right_src,
    const OpVec& right_ops, bool mark_null_aware = false) {
  auto create = [kind, left_schema, right_schema, output_schema, prefer_bnl,
                 mark_null_aware](Expression residual, SrcPtr right_src,
                                  OpVec right_ops) {
    auto ctx = make_shared<OocCrossJoinContext>();
    ctx->kind = kind;
    ctx->mark_null_aware = mark_null_aware;
    ctx->left_width = left_schema.ColumnCount();
    ctx->right_width = right_schema.ColumnCount();
    ctx->left_schema = left_schema;
    ctx->right_schema = right_schema;
    ctx->combined_schema = left_schema + right_schema;
    ctx->output_schema = output_schema;
    ctx->BindResidual(std::move(residual));
    ctx->prefer_bnl = prefer_bnl;
    ctx->SetRightExplain(right_src, right_ops);
    return ctx;
  };
  if (!graph) return create(std::move(residual), right_src, right_ops);
  return BuildState(graph, create, std::move(residual), right_src, right_ops);
}

struct LateMatRightProjection {
  Schema right_out;
  vector<NamedExpression> proj_items;
  vector<slot_t> rkeys_in_out;
  bool keys_mapped{false};
};

LateMatRightProjection BuildLateMatRightProjection(
    const Table& rtbl, const vector<slot_t>& rproj, const Schema& left_schema,
    const Schema& out_schema, const vector<slot_t>& rcols_phys) {
  LateMatRightProjection res;
  const Schema& right_phys = rtbl.GetSchema();
  vector<Column> rcols_def;
  rcols_def.reserve(out_schema.ColumnCount() - left_schema.ColumnCount());
  for (size_t i = left_schema.ColumnCount(); i < out_schema.ColumnCount();
       ++i) {
    rcols_def.push_back(out_schema.GetColumn(i));
  }
  res.right_out = Schema("", std::move(rcols_def));
  res.proj_items.reserve(res.right_out.ColumnCount());
  for (size_t i = 0; i < res.right_out.ColumnCount(); ++i) {
    res.proj_items.emplace_back(
        res.right_out.GetColumn(i).Name().ToString(),
        ColumnValueExp(right_phys.GetColumn(rproj[i]).Name()));
  }
  res.keys_mapped = !rcols_phys.empty();
  res.rkeys_in_out.reserve(rcols_phys.size());
  for (const slot_t phys_slot : rcols_phys) {
    auto it = rg::find(rproj, phys_slot);
    if (it == rproj.end()) {
      res.keys_mapped = false;
      res.rkeys_in_out.clear();
      break;
    }
    res.rkeys_in_out.push_back(static_cast<slot_t>(it - rproj.begin()));
  }
  return res;
}

shared_ptr<OocLazyCrossJoinSource> BuildLateMatCrossFallback(
    Transaction* txn, const Table& rtbl, const vector<slot_t>& rproj,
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
  Executor right_scan;
  if (txn)
    right_scan = make_shared<Projection>(std::move(proj_items), right_phys,
                                         make_shared<FullScan>(*txn, rtbl));
  auto rsrc =
      make_shared<StreamingExecutorSource>(std::move(right_scan), scan_label);
  auto cross_ctx = MakeCrossJoinContext(nullptr, JK::kInner, left_schema,
                                        right_out, out_schema, pred,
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
    const vector<bool>& key_null_safe, const Expression& residual,
    bool preserve_probe_order = false) {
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
  spec.preserve_probe_order = preserve_probe_order;
  return spec;
}

class VectorIndexScanExecutor final : public ExecutorBase {
 public:
  VectorIndexScanExecutor(string dump_label, Schema output_schema,
                          vector<Row> rows, QueryMemoryCharge memory_charge)
      : dump_label_(std::move(dump_label)),
        output_schema_(std::move(output_schema)),
        rows_(std::move(rows)),
        memory_charge_(std::move(memory_charge)) {}
  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset(output_schema_);
    if (max_rows == 0) {
      return 0;
    }
    size_t count = 0;
    while (cursor_ < rows_.size() && count < max_rows) {
      destination->Append(rows_[cursor_++]);
      ++count;
    }
    if (cursor_ >= rows_.size() && !rows_.empty()) {
      vector<Row>{}.swap(rows_);
      cursor_ = 0;
      memory_charge_.ReleaseAll();
    }
    return count;
  }
  void Dump(std::ostream& o, int indent) const override {
    o << Indent(indent) << dump_label_;
  }

 private:
  string dump_label_;
  Schema output_schema_;
  vector<Row> rows_;
  QueryMemoryCharge memory_charge_;
  size_t cursor_{0};
};

StatusOr<Executor> OpenVectorScan(const HighScan& scan, const string& label,
                                  const Schema& schema,
                                  TransactionContext& ctx) {
  const auto& table = *scan.table;
  const auto& spec = *scan.vector_search;
  const auto& pushed_where = scan.where;
  Status pred_error = Status::kSuccess;
  std::function<bool(const Row&)> pred_fn;
  if (pushed_where) {
    const Schema& tbl_schema = table.GetSchema();
    pred_fn = [&pushed_where, &tbl_schema,
               &pred_error](const Row& row) -> bool {
      if (!pred_error.ok()) {
        return false;
      }
      try {
        const Value v = pushed_where->Evaluate(row, tbl_schema);
        return !v.IsNull() && v.type == VT::kInt64 && v.value.int_value != 0;
      } catch (const std::exception& e) {
        pred_error = StatusError(SC::kInvalidArgument, e.what());
        return false;
      }
    };
  }

  auto hits_or = table.VectorSearch(ctx.txn_, spec.index_name,
                                    spec.query.value.varchar_value, spec.top_k,
                                    spec.ef_search, pred_fn);
  RETURN_IF_FAIL(pred_error);
  RETURN_IF_FAIL(hits_or.GetStatus());
  const size_t base_cols = table.GetSchema().ColumnCount();
  vector<Row> search_rows;
  QueryMemoryCharge search_charge;
  search_rows.reserve(hits_or.Value().size());
  for (auto& [row, dist] : hits_or.Value()) {
    row.values_.resize(base_cols + 1);
    row.values_[base_cols] = Value(dist);
    if (!search_charge.TryAdd(EstimateRowBytes(row))) {
      return Err(SC::kMemoryLimitExceeded,
                 "VECTOR_SEARCH result exceeds query memory budget");
    }
    search_rows.emplace_back(std::move(row));
  }

  return Executor(make_shared<VectorIndexScanExecutor>(
      label, schema, std::move(search_rows), std::move(search_charge)));
}

// Minimum estimated rows for pushing a simple row filter into a heap-only
// ParallelTableScanSource (one vector batch; below one batch a standalone
// FilterOp adds negligible overhead unless columnar/Parachute pushdown
// applies).
constexpr size_t kRowFilterPushdownMinHeapRows = kDefaultVectorSize;
// Predicates up to this AST node count compile cheaply in worker-filter setup;
// larger predicates (e.g. wide multi-branch OR-of-ANDs) require proportionally
// more scan rows to amortize CompileScanFilter + BatchExpression::Bind / JIT
// compilation on single-block scans.
constexpr size_t kSimpleWorkerFilterMaxOps = 24;
constexpr size_t kWorkerFilterMinRowsPerComplexOp = 128;

size_t CountPredicateOps(const Expression& expr, size_t cap = 256) noexcept {
  if (!expr || cap == 0) {
    return 0;
  }
  size_t count = 0;
  const ExpressionBase* stack[64];
  size_t sp = 0;
  stack[sp++] = expr.get();
  while (sp > 0 && count < cap) {
    const ExpressionBase* cur = stack[--sp];
    if (cur == nullptr) {
      continue;
    }
    ++count;
    auto push = [&](const Expression& child) {
      if (child && sp < std::size(stack)) {
        stack[sp++] = child.get();
      }
    };
    switch (cur->Type()) {
      case TypeTag::kBinaryExp: {
        const auto& b = cur->AsBinaryExpression();
        push(b.Right());
        push(b.Left());
        break;
      }
      case TypeTag::kUnaryExp:
        push(cur->AsUnaryExpression().Child());
        break;
      case TypeTag::kCastExp:
        push(cur->AsCastExpression().Child());
        break;
      case TypeTag::kInExp: {
        const auto& in = cur->AsInExpression();
        push(in.child_);
        count = std::min(cap, count + in.list_.size());
        break;
      }
      case TypeTag::kCaseExp: {
        const auto& c = cur->AsCaseExpression();
        for (const auto& [cond, res] : c.when_clauses_) {
          push(cond);
          push(res);
        }
        push(c.else_clause_);
        break;
      }
      case TypeTag::kFunctionCallExp: {
        for (const Expression& arg : cur->AsFunctionCallExpression().Args()) {
          push(arg);
        }
        break;
      }
      default:
        break;
    }
  }
  return count;
}

bool HasDownstreamParachuteJoin(std::span<const LambOp> code, size_t start_id) {
  const bool any_parachute_scan = rg::any_of(code, [](const LambOp& op) {
    if (op.op != HighOp::kScan || !op.Scan() || op.Scan()->table == nullptr) {
      return false;
    }
    const auto tlcs = op.Scan()->table->GetBackingTlcsStore();
    return tlcs != nullptr && tlcs->HasAuxSection(TlcsFile::kAuxTagParachute);
  });
  if (!any_parachute_scan) {
    return false;
  }
  std::vector<size_t> queue{start_id};
  std::vector<uint8_t> visited(code.size(), 0);
  if (start_id < visited.size()) {
    visited[start_id] = 1;
  }
  for (size_t qi = 0; qi < queue.size(); ++qi) {
    const size_t cur = queue[qi];
    for (size_t ui = cur + 1; ui < code.size(); ++ui) {
      if (visited[ui] != 0) {
        continue;
      }
      const bool uses_cur = rg::any_of(code[ui].inputs, [&](const auto& edge) {
        return edge.producer == cur;
      });
      if (!uses_cur) {
        continue;
      }
      if (code[ui].op == HighOp::kJoin) {
        return true;
      }
      if (code[ui].op == HighOp::kAlias || code[ui].op == HighOp::kFilter ||
          code[ui].op == HighOp::kMap) {
        visited[ui] = 1;
        queue.push_back(ui);
      }
    }
  }
  return false;
}

// Unified scan row-filter pushdown decision (decoupled from ExplainAsParallel's
// `kParallelScanMinRows = 8,192` multi-worker threshold):
// - Always push on parallel scans (`>= kParallelScanMinRows`)
// - Push on persistent TLCS-backed scans that span multiple blocks or at least
//   one full batch (`>= kRowFilterPushdownMinHeapRows`) so ZoneMap block
//   pruning unlocks below 8,192 rows and on stale/missing planner stats without
//   rewriting tiny 1-block ANALYZE'd tables into ParallelScan worker-filter
// - Always push on scans feeding a join in a Parachute-enabled query (unlocks
//   Parachute FK parent-filter extraction via `RowFilterConjuncts()` on small
//   dimension tables without changing EXPLAIN on non-Parachute small heap
//   joins)
// - Push on multi-batch heap/LSTable scans (`>= kRowFilterPushdownMinHeapRows`)
bool ShouldPushWorkerScanFilter(const ParallelTableScanSource& ptss,
                                const HighProgram& high, size_t filter_id,
                                size_t input_id, const Expression& predicate) {
  const auto code = high.Instructions();
  if (HasDownstreamParachuteJoin(code, filter_id)) {
    return true;
  }
  const auto& card = high.Cardinality(input_id);
  size_t eff_rows = card.rows.value_or(card.access_rows.value_or(0));
  bool multi_block_tlcs = false;
  if (const Table* tbl = ptss.TablePtr(); tbl != nullptr) {
    if (const auto tlcs = tbl->GetBackingTlcsStore(); tlcs != nullptr) {
      multi_block_tlcs = tlcs->BlockCount() > 1;
      eff_rows = std::max(eff_rows, static_cast<size_t>(tlcs->TotalRows()));
    }
  }
  if (multi_block_tlcs) {
    return true;
  }
  const size_t pred_ops = CountPredicateOps(predicate);
  if (pred_ops > kSimpleWorkerFilterMaxOps) {
    return eff_rows >= pred_ops * kWorkerFilterMinRowsPerComplexOp;
  }
  return ptss.ExplainAsParallel() || eff_rows >= kRowFilterPushdownMinHeapRows;
}

}  // namespace

Status LowerCtx::BindInputColumns(const HighInput& input, LoweredStream& stream,
                                  vector<size_t>& layout,
                                  bool binds_columns) const {
  const auto& required = input.required;
  const size_t count = LambColumnDemand::Count(required);
  const size_t width = stream.schema.ColumnCount();
  if ((!layout.empty() && layout.size() != width) ||
      (layout.empty() && width != required.size()))
    return Err(SC::kInvalidArgument, "HighIR input layout width mismatch");
  vector<size_t> physical, logical;
  for (size_t i = 0; i < width; ++i) {
    const auto slot = layout.empty() ? i : layout[i];
    if (slot < required.size() && required[slot]) {
      physical.push_back(i);
      logical.push_back(slot);
    }
  }
  if (physical.size() != count)
    return Err(SC::kInvalidArgument, "HighIR input lost a required column");
  if (physical.size() == width) return Status::kSuccess;

  Schema compact = SelectSchema(stream.schema, physical);
  auto* scan = Dyn<ParallelTableScanSource>(stream.source.get());
  const bool bound = stream.operators.empty() && stream.source &&
                     (!scan || ScanProjectionEnabled()) &&
                     stream.source->BindOutputColumns(physical, width);
  if (bound && scan && rpt) rpt->Restrict(stream.source, physical);
  if (bound && graph->state_plan)
    graph->state_plan->Add(
        [source = stream.source, physical, width](PipelineSlots& slots) {
          auto local = slots.Get(source);
          if (!local || !local->BindOutputColumns(physical, width))
            slots.status =
                Err(SC::kInvalidArgument, "region column layout changed");
        });
  if (!bound) {
    if (binds_columns) return Status::kSuccess;
    vector<NamedExpression> cols;
    for (auto i : physical) {
      const auto& name = stream.schema.GetColumn(i).Name();
      if (stream.schema.Offset(name) != static_cast<int>(i))
        return Status::kSuccess;
      cols.emplace_back(name.name, name);
    }
    stream.operators.push_back(
        MakeState<ProjectOp>(graph, std::move(cols), stream.schema));
  }
  if (stream.scan_origin) {
    auto& origin = *stream.scan_origin;
    if (origin.size() != width) {
      stream.scan_origin.reset();
    } else {
      for (size_t i = 0; i < physical.size(); ++i) {
        if (i != physical[i]) origin[i] = std::move(origin[physical[i]]);
        if (bound && scan)
          for (auto& leaf : origin[i]) leaf.column = static_cast<slot_t>(i);
      }
      origin.resize(count);
    }
  }
  if (graph->capture_explain) {
    graph->column_flow += "HighIR edge %" + std::to_string(input.producer) +
                          " width=" + std::to_string(count) + "/" +
                          std::to_string(width) +
                          (bound ? " producer\n" : " projection\n");
  }
  stream.schema = std::move(compact);
  layout = std::move(logical);
  return Status::kSuccess;
}

Status HighLowering::BreakWithSink(PipelineGraph* graph, LoweredStream* stream,
                                   SinkPtr sink, const string& stage_name,
                                   const Schema& out_schema,
                                   bool preserve_scan_origin,
                                   std::optional<LambValue> completion) {
  auto binding =
      MakeState<DeferredPipelineSource>(graph, stage_name + "Output");
  if (graph->state_plan)
    graph->state_plan->Add([binding](PipelineSlots& slots) {
      auto local = slots.Get(binding);
      if (!local) return;
      local->SetUpstreamStageId(*binding->UpstreamStageId());
      local->RequireReady(binding->RequiredReady());
      if (binding->OnDemand()) local->DeferUntilOpen();
    });
  binding->SetUpstreamStageId(graph->stages.size());
  binding->RequireReady(LambValue::ReadyAfter(completion));
  const auto writer =
      PushStage(graph, stage_name, std::move(stream->source),
                std::move(stream->operators), std::move(sink), binding);
  graph->stages[writer].completion = completion;
  stream->source = std::move(binding);
  stream->operators.clear();
  stream->schema = out_schema;
  if (!preserve_scan_origin) {
    stream->scan_origin.reset();
  }
  return Status::kSuccess;
}

namespace {
using SubqueryFn = PipelineContext::SubqueryExecuteFn;
using Region = HighProgram::Region;
using Relation = relational_detail::Relation;

// Delta readers are independent even when the same working relation occurs
// more than once in the recursive term. Never copy spilled rows into a plan.
class DeltaSource final : public PipelineSource {
 public:
  explicit DeltaSource(shared_ptr<const Relation> data)
      : data_(std::move(data)) {}
  string Describe() const override { return "WorkTableScan"; }
  bool CanReset() const noexcept override { return true; }
  Status Reset(PipelineContext* ctx) override { return Open(ctx); }
  Status Open(PipelineContext*) override {
    file_ = row_ = 0;
    reader_.reset();
    return data_->GetStatus();
  }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (max_rows == 0) {
      return false;
    }
    const auto cap = static_cast<uint32_t>(
        std::min<size_t>(max_rows, TileBuilder::kMaxRows));
    TileBuilder builder;
    const ScopeExit abort_builder([&]() noexcept { builder.Abort(); });
    auto append_row = [&](const Row& r) -> Status {
      if (!builder.Active()) {
        builder.ResetUntyped(arena, r.Count(), cap);
      }
      return builder.AppendRow(r);
    };
    while (builder.Size() < cap) {
      if (reader_) {
        Row row;
        bool has = false;
        RETURN_IF_FAIL(reader_->Next(&row, &has));
        if (has) {
          RETURN_IF_FAIL(append_row(row));
          continue;
        }
        reader_.reset();
      }
      if (file_ < data_->extra_spills.size() + 2) {
        size_t i = file_++;
        auto f = i == 0                            ? data_->spill
                 : i <= data_->extra_spills.size() ? data_->extra_spills[i - 1]
                                                   : data_->spill_tail_;
        if (f) {
          ASSIGN_OR_RETURN(SpillFile::RowReader, r, f->OpenRowReader());
          reader_.emplace(std::move(r));
        }
        continue;
      }
      auto rows = data_->InMemoryRows();
      if (row_ >= rows.size()) break;
      RETURN_IF_FAIL(append_row(rows[row_]));
      ++row_;
    }
    if (builder.Empty()) {
      return false;
    }
    RETURN_IF_FAIL(builder.Finish(out));
    return true;
  }

 private:
  shared_ptr<const Relation> data_;
  optional<SpillFile::RowReader> reader_;
  size_t file_{}, row_{};
};

template <class F>
void VisitOperands(LambOp& n, F visit) {
  visit(n.predicate);
  for (auto& column : n.columns) visit(column.expression);
  if (auto spec = n.ReduceSpec()) {
    visit(spec->having);
    for (const auto* list : {&spec->outputs, &spec->groups})
      for (const auto& column : *list) visit(column.expression);
  }
  n.VisitOrderKeys([&](HighOrderKey& key) { visit(key.expression); });
  if (const auto* window = n.Window())
    for (const auto& output : window->spec->outputs) visit(output.expression);
  if (const auto* distinct = n.Distinct())
    for (const auto& expr : distinct->Readers()) visit(expr);
  if (n.Scan() && (n.Scan()->where || !n.Scan()->select.empty())) {
    auto scan = make_shared<HighScan>(*n.Scan());
    visit(scan->where);
    for (auto& col : scan->select) visit(col.expression);
    n.attrs = std::move(scan);
  }
}

// An index guard can discover a stale key on any open or rescan. Lower its
// order-restoring alternative once, including the projection and distinct
// barrier of a skip scan. Runtime visibility checks select a cursor only.
StatusOr<shared_ptr<const PipelineGraph>> LowerIndexFallback(
    HighOp kind, const HighScan& scan) {
  if (kind == HighOp::kScan || (kind == HighOp::kIndexScan && scan.lock_rows))
    return shared_ptr<const PipelineGraph>{};
  if (!scan.table || !scan.index) return Status::kInvalidArgument;
  const auto& schema = scan.table->GetSchema();
  const auto& index = scan.index->sc_;
  auto body = make_shared<PipelineGraph>();
  body->capture_explain = false;
  body->state_plan = make_shared<PipelineStatePlan>();
  LoweredStream stream;
  stream.schema = schema;
  stream.source = RegisterState(
      body.get(), make_shared<StreamingExecutorSource>(nullptr, "FullScan"),
      [table = scan.table](PipelineSlots& slots) {
        return make_shared<StreamingExecutorSource>(
            make_shared<FullScan>(slots.txn.txn_, *table), "FullScan");
      });
  if (kind != HighOp::kSkipScanDistinct && scan.where)
    stream.operators.push_back(
        MakeState<FilterOp>(body.get(), scan.where, schema));
  if (kind == HighOp::kIndexOnlyScan) {
    vector<NamedExpression> columns;
    vector<Column> projected;
    vector<bool> seen(schema.ColumnCount());
    for (const auto* list : {&index.key_, &index.include_}) {
      for (auto slot : *list) {
        if (slot >= seen.size()) return Status::kInvalidArgument;
        if (seen[slot]) continue;
        seen[slot] = true;
        const auto& col = schema.GetColumn(slot);
        columns.emplace_back(col.Name());
        projected.push_back(col);
      }
    }
    stream.operators.push_back(
        MakeState<ProjectOp>(body.get(), std::move(columns), schema));
    stream.schema = Schema(schema.Name(), std::move(projected));
  }
  vector<KeySpec> keys;
  for (size_t i = 0; i < index.key_.size(); ++i)
    keys.push_back(
        {.expression = ColumnValueExp(schema.GetColumn(index.key_[i]).Name()),
         .ascending = scan.ascending,
         .collation = index.KeyCollation(i)});
  if (!keys.empty()) {
    auto sink = MakeState<OocSortSink>(body.get(), std::move(keys),
                                       stream.schema, nullopt, 0, "Sort");
    RETURN_IF_FAIL(HighLowering::BreakWithSink(
        body.get(), &stream, std::move(sink), "Sort", stream.schema));
  }
  if (kind == HighOp::kSkipScanDistinct) {
    stream.operators.push_back(
        MakeState<ProjectOp>(body.get(), scan.select, schema));
    auto sink =
        MakeState<OocDistinctSink>(body.get(), scan.schema, vector<slot_t>{},
                                   "Distinct", vector<Expression>{}, true);
    RETURN_IF_FAIL(HighLowering::BreakWithSink(
        body.get(), &stream, std::move(sink), "Distinct", scan.schema));
  }
  PushStage(body.get(), "Output", std::move(stream.source),
            std::move(stream.operators), nullptr);
  body->output_schema = std::move(stream.schema);
  HighLowering::FinalizeGraphPasses(
      {.input = {},
       .working_set = kUnknownCardinalityGrantFloor,
       .force_blocking = true},
      body.get());
  RETURN_IF_FAIL(body->Verify());
  body->CompileRegionControl();
  return shared_ptr<const PipelineGraph>(std::move(body));
}

// Infer PipelineCall::ResultShape from every matching QueryExpression operand
// on the caller instruction so ExecuteCall can stop early for EXISTS and
// scalar subqueries while falling back to kAll on IN/ARRAY or mixed shapes.
PipelineCall::ResultShape InferCallResultShape(const LambOp& caller,
                                               const SelectStatement& stmt) {
  optional<PipelineCall::ResultShape> result;
  auto visit_expr = [&](auto&& self, const Expression& e) -> void {
    if (!e) return;
    if (e->Type() == TT::kQueryExp) {
      const auto& qe = e->AsQueryExpression();
      if (qe.Query().get() == &stmt) {
        const auto shape = (qe.ArrayResult() || qe.Test() != nullptr)
                               ? PipelineCall::ResultShape::kAll
                           : qe.Exists() ? PipelineCall::ResultShape::kExists
                                         : PipelineCall::ResultShape::kSingle;
        if (!result.has_value()) {
          result = shape;
        } else if (*result != shape) {
          result = PipelineCall::ResultShape::kAll;
        }
      }
    }
    for (const Expression& child : ExpressionChildren(e)) {
      self(self, child);
    }
  };
  auto visit = [&](const Expression& e) { visit_expr(visit_expr, e); };
  visit(caller.predicate);
  for (const auto& column : caller.columns) visit(column.expression);
  if (auto spec = caller.ReduceSpec()) {
    visit(spec->having);
    for (const auto* list : {&spec->outputs, &spec->groups})
      for (const auto& column : *list) visit(column.expression);
  }
  for (const auto& key : caller.OrderKeys()) visit(key.expression);
  for (const auto& key : caller.SuffixKeys()) visit(key.expression);
  if (const auto* window = caller.Window())
    for (const auto& output : window->spec->outputs) visit(output.expression);
  if (const auto* distinct = caller.Distinct())
    for (const auto& expr : distinct->Readers()) visit(expr);
  if (caller.Scan()) {
    visit(caller.Scan()->where);
    for (const auto& col : caller.Scan()->select) visit(col.expression);
  }
  return result.value_or(PipelineCall::ResultShape::kAll);
}

// Compile every lexical body before the first row is pulled. A failed
// body remains an edge with a deferred diagnostic for short-circuit SQL.
void LowerCalls(const HighProgram& high, TransactionContext& txn, size_t begin,
                size_t end, PipelineCalls& calls) {
  const auto code = high.Instructions();
  for (size_t i = begin; i < end; ++i) {
    for (const auto& call : code[i].regions) {
      if (calls.Find(*call.statement)) continue;
      auto binding = make_shared<PipelineCall>();
      binding->kind =
          call.kind == Region::Kind::kStep     ? PipelineCall::Kind::kStep
          : call.kind == Region::Kind::kAnchor ? PipelineCall::Kind::kAnchor
                                               : PipelineCall::Kind::kCall;
      if (binding->kind == PipelineCall::Kind::kCall && call.statement) {
        binding->result_shape = InferCallResultShape(code[i], *call.statement);
      }
      binding->caller = i;
      binding->root = call.root;
      binding->capture_base = call.capture_base;
      binding->outer_width = call.outer.ColumnCount();
      binding->named_outer = !call.outer.Name().empty();
      binding->cacheable = call.cacheable;
      binding->error = call.error;
      for (auto slot : call.captures) {
        if (slot >= binding->outer_width) {
          binding->error = Err(SC::kInvalidArgument, "invalid capture slot");
          break;
        }
        binding->captures.push_back({slot, call.outer.GetColumn(slot).Name()});
      }
      if (binding->error.ok() && (call.begin < end || call.begin > call.root ||
                                  call.root >= code.size() || call.caller != i))
        binding->error = Err(SC::kInvalidArgument, "invalid region extent");
      shared_ptr<const PipelineGraph> target;
      if (binding->error.ok()) {
        for (const auto& prior : calls.entries)
          if (prior.target && prior.binding->root == call.root)
            target = prior.target;
        if (!target) {
          auto body = make_shared<PipelineGraph>();
          body->capture_explain = false;
          // A scalar caller can invoke a full scan. Size the child graph
          // before deriving its worker memory requirements.
          body->requested_dop = call.requested_dop;
          body->state_plan = make_shared<PipelineStatePlan>();
          auto nested = make_shared<PipelineCalls>();
          LowerCalls(high, txn, call.begin, call.root + 1, *nested);
          if (!nested->entries.empty())
            body->subquery_executor.calls = std::move(nested);
          LoweredStream output;
          binding->error =
              LowerCtx{txn, body.get(), high}.Emit(call.root, &output);
          if (binding->error.ok()) {
            PushStage(body.get(), "Output", std::move(output.source),
                      std::move(output.operators), nullptr);
            body->output_schema = std::move(output.schema);
            HighMemory memory;
            memory.input = high.Cardinality(call.root);
            for (size_t j = call.begin; j <= call.root; ++j)
              memory.working_set =
                  SaturatingAdd(memory.working_set, code[j].working_set_bytes);
            HighLowering::FinalizeGraphPasses(memory, body.get());
            binding->error = body->Verify();
            if (binding->error.ok()) body->CompileRegionControl();
            target = std::move(body);
          }
        }
      }
      calls.Add(call.statement, {std::move(binding), std::move(target)});
    }
  }
}
}  // namespace

// A command may discover the input schema only after resolving its target
// or source (for example MERGE). Bind each lexical body once for that schema.
// Only the synchronous command handler can extend this program.
StatusOr<shared_ptr<const SelectStatement>> HighProgram::BindCommandInput(
    TransactionContext& ctx, const SelectStatement& stmt, const Schema& outer,
    const RegionBinder& binder) {
  if (!Valid() || nodes_.empty() || nodes_.front().op != HighOp::kCommand ||
      !binder)
    return Status::kInvalidArgument;
  for (const auto& call : nodes_.front().regions) {
    if (call.outer == outer &&
        call.statement->Fingerprint() == stmt.Fingerprint())
      return call.statement;
  }
  Region region{};
  region.kind = Region::Kind::kSubquery;
  region.outer = outer;
  region.statement = make_shared<SelectStatement>(stmt);
  HighRegionScope nested;
  ASSIGN_OR_RETURN(shared_ptr<HighProgram>, body,
                   binder(ctx, stmt, region, {}, nested));
  if (!body) return Status::kInvalidArgument;
  body->BindRegions(ctx, nested.bind ? nested.bind : binder, nullptr,
                    region.captures.size());
  RETURN_IF_FAIL(AppendRegion(0, std::move(region), std::move(*body)));
  status_ = VerifyLamb(nodes_, output_);
  RETURN_IF_FAIL(status_);
  return nodes_.front().regions.back().statement;
}

void PipelineContext::SubqueryExecuteFn::BindCommand(
    shared_ptr<HighProgram> program) {
  auto compiled = make_shared<PipelineCalls>();
  calls = compiled;
  resolve =
      [program, compiled, binder = bind](
          TransactionContext& ctx, const SelectStatement& stmt,
          const Schema& schema) -> StatusOr<shared_ptr<const SelectStatement>> {
    ASSIGN_OR_RETURN(shared_ptr<const SelectStatement>, body,
                     program->BindCommandInput(ctx, stmt, schema, binder));
    if (!compiled->Find(*body)) LowerCalls(*program, ctx, 0, 1, *compiled);
    return body;
  };
}

void HighProgram::BindRegions(TransactionContext& ctx,
                              const RegionBinder& binder,
                              const Schema* outer_alias, size_t base) {
  if (!binder || !Valid() || nodes_.empty()) return;
  if (output_.producer + 1 != nodes_.size()) {
    status_ = Err(SC::kInvalidArgument, "High IR regions already bound");
    return;
  }
  status_ = BuildRegions(ctx, binder, outer_alias, base);
  if (Valid() && (output_.producer + 1 != nodes_.size() ||
                  rg::any_of(nodes_, [](const LambOp& n) {
                    return !n.regions.empty();
                  }))) {
    BindBlockingStages();
    // Binding captures replaces conservative all-column demand with exact uses.
    AnalyzeLiveness();
    BindScalarStages(nullptr);
    // Form masked calls only after their capture sets are bound.
    for (auto& node : nodes_) {
      if (node.regions.empty() || node.inputs.size() != 1 || node.Stage())
        continue;
      const auto& edge = node.inputs.front();
      if (auto op = node.MatchMaskedCall(nodes_[edge.producer].schema)) {
        auto stage = std::make_shared<LambProjectionStage>();
        stage->masked_call = op;
        node.attrs = LambStage{edge.Rows(), std::move(stage)};
      }
    }
    status_ = VerifyLamb(nodes_, output_);
  }
}

Status HighProgram::BuildRegions(TransactionContext& ctx,
                                 const RegionBinder& binder,
                                 const Schema* outer_alias,
                                 size_t capture_base) {
  struct Scope {
    size_t begin, end, base, depth, parent;
    string name;
    optional<size_t> feedback;
    RegionBinder bind;
  };
  vector<Scope> scopes{{0, nodes_.size(), capture_base, 0, 0, {}, {}, binder}};
  for (size_t s = 0; s < scopes.size(); ++s) {
    const auto scope = scopes[s];
    if (scope.depth > 128)
      return Err(SC::kInvalidArgument, "subquery nesting limit");
    for (size_t i = scope.begin; i < scope.end; ++i) {
      const auto apply = nodes_[i].Apply();
      const auto op = nodes_[i].op;
      if (op == HighOp::kDelta) {
        size_t owner = s;
        while (owner && scopes[owner].name != nodes_[i].label)
          owner = scopes[owner].parent;
        const auto& loop = scopes[owner];
        if (!loop.feedback || *loop.feedback >= scope.begin)
          return Err(SC::kInvalidArgument, "invalid High IR feedback edge");
        nodes_[i].attrs = LambFeedback{*loop.feedback};
      }
      Schema outer = nodes_[i].inputs.empty()
                         ? nodes_[i].schema
                         : nodes_[nodes_[i].inputs[0].producer].schema;
      if (nodes_[i].inputs.size() == 2 && op != HighOp::kApply)
        outer = outer + nodes_[nodes_[i].inputs[1].producer].schema;
      if (!s && outer_alias) outer = *outer_alias;
      auto add = [&](shared_ptr<const SelectStatement> stmt, Region::Kind kind,
                     const Schema& captures, const string& name,
                     const Schema& work) -> Status {
        if (!stmt) return Status::kInvalidArgument;
        for (const auto& r : nodes_[i].regions)
          if (r.statement == stmt) return Status::kSuccess;
        if (kind == Region::Kind::kSubquery &&
            !relational_detail::StatementContainsVolatileFunction(*stmt)) {
          for (const auto& r : nodes_[i].regions) {
            if (r.kind == kind &&
                r.statement->Fingerprint() == stmt->Fingerprint()) {
              auto shared = r;
              shared.statement = stmt;
              nodes_[i].regions.push_back(std::move(shared));
              return Status::kSuccess;
            }
          }
        }
        Region region{};
        region.kind = kind;
        region.statement = stmt;
        region.outer = captures;
        region.capture_base = scope.base;
        region.work_table = name;
        region.cacheable =
            kind == Region::Kind::kSubquery &&
            !relational_detail::StatementContainsVolatileFunction(*stmt);
        HighRegionScope nested;
        auto bound = scope.bind(ctx, *stmt, region, work, nested);
        if (!bound.HasValue()) {
          // An unreachable branch must not raise its diagnostic.
          region.error = bound.GetStatus();
          nodes_[i].regions.push_back(std::move(region));
          return Status::kSuccess;
        }
        auto body = bound.MoveValue();
        if (!body) return Status::kInvalidArgument;
        const size_t begin = nodes_.size();
        const size_t base = scope.base + region.captures.size();
        RETURN_IF_FAIL(AppendRegion(i, std::move(region), std::move(*body)));
        scopes.push_back(
            {begin, nodes_.size(), base, scope.depth + 1, s, name,
             kind == Region::Kind::kStep ? optional<size_t>(i) : nullopt,
             nested.bind ? std::move(nested.bind) : scope.bind});
        return Status::kSuccess;
      };
      vector<shared_ptr<const SelectStatement>> exprs;
      auto collect = [&](auto&& self, const Expression& e) -> void {
        if (!e) return;
        if (e->Type() == TT::kQueryExp)
          exprs.push_back(e->AsQueryExpression().Query());
        for (auto& k : ExpressionChildren(e)) self(self, k);
      };
      VisitOperands(nodes_[i],
                    [&](const Expression& e) { collect(collect, e); });
      if (apply && apply->query) exprs.push_back(apply->query);
      for (auto& stmt : exprs)
        RETURN_IF_FAIL(add(stmt, Region::Kind::kSubquery, outer, {}, {}));
      if (const auto& spec = nodes_[i].Loop(); spec && spec->query) {
        auto loop = make_shared<LambLoop>(*spec);
        ASSIGN_OR_RETURN(shared_ptr<const RecursiveTerms>, terms,
                         RecursiveTerms::Bind(loop->name, loop->query,
                                              loop->depth.has_value()));
        loop->terms = terms;
        nodes_[i].attrs = loop;
        RETURN_IF_FAIL(add(terms->anchor, Region::Kind::kAnchor, {}, {}, {}));
        if (!nodes_[i].regions.back().error.ok()) continue;
        loop->work = nodes_[nodes_[i].regions.back().root].schema;
        if (loop->depth)
          loop->work =
              loop->work +
              Schema("", {Column(loop->depth->column, ValueType::kInt64)});
        for (auto& b : terms->anchors)
          RETURN_IF_FAIL(add(b.stmt, Region::Kind::kAnchor, {}, {}, {}));
        for (auto& b : terms->steps)
          RETURN_IF_FAIL(
              add(b.stmt, Region::Kind::kStep, {}, loop->name, loop->work));
      }
    }
  }
  return Status::kSuccess;
}

Status LowerCtx::Emit(size_t id, LoweredStream* out,
                      vector<size_t>* output_slots) const {
  RETURN_IF_FAIL(EmitImpl(id, out, output_slots));
  const auto& reg = graph->runtime_facts;
  if (!reg || (rpt != nullptr && rpt->recording_transfer_scan)) {
    return Status::kSuccess;
  }
  const auto code = high.Instructions();
  if (id >= code.size()) return Status::kSuccess;
  const LambOp& ins = code[id];
  if (ins.resource_id == 0 || out->source == nullptr) {
    return Status::kSuccess;
  }
  for (const auto& edge : ins.inputs) {
    if (edge.producer < code.size()) {
      reg->AddChildEdge(ins.resource_id, code[edge.producer].resource_id);
    }
  }
  auto src_counter = reg->Ensure(out->source->MutableRuntimeFactCounter());
  reg->BindRfSource(ins.resource_id, src_counter);
  if (ins.op == HighOp::kScan && ins.Scan() && !ins.Scan()->peek.empty()) {
    // docs/ir/74-lambir.md §4.12: peek-filtered scans emit post-filter rows,
    // so omit the scan's own pre-filter count rather than misreporting.
    reg->MarkPeekFiltered(out->source.get());
    return Status::kSuccess;
  }
  if (ins.op == HighOp::kFilter) {
    reg->ClearPeekFiltered(out->source.get());
  }
  PipelineOperator* anchor_op = nullptr;
  for (auto it = out->operators.rbegin(); it != out->operators.rend(); ++it) {
    if (*it != nullptr && !(*it)->IsPassThrough()) {
      anchor_op = it->get();
      break;
    }
  }
  if (anchor_op != nullptr) {
    reg->Attach(anchor_op->MutableRuntimeFactCounter(), ins.resource_id);
  } else if (!reg->IsPeekFiltered(out->source.get())) {
    reg->Attach(out->source->MutableRuntimeFactCounter(), ins.resource_id);
  }
  return Status::kSuccess;
}

Status LowerCtx::EmitImpl(size_t id, LoweredStream* out,
                          vector<size_t>* output_slots) const {
  const auto code = high.Instructions();
  RETURN_IF_FAIL(high.GetStatus());
  if (id >= code.size())
    return Err(SC::kInvalidArgument, "invalid High IR instruction");
  auto instance = frame ? frame->Instantiate(code[id]) : nullptr;
  const auto& ins = instance ? *instance : code[id];
  const HighOp kind = ins.op;
  auto input_schema = [&](size_t i = 0) -> const Schema& {
    return code[ins.inputs[i].producer].schema;
  };
  if (kind == HighOp::kPublishedInput) {
    if (ins.ResultType(1) != LambType::kReady)
      return Err(SC::kInvalidArgument,
                 "incompatible or unpublished pipeline input");
    return ReturnSource(
        out,
        BuildState(graph,
                   [state = ins.Published(), label = ins.label] {
                     return make_shared<OocSharedCteSource>(state, label);
                   }),
        ins.schema);
  }
  if (kind == HighOp::kDelta) {
    if (!graph->state_plan || !ins.Feedback())
      return Err(SC::kInvalidArgument, "unbound recursive delta");
    auto source = RegisterState(
        graph, make_shared<DeltaSource>(nullptr),
        [loop = ins.Feedback()->loop](PipelineSlots& slots) {
          auto it = slots.frame->deltas.find(loop);
          if (it == slots.frame->deltas.end() || !it->second) {
            slots.status = Err(SC::kInvalidArgument, "missing recursive delta");
            return shared_ptr<DeltaSource>{};
          }
          return make_shared<DeltaSource>(it->second);
        });
    return ReturnSource(out, std::move(source), ins.schema);
  }
  if (kind == HighOp::kVectorScan) {
    if (graph->state_plan) {
      auto source = RegisterState(
          graph, make_shared<StreamingExecutorSource>(nullptr, ins.label),
          [scan = ins.Scan(), label = ins.label,
           schema = ins.schema](PipelineSlots& slots) {
            auto access = *scan;
            access.where = slots.Bind(access.where);
            auto cursor = OpenVectorScan(access, label, schema, slots.txn);
            if (!cursor.HasValue()) {
              slots.status = cursor.GetStatus();
              return shared_ptr<StreamingExecutorSource>{};
            }
            return make_shared<StreamingExecutorSource>(cursor.MoveValue(),
                                                        label);
          });
      return ReturnSource(out, std::move(source), ins.schema);
    }
    ASSIGN_OR_RETURN(Executor, cursor,
                     OpenVectorScan(*ins.Scan(), ins.label, ins.schema, ctx));
    return ReturnSource(
        out, make_shared<StreamingExecutorSource>(std::move(cursor), ins.label),
        ins.schema);
  }
  // The immutable literal payload belongs to the program, including when
  // two consumers request independent cursors over a shared producer.
  if (kind == HighOp::kValues || kind == HighOp::kEmpty ||
      kind == HighOp::kDummyScan) {
    auto open = [kind, rows = ins.Values()](PipelineContext*) -> Executor {
      if (kind == HighOp::kEmpty) return make_shared<EmptyResultExecutor>();
      if (kind == HighOp::kDummyScan)
        return make_shared<ValuesExecutor>(vector<Row>{Row({})});
      return make_shared<ValuesExecutor>(rows ? *rows : vector<Row>{});
    };
    const auto count = ins.Values() ? ins.Values()->size()
                                    : size_t(kind == HighOp::kDummyScan);
    return ReturnSource(
        out,
        BuildState(graph,
                   [open, label = ins.label, count] {
                     return make_shared<StreamingExecutorSource>(
                         open(nullptr), label, open, count);
                   }),
        ins.schema);
  }
  // 1. Streaming leaf sources.
  if (kind == HighOp::kScan) {
    const auto& fsp = ins.Scan();
    if (!ins.vector_range && fsp->table != nullptr && !fsp->lock_rows &&
        !fsp->emit_row_position && fsp->max_rows == kMaxSizeT &&
        !fsp->reports_order && !EnvOff("TINYLAMB_DISABLE_PARALLEL_SCAN")) {
      const bool explain_as_parallel = fsp->parallel_size;
      const bool fresh_stats =
          fsp->stats_rows > 0 &&
          fsp->generation == fsp->table->LayoutGeneration();
      auto src = MakeState<ParallelTableScanSource>(
          graph, fsp->table, ins.schema, fsp->projection, fsp->peek,
          /*pages_per_morsel=*/8, explain_as_parallel,
          fresh_stats ? optional<size_t>(fsp->stats_rows) : nullopt, ins.label);
      SetStreamSource(out, src, ins.schema);
      RecordSingleLeafOrigin(ins, std::move(src), graph, out, rpt);
      return Status::kSuccess;
    }
  }
  if (IsStreamingLeaf(kind)) {
    ASSIGN_OR_RETURN(shared_ptr<const PipelineGraph>, recovery,
                     LowerIndexFallback(kind, *ins.Scan()));
    auto open = [kind, label = ins.label, recovery, range = ins.vector_range](
                    TransactionContext* txn, shared_ptr<const HighScan> scan,
                    shared_ptr<const PipelineFrame> parent) {
      HighScan::Fallback fallback =
          [recovery, parent](TransactionContext& tx) -> Executor {
        if (!recovery) return HighLowering::Failed(Status::kInvalidArgument);
        return make_shared<PipelineExecutor>(
            &tx, recovery, parent ? parent : make_shared<PipelineFrame>());
      };
      return make_shared<StreamingExecutorSource>(
          txn ? scan->Open(kind, *txn, fallback, range.get()) : nullptr, label,
          [scan, kind, fallback, range](PipelineContext* pctx) -> Executor {
            return pctx && pctx->txn
                       ? scan->Open(kind, *pctx->txn, fallback, range.get())
                       : nullptr;
          });
    };
    auto src = RegisterState(
        graph, open(graph->state_plan ? nullptr : &ctx, ins.Scan(), nullptr),
        [scan = ins.Scan(), open](PipelineSlots& slots) {
          if (!scan->where && scan->select.empty())
            return open(&slots.txn, scan, slots.frame);
          auto access = make_shared<HighScan>(*scan);
          access->where = slots.Bind(access->where);
          access->select = slots.Bind(access->select);
          return open(&slots.txn, std::move(access), slots.frame);
        });
    SetStreamSource(out, src, ins.schema);
    RecordSingleLeafOrigin(ins, std::move(src), graph, out, rpt);
    return Status::kSuccess;
  }
  const LowerCtx lower{.ctx = ctx,
                       .graph = graph,
                       .high = high,
                       .rpt = rpt,
                       .consumer = &ins,
                       .frame = frame,
                       .chain_stages = chain_stages,
                       .topk_hints = topk_hints,
                       .direct_topn = direct_topn,
                       .having_pushdowns = having_pushdowns};

  if (kind == HighOp::kAlias) {
    const auto& rename = ins.Source();
    if (ins.shared_cte &&
        code[ins.inputs.front().producer].op != HighOp::kPublishedInput) {
      const auto& cte_key = ins.shared_cte;
      auto [it, inserted] = graph->shared_cte_states.try_emplace(cte_key);
      auto& cte_state = it->second;
      if (inserted) {
        cte_state = make_shared<OocSharedCteState>(input_schema());
        auto* plan = graph->state_plan.get();
        if (plan) plan->Declare(cte_state);
        const auto previous =
            plan ? std::exchange(plan->current_producer, cte_key) : 0;
        ScopeExit restore([&] {
          if (plan) plan->current_producer = previous;
        });
        LoweredStream cte_stream;
        RETURN_IF_FAIL(lower.Input(&cte_stream));
        PushStage(graph, "SharedCteMaterialize", std::move(cte_stream.source),
                  std::move(cte_stream.operators),
                  MakeState<OocSharedCteSink>(graph, cte_state));
      }
      SetStreamSource(out, MakeState<OocSharedCteSource>(graph, cte_state),
                      ins.schema);
      if (!rename->alias.empty() || !rename->name.empty()) {
        out->operators.push_back(
            MakeState<RenameOp>(graph, rename->name, rename->alias));
      }
      out->schema = ins.schema;
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    if (!rename->alias.empty() || !rename->name.empty()) {
      out->operators.push_back(
          MakeState<RenameOp>(graph, rename->name, rename->alias));
    }
    out->schema =
        output_slots ? SelectSchema(ins.schema, *output_slots) : ins.schema;
    return Status::kSuccess;
  }
  if (kind == HighOp::kFilter) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    if (out->scan_origin && !high.Effects(id, ins, out->schema)
                                 .CanDiscard(LambEvaluation::Scope::kRow))
      out->scan_origin.reset();
    bool enforced = ins.predicate_enforced;
    // Optimizer parameter slots in a root are already bound. A repeatable
    // body may still read the activation, so its predicate must stay live.
    const bool late = graph->state_plan && ContainsParameterSlot(ins.predicate);
    if (!enforced && ins.predicate && !late) {
      // R16: push a simple scalar post-aggregate filter (HAVING) into an
      // immediate single-user OocGroupAggSink so CompactState::Finalize prunes
      // non-matching groups before EmitChunkForGids (keeping FilterOp in place
      // for SelectionStats and any residual conjuncts).
      if (out->operators.empty() && out->source != nullptr &&
          !ins.inputs.empty()) {
        const size_t prod_id = ins.inputs.front().producer;
        auto* deferred = Dyn<DeferredPipelineSource>(out->source.get());
        if (deferred != nullptr && deferred->UpstreamStageId().has_value() &&
            prod_id < code.size() && code[prod_id].op == HighOp::kReduce &&
            !code[prod_id].shared_cte) {
          size_t prod_users = (high.Output().producer == prod_id) ? 1 : 0;
          for (const auto& op : code) {
            for (const auto& edge : op.inputs) {
              if (edge.producer == prod_id) ++prod_users;
            }
          }
          const size_t up_stage = *deferred->UpstreamStageId();
          if (prod_users == 1 && up_stage < graph->stages.size()) {
            if (auto agg = std::dynamic_pointer_cast<OocGroupAggSink>(
                    graph->stages[up_stage].sink);
                agg != nullptr && !agg->HavingPredicate() &&
                !agg->GetTopKHint().has_value() &&
                !agg->OutputLimit().has_value() &&
                agg->OutputSchema().ColumnCount() ==
                    out->schema.ColumnCount() &&
                [&] {
                  for (size_t i = 0; i < out->schema.ColumnCount(); ++i) {
                    if (agg->OutputSchema().GetColumn(i).Name() !=
                        out->schema.GetColumn(i).Name()) {
                      return false;
                    }
                  }
                  return true;
                }() &&
                !ContainsVolatileCall(ins.predicate) &&
                SafeToReduceEvaluationCountWithSchema(ins.predicate,
                                                      agg->OutputSchema())) {
              const auto conjs = SplitConjuncts(ins.predicate);
              bool has_scalar_bound = false;
              for (const Expression& c : conjs) {
                if (!c || c->Type() != TT::kBinaryExp) continue;
                const auto& b = c->AsBinaryExpression();
                const auto op = b.Op();
                const bool cmp = op == BinaryOperation::kEquals ||
                                 op == BinaryOperation::kNotEquals ||
                                 op == BinaryOperation::kLessThan ||
                                 op == BinaryOperation::kLessThanEquals ||
                                 op == BinaryOperation::kGreaterThan ||
                                 op == BinaryOperation::kGreaterThanEquals;
                if (!cmp || !b.Left() || !b.Right()) continue;
                const bool normal = b.Left()->Type() == TT::kColumnValue &&
                                    b.Right()->Type() == TT::kConstantValue;
                const bool flipped = b.Left()->Type() == TT::kConstantValue &&
                                     b.Right()->Type() == TT::kColumnValue;
                if (!normal && !flipped) continue;
                const Value& v = (flipped ? b.Left() : b.Right())
                                     ->AsConstantValue()
                                     .GetValue();
                if (!v.IsNull() && !v.IsUnsigned() &&
                    (v.type == VT::kInt64 || v.type == VT::kDouble ||
                     v.type == VT::kDate || v.type == VT::kTime)) {
                  has_scalar_bound = true;
                  break;
                }
              }
              if (has_scalar_bound) {
                PendingHavingPushdown pending{
                    .up_stage = up_stage,
                    .predicate = ins.predicate,
                    .state_producer = CurrentStateProducer(graph)};
                if (lower.having_pushdowns != nullptr) {
                  lower.having_pushdowns->push_back(std::move(pending));
                } else {
                  WireHavingPushdown(graph, pending);
                }
              }
            }
          }
        }
      }
      const bool only_renames = rg::all_of(out->operators, [](const auto& op) {
        return Dyn<const RenameOp>(op.get()) != nullptr;
      });
      if (only_renames) {
        if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
            ptss != nullptr && ptss->TablePtr() != nullptr &&
            ptss->TablePtr()->SearchIndexCount() > 0 &&
            !platform::EnvTruthy("TINYLAMB_DISABLE_SEARCH_INDEX")) {
          const Table& tbl = *ptss->TablePtr();
          const HighScan* leaf_scan = nullptr;
          {
            size_t cur = ins.inputs.front().producer;
            while (cur < code.size() && (code[cur].op == HighOp::kAlias ||
                                         code[cur].op == HighOp::kFilter)) {
              if (code[cur].inputs.empty()) break;
              cur = code[cur].inputs.front().producer;
            }
            if (cur < code.size() && code[cur].op == HighOp::kScan) {
              leaf_scan = code[cur].Scan().get();
            }
          }
          if (leaf_scan != nullptr && leaf_scan->search_index_decided) {
            // Strictly honor the planner's costed search-index decision
            // (including nullopt when a plain scan won); no first-match
            // fallback.
            if (const auto& si = leaf_scan->search_index;
                si.has_value() && si->index_pos < tbl.SearchIndexCount()) {
              const Index& sidx = tbl.GetSearchIndex(si->index_pos);
              const bool name_ok =
                  si->index_name.empty() || sidx.sc_.name_ == si->index_name;
              const bool key_ok =
                  !sidx.sc_.key_.empty() &&
                  (si->exact || tbl.GetSchema()
                                        .GetColumn(sidx.sc_.key_.front())
                                        .GetCollation() == 0);
              if (name_ok && key_ok) {
                ConfigureState(
                    *graph,
                    std::static_pointer_cast<ParallelTableScanSource>(
                        out->source),
                    [pos = si->index_pos, query = si->query,
                     exact = si->exact](auto& scan) {
                      scan.SetSearchIndexHint(pos, query, exact);
                    });
                if (graph->runtime_facts &&
                    (rpt == nullptr || !rpt->recording_transfer_scan)) {
                  graph->runtime_facts->DetachResourceIds(
                      out->source->MutableRuntimeFactCounter());
                }
              }
            }
          } else {
            const Schema& filter_sc = out->schema;
            const auto& proj = ptss->ProjectionSlots();
            for (const Expression& conj : SplitConjuncts(ins.predicate)) {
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
                  ConfigureState(
                      *graph,
                      std::static_pointer_cast<ParallelTableScanSource>(
                          out->source),
                      [i, query = matched->query,
                       exact = matched->exact](auto& scan) {
                        scan.SetSearchIndexHint(i, query, exact);
                      });
                  if (graph->runtime_facts &&
                      (rpt == nullptr || !rpt->recording_transfer_scan)) {
                    graph->runtime_facts->DetachResourceIds(
                        out->source->MutableRuntimeFactCounter());
                  }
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
    }
    Expression residual_pred = ins.predicate;
    optional<LambFilterStage> residual_stage = ins.FilterStage();
    if (!enforced && out->operators.empty() && !late) {
      if (auto* ses = Dyn<StreamingExecutorSource>(out->source.get())) {
        if (const auto* idx = Dyn<const IndexScan>(ses->Underlying().get())) {
          enforced = idx->EnforcesIntegerPredicate(ins.predicate);
        }
      } else if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
                 ptss != nullptr &&
                 ShouldPushWorkerScanFilter(*ptss, high, id,
                                            ins.inputs.front().producer,
                                            ins.predicate) &&
                 !EnvOff("TINYLAMB_DISABLE_WORKER_SCAN_FILTER") &&
                 !ContainsQuery(ins.predicate) && StageEvalEnabled()) {
        // Only LambEditor can prove a redundant filter. An existing worker
        // filter covers its own instruction, never a later residual.
        if (!ptss->HasRowFilter()) {
          auto conjuncts = SplitConjuncts(ins.predicate);
          // A scalar stage covers the whole filter, including residuals that
          // scalar-stage lowering cannot represent. Keep fixed comparisons
          // and peeks in both cases. SetRowFilter binds the scan's real slots
          // and literal values separately for each activation.
          const bool scalar =
              LambFilterStage::Match(ins.predicate, out->schema).has_value();
          auto filter = relational_detail::CompileScanFilter(
              conjuncts, out->schema, nullptr, /*compile_residual=*/!scalar);
          auto has_residual =
              [](const relational_detail::CompiledScanFilter& f) {
                return !f.residual.empty() ||
                       rg::any_of(f.disjunctive_branches, [](const auto& b) {
                         return !b.residual.empty();
                       });
              };
          const bool consumer_fuses_filter = [&]() {
            if (!ins.FilterStage().has_value()) return false;
            size_t cur_id = id;
            const LambOp* unique_user = nullptr;
            for (;;) {
              const LambOp* next_user = nullptr;
              size_t next_id = 0;
              size_t user_edges = 0;
              for (size_t ui = cur_id + 1; ui < code.size(); ++ui) {
                for (const auto& edge : code[ui].inputs) {
                  if (edge.producer == cur_id) {
                    next_user = &code[ui];
                    next_id = ui;
                    ++user_edges;
                  }
                }
              }
              if (user_edges != 1 || !next_user) return false;
              if (graph->state_plan == nullptr &&
                  next_user->op == HighOp::kAlias &&
                  next_user->inputs.size() == 1 && next_user->shared_cte == 0 &&
                  next_user->regions.empty() &&
                  next_user->schema.ColumnCount() == ins.schema.ColumnCount()) {
                cur_id = next_id;
                continue;
              }
              unique_user = next_user;
              break;
            }
            if (unique_user->op != HighOp::kMap) {
              return false;
            }
            const auto proj_stage = unique_user->ProjectionStage();
            if (!proj_stage || proj_stage->items.empty() ||
                !proj_stage->HasFusedFilter()) {
              return false;
            }
            const FusionNodeDesc prod_desc{
                .domain_kind = DomainKind::kSubset,
                .producer = FusionNodeDesc::kNoProducer,
                .user_count = 1U,
                .scalar_eligible = true,
                .shared_cte = ins.shared_cte != 0,
                .has_regions = !ins.regions.empty(),
                .covers_input = true,
            };
            const FusionNodeDesc cons_desc{
                .domain_kind = DomainKind::kSubset,
                .producer = 0U,
                .user_count = 1U,
                .scalar_eligible = true,
                .shared_cte = unique_user->shared_cte != 0,
                .has_regions = !unique_user->regions.empty(),
                .covers_input = true,
            };
            return CanFuseStageEdge(prod_desc, cons_desc);
          }();
          if (consumer_fuses_filter && has_residual(filter)) {
            // Push non-throwing simple leading conjuncts to the scan for
            // ZoneMap/peek/block pruning and keep only the remaining suffix for
            // FilterOp+ProjectOp fusion so the pushed prefix is not evaluated
            // twice. Dropping FALSE/NULL prefix rows before `rem` matches
            // HighOp::kFilter's commutative WHERE error-suppression contract
            // (EvaluateConjunctsTolerant; docs/ir/70-pipeline-ir-v0.1.md §8.17,
            // docs/ir/73-execution-contract.md); outer-join ON stays strict in
            // HighJoin::residual.
            if (conjuncts.size() > 1) {
              vector<Expression> simple_conjuncts;
              for (const auto& c : conjuncts) {
                if (!relational_detail::IsNonThrowingScanFilter(c,
                                                                out->schema)) {
                  break;
                }
                const auto cf = relational_detail::CompileScanFilter(
                    {c}, out->schema, nullptr, /*compile_residual=*/false);
                if (has_residual(cf)) break;
                simple_conjuncts.push_back(c);
              }
              if (!simple_conjuncts.empty() &&
                  simple_conjuncts.size() < conjuncts.size()) {
                auto simple_filter = relational_detail::CompileScanFilter(
                    simple_conjuncts, out->schema, nullptr,
                    /*compile_residual=*/false);
                auto simple_programs = relational_detail::CompileWorkerFilter(
                    simple_filter, out->schema);
                if (!has_residual(simple_filter) && simple_programs.complete) {
                  const size_t pushed = simple_conjuncts.size();
                  Expression rem = conjuncts[pushed];
                  for (size_t ri = pushed + 1; ri < conjuncts.size(); ++ri) {
                    rem = BinaryExpressionExp(
                        std::move(rem), BinaryOperation::kAnd, conjuncts[ri]);
                  }
                  if (auto rem_stage =
                          LambFilterStage::Match(rem, out->schema)) {
                    residual_pred = std::move(rem);
                    residual_stage = std::move(rem_stage);
                  }
                  ConfigureState(
                      *graph,
                      std::static_pointer_cast<ParallelTableScanSource>(
                          out->source),
                      [simple_conjuncts = std::move(simple_conjuncts),
                       simple_filter = std::move(simple_filter),
                       simple_programs =
                           std::move(simple_programs)](auto& scan) {
                        scan.SetRowFilter(simple_conjuncts, simple_filter,
                                          simple_programs);
                      });
                  if (graph->runtime_facts &&
                      (rpt == nullptr || !rpt->recording_transfer_scan)) {
                    graph->runtime_facts->DetachResourceIds(
                        out->source->MutableRuntimeFactCounter());
                  }
                }
              }
            }
          } else {
            relational_detail::WorkerScanFilterPrograms programs;
            if (!scalar)
              programs =
                  relational_detail::CompileWorkerFilter(filter, out->schema);
            if (scalar || programs.complete) {
              ConfigureState(
                  *graph,
                  std::static_pointer_cast<ParallelTableScanSource>(
                      out->source),
                  [conjuncts = std::move(conjuncts), filter = std::move(filter),
                   programs = std::move(programs)](auto& scan) {
                    scan.SetRowFilter(conjuncts, filter, programs);
                  });
              if (graph->runtime_facts &&
                  (rpt == nullptr || !rpt->recording_transfer_scan)) {
                graph->runtime_facts->DetachResourceIds(
                    out->source->MutableRuntimeFactCounter());
              }
              enforced = true;
            }
          }
        }
      }
    }
    if (!enforced) {
      out->operators.push_back(MakeState<FilterOp>(
          graph, std::move(residual_pred), out->schema,
          std::move(residual_stage),
          FilterOp::Estimate{ins.origin,
                             high.Cardinality(ins.inputs.front().producer).rows,
                             high.Cardinality(id).rows}));
    }
    return Status::kSuccess;
  }
  if (kind == HighOp::kMap) {
    vector<size_t> input_slots;
    const auto* node = lower.consumer;
    const bool direct = node && !node->projection.empty();
    // Use the retained program's proof. A rebound literal is not evidence
    // that a parameter can be discarded on a later execution.
    const auto& logical = code[id];
    const bool partial =
        logical.live.size() == ins.columns.size() &&
        rg::find(logical.live, uint8_t{0}) != logical.live.end();
    // A fixed-width caller (e.g. a materialized CTE) needs the complete
    // projection even when ordinary consumers only request part of it.
    RETURN_IF_FAIL(
        lower.Input(out, partial && !output_slots ? nullptr : &input_slots));
    vector<NamedExpression> retained;
    if (partial && output_slots) {
      for (size_t i = 0; i < logical.live.size(); ++i) {
        if (logical.RetainMapOutput(i, input_schema())) {
          output_slots->push_back(i);
          retained.push_back(ins.columns[i]);
        }
      }
    }
    const auto& columns = retained.empty() ? ins.columns : retained;
    const auto schema =
        retained.empty() ? ins.schema : SelectSchema(ins.schema, *output_slots);
    if (auto* ses = Dyn<StreamingExecutorSource>(out->source.get())) {
      if (auto* idx = Dyn<IndexScan>(ses->Underlying().get())) {
        if (out->operators.empty()) {
          if (idx->TrySetSparseProjection(columns)) {
            ses->DisableReset();
          }
        } else if (out->operators.size() == 1) {
          if (const auto* fop = Dyn<const FilterOp>(out->operators[0].get());
              fop != nullptr &&
              idx->TrySetSparseProjection(columns, fop->Predicate())) {
            ses->DisableReset();
          }
        }
      }
    }
    const Schema& src_schema = out->schema;
    if (out->scan_origin && !high.Effects(id, ins, src_schema)
                                 .CanDiscard(LambEvaluation::Scope::kRow))
      out->scan_origin.reset();
    if (out->scan_origin.has_value()) {
      LoweredStream::ScanOrigin remapped(columns.size());
      for (size_t i = 0; i < columns.size(); ++i) {
        const auto off =
            ResolveColumnExprOffset(src_schema, columns[i].expression);
        if (off && *off < out->scan_origin->size())
          remapped[i] = (*out->scan_origin)[*off];
      }
      out->scan_origin = std::move(remapped);
    }
    // A producer may already have supplied the projection in logical order.
    // Reordered/duplicate columns still go through the normal ProjectOp.
    if (direct && columns.size() == input_slots.size() &&
        rg::equal(columns, input_slots, [&](const auto& col, size_t slot) {
          return code[ins.inputs.front().producer].schema.Offset(
                     col.expression->AsColumnValue().GetColumnName()) ==
                 static_cast<int>(slot);
        })) {
      out->schema = schema;
      return Status::kSuccess;
    }
    out->operators.push_back(
        MakeState<ProjectOp>(graph, columns, src_schema,
                             ins.RebindProjection(retained, src_schema)));
    out->schema = schema;
    return Status::kSuccess;
  }
  if (kind == HighOp::kSlice) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    const auto slice = ins.Bounds();
    if (slice.offset == 0 && slice.limit.has_value() &&
        out->operators.empty() && !graph->state_plan && !ins.inputs.empty()) {
      const auto prod = ins.inputs.front().producer;
      size_t readers = 0;
      for (const auto& op : lower.high.Instructions()) {
        for (const auto& in : op.inputs) {
          if (in.producer == prod) ++readers;
        }
      }
      if (readers == 1) {
        if (const auto* deferred =
                Dyn<const DeferredPipelineSource>(out->source.get());
            deferred != nullptr && deferred->UpstreamStageId().has_value() &&
            *deferred->UpstreamStageId() < graph->stages.size()) {
          if (auto* agg = Dyn<OocGroupAggSink>(
                  graph->stages[*deferred->UpstreamStageId()].sink.get());
              agg != nullptr) {
            agg->SetOutputLimit(*slice.limit);
          } else if (auto* dist = Dyn<OocDistinctSink>(
                         graph->stages[*deferred->UpstreamStageId()]
                             .sink.get());
                     dist != nullptr) {
            dist->SetEarlyStopLimit(*slice.limit);
          }
        }
      }
    }
    out->operators.push_back(MakeState<LimitOp>(
        graph, slice.limit.value_or(0), slice.offset, slice.limit.has_value()));
    out->scan_origin.reset();
    return Status::kSuccess;
  }
  if (ins.singleton_identity) {
    if (ins.Distinct()) {
      RETURN_IF_FAIL(lower.Input(out));
      out->schema = ins.schema;
    } else {
      RETURN_IF_FAIL(lower.Input(out, output_slots));
      RETURN_IF_FAIL(ToSortKeySpecs(ins.OrderKeys(), output_slots).GetStatus());
    }
    out->scan_origin.reset();
    return Status::kSuccess;
  }
  if (kind == HighOp::kUniqueAdjacent) {
    RETURN_IF_FAIL(lower.Input(out));
    out->operators.push_back(
        MakeState<AdjacentDistinctOp>(graph, ins.inputs.front().keys));
    out->schema = ins.schema;
    out->scan_origin.reset();
    return Status::kSuccess;
  }
  if (kind == HighOp::kOrder) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    ASSIGN_OR_RETURN(vector<KeySpec>, keys,
                     ToSortKeySpecs(ins.OrderKeys(), output_slots));
    auto sink =
        MakeState<OocSortSink>(graph, std::move(keys), out->schema, nullopt,
                               ins.Ordering()->offset, ins.label);
    return HighLowering::BreakWithSink(graph, out, std::move(sink), ins.label,
                                       out->schema, false, ins.Completion(id));
  }
  if (kind == HighOp::kTopN) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    ASSIGN_OR_RETURN(vector<KeySpec>, keys,
                     ToSortKeySpecs(ins.OrderKeys(), output_slots));
    const auto& top = *ins.TopN();
    const string label = !ins.label.empty()
                             ? ins.label
                             : (top.with_ties ? "TopNWithTies" : "TopN");
    auto* scan = Dyn<ParallelTableScanSource>(out->source.get());
    if (scan != nullptr && AreOperatorsRescannable(out->operators)) {
      ConfigureState(
          *graph,
          std::static_pointer_cast<ParallelTableScanSource>(out->source),
          [](auto& s) { s.SetCapturePositions(false); });
    }
    std::shared_ptr<SharedTopKFence> top_k_fence;
    slot_t lead_slot = 0;
    ValueType lead_type = ValueType::kNull;
    const size_t schema_cols = out->schema.ColumnCount();
    if (!graph->state_plan && out->operators.empty() && scan != nullptr &&
        !scan->HasRowFilter() && top.limit > 0 &&
        top.offset <= std::numeric_limits<size_t>::max() - top.limit &&
        !keys.empty() && schema_cols > 0 &&
        schema_cols <= std::numeric_limits<slot_t>::max()) {
      std::vector<OocSortKey> fence_keys;
      fence_keys.reserve(keys.size() + 1);
      bool all_direct = true;
      for (const KeySpec& key : keys) {
        std::optional<size_t> resolved = key.column_slot;
        if (!resolved.has_value() && key.expression &&
            key.expression->Type() == TypeTag::kColumnValue) {
          if (const int off = out->schema.Offset(
                  key.expression->AsColumnValue().GetColumnName());
              off >= 0) {
            resolved = static_cast<size_t>(off);
          }
        }
        if (!resolved.has_value() || *resolved >= schema_cols ||
            *resolved > std::numeric_limits<slot_t>::max()) {
          all_direct = false;
          break;
        }
        fence_keys.push_back({.column_index = static_cast<slot_t>(*resolved),
                              .ascending = key.ascending,
                              .nulls_first = key.nulls_first,
                              .collation = key.collation});
      }
      if (all_direct) {
        lead_slot = fence_keys.front().column_index;
        const Column& lead_col = out->schema.GetColumn(lead_slot);
        lead_type = lead_col.Type();
        if (!lead_col.IsUnsigned() &&
            keys.front().collation == Collation::kNone &&
            (lead_type == ValueType::kInt64 || lead_type == ValueType::kDate ||
             lead_type == ValueType::kTime)) {
          fence_keys.push_back(
              {.column_index = static_cast<slot_t>(schema_cols),
               .nulls_first = false});
          top_k_fence = std::make_shared<SharedTopKFence>(
              std::move(fence_keys), keys.size(), top.limit + top.offset,
              top.with_ties);
        }
      }
    }
    auto sink =
        MakeState<OocSortSink>(graph, std::move(keys), out->schema, top.limit,
                               top.offset, label, top.with_ties);
    if (top_k_fence != nullptr) {
      sink->SetSharedTopKFence(top_k_fence);
      const auto& lead = ins.OrderKeys().front();
      scan->SetTopKFence(top_k_fence, lead_slot, lead.ascending,
                         lead.nulls_first.value_or(lead.ascending), lead_type);
    } else if (out->operators.empty() && out->source != nullptr &&
               !ins.inputs.empty() && !top.with_ties &&
               top.offset <= std::numeric_limits<size_t>::max() - top.limit &&
               top.limit + top.offset <= 16384 && !sink->Keys().empty()) {
      const size_t prod_id = ins.inputs.front().producer;
      auto* deferred = Dyn<DeferredPipelineSource>(out->source.get());
      if (deferred != nullptr && deferred->UpstreamStageId().has_value() &&
          prod_id < code.size() && !code[prod_id].shared_cte) {
        size_t prod_users = (high.Output().producer == prod_id) ? 1 : 0;
        for (const auto& op : code) {
          for (const auto& edge : op.inputs) {
            if (edge.producer == prod_id) ++prod_users;
          }
        }
        const size_t up_stage = *deferred->UpstreamStageId();
        if (prod_users == 1 && up_stage < graph->stages.size()) {
          auto binding =
              std::static_pointer_cast<DeferredPipelineSource>(out->source);
          PendingDirectTopN pending{
              .up_stage = up_stage,
              .sink = sink,
              .binding = std::move(binding),
              .state_producer = CurrentStateProducer(graph),
          };
          bool ready = false;
          if (Dyn<OocGroupAggSink>(graph->stages[up_stage].sink.get()) !=
              nullptr) {
            ready = true;
          } else if (auto* dist = Dyn<OocDistinctSink>(
                         graph->stages[up_stage].sink.get());
                     dist != nullptr && dist->UsingGroupAgg()) {
            pending.distinct_hint_keys.reserve(sink->Keys().size());
            bool all_direct = true;
            for (const KeySpec& k : sink->Keys()) {
              std::optional<size_t> slot = k.column_slot;
              if (!slot.has_value() && k.expression &&
                  k.expression->Type() == TypeTag::kColumnValue) {
                if (const int off = out->schema.Offset(
                        k.expression->AsColumnValue().GetColumnName());
                    off >= 0) {
                  slot = static_cast<size_t>(off);
                }
              }
              if (!slot.has_value() || *slot >= out->schema.ColumnCount()) {
                all_direct = false;
                break;
              }
              pending.distinct_hint_keys.push_back(
                  {.agg_output_slot = *slot,
                   .ascending = k.ascending,
                   .nulls_first = k.nulls_first.value_or(k.ascending),
                   .collation = k.collation});
            }
            if (all_direct) {
              pending.distinct_keep = top.limit + top.offset;
              pending.is_distinct = true;
              ready = true;
            }
          }
          if (ready) {
            if (lower.direct_topn != nullptr) {
              lower.direct_topn->push_back(std::move(pending));
            } else {
              WireDirectTopNConsumer(graph, pending);
            }
          }
        }
      }
    }
    return HighLowering::BreakWithSink(graph, out, std::move(sink), label,
                                       out->schema, false, ins.Completion(id));
  }
  if (kind == HighOp::kDistinct) {
    RETURN_IF_FAIL(lower.Input(out));
    const auto& distinct = *ins.Distinct();
    const string label =
        distinct.KeySlots().empty() ? "Distinct" : "DistinctOn";
    const Schema distinct_in_schema = out->schema;
    const bool distinct_origin_complete = out->scan_origin_complete;
    auto distinct_origin = ProjectGroupKeyScanOrigin(
        lower, id, ins, /*group_key_exprs=*/{}, ins.schema, distinct_in_schema,
        out->scan_origin);
    auto sink =
        MakeState<OocDistinctSink>(graph, out->schema, distinct.KeySlots(),
                                   label, distinct.Readers(), distinct.ordered);
    RETURN_IF_FAIL(HighLowering::BreakWithSink(graph, out, std::move(sink),
                                               label, ins.schema, false,
                                               ins.Completion(id)));
    out->scan_origin = std::move(distinct_origin);
    out->scan_origin_complete =
        out->scan_origin.has_value() && distinct_origin_complete;
    vector<PartitionKeyColumn> in_keys;
    vector<PartitionKeyColumn> out_keys;
    if (!graph->state_plan && lower.chain_stages != nullptr &&
        ins.partition_chain.has_value() && !distinct.ordered &&
        !distinct.KeySlots().empty() &&
        TryBuildIdentityChainKeys(*ins.partition_chain, nullptr,
                                  distinct_in_schema, ins.schema, &in_keys,
                                  &out_keys)) {
      lower.chain_stages->push_back(PendingPartitionChainStage{
          .chain_id = ins.partition_chain->chain_id,
          .stage_index = ins.partition_chain->stage_index,
          .stage_id = graph->stages.size() - 1,
          .input_schema = distinct_in_schema,
          .in_keys = std::move(in_keys),
          .out_keys = std::move(out_keys),
          .working_set_bytes = ins.working_set_bytes,
          .factory = [distinct_in_schema, keys = distinct.KeySlots(), label,
                      readers = distinct.Readers()](PipelineContext*, size_t,
                                                    bool) -> StatusOr<SinkPtr> {
            return SinkPtr(make_shared<OocDistinctSink>(
                distinct_in_schema, keys, label, readers, false));
          },
      });
    }
    return Status::kSuccess;
  }
  if (kind == HighOp::kReduce) {
    const auto reduce = ins.Reduction();
    if (!reduce || !reduce->bindings ||
        reduce->bindings->states.size() != reduce->transitions.size())
      return Err(SC::kInvalidArgument, "unbound reduction");
    const auto& spec = *reduce->spec;
    vector<Expression> agg_owners;
    agg_owners.reserve(reduce->transitions.size());
    for (const auto& transition : reduce->transitions) {
      if (transition.state !=
          LambValue::State(id, reduce->bindings->states[agg_owners.size()]))
        return Err(SC::kInvalidArgument, "invalid transition operand");
      agg_owners.push_back(transition.aggregate);
    }
    const size_t in_prod = ins.inputs.front().producer;
    const auto in_card = high.Cardinality(in_prod);
    const bool singleton_reduce =
        in_card.upper_bound.has_value() && *in_card.upper_bound <= 1 &&
        !ins.shared_cte && ins.regions.empty() &&
        !ins.ContainsParameterSlots() &&
        (in_prod >= high.Instructions().size() ||
         !high.Instructions()[in_prod].Repeat().has_value()) &&
        rg::all_of(agg_owners, [](const Expression& e) {
          return e && e->Type() == TT::kAggregateExp &&
                 !e->AsAggregateExpression().HasInnerGroupBy();
        });
    if (!reduce->finalizers.empty()) {
      vector<NamedExpression> post_proj;
      const size_t gk_count = spec.groups.size();
      const Schema& final_schema = ins.schema;
      vector<Column> raw_cols;
      raw_cols.reserve(gk_count + spec.outputs.size());
      post_proj.reserve(gk_count + spec.outputs.size());
      for (size_t i = 0; i < gk_count && i < final_schema.ColumnCount(); ++i) {
        const Column& col = final_schema.GetColumn(i);
        raw_cols.push_back(col);
        post_proj.emplace_back(col.Name().name, ColumnValueExp(col.Name()));
      }
      for (size_t i = 0; i < agg_owners.size(); ++i) {
        if (agg_owners[i]->AsAggregateExpression().HasInnerGroupBy())
          return Err(SC::kNotImplemented,
                     "Unsupported aggregate expression shape");
        raw_cols.emplace_back("__agg_" + std::to_string(i), ValueType::kNull);
      }
      post_proj.insert(post_proj.end(), reduce->finalizers.begin(),
                       reduce->finalizers.end());
      const auto& rewritten_having = reduce->final_filter;
      const Schema raw_schema(final_schema.Name(), std::move(raw_cols));
      vector<size_t> input_slots;
      RETURN_IF_FAIL(lower.Input(out, &input_slots));
      if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
          ptss != nullptr && AreOperatorsRescannable(out->operators)) {
        ConfigureState(
            *graph,
            std::static_pointer_cast<ParallelTableScanSource>(out->source),
            [](auto& scan) { scan.SetCapturePositions(false); });
      }
      auto group_key_exprs = ExtractGroupKeyExprs(spec.groups);
      const bool group_key_origin_complete = out->scan_origin_complete;
      auto group_key_origin = ProjectGroupKeyScanOrigin(
          lower, id, ins, group_key_exprs, final_schema, out->schema,
          out->scan_origin);
      vector<size_t> unique_group_slots;
      vector<optional<size_t>> unique_agg_slots;
      if (singleton_reduce) {
        if (graph->capture_explain) {
          graph->column_flow += "Rules fired: lamb:R4a=1\n";
        }
        auto sink = MakeState<OocSingletonReduceSink>(
            graph, out->schema, std::move(group_key_exprs),
            std::move(agg_owners), ins.label);
        RETURN_IF_FAIL(HighLowering::BreakWithSink(graph, out, std::move(sink),
                                                   ins.label, raw_schema, false,
                                                   ins.Completion(id)));
      } else if (TryBuildUniqueReduceSlots(
                     ins, code, in_prod, spec, group_key_exprs, agg_owners,
                     out->schema, raw_schema, &unique_group_slots,
                     &unique_agg_slots)) {
        out->operators.push_back(MakeState<UniqueReduceOp>(
            graph, out->schema, raw_schema, std::move(unique_group_slots),
            std::move(agg_owners), std::move(unique_agg_slots), ins.label,
            spec.explain));
        out->schema = raw_schema;
        RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, ins, raw_schema));
      } else {
        if (graph->capture_explain && spec.stream_aggregate &&
            !group_key_exprs.empty()) {
          graph->column_flow +=
              "Downgrade: downgrade=StreamAgg:has_finalizers\n";
        }
        const Schema agg_in_schema = out->schema;
        vector<PartitionKeyColumn> in_keys;
        vector<PartitionKeyColumn> out_keys;
        const bool want_chain =
            !graph->state_plan && lower.chain_stages != nullptr &&
            ins.partition_chain.has_value() && !spec.ordered &&
            TryBuildReduceChainKeys(*ins.partition_chain, spec, input_slots,
                                    agg_in_schema, raw_schema,
                                    /*compound=*/true, &in_keys, &out_keys);
        PipelinePartitionChain::SinkFactory chain_factory;
        auto sink = MakeAggSink(
            graph, ins, out->schema, std::move(group_key_exprs),
            std::move(agg_owners), raw_schema, std::move(input_slots), true,
            want_chain ? &chain_factory : nullptr);
        const bool fused = TryWireGroupJoinFuse(graph, *out, spec, sink) ||
                           TryWireSurrogateDim(graph, *out, spec, sink);
        RETURN_IF_FAIL(HighLowering::BreakWithSink(graph, out, std::move(sink),
                                                   ins.label, raw_schema, false,
                                                   ins.Completion(id)));
        RecordOrWireTopKHint(graph, lower.topk_hints, graph->stages.size() - 1,
                             reduce->topk_hint);
        if (want_chain && !fused && chain_factory) {
          lower.chain_stages->push_back(PendingPartitionChainStage{
              .chain_id = ins.partition_chain->chain_id,
              .stage_index = ins.partition_chain->stage_index,
              .stage_id = graph->stages.size() - 1,
              .input_schema = agg_in_schema,
              .in_keys = std::move(in_keys),
              .out_keys = std::move(out_keys),
              .working_set_bytes = ins.working_set_bytes,
              .factory = std::move(chain_factory),
          });
        }
        RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, ins, raw_schema));
      }
      if (rewritten_having) {
        out->operators.push_back(MakeState<FilterOp>(
            graph, std::move(rewritten_having), raw_schema));
      }
      out->operators.push_back(
          MakeState<ProjectOp>(graph, std::move(post_proj), raw_schema));
      out->schema = final_schema;
      out->scan_origin = std::move(group_key_origin);
      out->scan_origin_complete =
          out->scan_origin.has_value() && group_key_origin_complete;
      return Status::kSuccess;
    }
    vector<size_t> input_slots;
    RETURN_IF_FAIL(lower.Input(out, &input_slots));
    if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
        ptss != nullptr && AreOperatorsRescannable(out->operators)) {
      ConfigureState(
          *graph,
          std::static_pointer_cast<ParallelTableScanSource>(out->source),
          [](auto& scan) { scan.SetCapturePositions(false); });
    }
    auto group_key_exprs = ExtractGroupKeyExprs(spec.groups);
    const Schema& agg_schema = ins.schema;
    const bool group_key_origin_complete = out->scan_origin_complete;
    auto group_key_origin =
        ProjectGroupKeyScanOrigin(lower, id, ins, group_key_exprs, agg_schema,
                                  out->schema, out->scan_origin);
    if (singleton_reduce) {
      if (graph->capture_explain) {
        graph->column_flow += "Rules fired: lamb:R4a=1\n";
      }
      auto sink = MakeState<OocSingletonReduceSink>(
          graph, out->schema, std::move(group_key_exprs), std::move(agg_owners),
          ins.label);
      RETURN_IF_FAIL(HighLowering::BreakWithSink(graph, out, std::move(sink),
                                                 ins.label, agg_schema, false,
                                                 ins.Completion(id)));
      if (spec.having) {
        out->operators.push_back(
            MakeState<FilterOp>(graph, spec.having, agg_schema));
      }
      out->schema = agg_schema;
      out->scan_origin = std::move(group_key_origin);
      out->scan_origin_complete =
          out->scan_origin.has_value() && group_key_origin_complete;
      return Status::kSuccess;
    }
    vector<size_t> unique_group_slots;
    vector<optional<size_t>> unique_agg_slots;
    if (TryBuildUniqueReduceSlots(ins, code, in_prod, spec, group_key_exprs,
                                  agg_owners, out->schema, agg_schema,
                                  &unique_group_slots, &unique_agg_slots)) {
      out->operators.push_back(MakeState<UniqueReduceOp>(
          graph, out->schema, agg_schema, std::move(unique_group_slots),
          std::move(agg_owners), std::move(unique_agg_slots), ins.label,
          spec.explain));
      out->schema = agg_schema;
      RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, ins, agg_schema));
      if (spec.having) {
        out->operators.push_back(
            MakeState<FilterOp>(graph, spec.having, agg_schema));
      }
      out->scan_origin = std::move(group_key_origin);
      out->scan_origin_complete =
          out->scan_origin.has_value() && group_key_origin_complete;
      return Status::kSuccess;
    }
    if (spec.groups.empty() && spec.outputs.size() == 1 &&
        out->schema.ColumnCount() == 1 && out->operators.empty()) {
      const auto& ae = spec.outputs[0].expression->AsAggregateExpression();
      if (ae.GetType() == AT::kCount && ae.Distinct() &&
          ResolveColumnExprOffset(out->schema, ae.Child()) == 0) {
        if (auto* ses = Dyn<StreamingExecutorSource>(out->source.get())) {
          if (auto* cov = Dyn<IndexOnlyScan>(ses->Underlying().get());
              cov != nullptr && cov->TryEnableKeyDeduplication()) {
            ses->DisableReset();
            if (graph->runtime_facts &&
                (rpt == nullptr || !rpt->recording_transfer_scan)) {
              graph->runtime_facts->DetachResourceIds(
                  out->source->MutableRuntimeFactCounter());
            }
          }
        }
      }
    }
    if (spec.stream_aggregate && !group_key_exprs.empty() &&
        lowering_admission::CanLowerStreamAgg(agg_owners, out->schema)) {
      RETURN_IF_FAIL(ReturnSource(
          out,
          MakeState<OocStreamGroupAggSource>(
              graph, std::move(out->source), std::move(out->operators),
              out->schema, std::move(group_key_exprs), std::move(agg_owners),
              spec.having, agg_schema, ins.label, spec.explain,
              /*require_ordered_input=*/true),
          agg_schema));
      out->scan_origin = std::move(group_key_origin);
      out->scan_origin_complete =
          out->scan_origin.has_value() && group_key_origin_complete;
      return Status::kSuccess;
    }
    if (graph->capture_explain && spec.stream_aggregate &&
        !group_key_exprs.empty()) {
      graph->column_flow += "Downgrade: downgrade=StreamAgg:unsupported_agg\n";
    }
    const Schema agg_in_schema = out->schema;
    vector<PartitionKeyColumn> in_keys;
    vector<PartitionKeyColumn> out_keys;
    const bool want_chain =
        !graph->state_plan && lower.chain_stages != nullptr &&
        ins.partition_chain.has_value() && !spec.ordered &&
        TryBuildReduceChainKeys(*ins.partition_chain, spec, input_slots,
                                agg_in_schema, agg_schema,
                                /*compound=*/false, &in_keys, &out_keys);
    if (!want_chain && !group_key_exprs.empty() && reduce->key_stages.empty()) {
      bool any_computed_gk = false;
      bool can_preproject = true;
      for (size_t gi = 0; gi < group_key_exprs.size(); ++gi) {
        if (ResolveColumnExprOffset(out->schema, group_key_exprs[gi])
                .has_value()) {
          continue;
        }
        any_computed_gk = true;
        if (gi >= agg_schema.ColumnCount() ||
            ContainsQuery(group_key_exprs[gi]) ||
            ContainsVolatileCall(group_key_exprs[gi])) {
          can_preproject = false;
          break;
        }
      }
      if (any_computed_gk && can_preproject) {
        const size_t base_cols = out->schema.ColumnCount();
        vector<NamedExpression> proj_exprs;
        proj_exprs.reserve(base_cols + group_key_exprs.size());
        vector<Column> proj_cols;
        proj_cols.reserve(base_cols + group_key_exprs.size());
        for (size_t c = 0; c < base_cols; ++c) {
          const Column& col = out->schema.GetColumn(c);
          const ColumnName name = col.Name();
          if (out->schema.Offset(name) != static_cast<int>(c)) {
            can_preproject = false;
            break;
          }
          proj_exprs.emplace_back(name.name, ColumnValueExp(name));
          proj_cols.push_back(col);
        }
        if (can_preproject) {
          vector<Expression> rebound_gks = group_key_exprs;
          for (size_t gi = 0; gi < group_key_exprs.size(); ++gi) {
            if (ResolveColumnExprOffset(out->schema, group_key_exprs[gi])
                    .has_value()) {
              continue;
            }
            const std::string alias = "__gk_pre_" + std::to_string(gi);
            if (out->schema.Offset(ColumnName("", alias)) >= 0) {
              can_preproject = false;
              break;
            }
            proj_exprs.emplace_back(alias, group_key_exprs[gi]);
            Column gcol = agg_schema.GetColumn(gi);
            gcol.Name() = ColumnName("", alias);
            proj_cols.push_back(std::move(gcol));
            rebound_gks[gi] = ColumnValueExp(ColumnName("", alias));
          }
          if (can_preproject) {
            out->operators.push_back(MakeState<ProjectOp>(
                graph, std::move(proj_exprs), out->schema));
            out->schema = Schema(out->schema.Name(), std::move(proj_cols));
            group_key_exprs = std::move(rebound_gks);
          }
        }
      }
    }
    PipelinePartitionChain::SinkFactory chain_factory;
    auto sink =
        MakeAggSink(graph, ins, out->schema, std::move(group_key_exprs),
                    std::move(agg_owners), agg_schema, std::move(input_slots),
                    false, want_chain ? &chain_factory : nullptr);
    const bool fused = TryWireGroupJoinFuse(graph, *out, spec, sink) ||
                       TryWireSurrogateDim(graph, *out, spec, sink);
    const auto label = sink->Describe();
    RETURN_IF_FAIL(HighLowering::BreakWithSink(graph, out, std::move(sink),
                                               label, agg_schema, false,
                                               ins.Completion(id)));
    RecordOrWireTopKHint(graph, lower.topk_hints, graph->stages.size() - 1,
                         reduce->topk_hint);
    if (want_chain && !fused && chain_factory) {
      lower.chain_stages->push_back(PendingPartitionChainStage{
          .chain_id = ins.partition_chain->chain_id,
          .stage_index = ins.partition_chain->stage_index,
          .stage_id = graph->stages.size() - 1,
          .input_schema = agg_in_schema,
          .in_keys = std::move(in_keys),
          .out_keys = std::move(out_keys),
          .working_set_bytes = ins.working_set_bytes,
          .factory = std::move(chain_factory),
      });
    }
    RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, ins, agg_schema));
    out->schema = agg_schema;
    out->scan_origin = std::move(group_key_origin);
    out->scan_origin_complete =
        out->scan_origin.has_value() && group_key_origin_complete;
    return Status::kSuccess;
  }
  if (kind == HighOp::kJoin) {
    auto record_layout = [&](const vector<size_t>& left_layout,
                             const vector<size_t>& right_layout,
                             const Schema& left, const Schema& right) {
      const size_t lw = left.ColumnCount();
      if (!left_layout.empty() || !right_layout.empty()) {
        const size_t rw = right.ColumnCount();
        const size_t offset = input_schema().ColumnCount();
        for (size_t i = 0; i < lw; ++i)
          output_slots->push_back(left_layout.empty() ? i : left_layout[i]);
        for (size_t i = 0; i < rw; ++i)
          output_slots->push_back(offset +
                                  (right_layout.empty() ? i : right_layout[i]));
      }
    };
    const auto& prod = ins.Join();
    auto emit_hash_join = [&](OocHashJoinSpec spec) -> Status {
      const bool build_left = spec.build_left;
      const bool left_only = prod->OutputsLeftOnly();
      const bool use_semi = spec.semi_reduction && left_only;
      vector<size_t> left_layout, right_layout;
      auto lower_side = [&](bool left, LoweredStream* stream,
                            OocHashJoinSpec& join) -> Status {
        auto& layout = left ? left_layout : right_layout;
        const bool rebind = left_only ? !left : output_slots != nullptr;
        RETURN_IF_FAIL(
            lower.Input(stream, rebind ? &layout : nullptr, left ? 0 : 1));
        if (layout.empty()) return Status::kSuccess;
        auto& keys = left ? join.left_cols : join.right_cols;
        for (auto& key : keys) {
          ASSIGN_OR_RETURN(slot_t, physical, PhysicalSlot(key, &layout));
          key = physical;
        }
        (left ? join.left_schema : join.right_schema) = stream->schema;
        return Status::kSuccess;
      };
      LoweredStream build_stream;
      RETURN_IF_FAIL(lower_side(build_left, &build_stream, spec));
      spec.estimated_build_bytes = EstimateRowSetMemoryBytes(
          build_left ? prod->left_rows : prod->right_rows,
          build_stream.schema.ColumnCount(), 32);
      auto join_ctx = MakeHashState(graph, std::move(spec));
      const LambHashBuild build{id};
      join_ctx->publication = OocHashJoinContext::Publication{build};
      join_ctx->build_source_weak = build_stream.source;
      join_ctx->SetBuildOpsExplain(build_stream.operators);
      const size_t build_stage = graph->stages.size();
      if (!use_semi) {
        // Schedule outer HashBuild before lowering probe_plan so dynamic
        // filters publish before any inner HashBuild scans its leaf.
        ScheduleHashBuild(graph, ins, join_ctx, std::move(build_stream.source),
                          std::move(build_stream.operators), rpt);
      }
      LoweredStream probe_stream;
      RETURN_IF_FAIL(lower_side(!build_left, &probe_stream, join_ctx->spec));
      AttachJoinDynamicFilter(probe_stream, &join_ctx->spec);
      AttachJoinParachuteFilters(
          *graph, build_left ? build_stream : probe_stream,
          build_left ? probe_stream : build_stream, join_ctx->spec);
      if (!use_semi)
        for (const auto& binding : join_ctx->spec.runtime_filter_bindings)
          graph->RequirePublication(build_stage, binding.probe_target.get());
      if (use_semi) {
        const auto& bcols =
            build_left ? join_ctx->spec.left_cols : join_ctx->spec.right_cols;
        if (join_ctx->spec.kind != JK::kNullAwareAnti && bcols.size() == 1 &&
            build_stream.scan_origin.has_value() &&
            !rg::any_of(join_ctx->spec.key_null_safe,
                        [](bool s) { return s; })) {
          const LoweredStream::ScanOrigin& borig = *build_stream.scan_origin;
          const slot_t bslot = bcols[0];
          if (bslot < borig.size() && borig[bslot].size() == 1) {
            const auto& leaf = borig[bslot].front();
            if (leaf.type == VT::kInt64 || leaf.type == VT::kDate ||
                leaf.type == VT::kTime) {
              join_ctx->spec.semi_build_rf_target = leaf.source;
              join_ctx->spec.semi_build_rf_col = leaf.column;
              join_ctx->spec.semi_build_rf_type = leaf.type;
            }
          }
        }
        join_ctx->probe_source_weak = probe_stream.source;
        join_ctx->SetProbeOpsExplain(probe_stream.operators);
        const bool rescan = probe_stream.source != nullptr &&
                            probe_stream.source->CanReset() &&
                            AreOperatorsRescannable(probe_stream.operators);
        join_ctx->semi_probe_rescan = rescan;
        auto semi_sink = MakeState<OocSemiProbeIntakeSink>(graph, join_ctx,
                                                           "SemiProbeIntake");
        PushStage(
            graph, "",
            rescan ? probe_stream.source : std::move(probe_stream.source),
            rescan ? probe_stream.operators : std::move(probe_stream.operators),
            std::move(semi_sink));
        ScheduleHashBuild(graph, ins, join_ctx, std::move(build_stream.source),
                          std::move(build_stream.operators), nullptr);
      }
      if (graph->state_plan)
        graph->state_plan->Add([join_ctx](PipelineSlots& slots) {
          auto context = slots.Get(join_ctx);
          if (!context) return;
          auto& local = context->spec;
          local.runtime_filter_probe_target =
              slots.Get(local.runtime_filter_probe_target);
          local.semi_build_rf_target = slots.Get(local.semi_build_rf_target);
          for (auto& binding : local.runtime_filter_bindings)
            binding.probe_target = slots.Get(binding.probe_target);
        });
      const size_t lw = join_ctx->spec.left_schema.ColumnCount();
      if (!left_only)
        record_layout(left_layout, right_layout, join_ctx->spec.left_schema,
                      join_ctx->spec.right_schema);
      const bool pass_probe = !use_semi || join_ctx->semi_probe_rescan;
      const bool lifted_inner_residual = ins.predicate &&
                                         ins.Join()->kind == JK::kInner &&
                                         !join_ctx->spec.residual_predicate;
      const Schema output_schema =
          output_slots ? SelectSchema(ins.schema, *output_slots) : ins.schema;
      const bool filter_after_probe =
          lifted_inner_residual &&
          !join_ctx->TryBindTupleResidual(ins.predicate, output_schema);
      const auto& jspec = join_ctx->spec;
      optional<LoweredStream::ScanOrigin> next_scan_origin;
      bool next_scan_origin_complete = true;
      if (!use_semi && (ins.Join()->kind == JK::kInner ||
                        (ins.Join()->kind == JK::kSemi && !build_left))) {
        auto merge_side = [&](optional<LoweredStream::ScanOrigin>& side,
                              size_t offset) {
          if (!side) return;
          if (!next_scan_origin)
            next_scan_origin.emplace(output_schema.ColumnCount());
          auto& dest = *next_scan_origin;
          for (size_t i = 0; i < side->size() && offset + i < dest.size(); ++i)
            dest[offset + i] = std::move((*side)[i]);
        };
        merge_side(probe_stream.scan_origin, build_left ? lw : 0);
        bool merged_complete = probe_stream.scan_origin_complete;
        if (ins.Join()->kind == JK::kInner) {
          merge_side(build_stream.scan_origin, build_left ? 0 : lw);
          merged_complete =
              merged_complete && build_stream.scan_origin_complete;
          if (next_scan_origin && jspec.safe_key_guards.empty() &&
              !ins.shared_cte && ins.regions.empty() &&
              (!ins.predicate || SafeToReduceEvaluationCountWithSchema(
                                     ins.predicate, ins.schema))) {
            auto& dest = *next_scan_origin;
            const size_t rw = jspec.right_schema.ColumnCount();
            const size_t nkeys =
                std::min(jspec.left_cols.size(), jspec.right_cols.size());
            auto append_unique = [](auto& target, const auto& src,
                                    size_t src_count, ValueType vt) {
              for (size_t i = 0; i < src_count; ++i) {
                const auto& leaf = src[i];
                if (leaf.type != vt || !leaf.source) continue;
                const bool exists = rg::any_of(target, [&](const auto& cur) {
                  return cur.source == leaf.source && cur.column == leaf.column;
                });
                if (!exists) target.push_back(leaf);
              }
            };
            for (size_t ki = 0; ki < nkeys; ++ki) {
              if (ki < jspec.key_null_safe.size() && jspec.key_null_safe[ki]) {
                continue;
              }
              const slot_t ls = jspec.left_cols[ki];
              const slot_t rs = jspec.right_cols[ki];
              if (ls >= lw || rs >= rw || ls >= dest.size() ||
                  lw + rs >= dest.size()) {
                continue;
              }
              const Column& lcol = jspec.left_schema.GetColumn(ls);
              const Column& rcol = jspec.right_schema.GetColumn(rs);
              const ValueType vt = lcol.Type();
              if (vt != rcol.Type() ||
                  (vt != VT::kInt64 && vt != VT::kDate && vt != VT::kTime) ||
                  lcol.IsUnsigned() || rcol.IsUnsigned() || lcol.IsBool() ||
                  rcol.IsBool() || lcol.IsVector() || rcol.IsVector()) {
                continue;
              }
              const size_t orig_l = dest[ls].size();
              const size_t orig_r = dest[lw + rs].size();
              append_unique(dest[ls], dest[lw + rs], orig_r, vt);
              append_unique(dest[lw + rs], dest[ls], orig_l, vt);
            }
          }
        }
        next_scan_origin_complete =
            next_scan_origin.has_value() && merged_complete;
      }
      SetStreamSource(
          out,
          MakeState<OocAdaptiveHashProbeSource>(
              graph, std::move(join_ctx),
              pass_probe ? std::move(probe_stream.source) : nullptr,
              pass_probe ? std::move(probe_stream.operators) : OpVec{},
              "HashJoin", build.Ready()),
          output_schema);
      if (filter_after_probe) {
        out->operators.push_back(
            MakeState<FilterOp>(graph, ins.predicate, out->schema));
      }
      if (next_scan_origin) {
        out->scan_origin = std::move(next_scan_origin);
        out->scan_origin_complete = next_scan_origin_complete;
      }
      return Status::kSuccess;
    };
    const bool mark_null_aware = MarkColumnIsNullAware(ins);
    bool fallback_mark_cross = false;
    if (ins.HasHashBuild()) {
      OocHashJoinSpec spec =
          BuildEquiHashJoinSpec(ins, input_schema(), input_schema(1),
                                ins.inputs[0].keys, ins.inputs[1].keys);
      if (CanHashMarkNullAware(spec)) {
        return emit_hash_join(std::move(spec));
      }
      fallback_mark_cross = true;
    } else if (ins.inputs.size() == 2 && !prod->lookup.has_value() &&
               (prod->kind == JK::kSingle || prod->kind == JK::kMark) &&
               !prod->left_keys.empty() &&
               prod->left_keys.size() == prod->right_keys.size()) {
      // Lift keyed kMark/kSingle off Cross/BNL forcing by routing right-built
      // to OocHashJoin whenever keys resolve and 3VL mark constraints hold.
      vector<slot_t> lkeys;
      vector<slot_t> rkeys;
      if (ResolveKeyOffsets(input_schema(), prod->left_keys, &lkeys) &&
          ResolveKeyOffsets(input_schema(1), prod->right_keys, &rkeys)) {
        OocHashJoinSpec spec =
            BuildEquiHashJoinSpec(ins, input_schema(), input_schema(1),
                                  std::move(lkeys), std::move(rkeys));
        if (CanHashMarkNullAware(spec)) {
          return emit_hash_join(std::move(spec));
        }
        fallback_mark_cross = true;
      }
    }
    const bool empty_key_cross =
        ins.inputs.size() == 2 && !prod->lookup.has_value() &&
        prod->left_keys.empty() && prod->right_keys.empty();
    const bool keyed_single_or_mark =
        ins.inputs.size() == 2 && !prod->lookup.has_value() &&
        (ins.Join()->kind == JK::kSingle || ins.Join()->kind == JK::kMark) &&
        !prod->left_keys.empty() && !prod->right_keys.empty();
    if (empty_key_cross || keyed_single_or_mark || fallback_mark_cross) {
      vector<size_t> left_layout, right_layout;
      const bool compact = output_slots && empty_key_cross &&
                           (ins.Join()->kind == JK::kInner ||
                            ins.Join()->kind == JK::kLeftOuter ||
                            ins.Join()->kind == JK::kRightOuter ||
                            ins.Join()->kind == JK::kFullOuter);
      LoweredStream left_stream;
      RETURN_IF_FAIL(
          lower.Input(&left_stream, compact ? &left_layout : nullptr));
      const auto join_kind = ins.Join()->kind;
      const bool is_eager_cross =
          join_kind == JK::kRightOuter || join_kind == JK::kFullOuter;
      const size_t right_prod_id = ins.inputs[1].producer;
      auto is_right_subtree_pure = [&](size_t root) -> bool {
        size_t cur = root;
        for (size_t depth = 0; depth < 32 && cur < code.size(); ++depth) {
          const LambOp& raw = code[cur];
          if (raw.shared_cte || !raw.regions.empty()) return false;
          auto inst = frame ? frame->Instantiate(raw) : nullptr;
          const LambOp& node = inst ? *inst : raw;
          if (node.ContainsParameterSlots()) return false;
          switch (node.op) {
            case HighOp::kScan:
            case HighOp::kIndexScan:
            case HighOp::kIndexOnlyScan: {
              const auto& scan = node.Scan();
              const Schema& scan_schema = (scan && scan->table)
                                              ? scan->table->GetSchema()
                                              : node.schema;
              const auto eff = (inst || !(scan_schema == node.schema))
                                   ? node.Evaluation(scan_schema)
                                   : high.Effects(cur);
              return eff.CanDiscard(LambEvaluation::Scope::kRow);
            }
            case HighOp::kAlias:
            case HighOp::kFilter:
            case HighOp::kMap: {
              if (node.inputs.size() != 1) return false;
              const size_t src = node.inputs[0].producer;
              if (src >= code.size()) return false;
              if (!high.Effects(cur, node, code[src].schema)
                       .CanDiscard(LambEvaluation::Scope::kRow)) {
                return false;
              }
              cur = src;
              continue;
            }
            case HighOp::kReduce: {
              if (node.inputs.size() != 1) return false;
              const size_t src = node.inputs[0].producer;
              if (src >= code.size()) return false;
              const auto eff = high.Effects(cur, node, code[src].schema);
              optional<uint64_t> upper;
              if (eff.needs_count_bound) {
                upper = graph->state_plan ? high.Cardinality(src).upper_bound
                                          : InputRowBound(high, src, ctx.txn_);
              }
              if (!eff.CanDiscard(LambEvaluation::Scope::kWholeGroup, upper)) {
                return false;
              }
              cur = src;
              continue;
            }
            default:
              return false;
          }
        }
        return false;
      };
      const bool right_pure = is_right_subtree_pure(right_prod_id);
      LoweredStream right_stream;
      const size_t right_req = LambColumnDemand::Count(ins.inputs[1].required);
      const bool right_narrow = compact && right_req != 0 &&
                                right_req != ins.inputs[1].required.size();
      bool lowered_right_stream_agg = false;
      if (!right_narrow) {
        // A grouped StreamAggregate on the RHS (e.g., constant-filtered
        // scalar subquery `GROUP BY k`) would otherwise embed serial
        // `OocStreamGroupAggSource` inside `OocLazyCrossJoinSource`. Lower it
        // via `OocGroupAggSink` + `BreakWithSink` so its scan runs in parallel
        // (deferring `OnDemand` when `!right_pure` to preserve empty-left
        // error suppression).
        vector<size_t> wrappers;
        size_t cur = right_prod_id;
        while (cur < code.size() && wrappers.size() < 8) {
          const LambOp& raw = code[cur];
          if (raw.shared_cte || !raw.regions.empty() ||
              raw.inputs.size() != 1) {
            break;
          }
          if (raw.op == HighOp::kAlias || raw.op == HighOp::kMap ||
              (raw.op == HighOp::kFilter && !raw.reduced_filter &&
               !raw.predicate_enforced)) {
            wrappers.push_back(cur);
            cur = raw.inputs[0].producer;
            continue;
          }
          break;
        }
        if (cur < code.size()) {
          const size_t agg_id = cur;
          const LambOp& raw_agg = code[agg_id];
          auto agg_inst = frame ? frame->Instantiate(raw_agg) : nullptr;
          const LambOp& agg = agg_inst ? *agg_inst : raw_agg;
          const auto reduce =
              agg.op == HighOp::kReduce ? agg.Reduction() : nullptr;
          const bool agg_eligible =
              reduce && reduce->spec && reduce->bindings &&
              reduce->bindings->states.size() == reduce->transitions.size() &&
              reduce->spec->stream_aggregate && !reduce->spec->groups.empty() &&
              reduce->finalizers.empty() && !raw_agg.shared_cte &&
              raw_agg.regions.empty() && agg.inputs.size() == 1;
          if (agg_eligible && agg.inputs.front().producer < code.size()) {
            const size_t agg_in_id = agg.inputs.front().producer;
            const auto& in_card = high.Cardinality(agg_in_id);
            const bool singleton_reduce =
                in_card.upper_bound.has_value() && *in_card.upper_bound <= 1;
            vector<Expression> agg_owners;
            agg_owners.reserve(reduce->transitions.size());
            bool owners_ok = !singleton_reduce;
            for (const auto& transition : reduce->transitions) {
              if (transition.state !=
                      LambValue::State(
                          agg_id,
                          reduce->bindings->states[agg_owners.size()]) ||
                  !transition.aggregate ||
                  transition.aggregate->Type() != TT::kAggregateExp ||
                  transition.aggregate->AsAggregateExpression()
                      .HasInnerGroupBy()) {
                owners_ok = false;
                break;
              }
              agg_owners.push_back(transition.aggregate);
            }
            if (owners_ok) {
              const auto& spec = *reduce->spec;
              LoweredStream agg_stream;
              vector<size_t> input_slots;
              LowerCtx agg_lower = lower;
              agg_lower.consumer = &agg;
              RETURN_IF_FAIL(agg_lower.Input(&agg_stream, &input_slots));
              auto* ptss =
                  Dyn<ParallelTableScanSource>(agg_stream.source.get());
              if (ptss != nullptr &&
                  AreOperatorsRescannable(agg_stream.operators)) {
                ConfigureState(
                    *graph,
                    std::static_pointer_cast<ParallelTableScanSource>(
                        agg_stream.source),
                    [](auto& scan) { scan.SetCapturePositions(false); });
              }
              auto group_key_exprs = ExtractGroupKeyExprs(spec.groups);
              const Schema& agg_schema = agg.schema;
              vector<size_t> unique_group_slots;
              vector<optional<size_t>> unique_agg_slots;
              if (TryBuildUniqueReduceSlots(
                      agg, code, agg_in_id, spec, group_key_exprs, agg_owners,
                      agg_stream.schema, agg_schema, &unique_group_slots,
                      &unique_agg_slots)) {
                agg_stream.operators.push_back(MakeState<UniqueReduceOp>(
                    graph, agg_stream.schema, agg_schema,
                    std::move(unique_group_slots), std::move(agg_owners),
                    std::move(unique_agg_slots), agg.label, spec.explain));
                agg_stream.schema = agg_schema;
                RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, &agg_stream,
                                                          agg, agg_schema));
                if (spec.having) {
                  agg_stream.operators.push_back(
                      MakeState<FilterOp>(graph, spec.having, agg_schema));
                }
              } else {
                const bool can_stream = lowering_admission::CanLowerStreamAgg(
                    agg_owners, agg_stream.schema);
                const auto src_est =
                    agg_stream.source ? agg_stream.source->EstimatedRowCount()
                                      : nullopt;
                optional<uint64_t> tlcs_rows;
                if (ptss != nullptr && ptss->TablePtr() != nullptr) {
                  if (const auto tlcs = ptss->TablePtr()->GetBackingTlcsStore();
                      tlcs != nullptr) {
                    tlcs_rows = tlcs->TotalRows();
                  }
                }
                const uint64_t eff_rows = std::max<uint64_t>(
                    {src_est.value_or(0), tlcs_rows.value_or(0),
                     in_card.rows.value_or(0),
                     in_card.access_rows.value_or(0)});
                const bool has_bound =
                    src_est.has_value() || tlcs_rows.has_value() ||
                    in_card.rows.has_value() || in_card.access_rows.has_value();
                const bool known_small =
                    (src_est.has_value() || tlcs_rows.has_value()) &&
                    eff_rows <= 1024;
                const bool can_parallel_agg =
                    agg_stream.source != nullptr &&
                    agg_stream.source->SupportsParallelPull() &&
                    rg::all_of(agg_stream.operators,
                               [](const auto& op) {
                                 return op != nullptr && op->IsParallelSafe() &&
                                        !op->MaxInputDemand().has_value();
                               }) &&
                    !known_small;
                bool use_parallel_sink = !can_stream;
                bool defer_agg = false;
                if (can_stream && can_parallel_agg) {
                  if (right_pure || is_eager_cross) {
                    use_parallel_sink = true;
                  } else if (has_bound && eff_rows >= 4096) {
                    const auto& lcard =
                        high.Cardinality(ins.inputs[0].producer);
                    const auto lsrc_est =
                        left_stream.source
                            ? left_stream.source->EstimatedRowCount()
                            : nullopt;
                    const bool left_has_bound =
                        lsrc_est.has_value() || lcard.rows.has_value();
                    const uint64_t left_rows =
                        lsrc_est.value_or(lcard.rows.value_or(0));
                    if (!left_has_bound || eff_rows >= left_rows) {
                      use_parallel_sink = true;
                      defer_agg = true;
                    }
                  }
                }
                if (use_parallel_sink) {
                  const size_t stages_before = graph->stages.size();
                  auto sink = MakeAggSink(graph, agg, agg_stream.schema,
                                          std::move(group_key_exprs),
                                          std::move(agg_owners), agg_schema,
                                          std::move(input_slots));
                  const auto label = sink->Describe();
                  RETURN_IF_FAIL(HighLowering::BreakWithSink(
                      graph, &agg_stream, std::move(sink), label, agg_schema,
                      false, agg.Completion(agg_id)));
                  RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, &agg_stream,
                                                            agg, agg_schema));
                  if (defer_agg) {
                    auto* producer =
                        Dyn<DeferredPipelineSource>(agg_stream.source.get());
                    while (producer && producer->UpstreamStageId() &&
                           *producer->UpstreamStageId() >= stages_before) {
                      auto& writer =
                          graph->stages[*producer->UpstreamStageId()];
                      if (writer.output_binding.get() != producer) break;
                      producer->DeferUntilOpen();
                      producer =
                          Dyn<DeferredPipelineSource>(writer.source.get());
                    }
                  }
                  agg_stream.schema = agg_schema;
                } else {
                  RETURN_IF_FAIL(ReturnSource(
                      &agg_stream,
                      MakeState<OocStreamGroupAggSource>(
                          graph, std::move(agg_stream.source),
                          std::move(agg_stream.operators), agg_stream.schema,
                          std::move(group_key_exprs), std::move(agg_owners),
                          spec.having, agg_schema, agg.label, spec.explain,
                          /*require_ordered_input=*/true),
                      agg_schema));
                }
              }
              if (graph->runtime_facts &&
                  !(rpt != nullptr && rpt->recording_transfer_scan) &&
                  agg.resource_id != 0 && agg_stream.source != nullptr &&
                  agg_stream.operators.empty()) {
                graph->runtime_facts->Attach(
                    agg_stream.source->MutableRuntimeFactCounter(),
                    agg.resource_id);
              }
              for (size_t wi = wrappers.size(); wi > 0; --wi) {
                const size_t wid = wrappers[wi - 1];
                const LambOp& raw_w = code[wid];
                auto w_inst = frame ? frame->Instantiate(raw_w) : nullptr;
                const LambOp& wn = w_inst ? *w_inst : raw_w;
                if (wn.op == HighOp::kAlias) {
                  const auto& rn = wn.Source();
                  if (rn && (!rn->alias.empty() || !rn->name.empty())) {
                    agg_stream.operators.push_back(
                        MakeState<RenameOp>(graph, rn->name, rn->alias));
                  }
                  agg_stream.schema = wn.schema;
                } else if (wn.op == HighOp::kMap) {
                  const Schema& src_schema = agg_stream.schema;
                  agg_stream.operators.push_back(MakeState<ProjectOp>(
                      graph, wn.columns, src_schema,
                      wn.RebindProjection({}, src_schema)));
                  agg_stream.schema = wn.schema;
                } else if (wn.op == HighOp::kFilter && wn.predicate) {
                  agg_stream.operators.push_back(MakeState<FilterOp>(
                      graph, wn.predicate, agg_stream.schema));
                }
              }
              right_stream = std::move(agg_stream);
              lowered_right_stream_agg = true;
            }
          }
        }
      }
      if (!lowered_right_stream_agg) {
        RETURN_IF_FAIL(
            lower.Input(&right_stream, compact ? &right_layout : nullptr, 1));
      }
      record_layout(left_layout, right_layout, left_stream.schema,
                    right_stream.schema);
      const auto output_schema =
          compact ? SelectSchema(ins.schema, *output_slots) : ins.schema;
      Expression residual = ins.predicate;
      if (keyed_single_or_mark || fallback_mark_cross) {
        for (size_t i = 0; i < prod->left_keys.size(); ++i) {
          const bool ns = i < prod->null_safe.size() && prod->null_safe[i];
          Expression eq =
              BinaryExpressionExp(ColumnValueExp(prod->left_keys[i]),
                                  ns ? BO::kIsNotDistinctFrom : BO::kEquals,
                                  ColumnValueExp(prod->right_keys[i]));
          if (mark_null_aware && ns) {
            eq = UnaryExpressionExp(std::move(eq), UnaryOperation::kIsTrue);
          }
          residual =
              residual ? BinaryExpressionExp(eq, BO::kAnd, residual) : eq;
        }
      }
      const bool prefer_bnl =
          prod->nested_loop || residual != nullptr || join_kind != JK::kInner;
      auto cross_ctx = MakeCrossJoinContext(
          graph, join_kind, left_stream.schema, right_stream.schema,
          output_schema, std::move(residual), prefer_bnl, right_stream.source,
          right_stream.operators, mark_null_aware);
      const bool right_already_staged =
          Dyn<const DeferredPipelineSource>(right_stream.source.get()) !=
              nullptr ||
          Dyn<const RowVectorSource>(right_stream.source.get()) != nullptr ||
          Dyn<const EmptyPipelineSource>(right_stream.source.get()) != nullptr;
      const auto right_src_est = right_stream.source
                                     ? right_stream.source->EstimatedRowCount()
                                     : nullopt;
      const bool right_parallel_heavy =
          !right_already_staged && right_stream.source != nullptr &&
          right_stream.source->SupportsParallelPull() &&
          rg::all_of(right_stream.operators,
                     [](const auto& op) {
                       return op != nullptr && op->IsParallelSafe() &&
                              !op->MaxInputDemand().has_value();
                     }) &&
          (!right_src_est.has_value() || *right_src_est > 1024);
      const auto& right_card = high.Cardinality(right_prod_id);
      const bool materialize_bounded_right =
          empty_key_cross && join_kind != JK::kMark &&
          join_kind != JK::kNullAwareAnti && right_parallel_heavy &&
          right_card.upper_bound.has_value() && *right_card.upper_bound <= 16 &&
          right_pure;
      if (is_eager_cross || materialize_bounded_right) {
        auto build_sink = MakeState<OocCrossJoinBuildSink>(graph, cross_ctx);
        PushStage(graph, "", std::move(right_stream.source),
                  std::move(right_stream.operators), std::move(build_sink));
        SetStreamSource(out,
                        MakeState<OocCrossJoinProbeSource>(
                            graph, std::move(cross_ctx),
                            ToInputStream(std::move(left_stream))),
                        output_schema);
      } else {
        SetStreamSource(out,
                        MakeState<OocLazyCrossJoinSource>(
                            graph, std::move(cross_ctx),
                            ToInputStream(std::move(left_stream)),
                            ToInputStream(std::move(right_stream))),
                        output_schema);
      }
      return Status::kSuccess;
    }
    if (prod->table != nullptr) {
      vector<slot_t> lkeys;
      vector<slot_t> rkeys;
      const bool ok_keys =
          ResolveKeyOffsets(input_schema(), ins.Join()->left_keys, &lkeys) &&
          ResolveKeyOffsets(prod->table->GetSchema(), ins.Join()->right_keys,
                            &rkeys);
      const bool any_ns = rg::any_of(prod->null_safe, [](bool s) { return s; });
      auto append_lookup_range_residual =
          [](Expression base, const optional<LookupSeek>& lookup,
             const Schema& lschema,
             const Schema& rschema) -> StatusOr<Expression> {
        if (!lookup.has_value() || !lookup->range_position.has_value()) {
          return base;
        }
        const size_t pos = *lookup->range_position;
        if (pos >= lookup->left_columns.size() ||
            pos >= lookup->right_columns.size()) {
          return Status::kInvalidArgument;
        }
        const auto resolve_name =
            [](const Schema& sc, const ColumnName& cn) -> optional<ColumnName> {
          if (const auto off = ResolveColumnOffset(sc, cn)) {
            return sc.GetColumn(*off).Name();
          }
          if (!cn.schema.empty()) {
            if (const auto off =
                    ResolveColumnOffset(sc, ColumnName("", cn.name))) {
              return sc.GetColumn(*off).Name();
            }
          }
          return nullopt;
        };
        const auto rcol = resolve_name(rschema, lookup->right_columns[pos]);
        const auto lcol = resolve_name(lschema, lookup->left_columns[pos]);
        if (!rcol.has_value() || !lcol.has_value()) {
          return Status::kInvalidArgument;
        }
        auto add = [&](const Expression& pred) {
          base = base ? BinaryExpressionExp(base, BO::kAnd, pred) : pred;
        };
        add(BinaryExpressionExp(ColumnValueExp(*rcol), lookup->range_operation,
                                ColumnValueExp(*lcol)));
        if (lookup->second_range_left_column.has_value() &&
            lookup->second_range_operation.has_value()) {
          const auto lcol2 =
              resolve_name(lschema, *lookup->second_range_left_column);
          if (!lcol2.has_value()) {
            return Status::kInvalidArgument;
          }
          add(BinaryExpressionExp(ColumnValueExp(*rcol),
                                  *lookup->second_range_operation,
                                  ColumnValueExp(*lcol2)));
        }
        return base;
      };
      ASSIGN_OR_RETURN(Expression, fallback_residual,
                       append_lookup_range_residual(ins.predicate, prod->lookup,
                                                    input_schema(),
                                                    prod->table->GetSchema()));
      if (prod->index != nullptr && ok_keys && !any_ns &&
          !ctx.txn_.IndexKeysMayBeStale(prod->index->Root()) &&
          prod->lookup.has_value()) {
        const LookupSeek seek = *prod->lookup;
        vector<slot_t> probe_left;
        vector<slot_t> probe_right;
        if (ResolveKeyOffsets(input_schema(), seek.left_columns, &probe_left) &&
            ResolveKeyOffsets(prod->table->GetSchema(), seek.right_columns,
                              &probe_right)) {
          LoweredStream left_stream;
          RETURN_IF_FAIL(lower.Input(&left_stream));
          optional<slot_t> second_range_col;
          if (seek.second_range_left_column.has_value()) {
            if (const auto off = ResolveColumnOffset(
                    input_schema(), *seek.second_range_left_column)) {
              second_range_col = static_cast<slot_t>(*off);
            } else {
              return Status::kInvalidArgument;
            }
          }
          const Table* rtbl = prod->table;
          const Index* ridx = prod->index;
          string header =
              "LookupJoin: right=" + string(rtbl->GetSchema().Name());
          if (!ridx->sc_.name_.empty()) {
            header += " index=" + ridx->sc_.name_;
          }
          if (ins.Join()->kind == JK::kLeftOuter) {
            header += " kind=LEFT";
          } else if (ins.Join()->kind == JK::kSemi) {
            header += " kind=SEMI";
          } else if (ins.Join()->kind == JK::kAnti) {
            header += " kind=ANTI";
          }
          auto lsrc = std::move(left_stream.source);
          auto lops = std::move(left_stream.operators);
          auto explain_lsrc = lsrc;
          auto explain_lops = lops;
          return ReturnSource(
              out,
              BuildState(
                  graph,
                  [lkeys = std::move(lkeys), rkeys = std::move(rkeys),
                   kind = ins.Join()->kind, key_null_safe = prod->null_safe,
                   left_schema = input_schema(),
                   probe_left = std::move(probe_left), rtbl, ridx,
                   probe_right = std::move(probe_right), seek, second_range_col,
                   lookup_residual = ins.predicate, header = std::move(header),
                   explain_lsrc = std::move(explain_lsrc),
                   explain_lops = std::move(explain_lops)](
                      SrcPtr lsrc, OpVec lops, Expression residual) -> SrcPtr {
                    auto dhj =
                        TryWireDhj(lsrc, lops, kind, lookup_residual, residual,
                                   left_schema, rtbl->GetSchema(), probe_left,
                                   lkeys, second_range_col);
                    const bool use_dhj = dhj.has_value();
                    SrcPtr eff_lsrc = use_dhj ? dhj->upstream_src : lsrc;
                    const Schema eff_left_schema =
                        use_dhj ? dhj->eff_left_schema : left_schema;
                    const vector<slot_t>& eff_probe_left =
                        use_dhj ? dhj->probe_left : probe_left;
                    const vector<slot_t>& eff_lkeys =
                        use_dhj ? dhj->lkeys : lkeys;
                    const optional<slot_t> eff_second_range_col =
                        use_dhj ? dhj->second_range_col : second_range_col;
                    auto explain =
                        use_dhj ? MakeWrappedExplain(header, eff_lsrc, lops)
                                : MakeWrappedExplain(header, explain_lsrc,
                                                     explain_lops);
                    const bool preserve_left_order =
                        !use_dhj &&
                        (kind == JK::kInner || kind == JK::kLeftOuter ||
                         kind == JK::kSemi || kind == JK::kAnti);
                    SrcPtr lookup_src = make_shared<LazyAdaptedPipelineSource>(
                        [lkeys = eff_lkeys, rkeys, kind, key_null_safe,
                         eff_left_schema, probe_left = eff_probe_left, rtbl,
                         ridx, probe_right, seek,
                         second_range_col = eff_second_range_col,
                         lookup_residual, lsrc = eff_lsrc, lops, residual,
                         preserve_left_order](
                            PipelineContext* pctx) -> StatusOr<Executor> {
                          auto guard = pctx->txn->txn_.AcquireIndexReadGuard(
                              ridx->Root());
                          if (!guard.HoldsLock() ||
                              pctx->txn->txn_.IndexKeysMayBeStale(
                                  ridx->Root())) {
                            guard = {};
                            auto join_ctx = make_shared<OocHashJoinContext>(
                                BuildRightTableHashSpec(
                                    lkeys, rkeys, eff_left_schema,
                                    rtbl->GetSchema(), kind, key_null_safe,
                                    residual, preserve_left_order));
                            auto build_sink = make_shared<OocHashBuildSink>(
                                join_ctx, "HashBuild");
                            RETURN_IF_FAIL(build_sink->Init(pctx, 1));
                            FullScan full_right(pctx->txn->txn_, *rtbl);
                            DataChunk chunk(rtbl->GetSchema(),
                                            kDefaultVectorSize);
                            TileArena wire_arena = MakePipelineWireArena();
                            TileView tile;
                            while (full_right.NextBatch(
                                       &chunk, kDefaultVectorSize) > 0) {
                              wire_arena.Reset();
                              RETURN_IF_FAIL(TileViewFromDataChunk(
                                  chunk, wire_arena, &tile));
                              RETURN_IF_FAIL(
                                  build_sink->ConsumeTile(pctx, 0, tile));
                              tile.Reset();
                              chunk.Reset();
                            }
                            RETURN_IF_FAIL(full_right.GetStatus());
                            RETURN_IF_FAIL(
                                build_sink->Finalize(pctx).GetStatus());
                            return MakeStreamExec(
                                pctx,
                                make_shared<OocAdaptiveHashProbeSource>(
                                    std::move(join_ctx), lsrc, lops,
                                    "HashJoin"),
                                OpVec{}, "LookupHashFallback");
                          }
                          return Executor(make_shared<LookupJoin>(
                              pctx->txn->txn_,
                              MakeStreamExec(pctx, lsrc, lops, "PipelineLeft"),
                              probe_left, *rtbl, *ridx, probe_right,
                              seek.range_position, seek.range_operation,
                              second_range_col, seek.second_range_operation,
                              std::move(guard), kind, lookup_residual,
                              lookup_residual
                                  ? eff_left_schema + rtbl->GetSchema()
                                  : Schema()));
                        },
                        "LookupJoin", explain);
                    if (use_dhj) {
                      if (dhj->existing_expand != nullptr) {
                        dhj->existing_expand->ReplaceUpstream(
                            std::move(lookup_src),
                            dhj->existing_expand->LookupSchema() +
                                rtbl->GetSchema());
                        return dhj->existing_expand;
                      }
                      return make_shared<OocDhjExpandSource>(
                          std::move(dhj->state), std::move(lookup_src),
                          std::move(dhj->dhj_probe_schema),
                          std::move(dhj->dhj_build_schema), rtbl->GetSchema(),
                          "DhjExpand", std::move(dhj->inner_output_slots));
                    }
                    return lookup_src;
                  },
                  std::move(lsrc), std::move(lops), fallback_residual),
              ins.schema);
        }
      }
      if (ok_keys && !lkeys.empty()) {
        const bool preserve_left_order =
            prod->index != nullptr && prod->lookup.has_value() &&
            !prod->nested_loop && !any_ns &&
            (ins.Join()->kind == JK::kInner ||
             ins.Join()->kind == JK::kLeftOuter ||
             ins.Join()->kind == JK::kSemi || ins.Join()->kind == JK::kAnti);
        OocHashJoinSpec spec = BuildRightTableHashSpec(
            lkeys, rkeys, input_schema(), prod->table->GetSchema(),
            ins.Join()->kind, prod->null_safe, fallback_residual,
            preserve_left_order);
        spec.estimated_probe_rows = std::max<size_t>(1, prod->left_rows);
        LoweredStream probe_stream;
        RETURN_IF_FAIL(lower.Input(&probe_stream));
        auto join_ctx = MakeHashState(graph, std::move(spec));
        ScheduleHashBuild(
            graph, ins, join_ctx,
            ScanState(graph, ctx, "FullScan",
                      [table = prod->table](TransactionContext& tx) {
                        return make_shared<FullScan>(tx.txn_, *table);
                      }),
            {}, nullptr);
        return ReturnSource(
            out,
            MakeState<OocAdaptiveHashProbeSource>(
                graph, std::move(join_ctx), std::move(probe_stream.source),
                std::move(probe_stream.operators), "HashJoin"),
            ins.schema);
      }
      return Err(SC::kInvalidArgument, "Unresolved join right-table join keys");
    }
    return Err(SC::kInvalidArgument, "Unsupported join join shape");
  }
  if (kind == HighOp::kWindow) {
    const auto& window = *ins.Window();
    vector<size_t> window_chain;
    window_chain.push_back(id);
    if (frame == nullptr && !ins.shared_cte &&
        !ins.partition_chain.has_value() && ins.regions.empty() &&
        ins.inputs.size() == 1 && ins.inputs[0].result == 0 &&
        !window.ranking_limit.has_value() && !window.partition_ordered &&
        window.spec != nullptr) {
      auto is_single_use_in_program =
          [&](size_t target, size_t expected_user) noexcept -> bool {
        if (target >= code.size() || target == expected_user ||
            target == high.Output().producer) {
          return false;
        }
        size_t uses = 0;
        for (size_t ui = 0; ui < code.size(); ++ui) {
          const LambOp& u = code[ui];
          for (const auto& edge : u.inputs) {
            if (edge.producer == target) {
              if (ui != expected_user || edge.result != 0 || ++uses > 1) {
                return false;
              }
            }
          }
          for (const auto& reg : u.regions) {
            if (reg.caller == target || reg.root == target) {
              return false;
            }
          }
        }
        return uses == 1;
      };
      // Fuse adjacent single-use independent kWindow stages into one
      // OocWindowSink (preserving W1 -> W2 output order) so distinct-partition
      // sibling windows avoid redundant tuple-materialization passes and can
      // share compatible sorts in OocWindowSink::TryFinalizeTupleWindow.
      size_t cur_id = id;
      while (true) {
        const LambOp& cur = code[cur_id];
        if (cur.inputs.size() != 1 || cur.inputs[0].result != 0) break;
        const size_t prev_id = cur.inputs[0].producer;
        if (!is_single_use_in_program(prev_id, cur_id)) break;
        const LambOp& prev = code[prev_id];
        if (prev.op != HighOp::kWindow || prev.shared_cte ||
            prev.partition_chain.has_value() || !prev.regions.empty() ||
            prev.inputs.size() != 1 || prev.inputs[0].result != 0 ||
            prev.inputs[0].producer >= code.size()) {
          break;
        }
        const auto* pw = prev.Window();
        if (pw == nullptr || pw->spec == nullptr ||
            pw->ranking_limit.has_value() || pw->partition_ordered ||
            pw->ordered != window.ordered ||
            pw->spec->spill_capable != window.spec->spill_capable ||
            pw->spec->budget != window.spec->budget) {
          break;
        }
        const Schema& base_schema = code[prev.inputs[0].producer].schema;
        const size_t base_cols = base_schema.ColumnCount();
        if (prev.schema.ColumnCount() != base_cols + pw->spec->outputs.size() ||
            cur.schema.ColumnCount() !=
                prev.schema.ColumnCount() +
                    cur.Window()->spec->outputs.size()) {
          break;
        }
        bool prefix_matches = true;
        for (size_t c = 0; c < base_cols; ++c) {
          const Column& pc = prev.schema.GetColumn(c);
          const Column& bc = base_schema.GetColumn(c);
          if (pc.Name() != bc.Name() || pc.Type() != bc.Type() ||
              pc.IsUnsigned() != bc.IsUnsigned() ||
              pc.GetCollation() != bc.GetCollation() ||
              pc.IsBool() != bc.IsBool()) {
            prefix_matches = false;
            break;
          }
        }
        if (!prefix_matches) break;
        const auto& prev_req = prev.inputs[0].required;
        const size_t prev_req_cnt = LambColumnDemand::Count(prev_req);
        const bool prev_narrow = output_slots != nullptr && prev_req_cnt > 0 &&
                                 prev_req_cnt != prev_req.size();
        // Every window call above `prev` must resolve solely to the exact same
        // slot in `base_schema` (never `prev`'s added window outputs or a
        // shadowed column name), with no nested subqueries.
        bool all_independent = true;
        for (size_t wi_id : window_chain) {
          for (const NamedExpression& ne :
               code[wi_id].Window()->spec->outputs) {
            if (ne.expression == nullptr ||
                ne.expression->Type() != TypeTag::kWindowFunctionExp ||
                ContainsQuery(ne.expression)) {
              all_independent = false;
              break;
            }
            for (const ColumnName& col : ne.expression->TouchedColumns()) {
              const int base_off = base_schema.Offset(col);
              const int prev_off = prev.schema.Offset(col);
              if (base_off < 0 || static_cast<size_t>(base_off) >= base_cols ||
                  prev_off != base_off ||
                  (prev_narrow &&
                   (static_cast<size_t>(base_off) >= prev_req.size() ||
                    prev_req[static_cast<size_t>(base_off)] == 0))) {
                all_independent = false;
                break;
              }
            }
            if (!all_independent) break;
          }
          if (!all_independent) break;
        }
        if (!all_independent) break;
        bool prev_clean = true;
        for (const NamedExpression& ne : pw->spec->outputs) {
          if (ne.expression == nullptr ||
              ne.expression->Type() != TypeTag::kWindowFunctionExp ||
              ContainsQuery(ne.expression)) {
            prev_clean = false;
            break;
          }
        }
        if (!prev_clean) break;
        window_chain.push_back(prev_id);
        cur_id = prev_id;
      }
      rg::reverse(window_chain);
    }
    const size_t base_win_id = window_chain.front();
    const size_t base_in_cols =
        code[code[base_win_id].inputs[0].producer].schema.ColumnCount();
    if (window_chain.size() == 1) {
      RETURN_IF_FAIL(lower.Input(out, output_slots));
    } else {
      LowerCtx base_lower = lower;
      base_lower.consumer = &code[base_win_id];
      RETURN_IF_FAIL(base_lower.Input(out, output_slots));
    }
    const optional<vector<size_t>> in_layout =
        (output_slots && !output_slots->empty())
            ? optional<vector<size_t>>(*output_slots)
            : nullopt;
    const Schema window_in_schema = out->schema;
    if (output_slots && !output_slots->empty()) {
      for (size_t i = base_in_cols; i < ins.schema.ColumnCount(); ++i)
        output_slots->push_back(i);
    }
    const auto window_schema =
        output_slots ? SelectSchema(ins.schema, *output_slots) : ins.schema;
    vector<NamedExpression> combined_outputs;
    if (window_chain.size() > 1) {
      size_t total_outs = 0;
      for (size_t wi_id : window_chain) {
        total_outs += code[wi_id].Window()->spec->outputs.size();
      }
      combined_outputs.reserve(total_outs);
      for (size_t wi_id : window_chain) {
        const auto& w_outs = code[wi_id].Window()->spec->outputs;
        combined_outputs.insert(combined_outputs.end(), w_outs.begin(),
                                w_outs.end());
      }
    }
    auto sink = MakeState<OocWindowSink>(
        graph, out->schema, window_schema,
        window_chain.size() == 1 ? window.spec->outputs
                                 : std::move(combined_outputs),
        window.ordered, window.spec->spill_capable, window.spec->budget,
        window.partition_ordered);
    if (window.ranking_limit) {
      ConfigureState(*graph, sink,
                     [hint = *window.ranking_limit](OocWindowSink& state) {
                       (void)state.TryEnableRankingLimit(hint.slot, hint.limit);
                     });
    }
    RETURN_IF_FAIL(HighLowering::BreakWithSink(graph, out, std::move(sink),
                                               "Window", window_schema, false,
                                               ins.Completion(id)));
    vector<PartitionKeyColumn> in_keys;
    vector<PartitionKeyColumn> out_keys;
    if (!graph->state_plan && lower.chain_stages != nullptr &&
        ins.partition_chain.has_value() && !window.ordered &&
        TryBuildIdentityChainKeys(
            *ins.partition_chain, in_layout ? &*in_layout : nullptr,
            window_in_schema, window_schema, &in_keys, &out_keys)) {
      lower.chain_stages->push_back(PendingPartitionChainStage{
          .chain_id = ins.partition_chain->chain_id,
          .stage_index = ins.partition_chain->stage_index,
          .stage_id = graph->stages.size() - 1,
          .input_schema = window_in_schema,
          .in_keys = std::move(in_keys),
          .out_keys = std::move(out_keys),
          .working_set_bytes = ins.working_set_bytes,
          .factory = [window_in_schema, window_schema, spec = window.spec,
                      partition_ordered = window.partition_ordered,
                      ranking_limit = window.ranking_limit](
                         PipelineContext*, size_t, bool) -> StatusOr<SinkPtr> {
            auto s = make_shared<OocWindowSink>(
                window_in_schema, window_schema, spec->outputs, false,
                spec->spill_capable, spec->budget, partition_ordered);
            if (ranking_limit) {
              (void)s->TryEnableRankingLimit(ranking_limit->slot,
                                             ranking_limit->limit);
            }
            return SinkPtr(std::move(s));
          },
      });
    }
    return Status::kSuccess;
  }
  if (kind == HighOp::kIncrementalSort) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    ASSIGN_OR_RETURN(vector<KeySpec>, keys,
                     ToSortKeySpecs(ins.OrderKeys(), output_slots));
    ASSIGN_OR_RETURN(vector<KeySpec>, suffix,
                     ToSortKeySpecs(ins.SuffixKeys(), output_slots));
    return ReturnSource(
        out,
        MakeState<IncrementalSortSource>(graph, std::move(out->source),
                                         std::move(out->operators), out->schema,
                                         std::move(keys), std::move(suffix)),
        out->schema);
  }
  if (kind == HighOp::kSet) {
    ASSIGN_OR_RETURN(vector<KeySpec>, keys, ToSortKeySpecs(ins.OrderKeys()));
    const auto& children = ins.inputs;
    if (children.empty()) {
      return ReturnSource(
          out,
          MakeState<RowVectorSource>(graph, vector<Row>{}, "SetOperationEmpty"),
          ins.schema);
    }
    if (ins.Set()->operation == SetOperationKind::kUnionAll) {
      optional<LoweredStream::ScanOrigin> origin;
      bool origin_complete = (children.size() == 1);
      vector<InStream> streams;
      streams.reserve(children.size());
      for (size_t i = 0; i < children.size(); ++i) {
        LoweredStream cs;
        vector<size_t> child_layout;
        RETURN_IF_FAIL(
            lower.Input(&cs, output_slots ? &child_layout : nullptr, i));
        if (output_slots) {
          if (i == 0)
            *output_slots = std::move(child_layout);
          else if (*output_slots != child_layout)
            return Err(SC::kInvalidArgument,
                       "HighIR inconsistent UNION ALL layout");
        }
        // Concatenation opens inputs in order. Keep single-consumer
        // barriers dormant until the reader actually opens this input.
        if (ins.OrderKeys().empty()) {
          auto* producer = Dyn<DeferredPipelineSource>(cs.source.get());
          while (producer && producer->UpstreamStageId()) {
            auto& writer = graph->stages[*producer->UpstreamStageId()];
            if (writer.output_binding.get() != producer) break;
            producer->DeferUntilOpen();
            producer = Dyn<DeferredPipelineSource>(writer.source.get());
          }
        }
        if (ins.OrderKeys().empty() && CanFilterUnionInput(cs)) {
          if (!origin) origin.emplace(cs.schema.ColumnCount());
          if (!cs.scan_origin_complete ||
              origin->size() != cs.scan_origin->size()) {
            origin_complete = false;
          }
          if (origin->size() == cs.scan_origin->size()) {
            for (size_t k = 0; k < origin->size(); ++k) {
              auto& dst = (*origin)[k];
              const auto& refs = (*cs.scan_origin)[k];
              dst.insert(dst.end(), refs.begin(), refs.end());
            }
          }
        } else {
          origin_complete = false;
        }
        InStream stream = ToInputStream(std::move(cs));
        if (ins.OrderKeys().empty()) {
          const size_t ncols = stream.schema.ColumnCount();
          stream.provably_null_cols.assign(ncols, 0);
          const vector<size_t>& layout =
              output_slots ? *output_slots : child_layout;
          for (size_t c = 0; c < ncols; ++c) {
            if (!layout.empty() && c >= layout.size()) {
              continue;
            }
            const size_t logical_slot = layout.empty() ? c : layout[c];
            if (IsProvablyNullHighOutput(code, children[i].producer,
                                         logical_slot)) {
              stream.provably_null_cols[c] = 1;
            }
          }
        }
        streams.push_back(std::move(stream));
      }
      const auto schema =
          output_slots ? SelectSchema(ins.schema, *output_slots) : ins.schema;
      // A set coercion on any column can raise an error before the join.
      // Keep the filter above the set if any branch has a fallible coercion,
      // and never push a filter on a column whose own domain changes.
      if (origin) {
        for (const auto& stream : streams) {
          if (stream.schema.ColumnCount() != schema.ColumnCount() ||
              origin->size() != schema.ColumnCount()) {
            origin.reset();
            break;
          }
          for (size_t c = 0; c < schema.ColumnCount(); ++c) {
            const auto& from = stream.schema.GetColumn(c);
            const auto& to = schema.GetColumn(c);
            if (!SameSetDomain(from, to)) {
              const bool provably_null = from.Type() == VT::kNull &&
                                         c < stream.provably_null_cols.size() &&
                                         stream.provably_null_cols[c] != 0;
              const uint8_t to_scale =
                  to.HasNumericScale() ? to.NumericScale() : 0;
              const bool infallible_widen =
                  (from.Type() == VT::kInt64 && !from.IsBool() &&
                   (to.Type() == VT::kDouble ||
                    (to.Type() == VT::kNumeric &&
                     (to.NumericPrecision() == 0 ||
                      (to.NumericPrecision() >= to_scale &&
                       to.NumericPrecision() - to_scale >= 20))))) ||
                  (from.Type() == VT::kNumeric && to.Type() == VT::kDouble);
              if (!provably_null && !infallible_widen) {
                origin.reset();
                break;
              }
              (*origin)[c].clear();
              continue;
            }
            if (from.GetCollation() != 0) (*origin)[c].clear();
          }
          if (!origin) break;
        }
      }
      SrcPtr src =
          ins.OrderKeys().empty()
              ? std::static_pointer_cast<PipelineSource>(
                    MakeState<OocConcatSource>(graph, std::move(streams),
                                               schema))
              : MakeState<OocMergeAppendSource>(graph, std::move(streams),
                                                std::move(keys), schema);
      SetStreamSource(out, std::move(src), schema);
      out->scan_origin = std::move(origin);
      out->scan_origin_complete =
          out->scan_origin.has_value() && origin_complete;
      return Status::kSuccess;
    }
    if (SortedSetOpLowerable(ins, code)) {
      vector<InStream> streams;
      streams.reserve(children.size());
      for (size_t i = 0; i < children.size(); ++i) {
        LoweredStream cs;
        RETURN_IF_FAIL(lower.Input(&cs, nullptr, i));
        streams.push_back(ToInputStream(std::move(cs)));
      }
      SetStreamSource(
          out,
          MakeState<OocMergeAppendSource>(
              graph, std::move(streams), std::move(keys), ins.schema,
              vector<ValueType>{}, ins.Set()->operation),
          ins.schema);
      return Status::kSuccess;
    }
    vector<Schema> child_schemas;
    child_schemas.reserve(children.size());
    for (const auto& child : children) {
      child_schemas.push_back(code[child.producer].schema);
    }
    auto coord = MakeState<OocSetOpCoordinator>(
        graph, ins.Set()->operation, ins.schema, std::move(child_schemas));
    for (size_t c = 0; c < children.size(); ++c) {
      const bool is_final = c + 1 == children.size();
      LoweredStream cs;
      RETURN_IF_FAIL(lower.Input(&cs, nullptr, c));
      auto sink =
          MakeState<OocSetOpInputSink>(graph, coord, c, is_final, nullptr);
      RETURN_IF_FAIL(HighLowering::BreakWithSink(
          graph, &cs, std::move(sink),
          is_final ? "SetOperation" : "SetOperationInput", ins.schema));
      if (!is_final) {
        coord->RegisterExplainSource(cs.source);
      } else {
        *out = std::move(cs);
      }
    }
    if (!ins.OrderKeys().empty()) {
      auto sort_sink = MakeState<OocSortSink>(graph, std::move(keys),
                                              ins.schema, nullopt, 0, "Sort");
      RETURN_IF_FAIL(HighLowering::BreakWithSink(
          graph, out, std::move(sort_sink), "Sort", ins.schema));
    }
    return Status::kSuccess;
  }
  if (kind == HighOp::kMinMaxIndex) {
    RETURN_IF_FAIL(lower.Input(out));
    return ReturnSource(
        out,
        MakeState<MinMaxIndexSource>(
            graph, std::move(out->source), std::move(out->operators),
            ins.schema, std::get<LambMinMax>(ins.attrs).value_slot),
        ins.schema);
  }
  if (kind == HighOp::kBitmapScan) {
    if (!lowering_admission::CanLowerBitmapScan(
            std::max<size_t>(1, ins.Scan()->ranges.size()),
            ins.Scan()->where)) {
      if (graph->capture_explain) {
        graph->column_flow +=
            "Downgrade: downgrade=BitmapScan:parameter_slot\n";
      }
      SetStreamSource(
          out,
          ScanState(graph, ctx, "FullScan",
                    [table = ins.Scan()->table](TransactionContext& tx) {
                      return make_shared<FullScan>(tx.txn_, *table);
                    }),
          ins.schema);
      if (ins.Scan()->where) {
        out->operators.push_back(MakeState<FilterOp>(
            graph, ins.Scan()->where, (*ins.Scan()->table).GetSchema()));
      }
      return Status::kSuccess;
    }
    vector<OocIndexRange> ranges;
    ranges.reserve(ins.Scan()->ranges.size());
    for (const HighScan::Range& r : ins.Scan()->ranges) {
      ranges.push_back(OocIndexRange{
          .index = r.index, .begin_key = r.begin_key, .end_key = r.end_key});
    }
    return ReturnSource(
        out,
        MakeState<OocBitmapScanSource>(
            graph, &(*ins.Scan()->table), std::move(ranges),
            ins.Scan()->intersect, ins.Scan()->where, ins.schema,
            MakeFullScanFallbackFactory(&(*ins.Scan()->table),
                                        ins.Scan()->where)),
        ins.schema);
  }
  if (kind == HighOp::kMultiIndexCoveringScan) {
    return ReturnSource(
        out,
        BuildState(
            graph,
            [scan = ins.Scan(), schema = ins.schema](Expression where) {
              vector<OocIndexRange> participants;
              bool force_fallback = false;
              const bool has_param = ContainsParameterSlot(where);
              participants.reserve(scan->ranges.size());
              for (const HighScan::Range& r : scan->ranges) {
                if (has_param) {
                  ReboundIndexKeys rebound = ReboundIndexKeysFromPredicate(
                      where, (*scan->table).GetSchema(), *r.index,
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
                  participants.push_back(OocIndexRange{.index = r.index,
                                                       .begin_key = r.begin_key,
                                                       .end_key = r.end_key});
                }
              }
              return make_shared<OocMultiIndexCoveringSource>(
                  &(*scan->table), std::move(participants), where,
                  scan->covered, schema, force_fallback,
                  MakeFullScanFallbackFactory(&(*scan->table), where, schema));
            },
            ins.Scan()->where),
        ins.schema);
  }
  if (kind == HighOp::kMergeJoin) {
    const auto& lcols = ins.inputs[0].keys;
    const auto& rcols = ins.inputs[1].keys;
    LoweredStream lstream;
    RETURN_IF_FAIL(lower.Input(&lstream));
    LoweredStream rstream;
    RETURN_IF_FAIL(lower.Input(&rstream, nullptr, 1));
    return ReturnSource(
        out,
        MakeState<OocMergeJoinSource>(
            graph, ToInputStream(std::move(lstream)),
            ToInputStream(std::move(rstream)), lcols, rcols, ins.Join()->kind,
            input_schema().ColumnCount(), input_schema(1).ColumnCount(),
            ins.predicate,
            ins.predicate ? input_schema() + input_schema(1) : Schema(),
            ins.schema, ins.Join()->ascending, ins.Join()->null_safe),
        ins.schema);
  }
  if (kind == HighOp::kBandJoin) {
    const auto& lcols = ins.inputs[0].keys;
    const auto& rcols = ins.inputs[1].keys;
    LoweredStream lstream;
    RETURN_IF_FAIL(lower.Input(&lstream));
    LoweredStream rstream;
    RETURN_IF_FAIL(lower.Input(&rstream, nullptr, 1));
    const auto& j = ins.Join();
    if (j->ie_left_expr2 != nullptr && j->ie_right_expr2 != nullptr) {
      const bool has_extra_residual =
          ins.predicate && SplitConjuncts(ins.predicate).size() > 2;
      return ReturnSource(
          out,
          MakeState<OocIEJoinSource>(
              graph, ToInputStream(std::move(lstream)),
              ToInputStream(std::move(rstream)), lcols.front(), rcols.front(),
              j->comparison, j->ie_left_expr2, j->ie_right_expr2,
              j->comparison2, ins.predicate, input_schema(), input_schema(1),
              input_schema() + input_schema(1), j->kind,
              input_schema().ColumnCount(), input_schema(1).ColumnCount(),
              ins.schema, has_extra_residual),
          ins.schema);
    }
    return ReturnSource(
        out,
        MakeState<OocBandJoinSource>(
            graph, ToInputStream(std::move(lstream)),
            ToInputStream(std::move(rstream)), lcols.front(), rcols.front(),
            j->comparison, ins.predicate, input_schema() + input_schema(1),
            j->kind, input_schema().ColumnCount(),
            input_schema(1).ColumnCount(), ins.schema),
        ins.schema);
  }
  if (kind == HighOp::kFreeJoin) {
    const auto& fj = *ins.FreeJoin();
    OocFreeJoinSpec spec;
    spec.num_vars = fj.num_vars;
    spec.atoms.reserve(fj.atoms.size());
    for (size_t a = 0; a < fj.atoms.size(); ++a) {
      const Schema& aschema = input_schema(a);
      OocFreeJoinSpec::Atom sa;
      sa.schema = aschema;
      sa.key_vars = fj.atoms[a].key_vars;
      sa.key_slots.reserve(fj.atoms[a].key_cols.size());
      for (const ColumnName& col_name : fj.atoms[a].key_cols) {
        const int off = aschema.Offset(col_name);
        if (off < 0) {
          return Err(SC::kInvalidArgument,
                     "FreeJoin key column not found in atom schema");
        }
        sa.key_slots.push_back(static_cast<slot_t>(off));
      }
      spec.atoms.push_back(std::move(sa));
    }
    spec.levels.reserve(fj.levels.size());
    for (const auto& lvl : fj.levels) {
      spec.levels.push_back(OocFreeJoinSpec::Level{
          .vars = lvl.vars,
          .cover_atom = lvl.cover_atom,
          .probe_atoms = lvl.probe_atoms,
      });
    }
    spec.output_map.reserve(fj.output_map.size());
    for (const auto& ref : fj.output_map) {
      spec.output_map.push_back(
          OocFreeJoinSpec::OutputRef{.atom = ref.atom, .col = ref.col});
    }
    auto state = MakeState<OocFreeJoinState>(graph, spec);
    for (size_t a = 0; a < fj.atoms.size(); ++a) {
      LoweredStream astream;
      RETURN_IF_FAIL(lower.Input(&astream, nullptr, a));
      const bool is_leaf_scan =
          (Dyn<const ParallelTableScanSource>(astream.source.get()) !=
               nullptr ||
           Dyn<const StreamingExecutorSource>(astream.source.get()) !=
               nullptr) &&
          !astream.source->HasRuntimeFilterDependency();
      auto sink = MakeState<OocFreeJoinAtomSink>(
          graph, state, a, "FreeJoinBuild[" + std::to_string(a) + "]");
      const size_t sid =
          PushStage(graph, "FreeJoinBuild", std::move(astream.source),
                    std::move(astream.operators), std::move(sink));
      if (is_leaf_scan) {
        graph->stages[sid].ready_after = 0;
      }
    }
    SrcPtr fj_src = MakeState<OocFreeJoinSource>(graph, state, "FreeJoin");
    RETURN_IF_FAIL(ReturnSource(out, std::move(fj_src), ins.schema));
    if (ins.predicate) {
      out->operators.push_back(
          MakeState<FilterOp>(graph, ins.predicate, ins.schema));
    }
    return Status::kSuccess;
  }
  if (kind == HighOp::kRecursiveCte) {
    const auto& terms = ins.Loop()->terms;
    const auto& calls = graph->subquery_executor.calls;
    if (!terms || !terms->anchor || !calls)
      return Err(SC::kInvalidArgument, "missing loop targets");
    auto loop = make_shared<PipelineLoop>();
    const auto* anchor = calls->Find(*terms->anchor);
    if (!anchor) return Err(SC::kInvalidArgument, "missing anchor target");
    loop->anchor = *anchor;
    loop->single = terms->single;
    loop->distinct = terms->distinct;
    loop->by_name = terms->by_name;
    auto link = [&](const auto& source, auto& dest,
                    PipelineCall::Kind expected) -> Status {
      for (const auto& branch : source) {
        const auto* call = calls->Find(*branch.stmt);
        if (!call || call->binding->kind != expected ||
            (call->binding->error.ok() && call->binding->caller != id))
          return Err(SC::kInvalidArgument, "invalid loop branch");
        dest.push_back({*call, branch.match});
      }
      return Status::kSuccess;
    };
    if (anchor->binding->error.ok()) {
      RETURN_IF_FAIL(
          link(terms->anchors, loop->anchors, PipelineCall::Kind::kAnchor));
      RETURN_IF_FAIL(
          link(terms->steps, loop->steps, PipelineCall::Kind::kStep));
    }
    graph->loops.push_back(loop);
    return ReturnSource(
        out,
        MakeState<OocRecursiveCteSource>(graph, ins.Loop()->name,
                                         shared_ptr<const PipelineLoop>(loop),
                                         ins.Loop()->depth, ins.schema),
        ins.schema);
  }
  if (kind == HighOp::kApply) {
    const auto& apply = *ins.Apply();
    const Schema outer_schema = apply.has_outer ? input_schema() : Schema();
    LoweredStream outer_stream;
    if (apply.has_outer) {
      RETURN_IF_FAIL(lower.Input(&outer_stream));
    } else {
      outer_stream.source = MakeSingleRowSource(graph);
    }
    optional<InStream> inner_in;
    if (apply.has_inner && apply.query == nullptr) {
      LoweredStream inner_stream;
      RETURN_IF_FAIL(
          lower.Input(&inner_stream, nullptr, apply.has_outer ? 1 : 0));
      inner_in = ToInputStream(std::move(inner_stream),
                               input_schema(apply.has_outer ? 1 : 0));
    }
    return ReturnSource(
        out,
        MakeState<OocApplySource>(
            graph, ToInputStream(std::move(outer_stream), outer_schema),
            std::move(inner_in), outer_schema, apply.query, apply.alias,
            ins.predicate, apply.kind, ins.schema),
        ins.schema);
  }
  if (kind == HighOp::kLateMaterializationJoin) {
    if (ins.Join()->table == nullptr) {
      return Err(SC::kInvalidArgument,
                 "late materialization join missing right table");
    }
    const Table* rtbl = ins.Join()->table;
    const Index* ridx = ins.Join()->index;
    vector<slot_t> lcols;
    vector<slot_t> rcols;
    const bool has_equi_keys =
        ins.Join()->identity != LateMaterializationIdentity::kRowId &&
        ResolveKeyOffsets(input_schema(), ins.Join()->left_keys, &lcols) &&
        ResolveKeyOffsets(rtbl->GetSchema(), ins.Join()->right_keys, &rcols) &&
        !lcols.empty() && lcols.size() == rcols.size();
    const LateMatRightProjection right_proj =
        has_equi_keys
            ? BuildLateMatRightProjection(*rtbl, ins.Join()->projection,
                                          input_schema(), ins.schema, rcols)
            : LateMatRightProjection{};
    const bool use_lookup =
        ins.Join()->identity == LateMaterializationIdentity::kRowId ||
        (ridx != nullptr && !ctx.txn_.IndexKeysMayBeStale(ridx->Root()));
    if (!use_lookup) {
      if (has_equi_keys && right_proj.keys_mapped) {
        OocHashJoinSpec spec = BuildRightTableHashSpec(
            lcols, right_proj.rkeys_in_out, input_schema(),
            right_proj.right_out, JK::kInner, {}, ins.predicate,
            /*preserve_probe_order=*/true);
        LoweredStream probe_stream;
        RETURN_IF_FAIL(lower.Input(&probe_stream));
        auto join_ctx = MakeHashState(graph, std::move(spec));
        ScheduleHashBuild(
            graph, ins, join_ctx,
            ScanState(graph, ctx, "FullScan",
                      [rtbl, proj_items = right_proj.proj_items](
                          TransactionContext& tx) {
                        return make_shared<Projection>(
                            proj_items, rtbl->GetSchema(),
                            make_shared<FullScan>(tx.txn_, *rtbl));
                      }),
            {}, nullptr);
        return ReturnSource(
            out,
            MakeState<OocAdaptiveHashProbeSource>(
                graph, std::move(join_ctx), std::move(probe_stream.source),
                std::move(probe_stream.operators), "HashJoin"),
            ins.schema);
      }
      LoweredStream left;
      RETURN_IF_FAIL(lower.Input(&left));
      auto make = [rtbl, proj = ins.Join()->projection, schema = input_schema(),
                   out_schema = ins.schema](Transaction* txn,
                                            Expression predicate, SrcPtr source,
                                            OpVec ops) {
        return BuildLateMatCrossFallback(txn, *rtbl, proj, schema, out_schema,
                                         predicate, std::move(source),
                                         std::move(ops), "FullScan");
      };
      auto prototype = make(graph->state_plan ? nullptr : &ctx.txn_,
                            ins.predicate, left.source, left.operators);
      auto source = RegisterState(
          graph, std::move(prototype),
          [make, predicate = ins.predicate, src = std::move(left.source),
           ops = std::move(left.operators)](PipelineSlots& slots) {
            return make(&slots.txn.txn_, slots.Bind(predicate), slots.Get(src),
                        slots.Bind(ops));
          });
      return ReturnSource(out, std::move(source), ins.schema);
    }
    if (ins.Join()->identity != LateMaterializationIdentity::kRowId &&
        !has_equi_keys) {
      return Err(SC::kInvalidArgument,
                 "Unresolved late materialization join keys");
    }
    LoweredStream lstream;
    RETURN_IF_FAIL(lower.Input(&lstream));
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
        BuildState(
            graph,
            [rtbl, ridx, lcols = std::move(lcols), rcols = std::move(rcols),
             right_proj, ident = ins.Join()->identity,
             rowid = ins.Join()->row_id, rproj = ins.Join()->projection,
             unique = ins.Join()->unique, left_schema = input_schema(),
             out_schema = ins.schema,
             explain = MakeWrappedExplain(
                 ins.label, std::move(explain_lsrc), std::move(explain_lops),
                 std::move(tail))](SrcPtr lsrc, OpVec lops, Expression pred) {
              return make_shared<LazyAdaptedPipelineSource>(
                  [=](PipelineContext* pctx) -> StatusOr<Executor> {
                    if (ident == LateMaterializationIdentity::kRowId) {
                      return Executor(make_shared<LateMaterializationJoin>(
                          pctx->txn->txn_,
                          MakeStreamExec(pctx, lsrc, lops, "PipelineLeft"),
                          *rtbl, out_schema, rowid, rproj, pred));
                    }
                    auto guard =
                        pctx->txn->txn_.AcquireIndexReadGuard(ridx->Root());
                    if (!guard.HoldsLock() ||
                        pctx->txn->txn_.IndexKeysMayBeStale(ridx->Root())) {
                      guard = {};
                      if (right_proj.keys_mapped) {
                        auto join_ctx = make_shared<OocHashJoinContext>(
                            BuildRightTableHashSpec(
                                lcols, right_proj.rkeys_in_out, left_schema,
                                right_proj.right_out, JK::kInner, {}, pred,
                                /*preserve_probe_order=*/true));
                        auto build_sink = make_shared<OocHashBuildSink>(
                            join_ctx, "HashBuild");
                        RETURN_IF_FAIL(build_sink->Init(pctx, 1));
                        Projection full_right(
                            right_proj.proj_items, rtbl->GetSchema(),
                            make_shared<FullScan>(pctx->txn->txn_, *rtbl));
                        DataChunk chunk(right_proj.right_out,
                                        kDefaultVectorSize);
                        TileArena wire_arena = MakePipelineWireArena();
                        TileView tile;
                        while (full_right.NextBatch(&chunk,
                                                    kDefaultVectorSize) > 0) {
                          wire_arena.Reset();
                          RETURN_IF_FAIL(
                              TileViewFromDataChunk(chunk, wire_arena, &tile));
                          RETURN_IF_FAIL(
                              build_sink->ConsumeTile(pctx, 0, tile));
                          tile.Reset();
                          chunk.Reset();
                        }
                        RETURN_IF_FAIL(full_right.GetStatus());
                        RETURN_IF_FAIL(build_sink->Finalize(pctx).GetStatus());
                        return MakeStreamExec(
                            pctx,
                            make_shared<OocAdaptiveHashProbeSource>(
                                std::move(join_ctx), lsrc, lops, "HashJoin"),
                            OpVec{}, "LateMatHashFallback");
                      }
                      return MakeStreamExec(
                          pctx,
                          BuildLateMatCrossFallback(
                              &pctx->txn->txn_, *rtbl, rproj, left_schema,
                              out_schema, pred, lsrc, lops, "RightScan"),
                          OpVec{}, "LateMatCrossFallback");
                    }
                    return Executor(make_shared<LateMaterializationJoin>(
                        pctx->txn->txn_,
                        MakeStreamExec(pctx, lsrc, lops, "PipelineLeft"), lcols,
                        *rtbl, *ridx, rcols, out_schema, pred, unique, rproj,
                        std::move(guard)));
                  },
                  "LateMaterializationJoin", explain);
            },
            std::move(lsrc), std::move(lops), ins.predicate),
        ins.schema);
    return Status::kSuccess;
  }
  if (kind == HighOp::kSample && !ins.inputs.empty()) {
    LoweredStream cs;
    RETURN_IF_FAIL(lower.Input(&cs));
    std::ostringstream oss;
    oss << "Sample: ";
    (*ins.Source()->sample).Dump(oss);
    auto csrc = std::move(cs.source);
    auto cops = std::move(cs.operators);
    auto explain_csrc = csrc;
    auto explain_cops = cops;
    return ReturnSource(
        out,
        BuildState(
            graph,
            [child_schema = input_schema(), spec = (*ins.Source()->sample),
             explain = MakeWrappedExplain(oss.str(), std::move(explain_csrc),
                                          std::move(explain_cops))](
                SrcPtr csrc, OpVec cops) {
              return make_shared<LazyAdaptedPipelineSource>(
                  [=](PipelineContext* pctx) -> StatusOr<Executor> {
                    if (pctx == nullptr || pctx->txn == nullptr) {
                      return Err(SC::kInvalidArgument,
                                 "Sample pipeline source requires transaction "
                                 "context");
                    }
                    return Executor(make_shared<TableSampleExecutor>(
                        *pctx->txn,
                        MakeStreamExec(pctx, csrc, cops, "PipelineSampleChild"),
                        child_schema, spec));
                  },
                  "TableSample", explain,
                  spec.method == TableSampleMethod::kReservoir);
            },
            std::move(csrc), std::move(cops)),
        ins.schema);
  }
  if (kind == HighOp::kUnnest) {
    LoweredStream cs;
    const Schema child_schema = !ins.inputs.empty() ? input_schema() : Schema();
    if (!ins.inputs.empty()) {
      RETURN_IF_FAIL(lower.Input(&cs));
    } else {
      cs.source = MakeSingleRowSource(graph);
    }
    string header =
        "Unnest: " + (ins.predicate ? ins.predicate->ToString() : string());
    if (!ins.Source()->name.empty()) {
      header += " AS " + ins.Source()->name;
    }
    if (!ins.Source()->alias.empty()) {
      header += " WITH OFFSET " + ins.Source()->alias;
    }
    auto csrc = std::move(cs.source);
    auto cops = std::move(cs.operators);
    auto explain_csrc = csrc;
    auto explain_cops = cops;
    return ReturnSource(
        out,
        BuildState(
            graph,
            [child_schema, alias = ins.Source()->name,
             offset_alias = ins.Source()->alias,
             left_outer = ins.Source()->left_outer,
             section = ins.Source()->section,
             explain =
                 MakeWrappedExplain(std::move(header), std::move(explain_csrc),
                                    std::move(explain_cops))](
                SrcPtr csrc, OpVec cops, Expression expr) {
              return make_shared<LazyAdaptedPipelineSource>(
                  [=](PipelineContext* pctx) -> StatusOr<Executor> {
                    if (pctx == nullptr || pctx->txn == nullptr) {
                      return Err(SC::kInvalidArgument,
                                 "Unnest pipeline source requires transaction "
                                 "context");
                    }
                    return Executor(make_shared<UnnestExecutor>(
                        *pctx->txn, child_schema,
                        MakeStreamExec(pctx, csrc, cops, "PipelineUnnestChild"),
                        expr, alias, offset_alias, left_outer, section));
                  },
                  "Unnest", explain);
            },
            std::move(csrc), std::move(cops), ins.predicate),
        ins.schema);
  }
  return Err(SC::kInvalidArgument, "invalid High IR source");
}

Status HighLowering::LowerOutput(TransactionContext& ctx, PipelineGraph* graph,
                                 LoweredStream* out, const HighProgram& high) {
  return LowerCtx{ctx, graph, high}.Output(out);
}

Status LowerCtx::Output(LoweredStream* out) const {
  RETURN_IF_FAIL(high.GetStatus());
  if (high.Instructions().empty())
    return ReturnSource(out, make_shared<EmptyPipelineSource>(), Schema());
  const auto& input = high.Output();
  if (rg::find(input.required, uint8_t{0}) == input.required.end())
    return Emit(input.producer, out);
  vector<size_t> layout;
  RETURN_IF_FAIL(Emit(input.producer, out, &layout));
  return BindInputColumns(input, *out, layout, false);
}

std::unique_ptr<LambOp> LambExecutionFrame::Instantiate(
    const LambOp& source) const {
  if (!source.ContainsParameterSlots()) return nullptr;
  auto instance = std::make_unique<LambOp>(source);
  auto& node = *instance;
  auto bind_list = [&](auto& list) {
    for (auto& item : list) item.expression = bind(item.expression);
  };
  node.predicate = bind(node.predicate);

  bind_list(node.columns);

  if (auto* window = node.Window()) {
    auto local = make_shared<LambWindow::Spec>(*window->spec);
    bind_list(local->outputs);
    window->spec = std::move(local);
  }
  node.VisitOrderKeys(
      [&](HighOrderKey& key) { key.expression = bind(key.expression); });
  if (auto* distinct = node.Distinct())
    if (auto* list = std::get_if<LambDistinct::Expressions>(&distinct->keys))
      for (auto& reader : *list) reader = bind(reader);
  if (auto prior = node.Reduction()) {
    auto local = make_shared<LambReduction>(*prior);
    if (prior->spec) {
      auto spec = make_shared<LambReduceSpec>(*prior->spec);
      spec->having = bind(spec->having);
      bind_list(spec->outputs);
      bind_list(spec->groups);
      local->spec = std::move(spec);
    }
    local->final_filter = bind(local->final_filter);
    bind_list(local->finalizers);
    for (auto& t : local->transitions) t.aggregate = bind(t.aggregate);
    node.Stage()->attrs = std::move(local);
  }
  if (node.Scan() && (node.Scan()->where || !node.Scan()->select.empty())) {
    auto scan = make_shared<HighScan>(*node.Scan());
    scan->where = bind(scan->where);
    bind_list(scan->select);
    node.attrs = std::move(scan);
  }
  if (node.Source() && node.Source()->sample) {
    auto src = make_shared<HighSource>(*node.Source());
    auto& sample = *src->sample;
    sample.size = bind(sample.size);
    if (sample.repeatable_seed)
      *sample.repeatable_seed = bind(*sample.repeatable_seed);
    for (auto& key : sample.partition_by) key = bind(key);
    node.attrs = std::move(src);
  }
  return instance;
}

namespace {

Status LowerHighImpl(const HighQuery& query, TransactionContext& ctx,
                     PipelineGraph* graph, const LambExecutionFrame* frame,
                     UnprunedFactCollector* unpruned_facts) {
  if (frame && (!frame->bind || !query.CanRetain()))
    return Status::kInvalidArgument;
  if (!graph) return Status::kInvalidArgument;
  RETURN_IF_FAIL(query.program.GetStatus());
  const auto& high = query.program;
  // Lowering owns only bound IR. No callback to the SQL planner survives.
  if (rg::any_of(high.Instructions(),
                 [](const auto& n) { return !n.regions.empty(); })) {
    auto calls = make_shared<PipelineCalls>();
    LowerCalls(high, ctx, 0, high.Output().producer + 1, *calls);
    graph->subquery_executor = SubqueryFn{};
    graph->subquery_executor.calls = std::move(calls);
  } else if (graph->subquery_executor.bind)
    graph->subquery_executor = SubqueryFn{};
  for (const auto& edge : query.transfers) {
    if ((edge.input &&
         (!edge.source || *edge.input > high.Output().producer)) ||
        !edge.target || edge.input.has_value() == bool(edge.build) ||
        edge.src_key_slots.empty() ||
        edge.src_key_slots.size() != edge.dst_key_slots.size() ||
        edge.src_key_slots.size() != edge.key_types.size())
      return Err(SC::kInvalidArgument, "invalid High IR transfer declaration");
  }
  if (graph->capture_explain) {
    graph->column_flow = high.Explain();
    if (const auto& calls = graph->subquery_executor.calls) {
      std::ostringstream text;
      calls->Explain(text);
      graph->column_flow += text.str();
    }
  }
  if (graph->capture_explain && !query.transfers.empty()) {
    graph->column_flow +=
        "Rules fired: lamb:R7a=" + std::to_string(query.transfers.size()) +
        "\n";
  }
  if ((graph->capture_explain || graph->collect_runtime_facts) &&
      !graph->state_plan) {
    graph->runtime_facts = make_shared<RuntimeFactRegistry>();
  } else {
    graph->runtime_facts.reset();
  }
  LoweredStream output;
  RptLoweringTracker tracker;
  struct StandaloneTransferSink {
    shared_ptr<OocTransferFilterBuildSink> sink;
    const HighTransfer* edge{nullptr};
    size_t stage_id{0};
  };
  vector<StandaloneTransferSink> standalone_sinks;
  for (const HighTransfer& edge : query.transfers) {
    if (!edge.input) continue;
    tracker.recording_transfer_scan = true;
    tracker.transfer_leaf_sources.clear();
    LoweredStream xfer;
    const LowerCtx transfer{ctx, graph, high, &tracker, nullptr, frame};
    RETURN_IF_FAIL(transfer.Emit(*edge.input, &xfer));
    tracker.recording_transfer_scan = false;
    vector<slot_t> src_key_slots = edge.src_key_slots;
    const size_t xfer_width = xfer.schema.ColumnCount();
    auto* scan = Dyn<ParallelTableScanSource>(xfer.source.get());
    if (xfer.operators.empty() && xfer.source != nullptr &&
        (!scan || ScanProjectionEnabled()) && xfer_width > 0) {
      vector<size_t> key_layout;
      key_layout.reserve(src_key_slots.size());
      bool layout_ok = true;
      for (const slot_t slot : src_key_slots) {
        if (slot >= xfer_width) {
          layout_ok = false;
          break;
        }
        key_layout.push_back(slot);
      }
      if (layout_ok) {
        if (const auto it = tracker.transfer_leaf_sources.find(edge.source);
            it != tracker.transfer_leaf_sources.end() &&
            rg::find(it->second, xfer.source) != it->second.end()) {
          for (const auto& prev : standalone_sinks) {
            if (prev.edge->target != edge.source) continue;
            for (const slot_t dst_key : prev.edge->dst_key_slots) {
              if (const auto slot = tracker.TargetSlot(xfer.source, dst_key)) {
                if (*slot < xfer_width) key_layout.push_back(*slot);
              }
            }
          }
        }
        rg::sort(key_layout);
        const auto unique_end =
            std::unique(key_layout.begin(), key_layout.end());
        key_layout.erase(unique_end, key_layout.end());
        if (!key_layout.empty() && key_layout.size() < xfer_width &&
            xfer.source->BindOutputColumns(key_layout, xfer_width)) {
          if (scan) tracker.Restrict(xfer.source, key_layout);
          if (graph->state_plan) {
            graph->state_plan->Add([source = xfer.source, key_layout,
                                    xfer_width](PipelineSlots& slots) {
              auto local = slots.Get(source);
              if (!local || !local->BindOutputColumns(key_layout, xfer_width)) {
                slots.status =
                    Err(SC::kInvalidArgument, "region column layout changed");
              }
            });
          }
          xfer.schema = SelectSchema(xfer.schema, key_layout);
          for (slot_t& slot : src_key_slots) {
            const auto pos = rg::find(key_layout, static_cast<size_t>(slot));
            slot = static_cast<slot_t>(pos - key_layout.begin());
          }
        }
      }
    }
    if (const auto it = tracker.transfer_leaf_sources.find(edge.source);
        it != tracker.transfer_leaf_sources.end()) {
      for (const auto& prev : standalone_sinks) {
        if (prev.edge->target == edge.source) {
          PipelineStage* prev_stage =
              graph->state_plan ? nullptr : &graph->stages[prev.stage_id];
          for (const auto& src : it->second) {
            tracker.AddTarget(*prev.sink, *prev.edge, src, prev_stage);
          }
        }
      }
    }
    if (unpruned_facts != nullptr && !graph->state_plan &&
        xfer.source != nullptr && *edge.input < high.Instructions().size()) {
      const bool targeted_by_prior_transfer = rg::any_of(
          standalone_sinks, [&](const StandaloneTransferSink& entry) {
            return entry.edge->target == edge.source;
          });
      const LambOp& xfer_ins = high.Instructions()[*edge.input];
      const bool is_peek_scan = xfer_ins.op == HighOp::kScan &&
                                xfer_ins.Scan() &&
                                !xfer_ins.Scan()->peek.empty();
      if (!targeted_by_prior_transfer && xfer_ins.resource_id != 0 &&
          !is_peek_scan &&
          !unpruned_facts->pre_rf_transfer_counters.contains(
              xfer_ins.resource_id)) {
        PipelineOperator* anchor_op = nullptr;
        for (auto oit = xfer.operators.rbegin(); oit != xfer.operators.rend();
             ++oit) {
          if (*oit != nullptr && !(*oit)->IsPassThrough()) {
            anchor_op = oit->get();
            break;
          }
        }
        auto* slot = anchor_op != nullptr
                         ? anchor_op->MutableRuntimeFactCounter()
                         : xfer.source->MutableRuntimeFactCounter();
        if (*slot == nullptr) {
          *slot = make_shared<RuntimeFactCounter>();
        }
        unpruned_facts->pre_rf_transfer_counters.emplace(xfer_ins.resource_id,
                                                         *slot);
      }
    }
    vector<size_t> key_est_ndv(edge.src_key_slots.size(), 0);
    const size_t src_est_rows = high.Cardinality(*edge.input).rows.value_or(0);
    for (size_t ki = 0; ki < edge.src_key_slots.size(); ++ki) {
      size_t cur = *edge.input;
      optional<size_t> cur_slot = edge.src_key_slots[ki];
      const auto code = high.Instructions();
      while (cur_slot.has_value() && cur < code.size()) {
        const LambOp& node = code[cur];
        if (node.op == HighOp::kScan || node.op == HighOp::kIndexScan ||
            node.op == HighOp::kIndexOnlyScan) {
          if (node.Scan() && node.Scan()->table != nullptr &&
              *cur_slot < node.schema.ColumnCount()) {
            const Table* tbl = node.Scan()->table;
            auto st = ctx.GetStats(std::string(tbl->GetSchema().Name()));
            if (st.HasValue() && st.Value() != nullptr) {
              const Column& col = node.schema.GetColumn(*cur_slot);
              const int off =
                  tbl->GetSchema().Offset(ColumnName(col.Name().name));
              if (off >= 0 &&
                  static_cast<size_t>(off) < st.Value()->Columns()) {
                const auto& cs = st.Value()->Column(static_cast<size_t>(off));
                size_t ndv =
                    cs.Distinct() > 0 ? cs.Distinct() : cs.BaseDomainNdv();
                if (src_est_rows > 0 && ndv > src_est_rows) {
                  ndv = src_est_rows;
                }
                key_est_ndv[ki] = ndv;
              }
            }
          }
          break;
        }
        if (node.inputs.size() != 1) break;
        const size_t child = node.inputs.front().producer;
        if (node.op == HighOp::kFilter || node.op == HighOp::kAlias ||
            node.op == HighOp::kDistinct ||
            node.op == HighOp::kUniqueAdjacent) {
          cur = child;
          continue;
        }
        if (node.op == HighOp::kMap && *cur_slot < node.columns.size()) {
          cur_slot = ResolveColumnExprOffset(
              code[child].schema, node.columns[*cur_slot].expression);
          cur = child;
          continue;
        }
        if (node.op == HighOp::kReduce && node.ReduceSpec()) {
          const auto& rspec = *node.ReduceSpec();
          const size_t out_off = *cur_slot;
          optional<size_t> matched_in_slot;
          if (out_off < rspec.outputs.size()) {
            const auto out_in = ResolveColumnExprOffset(
                code[child].schema, rspec.outputs[out_off].expression);
            if (out_in.has_value()) {
              size_t matches = 0;
              for (const auto& g : rspec.groups) {
                if (ResolveColumnExprOffset(code[child].schema, g.expression) ==
                    out_in) {
                  ++matches;
                }
              }
              if (matches == 1) {
                matched_in_slot = out_in;
              }
            }
          } else if (rspec.outputs.empty() && out_off < rspec.groups.size()) {
            matched_in_slot = ResolveColumnExprOffset(
                code[child].schema, rspec.groups[out_off].expression);
          }
          cur_slot = matched_in_slot;
          cur = child;
          continue;
        }
        break;
      }
    }
    auto sink = make_shared<OocTransferFilterBuildSink>(
        std::move(src_key_slots), edge.key_types,
        edge.full_reducer ? (edge.backward ? "Yannakakis+ FullReducer (bwd)"
                                           : "Yannakakis+ FullReducer (fwd)")
        : edge.backward   ? "RptTransferBuildBwd"
                          : "RptTransferBuild",
        std::move(key_est_ndv), src_est_rows,
        /*allow_dynamic_bypass=*/!edge.full_reducer);
    const size_t sid = PushStage(graph, "", std::move(xfer.source),
                                 std::move(xfer.operators), sink);
    graph->stages[sid].has_explicit_transfer_targets =
        (graph->state_plan == nullptr);
    standalone_sinks.push_back({std::move(sink), &edge, sid});
  }
  vector<PendingPartitionChainStage> chain_stages;
  vector<PendingTopKHint> topk_hints;
  vector<PendingDirectTopN> direct_topn;
  vector<PendingHavingPushdown> having_pushdowns;
  const LowerCtx main{ctx,
                      graph,
                      high,
                      query.transfers.empty() ? nullptr : &tracker,
                      nullptr,
                      frame,
                      graph->state_plan ? nullptr : &chain_stages,
                      &topk_hints,
                      &direct_topn,
                      &having_pushdowns};
  RETURN_IF_FAIL(main.Output(&output));
  if (graph->runtime_facts) {
    graph->runtime_facts->FinishLowering();
  }
  for (const auto& entry : standalone_sinks) {
    if (const auto it = tracker.main_leaf_sources.find(entry.edge->target);
        it != tracker.main_leaf_sources.end()) {
      PipelineStage* writer_stage =
          graph->state_plan ? nullptr : &graph->stages[entry.stage_id];
      for (const auto& target : it->second) {
        tracker.AddTarget(*entry.sink, *entry.edge, target, writer_stage);
      }
    }
  }
  if (unpruned_facts != nullptr && !graph->state_plan &&
      !standalone_sinks.empty()) {
    const auto code = high.Instructions();
    const bool has_limit_or_topn = rg::any_of(code, [](const LambOp& op) {
      return op.op == HighOp::kSlice || op.op == HighOp::kTopN;
    });
    if (!has_limit_or_topn) {
      // Transitive closure of standalone RPT transfer edges: for every leaf
      // `target`, `rpt_sources_of[target]` holds all source leaves whose
      // semijoin filter can prune `target` (directly or via transfer chains).
      std::unordered_map<uint64_t, std::unordered_set<uint64_t>> rpt_sources_of;
      for (const auto& entry : standalone_sinks) {
        if (entry.edge->source != 0 && entry.edge->target != 0) {
          rpt_sources_of[entry.edge->target].insert(entry.edge->source);
        }
      }
      bool changed = true;
      while (changed) {
        changed = false;
        for (auto& [tgt, srcs] : rpt_sources_of) {
          std::vector<uint64_t> to_add;
          for (uint64_t s : srcs) {
            if (const auto sit = rpt_sources_of.find(s);
                sit != rpt_sources_of.end()) {
              for (uint64_t upstream : sit->second) {
                if (!srcs.contains(upstream)) to_add.push_back(upstream);
              }
            }
          }
          for (uint64_t u : to_add) {
            if (srcs.insert(u).second) changed = true;
          }
        }
      }
      // Collect per-instruction subtree resource_ids and leaf resource_ids.
      vector<std::unordered_set<uint64_t>> sub_rids(code.size());
      vector<std::unordered_set<uint64_t>> sub_leaves(code.size());
      for (size_t i = 0; i < code.size(); ++i) {
        if (code[i].resource_id != 0) {
          sub_rids[i].insert(code[i].resource_id);
          if (IsStreamingLeaf(code[i].op)) {
            sub_leaves[i].insert(code[i].resource_id);
          }
        }
        for (const auto& in_edge : code[i].inputs) {
          if (in_edge.producer < i) {
            sub_rids[i].insert(sub_rids[in_edge.producer].begin(),
                               sub_rids[in_edge.producer].end());
            sub_leaves[i].insert(sub_leaves[in_edge.producer].begin(),
                                 sub_leaves[in_edge.producer].end());
          }
        }
      }
      for (size_t i = 0; i < code.size(); ++i) {
        const uint64_t rid = code[i].resource_id;
        if (rid == 0 || sub_leaves[i].size() < 2) continue;
        bool any_standalone_rpt_in_sub = false;
        bool all_internal = true;
        for (uint64_t leaf : sub_leaves[i]) {
          const auto sit = rpt_sources_of.find(leaf);
          if (sit == rpt_sources_of.end()) continue;
          any_standalone_rpt_in_sub = true;
          for (uint64_t src : sit->second) {
            if (!sub_leaves[i].contains(src)) {
              all_internal = false;
              break;
            }
          }
          if (!all_internal) break;
        }
        if (!any_standalone_rpt_in_sub || !all_internal) continue;
        UnprunedFactCollector::InternalRptNodeCheck chk;
        chk.subtree_rids = sub_rids[i];
        for (uint64_t leaf : sub_leaves[i]) {
          if (const auto mit = tracker.main_leaf_sources.find(leaf);
              mit != tracker.main_leaf_sources.end()) {
            for (const auto& src : mit->second) {
              if (src != nullptr &&
                  *src->MutableRuntimeFactCounter() != nullptr) {
                chk.leaf_counters.push_back(*src->MutableRuntimeFactCounter());
              }
            }
          }
        }
        unpruned_facts->internal_rpt_checks.try_emplace(rid, std::move(chk));
      }
    }
  }
  for (const HighTransfer& edge : query.transfers) {
    if (!edge.build) continue;
    const auto jb_it = tracker.join_builds.find(edge.build);
    const auto dst_it = tracker.main_leaf_sources.find(edge.target);
    const auto st_it = tracker.main_leaf_first_stage.find(edge.target);
    if (jb_it == tracker.join_builds.end() ||
        dst_it == tracker.main_leaf_sources.end() ||
        st_it == tracker.main_leaf_first_stage.end()) {
      continue;
    }
    const auto& jb = jb_it->second;
    if (jb.build_stage_id >= st_it->second || jb.join_ctx == nullptr ||
        jb.join_ctx->any_null_safe ||
        jb.join_ctx->spec.build_left != edge.build_left) {
      continue;
    }
    OocHashJoinSpec& spec = jb.join_ctx->spec;
    // RPT expresses keys in the pre-compaction schema. Only their ordinal
    // within the key tuple is stable across input layout changes.
    const auto build_cols = jb.logical_keys;
    bool any_added = false;
    for (size_t k = 0; k < edge.src_key_slots.size(); ++k) {
      const auto bit = rg::find(build_cols, edge.src_key_slots[k]);
      if (bit == build_cols.end()) {
        continue;
      }
      const size_t key_idx = static_cast<size_t>(bit - build_cols.begin());
      for (const auto& dst_src : dst_it->second) {
        const auto slot = tracker.TargetSlot(dst_src, edge.dst_key_slots[k]);
        if (!dst_src || !slot ||
            rg::any_of(spec.runtime_filter_bindings, [&](const auto& b) {
              return b.key_index == key_idx && b.probe_leaf_col == *slot &&
                     b.probe_target == dst_src;
            })) {
          continue;
        }
        graph->RequirePublication(jb.build_stage_id, dst_src.get());
        spec.runtime_filter_bindings.push_back(
            OocHashJoinSpec::RuntimeFilterBinding{
                .key_index = key_idx,
                .probe_leaf_col = *slot,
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
  PushStage(graph, "Output", std::move(output.source),
            std::move(output.operators), nullptr);
  graph->output_schema = std::move(output.schema);
  FinalizePartitionChains(graph, chain_stages);
  FinalizePostChainHints(graph, topk_hints, direct_topn, having_pushdowns);
  HighLowering::FinalizeGraphPasses(query.memory, graph);
  // Re-evaluate the scalar grant exception against each new activation.
  // Pure ungrouped scalar aggregates without DISTINCT/collection state hold
  // O(1) state per worker and do not need a pre-reserved query grant, whether
  // lowered via grouped_pipeline_lowering or directly from Cascades.
  const auto* scalar_agg =
      graph->stages.size() == 2
          ? Dyn<const OocGroupAggSink>(graph->stages[0].sink.get())
          : nullptr;
  const bool scalar_stream =
      query.memory.scalar_stream ||
      (query.memory.working_set == 0 && scalar_agg != nullptr &&
       scalar_agg->IsBoundedScalarAggregate());
  if (scalar_stream && graph->stages.size() == 2 && graph->stages[0].sink &&
      !graph->stages[1].sink &&
      (!graph->stages[0].source ||
       !graph->stages[0].source->RequiresBufferMemoryGrant()) &&
      (!graph->stages[1].source ||
       !graph->stages[1].source->RequiresBufferMemoryGrant())) {
    graph->estimated_grant_bytes = 0;
    graph->min_grant_bytes = 0;
  }
  return Status::kSuccess;
}

}  // namespace

Status HighLowering::LowerHigh(const HighQuery& query, TransactionContext& ctx,
                               PipelineGraph* graph,
                               const LambExecutionFrame* frame) {
  return LowerHighImpl(query, ctx, graph, frame, /*unpruned_facts=*/nullptr);
}

Status PipelineLowering::LowerHighWithUnprunedFacts(
    const HighQuery& query, TransactionContext& ctx, PipelineGraph* graph,
    UnprunedFactCollector* unpruned_facts, const LambExecutionFrame* frame) {
  return LowerHighImpl(query, ctx, graph, frame, unpruned_facts);
}

void HighLowering::FinalizeGraphPasses(const HighMemory& memory,
                                       PipelineGraph* graph) {
  if (graph == nullptr) {
    return;
  }
  const bool has_blocking =
      memory.force_blocking || graph->stages.size() > 1 ||
      (!graph->stages.empty() && graph->stages.back().source != nullptr &&
       graph->stages.back().source->RequiresBufferMemoryGrant());
  if (!has_blocking) {
    graph->estimated_grant_bytes = 0;
    graph->min_grant_bytes = 0;
    return;
  }
  size_t raw_est = std::max(memory.working_set, memory.stream);
  if (!raw_est && !memory.input.KnownEmpty())
    raw_est = kUnknownCardinalityGrantFloor;
  auto stage_grant_dop = [&](const PipelineStage& stage) -> size_t {
    if (stage.sink == nullptr || !stage.sink->SupportsParallelConsume()) {
      return 1;
    }
    size_t dop = std::max<size_t>(1, graph->requested_dop);
    if (dop <= 1 || !graph->auto_dop_minimum.has_value() ||
        stage.source == nullptr) {
      return dop;
    }
    const auto rows = stage.source->EstimatedRowCount();
    if (!rows || *rows == 0) {
      return dop;
    }
    const size_t rpw = AutoStageRowsPerWorker(
        stage.source.get(), stage.operators, stage.sink.get());
    if (*rows / rpw < dop) {
      dop = std::max<size_t>(
          1, static_cast<size_t>(*rows / rpw + (*rows % rpw != 0)));
    }
    return dop;
  };
  if (graph->requested_dop > 1 && !memory.input.KnownEmpty()) {
    for (const PipelineStage& stage : graph->stages) {
      if (stage.sink != nullptr && stage.sink->SupportsParallelConsume()) {
        const size_t wmin = std::max<size_t>(
            size_t{64} << 10, stage.sink->MinWorkerBudgetBytes());
        const size_t stage_dop = stage_grant_dop(stage);
        // 4x headroom keeps active-consumer splits from dropping DOP.
        raw_est =
            std::max(raw_est, SaturatingMul(SaturatingMul(wmin, stage_dop), 4));
      }
    }
  }
  for (const PipelineStage& stage : graph->stages) {
    if (stage.sink)
      raw_est = std::max(
          raw_est, stage.sink->PreferredGrantBytes(stage_grant_dop(stage)));
  }
  graph->estimated_grant_bytes = PipelineGrantRequestBytes(raw_est);
  graph->min_grant_bytes = std::max<size_t>(size_t{64} << 10, memory.minimum);
}

void HighLowering::SetSemiReductionMaxDomainKeysForTest(size_t keys) {
  g_semi_reduction_max_domain_keys.store(keys, std::memory_order_relaxed);
}

size_t HighLowering::SemiReductionMaxDomainKeysForTest() {
  return g_semi_reduction_max_domain_keys.load(std::memory_order_relaxed);
}

}  // namespace tinylamb
