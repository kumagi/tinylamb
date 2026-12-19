/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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
#include "executor/constant_executor.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/pipeline_state.hpp"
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
#include "expression/scan_access.hpp"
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
struct LowerCtx {
  TransactionContext& ctx;
  PipelineGraph* graph;
  const HighProgram& high;
  const HighProgram::Node* consumer;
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

thread_local RptLoweringTracker* g_rpt_tracker = nullptr;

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
}
Status ReturnSource(LoweredStream* out, SrcPtr src, Schema schema) {
  SetStreamSource(out, std::move(src), std::move(schema));
  return Status::kSuccess;
}

void RecordSingleLeafOrigin(const HighProgram::Node& ins, SrcPtr src,
                            const PipelineGraph* graph, LoweredStream* out) {
  if (ins.op != HighOp::kScan && ins.op != HighOp::kIndexScan &&
      ins.op != HighOp::kIndexOnlyScan) {
    return;
  }
  if (g_rpt_tracker != nullptr) {
    g_rpt_tracker->RecordLeafSource(ins.resource_id, src, graph->stages.size());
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

// Translate a verified logical slot exactly once at its physical boundary.
StatusOr<slot_t> PhysicalSlot(size_t logical, const vector<size_t>* layout) {
  if (!layout || layout->empty()) return static_cast<slot_t>(logical);
  const auto it = rg::lower_bound(*layout, logical);
  if (it == layout->end() || *it != logical)
    return Err(SC::kInvalidArgument, "HighIR lost a required key");
  return static_cast<slot_t>(it - layout->begin());
}
StatusOr<vector<KeySpec>> ToSortKeySpecs(
    const vector<HighOrderKey>& keys, const vector<size_t>* layout = nullptr) {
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

template <typename T>
shared_ptr<T> FindUpstreamSink(const PipelineGraph* graph,
                               const LoweredStream& stream) {
  const auto* deferred = Dyn<const DeferredPipelineSource>(stream.source.get());
  const auto id = deferred ? deferred->UpstreamStageId() : nullopt;
  if (!id || *id >= graph->stages.size()) return {};
  return std::dynamic_pointer_cast<T>(graph->stages[*id].sink);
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

void AttachJoinDynamicFilter(const HighJoin& prod,
                             const vector<slot_t>& probe_cols,
                             const LoweredStream& probe_stream,
                             OocHashJoinSpec* spec) {
  if (!prod.dynamic_filter || probe_cols.empty() ||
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
  const auto count = static_cast<size_t>(rg::count(input.required, uint8_t{1}));
  if (layout) layout->clear();
  const bool narrow = layout && count && count != input.required.size();
  RETURN_IF_FAIL(HighLowering::LowerInstruction(
      high, input.producer, ctx, graph, stream, narrow ? layout : nullptr));
  if (!narrow) return Status::kSuccess;
  return graph->BindInputColumns(input, *stream, *layout,
                                 consumer->op == HighOp::kMap,
                                 g_rpt_tracker != nullptr);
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

optional<size_t> TraceColumnThroughOperators(const OpVec& ops, size_t col_idx,
                                             bool allow_filter) {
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
        (allow_filter && Dyn<const FilterOp>(op) != nullptr)) {
      continue;
    }
    optional<size_t> next;
    if (const auto* proj = Dyn<const ProjectOp>(op)) {
      next = trace_proj(proj->Expressions(), proj->InputSchema());
    }
    if (!next.has_value()) {
      return nullopt;
    }
    col_idx = *next;
  }
  return col_idx;
}

void TryPushSelectionRowNumberLimit(const HighProgram::Node& sel,
                                    const PipelineGraph& graph,
                                    const LoweredStream& stream) {
  if (sel.inputs.empty() || sel.predicate == nullptr) {
    return;
  }
  auto win_sink = FindUpstreamSink<OocWindowSink>(&graph, stream);
  if (win_sink == nullptr) {
    return;
  }
  const Schema& sel_src_schema = sel.schema;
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
  for (const Expression& conjunct : SplitConjuncts(sel.predicate)) {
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
                                                /*allow_filter=*/true)
                                          : nullopt;
    if (traced.has_value() && *traced >= win_input_cols) {
      ConfigureState(graph, win_sink,
                     [slot = *traced - win_input_cols,
                      limit = *upper](OocWindowSink& sink) {
                       (void)sink.TryEnableRowNumberLimit(slot, limit);
                     });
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
  auto agg_sink = FindUpstreamSink<OocGroupAggSink>(graph, stream);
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
    const auto traced = start.has_value() ? TraceColumnThroughOperators(
                                                stream.operators, *start,
                                                /*allow_filter=*/false)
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
  ConfigureState(*graph, agg_sink,
                 [hint = std::move(hint)](OocGroupAggSink& sink) {
                   sink.SetTopKHint(hint);
                 });
}

bool TryBuildSplitVectorScan(const HighProgram& high,
                             const HighProgram::Node& sel,
                             TransactionContext& ctx, PipelineGraph* graph,
                             LoweredStream* out) {
  if (sel.predicate_enforced || sel.inputs.empty() ||
      (graph->state_plan && ContainsParameterSlot(sel.predicate)) ||
      EnvOff("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN"))
    return false;
  auto code = high.Instructions();
  auto* child = &code[sel.inputs.front().producer];
  if (child->op == HighOp::kAlias && !child->inputs.empty())
    child = &code[child->inputs.front().producer];
  if (child->op != HighOp::kScan || !child->scan || child->scan->lock_rows)
    return false;
  const auto& fsp = child->scan;
  CosineRangeFilter vrf;
  if (fsp->table == nullptr ||
      !TryExtractCosineRangeFilter(sel.predicate, sel.schema, &vrf)) {
    return false;
  }
  slot_t table_col = vrf.schema_col;
  if (const auto& proj = fsp->projection; proj.has_value()) {
    if (vrf.schema_col >= proj->size()) {
      return false;
    }
    table_col = (*proj)[vrf.schema_col];
  }
  auto build_scan =
      [sp = fsp, table_col, query = vrf.query, threshold = vrf.threshold,
       strict_less = vrf.strict_less](TransactionContext& tctx) -> Executor {
    optional<ColumnName> clustered_order;
    if (const slot_t c = sp->clustered;
        c != std::numeric_limits<slot_t>::max()) {
      clustered_order = sp->table->GetSchema().GetColumn(c).Name();
    }
    auto full_scan = make_shared<FullScan>(
        tctx.txn_, *sp->table, sp->max_rows, sp->lock_rows, sp->wait,
        std::move(clustered_order), sp->projection);
    full_scan->SetVectorRangeFilter(table_col, query, threshold, strict_less);
    return full_scan;
  };
  auto src = ScanState(graph, ctx, child->label, std::move(build_scan), true);
  SetStreamSource(out, src, sel.schema);
  RecordSingleLeafOrigin(*child, std::move(src), graph, out);
  out->operators.push_back(
      MakeState<FilterOp>(graph, sel.predicate, sel.schema));
  out->schema = sel.schema;
  return true;
}

OocHashJoinSpec BuildEquiHashJoinSpec(const HighProgram::Node& ins,
                                      const Schema& left, const Schema& right,
                                      vector<slot_t> left_slots,
                                      vector<slot_t> right_slots) {
  OocHashJoinSpec spec;
  spec.left_cols = std::move(left_slots);
  spec.right_cols = std::move(right_slots);
  const auto& prod = *ins.join;
  spec.left_schema = left;
  spec.right_schema = right;
  spec.kind = ins.join_kind;
  spec.key_null_safe = prod.null_safe;
  spec.semi_reduction = prod.semi_reduction;
  if (spec.semi_reduction) {
    spec.semi_reduction_max_domain_keys =
        HighLowering::SemiReductionMaxDomainKeysForTest();
  }
  const bool any_null_safe =
      rg::any_of(spec.key_null_safe, [](bool s) { return s; });
  spec.dynamic_filter = prod.dynamic_filter && spec.kind == JK::kInner &&
                        !any_null_safe && !spec.left_cols.empty() &&
                        spec.left_cols.size() == spec.right_cols.size();
  const bool lift_inner_residual =
      ins.predicate && spec.kind == JK::kInner && !ContainsQuery(ins.predicate);
  if (ins.predicate && !lift_inner_residual &&
      (spec.kind == JK::kLeftOuter || spec.kind == JK::kRightOuter ||
       spec.kind == JK::kFullOuter || spec.kind == JK::kInner ||
       spec.kind == JK::kSemi || spec.kind == JK::kAnti ||
       spec.kind == JK::kNullAwareAnti)) {
    spec.residual_predicate = ins.predicate;
    spec.residual_schema = spec.left_schema + spec.right_schema;
  }
  spec.build_left = prod.build_left;
  spec.estimated_build_bytes = EstimateRowSetMemoryBytes(
      spec.build_left ? prod.left_rows : prod.right_rows,
      (spec.build_left ? left : right).ColumnCount(), 32);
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
    // Probe slots are produced later than the build context.
    auto state = make_shared<OocHashJoinContext>(std::move(local));
    state->semi_probe_rescan = join->semi_probe_rescan;
    return state;
  });
}

void ScheduleHashBuild(PipelineGraph* graph, const HighProgram::Node& producer,
                       const shared_ptr<OocHashJoinContext>& join_ctx,
                       SrcPtr src, OpVec ops, bool record_rpt) {
  const char* label = join_ctx->spec.build_left ? "HashBuildLeft" : "HashBuild";
  const bool is_leaf_scan =
      Dyn<const ParallelTableScanSource>(src.get()) != nullptr ||
      Dyn<const StreamingExecutorSource>(src.get()) != nullptr;
  auto sink = MakeState<OocHashBuildSink>(graph, join_ctx, label);
  const size_t sid =
      PushStage(graph, "", std::move(src), std::move(ops), std::move(sink));
  if (is_leaf_scan && join_ctx->semi_probe_domain == nullptr) {
    graph->stages[sid].ready_after = 0;
  }
  if (record_rpt && producer.resource_id && g_rpt_tracker != nullptr &&
      !g_rpt_tracker->recording_transfer_scan) {
    g_rpt_tracker->join_builds[producer.resource_id] =
        RptLoweringTracker::JoinBuildRecord{
            .join_ctx = join_ctx,
            .build_stage_id = sid,
            .logical_keys =
                producer.inputs[join_ctx->spec.build_left ? 0 : 1].keys};
  }
}

shared_ptr<OocGroupAggSink> MakeAggSink(PipelineGraph* graph,
                                        const HighProgram::Node& agg,
                                        const Schema& input_schema,
                                        vector<Expression> group_key_exprs,
                                        vector<Expression> agg_owners,
                                        const Schema& agg_schema,
                                        bool compound = false) {
  return BuildState(
      graph,
      [input_schema, agg_schema, label = agg.label, domain = agg.group_domain,
       rows = agg.input_rows, explain = agg.explain](vector<Expression> groups,
                                                     vector<Expression> owners,
                                                     Expression having) {
        auto sink =
            make_shared<OocGroupAggSink>(input_schema, std::move(groups),
                                         std::move(owners), agg_schema, label);
        sink->SetGroupEstimate(domain, rows);
        sink->SetExplainHeader(explain);
        if (having) sink->SetHavingPredicate(std::move(having));
        return sink;
      },
      std::move(group_key_exprs), std::move(agg_owners),
      compound ? Expression{} : agg.predicate);
}

Status AppendAggOrderSortIfNeeded(PipelineGraph* graph, LoweredStream* out,
                                  const HighProgram::Node& agg,
                                  const Schema& agg_schema) {
  if (agg.groups.empty() || !agg.ordered) {
    return Status::kSuccess;
  }
  // SortAggregate/StreamAggregate promise ascending NULLS FIRST by group keys.
  vector<KeySpec> order_keys;
  order_keys.reserve(agg.groups.size());
  for (size_t i = 0; i < agg.groups.size(); ++i) {
    order_keys.push_back(KeySpec{
        .expression = ColumnValueExp(agg_schema.GetColumn(i).Name()),
        .ascending = true,
        .nulls_first = true,
        .collation = Collation::kNone,
        .column_slot = i,
    });
  }
  auto sort_sink = MakeState<OocSortSink>(
      graph, std::move(order_keys), agg_schema, nullopt, 0, "AggregateOrder");
  return HighLowering::BreakWithSink(graph, out, std::move(sort_sink),
                                     "AggregateOrder", agg_schema);
}

optional<LoweredStream::ScanOrigin> ProjectGroupKeyScanOrigin(
    const HighProgram::Node& agg, const vector<Expression>& group_key_exprs,
    const Schema& agg_schema, const Schema& child_schema,
    const optional<LoweredStream::ScanOrigin>& child_origin) {
  if (group_key_exprs.empty() || !child_origin.has_value() ||
      agg.inputs.empty() || agg.case_insensitive) {
    return nullopt;
  }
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
    PipelineGraph* graph, JoinKind kind, const Schema& left_schema,
    const Schema& right_schema, const Schema& output_schema,
    Expression residual, bool prefer_bnl, const SrcPtr& right_src,
    const OpVec& right_ops) {
  auto create = [kind, left_schema, right_schema, output_schema, prefer_bnl](
                    Expression residual, SrcPtr right_src, OpVec right_ops) {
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

}  // namespace

Status PipelineGraph::BindInputColumns(const HighInput& input,
                                       LoweredStream& stream,
                                       vector<size_t>& layout,
                                       bool projects_input,
                                       bool fixed_scan_slots) {
  const auto& required = input.required;
  const size_t count = rg::count(required, uint8_t{1});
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
  // RPT addresses scans by their pre-lowering output slots.
  const bool bound =
      stream.operators.empty() && stream.source &&
      !(scan && (fixed_scan_slots || !ScanProjectionEnabled())) &&
      stream.source->BindOutputColumns(physical, width);
  if (bound && state_plan)
    state_plan->Add(
        [source = stream.source, physical, width](PipelineSlots& slots) {
          auto local = slots.Get(source);
          if (!local || !local->BindOutputColumns(physical, width))
            slots.status =
                Err(SC::kInvalidArgument, "region column layout changed");
        });
  if (!bound) {
    // Let a downstream projection consume the original input directly if
    // the producer cannot gather. Never insert back-to-back projections.
    if (projects_input) return Status::kSuccess;
    vector<NamedExpression> cols;
    for (auto i : physical) {
      const auto& name = stream.schema.GetColumn(i).Name();
      if (stream.schema.Offset(name) != static_cast<int>(i))
        return Status::kSuccess;
      cols.emplace_back(name.name, name);
    }
    stream.operators.push_back(
        MakeState<ProjectOp>(this, std::move(cols), stream.schema));
  }
  if (stream.scan_origin) {
    auto& origin = *stream.scan_origin;
    if (bound && scan && origin.leaves.size() == 1)
      origin.leaves.front().leaf_schema = compact;
    if (origin.output_to_leaf_col.size() != width ||
        origin.output_to_leaf_idx.size() != width) {
      stream.scan_origin.reset();
    } else {
      for (size_t i = 0; i < physical.size(); ++i) {
        const size_t src = physical[i];
        origin.output_to_leaf_idx[i] = origin.output_to_leaf_idx[src];
        if (i != src)
          origin.output_to_leaf_col[i] =
              std::move(origin.output_to_leaf_col[src]);
      }
      origin.output_to_leaf_col.resize(count);
      origin.output_to_leaf_idx.resize(count);
    }
  }
  if (capture_explain) {
    column_flow += "HighIR edge %" + std::to_string(input.producer) +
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
                                   bool preserve_scan_origin) {
  auto binding =
      MakeState<DeferredPipelineSource>(graph, stage_name + "Output");
  if (graph->state_plan)
    graph->state_plan->Add([binding](PipelineSlots& slots) {
      auto local = slots.Get(binding);
      if (!local) return;
      local->SetUpstreamStageId(*binding->UpstreamStageId());
      if (binding->OnDemand()) local->DeferUntilOpen();
    });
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
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
    RETURN_IF_FAIL(ctx->CheckCancelled());
    while (out->Size() < max_rows) {
      if (reader_) {
        Row row;
        bool has = false;
        RETURN_IF_FAIL(reader_->Next(&row, &has));
        if (has) {
          out->Append(std::move(row));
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
      out->Append(rows[row_++]);
    }
    return !out->Empty();
  }

 private:
  shared_ptr<const Relation> data_;
  optional<SpillFile::RowReader> reader_;
  size_t file_{}, row_{};
};

template <class F>
void VisitOperands(HighProgram::Node& n, F visit) {
  visit(n.predicate);
  for (auto* list : {&n.columns, &n.groups})
    for (auto& column : *list) visit(column.expression);
  for (auto* list : {&n.order, &n.suffix})
    for (auto& key : *list) visit(key.expression);
  for (auto& expr : n.readers) visit(expr);
  if (n.scan && (n.scan->where || !n.scan->select.empty())) {
    auto scan = make_shared<HighScan>(*n.scan);
    visit(scan->where);
    for (auto& col : scan->select) visit(col.expression);
    n.scan = std::move(scan);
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
      {.extra = size_t{64} << 20, .force_blocking = true}, body.get());
  RETURN_IF_FAIL(body->Verify());
  body->CompileRegionControl();
  return shared_ptr<const PipelineGraph>(std::move(body));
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
          body->state_plan = make_shared<PipelineStatePlan>();
          auto nested = make_shared<PipelineCalls>();
          LowerCalls(high, txn, call.begin, call.root + 1, *nested);
          if (!nested->entries.empty())
            body->subquery_executor.calls = std::move(nested);
          LoweredStream output;
          binding->error = HighLowering::LowerInstruction(high, call.root, txn,
                                                          body.get(), &output);
          if (binding->error.ok()) {
            PushStage(body.get(), "Output", std::move(output.source),
                      std::move(output.operators), nullptr);
            body->output_schema = std::move(output.schema);
            HighMemory memory;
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
  return nodes_.front().regions.back().statement;
}

void PipelineContext::SubqueryExecuteFn::BindCommand(
    shared_ptr<HighProgram> program) {
  auto compiled = make_shared<PipelineCalls>();
  execute = [program, compiled, binder = bind](
                TransactionContext& ctx, const SelectStatement& stmt,
                const relational_detail::Scope* outer) -> StatusOr<Relation> {
    const Schema schema = outer && outer->schema ? *outer->schema : Schema{};
    ASSIGN_OR_RETURN(shared_ptr<const SelectStatement>, body,
                     program->BindCommandInput(ctx, stmt, schema, binder));
    if (!compiled->Find(*body)) LowerCalls(*program, ctx, 0, 1, *compiled);
    SubqueryFn run;
    run.calls = compiled;
    return run(ctx, *body, outer);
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
  if (Valid() &&
      (output_.producer + 1 != nodes_.size() ||
       rg::any_of(nodes_, [](const Node& n) { return !n.regions.empty(); })))
    AnalyzeLiveness();
}

Status HighProgram::BuildRegions(TransactionContext& ctx,
                                 const RegionBinder& binder,
                                 const Schema* outer_alias,
                                 size_t capture_base) {
  struct Scope {
    size_t begin, end, base, depth, parent;
    string name;
    Schema work;
    optional<size_t> feedback;
    RegionBinder bind;
  };
  vector<Scope> scopes{
      {0, nodes_.size(), capture_base, 0, 0, {}, {}, {}, binder}};
  for (size_t s = 0; s < scopes.size(); ++s) {
    const auto scope = scopes[s];
    if (scope.depth > 128)
      return Err(SC::kInvalidArgument, "subquery nesting limit");
    for (size_t i = scope.begin; i < scope.end; ++i) {
      const auto source = nodes_[i].source;
      const auto op = nodes_[i].op;
      if (op == HighOp::kDelta) {
        size_t owner = s;
        while (owner && scopes[owner].name != nodes_[i].label)
          owner = scopes[owner].parent;
        const auto& loop = scopes[owner];
        if (!loop.feedback || *loop.feedback >= scope.begin ||
            nodes_[*loop.feedback].op != HighOp::kRecursiveCte ||
            loop.work.ColumnCount() != nodes_[i].schema.ColumnCount())
          return Err(SC::kInvalidArgument, "invalid High IR feedback edge");
        nodes_[i].feedback = loop.feedback;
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
            {begin, nodes_.size(), base, scope.depth + 1, s, name, work,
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
      if (op == HighOp::kApply && source && source->query)
        exprs.push_back(source->query);
      for (auto& stmt : exprs)
        RETURN_IF_FAIL(add(stmt, Region::Kind::kSubquery, outer, {}, {}));
      if (op == HighOp::kRecursiveCte && source && source->query) {
        ASSIGN_OR_RETURN(shared_ptr<const RecursiveTerms>, terms,
                         RecursiveTerms::Bind(source->name, source->query,
                                              source->depth.has_value()));
        nodes_[i].recursion = terms;
        RETURN_IF_FAIL(add(terms->anchor, Region::Kind::kAnchor, {}, {}, {}));
        if (!nodes_[i].regions.back().error.ok()) continue;
        Schema work = nodes_.back().schema;
        if (source->depth)
          work = work +
                 Schema("", {Column(source->depth->column, ValueType::kInt64)});
        for (auto& b : terms->anchors)
          RETURN_IF_FAIL(add(b.stmt, Region::Kind::kAnchor, {}, {}, {}));
        for (auto& b : terms->steps)
          RETURN_IF_FAIL(
              add(b.stmt, Region::Kind::kStep, {}, source->name, work));
      }
    }
  }
  return Status::kSuccess;
}

Status HighLowering::LowerInstruction(const HighProgram& high, size_t id,
                                      TransactionContext& ctx,
                                      PipelineGraph* graph, LoweredStream* out,
                                      vector<size_t>* output_slots) {
  const auto code = high.Instructions();
  RETURN_IF_FAIL(high.GetStatus());
  if (id >= code.size())
    return Err(SC::kInvalidArgument, "invalid High IR instruction");
  const auto& ins = code[id];
  const HighOp kind = ins.op;
  auto input_schema = [&](size_t i = 0) -> const Schema& {
    return code[ins.inputs[i].producer].schema;
  };
  if (kind == HighOp::kDelta) {
    if (!graph->state_plan || !ins.feedback)
      return Err(SC::kInvalidArgument, "unbound recursive delta");
    auto source = RegisterState(
        graph, make_shared<DeltaSource>(nullptr),
        [loop = *ins.feedback](PipelineSlots& slots) {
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
          [scan = ins.scan, label = ins.label,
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
                     OpenVectorScan(*ins.scan, ins.label, ins.schema, ctx));
    return ReturnSource(
        out, make_shared<StreamingExecutorSource>(std::move(cursor), ins.label),
        ins.schema);
  }
  // The immutable literal payload belongs to the program, including when
  // two consumers request independent cursors over a shared producer.
  if (kind == HighOp::kValues || kind == HighOp::kEmpty ||
      kind == HighOp::kDummyScan) {
    auto open = [kind, rows = ins.rows](PipelineContext*) -> Executor {
      if (kind == HighOp::kEmpty) return make_shared<EmptyResultExecutor>();
      if (kind == HighOp::kDummyScan)
        return make_shared<ValuesExecutor>(vector<Row>{Row({})});
      return make_shared<ValuesExecutor>(rows ? *rows : vector<Row>{});
    };
    const auto count =
        ins.rows ? ins.rows->size() : size_t(kind == HighOp::kDummyScan);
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
    const auto& fsp = ins.scan;
    if (fsp->table != nullptr && !fsp->lock_rows &&
        fsp->max_rows == kMaxSizeT && !fsp->reports_order &&
        !EnvOff("TINYLAMB_DISABLE_PARALLEL_SCAN")) {
      const bool explain_as_parallel = fsp->parallel_size;
      const bool fresh_stats =
          fsp->stats_rows > 0 &&
          fsp->generation == fsp->table->LayoutGeneration();
      auto src = MakeState<ParallelTableScanSource>(
          graph, fsp->table, ins.schema, fsp->projection,
          explain_as_parallel ? fsp->peek : vector<IntegerPeekCompare>{},
          /*pages_per_morsel=*/8, explain_as_parallel,
          fresh_stats ? optional<size_t>(fsp->stats_rows) : nullopt, ins.label);
      SetStreamSource(out, src, ins.schema);
      RecordSingleLeafOrigin(ins, std::move(src), graph, out);
      return Status::kSuccess;
    }
  }
  if (IsStreamingLeaf(kind)) {
    ASSIGN_OR_RETURN(shared_ptr<const PipelineGraph>, recovery,
                     LowerIndexFallback(kind, *ins.scan));
    auto open = [kind, label = ins.label, recovery](
                    TransactionContext* txn, shared_ptr<const HighScan> scan,
                    shared_ptr<const PipelineFrame> parent) {
      HighScan::Fallback fallback =
          [recovery, parent](TransactionContext& tx) -> Executor {
        if (!recovery) return HighLowering::Failed(Status::kInvalidArgument);
        return make_shared<PipelineExecutor>(
            &tx, recovery, parent ? parent : make_shared<PipelineFrame>());
      };
      return make_shared<StreamingExecutorSource>(
          txn ? scan->Open(kind, *txn, fallback) : nullptr, label,
          [scan, kind, fallback](PipelineContext* pctx) -> Executor {
            return pctx && pctx->txn ? scan->Open(kind, *pctx->txn, fallback)
                                     : nullptr;
          });
    };
    auto src = RegisterState(
        graph, open(graph->state_plan ? nullptr : &ctx, ins.scan, nullptr),
        [scan = ins.scan, open](PipelineSlots& slots) {
          if (!scan->where && scan->select.empty())
            return open(&slots.txn, scan, slots.frame);
          auto access = make_shared<HighScan>(*scan);
          access->where = slots.Bind(access->where);
          access->select = slots.Bind(access->select);
          return open(&slots.txn, std::move(access), slots.frame);
        });
    SetStreamSource(out, src, ins.schema);
    RecordSingleLeafOrigin(ins, std::move(src), graph, out);
    return Status::kSuccess;
  }
  const LowerCtx lower{
      .ctx = ctx, .graph = graph, .high = high, .consumer = &ins};

  if (kind == HighOp::kAlias) {
    const auto& rename = ins.source;
    if (ins.shared_cte) {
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
    if (TryBuildSplitVectorScan(high, ins, ctx, graph, out)) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    bool enforced = ins.predicate_enforced;
    // Optimizer parameter slots in a root are already bound. A repeatable
    // body may still read the activation, so its predicate must stay live.
    const bool late = graph->state_plan && ContainsParameterSlot(ins.predicate);
    if (!enforced && ins.predicate && !late) {
      const bool only_renames = rg::all_of(out->operators, [](const auto& op) {
        return Dyn<const RenameOp>(op.get()) != nullptr;
      });
      if (only_renames) {
        if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
            ptss != nullptr && ptss->TablePtr() != nullptr &&
            ptss->TablePtr()->SearchIndexCount() > 0 &&
            !EnvOff("TINYLAMB_DISABLE_SEARCH_INDEX")) {
          const Table& tbl = *ptss->TablePtr();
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
    if (!enforced && out->operators.empty() && !late) {
      if (auto* ses = Dyn<StreamingExecutorSource>(out->source.get())) {
        if (const auto* idx = Dyn<const IndexScan>(ses->Underlying().get())) {
          enforced = idx->EnforcesIntegerPredicate(ins.predicate);
        }
      } else if (auto* ptss = Dyn<ParallelTableScanSource>(out->source.get());
                 ptss != nullptr && ptss->ExplainAsParallel() &&
                 !EnvOff("TINYLAMB_DISABLE_WORKER_SCAN_FILTER") &&
                 !ContainsQuery(ins.predicate) && BytecodeEnabled()) {
        vector<Expression> conjuncts = SplitConjuncts(ins.predicate);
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
          auto filter =
              relational_detail::CompileScanFilter(conjuncts, out->schema);
          auto programs =
              relational_detail::CompileWorkerFilter(filter, out->schema);
          if (programs.complete) {
            ConfigureState(
                *graph,
                std::static_pointer_cast<ParallelTableScanSource>(out->source),
                [conjuncts = std::move(conjuncts), filter = std::move(filter),
                 programs = std::move(programs)](auto& scan) {
                  scan.SetRowFilter(conjuncts, filter, programs);
                });
            enforced = true;
          }
        }
      }
    }
    if (!enforced && ins.predicate && !late) {
      TryPushSelectionRowNumberLimit(ins, *graph, *out);
    }
    if (!enforced) {
      out->operators.push_back(
          MakeState<FilterOp>(graph, ins.predicate, out->schema));
    }
    return Status::kSuccess;
  }
  if (kind == HighOp::kMap) {
    vector<size_t> input_slots;
    const auto* node = lower.consumer;
    const bool direct = node && !node->projection.empty();
    const bool partial =
        direct && rg::find(node->live, uint8_t{0}) != node->live.end();
    // A fixed-width caller (e.g. a materialized CTE) needs the complete
    // projection even when ordinary consumers only request part of it.
    RETURN_IF_FAIL(
        lower.Input(out, partial && !output_slots ? nullptr : &input_slots));
    vector<NamedExpression> retained;
    if (partial && output_slots) {
      for (size_t i = 0; i < node->live.size(); ++i) {
        if (node->live[i]) {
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
    if (out->scan_origin.has_value()) {
      LoweredStream::ScanOrigin next_origin = std::move(*out->scan_origin);
      vector<size_t> remapped_idx(columns.size(), 0U);
      vector<ColumnName> remapped_col(columns.size());
      for (size_t i = 0; i < columns.size(); ++i) {
        const auto off =
            ResolveColumnExprOffset(src_schema, columns[i].expression);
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
    {
      vector<uint8_t> last_use;
      if (!direct && node && !node->inputs.empty()) {
        const auto& edge = node->inputs.front();
        if (input_slots.empty())
          last_use = edge.last_use;
        else
          for (size_t slot : input_slots)
            last_use.push_back(edge.last_use[slot]);
      }
      out->operators.push_back(
          MakeState<ProjectOp>(graph, columns, src_schema, last_use));
    }
    out->schema = schema;
    return Status::kSuccess;
  }
  if (kind == HighOp::kSlice) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    const bool has_limit = ins.has_limit;
    out->operators.push_back(
        MakeState<LimitOp>(graph, ins.limit, ins.offset, has_limit));
    out->scan_origin.reset();
    return Status::kSuccess;
  }
  if (kind == HighOp::kUniqueAdjacent) {
    RETURN_IF_FAIL(lower.Input(out));
    out->operators.push_back(MakeState<AdjacentDistinctOp>(graph));
    out->schema = ins.schema;
    out->scan_origin.reset();
    return Status::kSuccess;
  }
  if (kind == HighOp::kOrder) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    ASSIGN_OR_RETURN(vector<KeySpec>, keys,
                     ToSortKeySpecs(ins.order, output_slots));
    auto sink = MakeState<OocSortSink>(graph, std::move(keys), out->schema,
                                       nullopt, ins.offset, ins.label);
    return BreakWithSink(graph, out, std::move(sink), ins.label, out->schema);
  }
  if (kind == HighOp::kTopN) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    ASSIGN_OR_RETURN(vector<KeySpec>, keys,
                     ToSortKeySpecs(ins.order, output_slots));
    const char* label = ins.with_ties ? "TopNWithTies" : "TopN";
    TryPushTopNHintToGroupAgg(graph, *out, keys, ins.limit, ins.offset,
                              ins.with_ties);
    auto sink =
        MakeState<OocSortSink>(graph, std::move(keys), out->schema, ins.limit,
                               ins.offset, label, ins.with_ties);
    return BreakWithSink(graph, out, std::move(sink), label, out->schema);
  }
  if (kind == HighOp::kDistinct) {
    RETURN_IF_FAIL(lower.Input(out));
    const string label = ins.key_slots.empty() ? "Distinct" : "DistinctOn";
    auto sink = MakeState<OocDistinctSink>(graph, out->schema, ins.key_slots,
                                           label, ins.readers, ins.ordered);
    return BreakWithSink(graph, out, std::move(sink), label, ins.schema);
  }
  if (kind == HighOp::kReduce) {
    const bool has_compound_agg =
        rg::any_of(ins.columns, [](const NamedExpression& ne) {
          return !ne.expression || ne.expression->Type() != TT::kAggregateExp;
        });
    if (has_compound_agg) {
      vector<Expression> agg_owners;
      vector<NamedExpression> post_proj;
      const size_t gk_count = ins.groups.size();
      const Schema& final_schema = ins.schema;
      vector<Column> raw_cols;
      raw_cols.reserve(gk_count + ins.columns.size());
      post_proj.reserve(gk_count + ins.columns.size());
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
      for (const NamedExpression& ne : ins.columns) {
        ASSIGN_OR_RETURN(Expression, rewritten,
                         extract_aggs(extract_aggs, ne.expression));
        post_proj.emplace_back(ne.name, std::move(rewritten));
      }
      Expression rewritten_having;
      if (ins.predicate) {
        ASSIGN_OR_RETURN(Expression, rh,
                         extract_aggs(extract_aggs, ins.predicate));
        rewritten_having = std::move(rh);
      }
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
      auto group_key_exprs = ExtractGroupKeyExprs(ins.groups);
      auto group_key_origin = ProjectGroupKeyScanOrigin(
          ins, group_key_exprs, final_schema, out->schema, out->scan_origin);
      auto sink =
          MakeAggSink(graph, ins, out->schema, std::move(group_key_exprs),
                      std::move(agg_owners), raw_schema, true);
      RETURN_IF_FAIL(
          BreakWithSink(graph, out, std::move(sink), ins.label, raw_schema));
      RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, ins, raw_schema));
      if (rewritten_having) {
        out->operators.push_back(MakeState<FilterOp>(
            graph, std::move(rewritten_having), raw_schema));
      }
      out->operators.push_back(
          MakeState<ProjectOp>(graph, std::move(post_proj), raw_schema));
      out->schema = final_schema;
      out->scan_origin = std::move(group_key_origin);
      return Status::kSuccess;
    }
    vector<Expression> agg_owners;
    agg_owners.reserve(ins.columns.size());
    for (const NamedExpression& ne : ins.columns) {
      if (!ne.expression || ne.expression->Type() != TT::kAggregateExp) {
        return Err(SC::kNotImplemented,
                   "Unsupported aggregate expression shape");
      }
      agg_owners.push_back(ne.expression);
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
    auto group_key_exprs = ExtractGroupKeyExprs(ins.groups);
    const Schema& agg_schema = ins.schema;
    auto group_key_origin = ProjectGroupKeyScanOrigin(
        ins, group_key_exprs, agg_schema, out->schema, out->scan_origin);
    if (ins.groups.empty() && ins.columns.size() == 1 &&
        out->schema.ColumnCount() == 1 && out->operators.empty()) {
      const auto& ae = ins.columns[0].expression->AsAggregateExpression();
      if (ae.GetType() == AT::kCount && ae.Distinct() &&
          ResolveColumnExprOffset(out->schema, ae.Child()) == 0) {
        if (auto* ses = Dyn<StreamingExecutorSource>(out->source.get())) {
          if (auto* cov = Dyn<IndexOnlyScan>(ses->Underlying().get());
              cov != nullptr && cov->TryEnableKeyDeduplication()) {
            ses->DisableReset();
          }
        }
      }
    }
    if (ins.stream_aggregate && !group_key_exprs.empty() &&
        CanStreamCombineAggregates(agg_owners, out->schema)) {
      RETURN_IF_FAIL(ReturnSource(
          out,
          MakeState<OocStreamGroupAggSource>(
              graph, std::move(out->source), std::move(out->operators),
              out->schema, std::move(group_key_exprs), std::move(agg_owners),
              ins.predicate, agg_schema, ins.label, ins.explain,
              /*require_ordered_input=*/true),
          agg_schema));
      out->scan_origin = std::move(group_key_origin);
      return Status::kSuccess;
    }
    auto sink = MakeAggSink(graph, ins, out->schema, std::move(group_key_exprs),
                            std::move(agg_owners), agg_schema);
    const auto label = sink->Describe();
    RETURN_IF_FAIL(
        BreakWithSink(graph, out, std::move(sink), label, agg_schema));
    RETURN_IF_FAIL(AppendAggOrderSortIfNeeded(graph, out, ins, agg_schema));
    out->schema = agg_schema;
    out->scan_origin = std::move(group_key_origin);
    return Status::kSuccess;
  }
  if (kind == HighOp::kJoin) {
    const auto& prod = ins.join;
    if (ins.inputs.size() == 2 && !prod->lookup.has_value() &&
        ins.join_kind != JK::kSingle && ins.join_kind != JK::kMark &&
        !ins.inputs[0].keys.empty()) {
      OocHashJoinSpec spec =
          BuildEquiHashJoinSpec(ins, input_schema(), input_schema(1),
                                ins.inputs[0].keys, ins.inputs[1].keys);
      const bool build_left = spec.build_left;
      const bool use_semi = spec.semi_reduction &&
                            (spec.kind == JK::kSemi || spec.kind == JK::kAnti ||
                             spec.kind == JK::kNullAwareAnti);
      vector<size_t> left_layout, right_layout;
      auto lower_side = [&](bool left, LoweredStream* stream,
                            OocHashJoinSpec& join) -> Status {
        auto& layout = left ? left_layout : right_layout;
        RETURN_IF_FAIL(lower.Input(stream, output_slots ? &layout : nullptr,
                                   left ? 0 : 1));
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
      auto join_ctx = MakeHashState(graph, std::move(spec));
      join_ctx->build_source_weak = build_stream.source;
      join_ctx->SetBuildOpsExplain(build_stream.operators);
      const size_t build_stage = graph->stages.size();
      if (!use_semi) {
        // Schedule outer HashBuild before lowering probe_plan so dynamic
        // filters publish before any inner HashBuild scans its leaf.
        ScheduleHashBuild(graph, ins, join_ctx, std::move(build_stream.source),
                          std::move(build_stream.operators),
                          /*record_rpt=*/true);
      }
      LoweredStream probe_stream;
      RETURN_IF_FAIL(lower_side(!build_left, &probe_stream, join_ctx->spec));
      AttachJoinDynamicFilter(
          *prod,
          build_left ? join_ctx->spec.right_cols : join_ctx->spec.left_cols,
          probe_stream, &join_ctx->spec);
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
        auto semi_sink = MakeState<OocSemiProbeIntakeSink>(graph, join_ctx,
                                                           "SemiProbeIntake");
        PushStage(
            graph, "",
            rescan ? probe_stream.source : std::move(probe_stream.source),
            rescan ? probe_stream.operators : std::move(probe_stream.operators),
            std::move(semi_sink));
        ScheduleHashBuild(graph, ins, join_ctx, std::move(build_stream.source),
                          std::move(build_stream.operators),
                          /*record_rpt=*/false);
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
      if (!left_layout.empty() || !right_layout.empty()) {
        const size_t rw = join_ctx->spec.right_schema.ColumnCount();
        const size_t offset = input_schema().ColumnCount();
        for (size_t i = 0; i < lw; ++i)
          output_slots->push_back(left_layout.empty() ? i : left_layout[i]);
        for (size_t i = 0; i < rw; ++i)
          output_slots->push_back(offset +
                                  (right_layout.empty() ? i : right_layout[i]));
      }
      const bool pass_probe = !use_semi || join_ctx->semi_probe_rescan;
      const bool lifted_inner_residual = ins.predicate &&
                                         ins.join_kind == JK::kInner &&
                                         !join_ctx->spec.residual_predicate;
      SetStreamSource(
          out,
          MakeState<OocAdaptiveHashProbeSource>(
              graph, std::move(join_ctx),
              pass_probe ? std::move(probe_stream.source) : nullptr,
              pass_probe ? std::move(probe_stream.operators) : OpVec{},
              "HashJoin"),
          output_slots ? SelectSchema(ins.schema, *output_slots) : ins.schema);
      if (lifted_inner_residual) {
        out->operators.push_back(
            MakeState<FilterOp>(graph, ins.predicate, out->schema));
      }
      if (!use_semi && (ins.join_kind == JK::kInner ||
                        (ins.join_kind == JK::kSemi && !build_left))) {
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
        merge_side(probe_stream.scan_origin, build_left ? lw : 0);
        if (ins.join_kind == JK::kInner) {
          merge_side(build_stream.scan_origin, build_left ? 0 : lw);
        }
        if (!next_origin.leaves.empty()) {
          out->scan_origin = std::move(next_origin);
        }
      }
      return Status::kSuccess;
    }
    const bool empty_key_cross =
        ins.inputs.size() == 2 && !prod->lookup.has_value() &&
        ins.left_keys.empty() && ins.right_keys.empty();
    const bool keyed_single_or_mark =
        ins.inputs.size() == 2 && !prod->lookup.has_value() &&
        (ins.join_kind == JK::kSingle || ins.join_kind == JK::kMark) &&
        !ins.left_keys.empty() && !ins.right_keys.empty();
    if (empty_key_cross || keyed_single_or_mark) {
      if (ins.join_kind == JK::kNullAwareAnti && empty_key_cross) {
        return Err(SC::kInvalidArgument,
                   "Cross/BNL join does not support NullAwareAnti");
      }
      if (keyed_single_or_mark &&
          ins.left_keys.size() != ins.right_keys.size()) {
        return Err(SC::kInvalidArgument, "Mismatched join join key count");
      }
      LoweredStream left_stream;
      RETURN_IF_FAIL(lower.Input(&left_stream));
      LoweredStream right_stream;
      RETURN_IF_FAIL(lower.Input(&right_stream, nullptr, 1));
      Expression residual = ins.predicate;
      if (keyed_single_or_mark) {
        for (size_t i = 0; i < ins.left_keys.size(); ++i) {
          const bool ns = i < prod->null_safe.size() && prod->null_safe[i];
          const Expression eq =
              BinaryExpressionExp(ColumnValueExp(ins.left_keys[i]),
                                  ns ? BO::kIsNotDistinctFrom : BO::kEquals,
                                  ColumnValueExp(ins.right_keys[i]));
          residual =
              residual ? BinaryExpressionExp(eq, BO::kAnd, residual) : eq;
        }
      }
      const bool prefer_bnl = prod->nested_loop || residual != nullptr ||
                              ins.join_kind != JK::kInner;
      auto cross_ctx = MakeCrossJoinContext(
          graph, ins.join_kind, input_schema(), input_schema(1), ins.schema,
          std::move(residual), prefer_bnl, right_stream.source,
          right_stream.operators);
      if (ins.join_kind == JK::kRightOuter || ins.join_kind == JK::kFullOuter) {
        auto build_sink = MakeState<OocCrossJoinBuildSink>(graph, cross_ctx);
        PushStage(graph, "", std::move(right_stream.source),
                  std::move(right_stream.operators), std::move(build_sink));
        SetStreamSource(out,
                        MakeState<OocCrossJoinProbeSource>(
                            graph, std::move(cross_ctx),
                            ToInputStream(std::move(left_stream))),
                        ins.schema);
      } else {
        SetStreamSource(out,
                        MakeState<OocLazyCrossJoinSource>(
                            graph, std::move(cross_ctx),
                            ToInputStream(std::move(left_stream)),
                            ToInputStream(std::move(right_stream))),
                        ins.schema);
      }
      return Status::kSuccess;
    }
    if (prod->table != nullptr) {
      vector<slot_t> lkeys;
      vector<slot_t> rkeys;
      const bool ok_keys =
          ResolveKeyOffsets(input_schema(), ins.left_keys, &lkeys) &&
          ResolveKeyOffsets(prod->table->GetSchema(), ins.right_keys, &rkeys);
      const bool any_ns = rg::any_of(prod->null_safe, [](bool s) { return s; });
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
            }
          }
          const Table* rtbl = prod->table;
          const Index* ridx = prod->index;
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
              BuildState(
                  graph,
                  [lkeys = std::move(lkeys), rkeys = std::move(rkeys),
                   kind = ins.join_kind, key_null_safe = prod->null_safe,
                   left_schema = input_schema(),
                   probe_left = std::move(probe_left), rtbl, ridx,
                   probe_right = std::move(probe_right), seek, second_range_col,
                   explain = MakeWrappedExplain(std::move(header),
                                                std::move(explain_lsrc),
                                                std::move(explain_lops))](
                      SrcPtr lsrc, OpVec lops, Expression residual) {
                    return make_shared<LazyAdaptedPipelineSource>(
                        [=](PipelineContext* pctx) -> StatusOr<Executor> {
                          auto guard = pctx->txn->txn_.AcquireIndexReadGuard(
                              ridx->Root());
                          if (!guard.HoldsLock() ||
                              pctx->txn->txn_.IndexKeysMayBeStale(
                                  ridx->Root())) {
                            guard = {};
                            auto join_ctx = make_shared<OocHashJoinContext>(
                                BuildRightTableHashSpec(
                                    lkeys, rkeys, left_schema,
                                    rtbl->GetSchema(), kind, key_null_safe,
                                    residual));
                            auto build_sink = make_shared<OocHashBuildSink>(
                                join_ctx, "HashBuild");
                            RETURN_IF_FAIL(build_sink->Init(pctx, 1));
                            FullScan full_right(pctx->txn->txn_, *rtbl);
                            DataChunk chunk(rtbl->GetSchema(),
                                            kDefaultVectorSize);
                            while (full_right.NextBatch(
                                       &chunk, kDefaultVectorSize) > 0) {
                              RETURN_IF_FAIL(
                                  build_sink->Consume(pctx, 0, chunk));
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
                              std::move(guard)));
                        },
                        "LookupJoin", explain);
                  },
                  std::move(lsrc), std::move(lops), ins.predicate),
              ins.schema);
        }
      }
      if (ok_keys && !lkeys.empty()) {
        OocHashJoinSpec spec = BuildRightTableHashSpec(
            lkeys, rkeys, input_schema(), prod->table->GetSchema(),
            ins.join_kind, prod->null_safe, ins.predicate);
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
            {}, /*record_rpt=*/false);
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
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    if (output_slots && !output_slots->empty()) {
      for (size_t i = input_schema().ColumnCount();
           i < ins.schema.ColumnCount(); ++i)
        output_slots->push_back(i);
    }
    const auto window_schema =
        output_slots ? SelectSchema(ins.schema, *output_slots) : ins.schema;
    auto sink = MakeState<OocWindowSink>(
        graph, out->schema, window_schema, ins.columns, ins.ordered,
        ins.spill_capable, ins.budget, ins.partition_ordered);
    return BreakWithSink(graph, out, std::move(sink), "Window", window_schema);
  }
  if (kind == HighOp::kIncrementalSort) {
    RETURN_IF_FAIL(lower.Input(out, output_slots));
    ASSIGN_OR_RETURN(vector<KeySpec>, keys,
                     ToSortKeySpecs(ins.order, output_slots));
    ASSIGN_OR_RETURN(vector<KeySpec>, suffix,
                     ToSortKeySpecs(ins.suffix, output_slots));
    return ReturnSource(
        out,
        MakeState<IncrementalSortSource>(graph, std::move(out->source),
                                         std::move(out->operators), out->schema,
                                         std::move(keys), std::move(suffix)),
        out->schema);
  }
  if (kind == HighOp::kSet) {
    ASSIGN_OR_RETURN(vector<KeySpec>, keys, ToSortKeySpecs(ins.order));
    const auto& children = ins.inputs;
    if (children.empty()) {
      return ReturnSource(
          out,
          MakeState<RowVectorSource>(graph, vector<Row>{}, "SetOperationEmpty"),
          ins.schema);
    }
    if (ins.set_operation == SetOperationKind::kUnionAll) {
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
        if (ins.order.empty()) {
          auto* producer = Dyn<DeferredPipelineSource>(cs.source.get());
          while (producer && producer->UpstreamStageId()) {
            auto& writer = graph->stages[*producer->UpstreamStageId()];
            if (writer.output_binding.get() != producer) break;
            producer->DeferUntilOpen();
            producer = Dyn<DeferredPipelineSource>(writer.source.get());
          }
        }
        streams.push_back(ToInputStream(std::move(cs)));
      }
      const auto schema =
          output_slots ? SelectSchema(ins.schema, *output_slots) : ins.schema;
      SrcPtr src =
          ins.order.empty()
              ? std::static_pointer_cast<PipelineSource>(
                    MakeState<OocConcatSource>(graph, std::move(streams),
                                               schema))
              : MakeState<OocMergeAppendSource>(graph, std::move(streams),
                                                std::move(keys), schema);
      return ReturnSource(out, std::move(src), schema);
    }
    vector<Schema> child_schemas;
    child_schemas.reserve(children.size());
    for (const auto& child : children) {
      child_schemas.push_back(code[child.producer].schema);
    }
    auto coord = MakeState<OocSetOpCoordinator>(
        graph, ins.set_operation, ins.schema, std::move(child_schemas));
    for (size_t c = 0; c < children.size(); ++c) {
      const bool is_final = c + 1 == children.size();
      LoweredStream cs;
      RETURN_IF_FAIL(lower.Input(&cs, nullptr, c));
      auto sink =
          MakeState<OocSetOpInputSink>(graph, coord, c, is_final, nullptr);
      RETURN_IF_FAIL(BreakWithSink(
          graph, &cs, std::move(sink),
          is_final ? "SetOperation" : "SetOperationInput", ins.schema));
      if (!is_final) {
        coord->RegisterExplainSource(cs.source);
      } else {
        *out = std::move(cs);
      }
    }
    if (!ins.order.empty()) {
      auto sort_sink = MakeState<OocSortSink>(graph, std::move(keys),
                                              ins.schema, nullopt, 0, "Sort");
      RETURN_IF_FAIL(
          BreakWithSink(graph, out, std::move(sort_sink), "Sort", ins.schema));
    }
    return Status::kSuccess;
  }
  if (kind == HighOp::kIndexSkipScan) {
    RETURN_IF_FAIL(lower.Input(out));
    return ReturnSource(
        out,
        MakeState<IndexSkipScanSource>(graph, std::move(out->source),
                                       std::move(out->operators), ins.schema),
        ins.schema);
  }
  if (kind == HighOp::kMinMaxIndex) {
    RETURN_IF_FAIL(lower.Input(out));
    return ReturnSource(out,
                        MakeState<MinMaxIndexSource>(
                            graph, std::move(out->source),
                            std::move(out->operators), ins.schema, ins.offset),
                        ins.schema);
  }
  if (kind == HighOp::kBitmapScan) {
    if (ContainsParameterSlot(ins.scan->where)) {
      SetStreamSource(
          out,
          ScanState(graph, ctx, "FullScan",
                    [table = ins.scan->table](TransactionContext& tx) {
                      return make_shared<FullScan>(tx.txn_, *table);
                    }),
          ins.schema);
      if (ins.scan->where) {
        out->operators.push_back(MakeState<FilterOp>(
            graph, ins.scan->where, (*ins.scan->table).GetSchema()));
      }
      return Status::kSuccess;
    }
    vector<OocIndexRange> ranges;
    ranges.reserve(ins.scan->ranges.size());
    for (const HighScan::Range& r : ins.scan->ranges) {
      ranges.push_back(OocIndexRange{
          .index = r.index, .begin_key = r.begin_key, .end_key = r.end_key});
    }
    return ReturnSource(
        out,
        MakeState<OocBitmapScanSource>(
            graph, &(*ins.scan->table), std::move(ranges), ins.scan->intersect,
            ins.scan->where, ins.schema,
            MakeFullScanFallbackFactory(&(*ins.scan->table), ins.scan->where)),
        ins.schema);
  }
  if (kind == HighOp::kMultiIndexCoveringScan) {
    return ReturnSource(
        out,
        BuildState(
            graph,
            [scan = ins.scan, schema = ins.schema](Expression where) {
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
            ins.scan->where),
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
            ToInputStream(std::move(rstream)), lcols, rcols, ins.join_kind,
            input_schema().ColumnCount(), input_schema(1).ColumnCount(),
            ins.predicate,
            ins.predicate ? input_schema() + input_schema(1) : Schema(),
            ins.schema),
        ins.schema);
  }
  if (kind == HighOp::kBandJoin) {
    const auto& lcols = ins.inputs[0].keys;
    const auto& rcols = ins.inputs[1].keys;
    LoweredStream lstream;
    RETURN_IF_FAIL(lower.Input(&lstream));
    LoweredStream rstream;
    RETURN_IF_FAIL(lower.Input(&rstream, nullptr, 1));
    return ReturnSource(out,
                        MakeState<OocBandJoinSource>(
                            graph, ToInputStream(std::move(lstream)),
                            ToInputStream(std::move(rstream)), lcols.front(),
                            rcols.front(), ins.join->comparison, ins.predicate,
                            input_schema() + input_schema(1), ins.join_kind,
                            input_schema().ColumnCount(),
                            input_schema(1).ColumnCount(), ins.schema),
                        ins.schema);
  }
  if (kind == HighOp::kRecursiveCte) {
    const auto& terms = ins.recursion;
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
        MakeState<OocRecursiveCteSource>(graph, ins.source->name,
                                         shared_ptr<const PipelineLoop>(loop),
                                         ins.source->depth, ins.schema),
        ins.schema);
  }
  if (kind == HighOp::kApply) {
    const Schema outer_schema =
        ins.source->has_outer ? input_schema() : Schema();
    LoweredStream outer_stream;
    if (ins.source->has_outer) {
      RETURN_IF_FAIL(lower.Input(&outer_stream));
    } else {
      outer_stream.source = MakeSingleRowSource(graph);
    }
    optional<InStream> inner_in;
    if (ins.source->has_inner && ins.source->query == nullptr) {
      LoweredStream inner_stream;
      RETURN_IF_FAIL(
          lower.Input(&inner_stream, nullptr, ins.source->has_outer ? 1 : 0));
      inner_in = ToInputStream(std::move(inner_stream),
                               input_schema(ins.source->has_outer ? 1 : 0));
    }
    return ReturnSource(
        out,
        MakeState<OocApplySource>(
            graph, ToInputStream(std::move(outer_stream), outer_schema),
            std::move(inner_in), outer_schema, ins.source->query,
            ins.source->alias, ins.predicate, ins.join_kind, ins.schema),
        ins.schema);
  }
  if (kind == HighOp::kLateMaterializationJoin) {
    if (ins.join->table == nullptr) {
      return Err(SC::kInvalidArgument,
                 "late materialization join missing right table");
    }
    const Table* rtbl = ins.join->table;
    const Index* ridx = ins.join->index;
    vector<slot_t> lcols;
    vector<slot_t> rcols;
    const bool has_equi_keys =
        ins.join->identity != LateMaterializationIdentity::kRowId &&
        ResolveKeyOffsets(input_schema(), ins.left_keys, &lcols) &&
        ResolveKeyOffsets(rtbl->GetSchema(), ins.right_keys, &rcols) &&
        !lcols.empty() && lcols.size() == rcols.size();
    const LateMatRightProjection right_proj =
        has_equi_keys
            ? BuildLateMatRightProjection(*rtbl, ins.join->projection,
                                          input_schema(), ins.schema, rcols)
            : LateMatRightProjection{};
    const bool use_lookup =
        ins.join->identity == LateMaterializationIdentity::kRowId ||
        (ridx != nullptr && !ctx.txn_.IndexKeysMayBeStale(ridx->Root()));
    if (!use_lookup) {
      if (has_equi_keys && right_proj.keys_mapped) {
        OocHashJoinSpec spec = BuildRightTableHashSpec(
            lcols, right_proj.rkeys_in_out, input_schema(),
            right_proj.right_out, JK::kInner, {}, ins.predicate);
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
            {}, /*record_rpt=*/false);
        return ReturnSource(
            out,
            MakeState<OocAdaptiveHashProbeSource>(
                graph, std::move(join_ctx), std::move(probe_stream.source),
                std::move(probe_stream.operators), "HashJoin"),
            ins.schema);
      }
      LoweredStream left;
      RETURN_IF_FAIL(lower.Input(&left));
      auto make = [rtbl, proj = ins.join->projection, schema = input_schema(),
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
    if (ins.join->identity != LateMaterializationIdentity::kRowId &&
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
             right_proj, ident = ins.join->identity, rowid = ins.join->row_id,
             rproj = ins.join->projection, unique = ins.join->unique,
             left_schema = input_schema(), out_schema = ins.schema,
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
                                right_proj.right_out, JK::kInner, {}, pred));
                        auto build_sink = make_shared<OocHashBuildSink>(
                            join_ctx, "HashBuild");
                        RETURN_IF_FAIL(build_sink->Init(pctx, 1));
                        Projection full_right(
                            right_proj.proj_items, rtbl->GetSchema(),
                            make_shared<FullScan>(pctx->txn->txn_, *rtbl));
                        DataChunk chunk(right_proj.right_out,
                                        kDefaultVectorSize);
                        while (full_right.NextBatch(&chunk,
                                                    kDefaultVectorSize) > 0) {
                          RETURN_IF_FAIL(build_sink->Consume(pctx, 0, chunk));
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
  if (kind == HighOp::kZigZagJoin) {
    const auto& lcols = ins.inputs[0].keys;
    const auto& rcols = ins.inputs[1].keys;
    const Index* li = ins.join->left_index;
    const Index* ri = ins.join->index;
    const bool stale =
        (li != nullptr && ctx.txn_.IndexKeysMayBeStale(li->Root())) ||
        (ri != nullptr && ctx.txn_.IndexKeysMayBeStale(ri->Root()));
    LoweredStream lstream;
    RETURN_IF_FAIL(lower.Input(&lstream));
    LoweredStream rstream;
    RETURN_IF_FAIL(lower.Input(&rstream, nullptr, 1));
    if (!stale) {
      SetStreamSource(
          out,
          BuildState(
              graph,
              [lcol = lcols.front(), rcol = rcols.front(),
               op = ins.join->comparison,
               residual_schema = input_schema() + input_schema(1),
               out_schema = ins.schema](SrcPtr lsrc, OpVec lops, SrcPtr rsrc,
                                        OpVec rops, Expression pred) {
                return make_shared<LazyAdaptedPipelineSource>(
                    [=](PipelineContext* pctx) -> StatusOr<Executor> {
                      return Executor(make_shared<ZigZagJoin>(
                          MakeStreamExec(pctx, lsrc, lops, "PipelineLeft"),
                          lcol,
                          MakeStreamExec(pctx, rsrc, rops, "PipelineRight"),
                          rcol, op, pred, residual_schema, out_schema));
                    },
                    "ZigZagJoin");
              },
              std::move(lstream.source), std::move(lstream.operators),
              std::move(rstream.source), std::move(rstream.operators),
              ins.predicate),
          ins.schema);
    } else {
      auto cross_ctx = MakeCrossJoinContext(graph, JK::kInner, input_schema(),
                                            input_schema(1), ins.schema,
                                            ins.predicate, /*prefer_bnl=*/true,
                                            rstream.source, rstream.operators);
      SetStreamSource(
          out,
          MakeState<OocLazyCrossJoinSource>(graph, std::move(cross_ctx),
                                            ToInputStream(std::move(lstream)),
                                            ToInputStream(std::move(rstream))),
          ins.schema);
    }
    return Status::kSuccess;
  }
  if (kind == HighOp::kSample && !ins.inputs.empty()) {
    LoweredStream cs;
    RETURN_IF_FAIL(lower.Input(&cs));
    std::ostringstream oss;
    oss << "Sample: ";
    (*ins.source->sample).Dump(oss);
    auto csrc = std::move(cs.source);
    auto cops = std::move(cs.operators);
    auto explain_csrc = csrc;
    auto explain_cops = cops;
    return ReturnSource(
        out,
        BuildState(
            graph,
            [child_schema = input_schema(), spec = (*ins.source->sample),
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
    if (!ins.source->name.empty()) {
      header += " AS " + ins.source->name;
    }
    if (!ins.source->alias.empty()) {
      header += " WITH OFFSET " + ins.source->alias;
    }
    auto csrc = std::move(cs.source);
    auto cops = std::move(cs.operators);
    auto explain_csrc = csrc;
    auto explain_cops = cops;
    return ReturnSource(
        out,
        BuildState(
            graph,
            [child_schema, alias = ins.source->name,
             offset_alias = ins.source->alias,
             left_outer = ins.source->left_outer, section = ins.source->section,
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
  RETURN_IF_FAIL(high.GetStatus());
  if (high.Instructions().empty())
    return ReturnSource(out, make_shared<EmptyPipelineSource>(), Schema());
  const auto& input = high.Output();
  if (rg::find(input.required, uint8_t{0}) == input.required.end())
    return LowerInstruction(high, input.producer, ctx, graph, out);
  vector<size_t> layout;
  RETURN_IF_FAIL(
      LowerInstruction(high, input.producer, ctx, graph, out, &layout));
  return graph->BindInputColumns(input, *out, layout, false,
                                 g_rpt_tracker != nullptr);
}

Status HighLowering::LowerHigh(const HighQuery& query, TransactionContext& ctx,
                               PipelineGraph* graph) {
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
    if (edge.input) RETURN_IF_FAIL(edge.input->GetStatus());
    if (!edge.target || edge.input.has_value() == bool(edge.build) ||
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
  LoweredStream output;
  RptLoweringTracker tracker;
  vector<std::pair<shared_ptr<OocTransferFilterBuildSink>, uint64_t>>
      standalone_sinks;
  {
    RptLoweringTracker* prev = g_rpt_tracker;
    g_rpt_tracker = query.transfers.empty() ? nullptr : &tracker;
    const ScopeExit restore([prev] { g_rpt_tracker = prev; });
    for (const HighTransfer& edge : query.transfers) {
      if (!edge.input) continue;
      tracker.recording_transfer_scan = true;
      tracker.transfer_leaf_sources.clear();
      LoweredStream xfer;
      RETURN_IF_FAIL(LowerOutput(ctx, graph, &xfer, *edge.input));
      tracker.recording_transfer_scan = false;
      if (const auto it = tracker.transfer_leaf_sources.find(edge.source);
          it != tracker.transfer_leaf_sources.end()) {
        for (const auto& [prev_sink, dst_leaf] : standalone_sinks) {
          if (dst_leaf == edge.source) {
            for (const auto& src : it->second) {
              prev_sink->AddTarget(src);
            }
          }
        }
      }
      auto sink = make_shared<OocTransferFilterBuildSink>(
          edge.src_key_slots, edge.dst_key_slots, edge.key_types,
          edge.backward ? "RptTransferBuildBwd" : "RptTransferBuild");
      PushStage(graph, "", std::move(xfer.source), std::move(xfer.operators),
                sink);
      standalone_sinks.emplace_back(std::move(sink), edge.target);
    }
    RETURN_IF_FAIL(LowerOutput(ctx, graph, &output, high));
  }
  for (const auto& [sink, dst_leaf] : standalone_sinks) {
    if (const auto it = tracker.main_leaf_sources.find(dst_leaf);
        it != tracker.main_leaf_sources.end()) {
      for (const auto& target : it->second) {
        sink->AddTarget(target);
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
        if (!dst_src ||
            rg::any_of(spec.runtime_filter_bindings, [&](const auto& b) {
              return b.key_index == key_idx &&
                     b.probe_leaf_col == edge.dst_key_slots[k] &&
                     b.probe_target == dst_src;
            })) {
          continue;
        }
        graph->RequirePublication(jb.build_stage_id, dst_src.get());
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
  PushStage(graph, "Output", std::move(output.source),
            std::move(output.operators), nullptr);
  graph->output_schema = std::move(output.schema);
  FinalizeGraphPasses(query.memory, graph);
  return Status::kSuccess;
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
  size_t raw_est =
      std::max(SaturatingAdd(memory.working_set, memory.extra), memory.stream);
  if (!raw_est && !memory.known_empty) raw_est = kUnknownCardinalityGrantFloor;
  if (graph->requested_dop > 1 && !memory.known_empty) {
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
    if (stage.sink)
      raw_est = std::max(raw_est,
                         stage.sink->PreferredGrantBytes(graph->requested_dop));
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
