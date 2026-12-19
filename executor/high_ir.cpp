/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/high_ir.hpp"

#include <algorithm>
#include <sstream>
#include <unordered_map>
#include <utility>

#include "common/join_kind.hpp"
#include "common/platform/process.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/index_skip_scan_plan.hpp"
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
#include "plan/window_plan.hpp"
#include "plan/zigzag_join_plan.hpp"
namespace tinylamb {
using namespace high_detail;
namespace {
using PK = PlanKind;
using TT = TypeTag;
using std::make_shared;
using std::optional;
using std::vector;
namespace rg = std::ranges;
template <typename T>
const T* As(const PlanBase* b) noexcept {
  return static_cast<const T*>(b);
}
bool EnvOff(const char* name) { return platform::EnvTruthy(name); }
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

class BoundFragment final : public PlanBase {
 public:
  BoundFragment(Plan input, HighProgram::Tail instructions)
      : child(std::move(input)),
        code(std::move(instructions)),
        stats_(OutputStats()) {}
  const Table* ScanSource() const override { return nullptr; }
  const TableStatistics& GetStats() const override { return stats_; }
  const Schema& GetSchema() const override { return code.back().schema; }
  size_t AccessRowCount() const override {
    return child ? child->AccessRowCount() : EmitRowCount();
  }
  size_t EmitRowCount() const override { return stats_.Rows(); }
  bool ContainsParameterSlots() const override {
    if (child && child->ContainsParameterSlots()) return true;
    for (const auto& n : code) {
      if (ContainsParameterSlot(n.predicate)) return true;
      for (const auto* list : {&n.groups, &n.columns})
        for (const auto& v : *list)
          if (ContainsParameterSlot(v.expression)) return true;
      for (const auto& term : n.order)
        if (ContainsParameterSlot(term.expression)) return true;
    }
    return false;
  }
  void Dump(std::ostream& o, int indent) const override {
    o << Indent(indent) << ToString() << '\n';
    if (child) child->Dump(o, indent + 2);
  }
  std::string ToString() const override {
    return code.back().label.empty() ? "High IR" : code.back().label;
  }
  bool DependsOnClusteredOrder() const override {
    if (DependsOnSnapshotProof()) return true;
    if (!child) return false;
    if (child->DependsOnClusteredOrder()) return true;
    if (child->OrderIsMeasured()) {
      for (const auto& op : code) {
        if (op.op == HighOp::kSlice || op.op == HighOp::kDistinct ||
            op.op == HighOp::kWindow || op.op == HighOp::kOrder ||
            op.op == HighOp::kIncrementalSort) {
          return true;
        }
      }
    }
    return false;
  }
  bool HasGroupedAggregation() const noexcept override {
    if (!child) return false;
    bool saw_reduce = false;
    for (const auto& op : code) {
      switch (op.op) {
        case HighOp::kFilter:
        case HighOp::kAlias:
        case HighOp::kMap:
          break;
        case HighOp::kReduce:
          if (op.groups.empty()) return false;
          saw_reduce = true;
          break;
        case HighOp::kDistinct:
          if (!op.columns.empty()) return false;
          break;
        default:
          return false;
      }
    }
    return saw_reduce || child->HasGroupedAggregation();
  }
  Plan FilterTransparentChild(
      std::vector<size_t>* out_to_child_slot) const override {
    if (!child) return nullptr;
    constexpr size_t kNoSlot = std::numeric_limits<size_t>::max();
    const Schema* cur_schema = &child->GetSchema();
    std::vector<size_t> cur_map(cur_schema->ColumnCount());
    for (size_t i = 0; i < cur_map.size(); ++i) cur_map[i] = i;
    for (const auto& op : code) {
      switch (op.op) {
        case HighOp::kFilter:
        case HighOp::kAlias:
          cur_schema = &op.schema;
          break;
        case HighOp::kDistinct:
          if (!op.columns.empty()) return nullptr;
          cur_schema = &op.schema;
          break;
        case HighOp::kMap: {
          std::vector<size_t> next_map(op.schema.ColumnCount(), kNoSlot);
          for (size_t i = 0; i < op.columns.size() && i < next_map.size();
               ++i) {
            const Expression& e = op.columns[i].expression;
            if (e && e->NodeKind() == TypeTag::kColumnValue) {
              const int off =
                  cur_schema->Offset(e->AsColumnValue().GetColumnName());
              if (off >= 0 && static_cast<size_t>(off) < cur_map.size()) {
                next_map[i] = cur_map[static_cast<size_t>(off)];
              }
            }
          }
          cur_map = std::move(next_map);
          cur_schema = &op.schema;
          break;
        }
        case HighOp::kReduce: {
          if (op.groups.empty()) return nullptr;
          std::vector<size_t> next_map(op.schema.ColumnCount(), kNoSlot);
          for (size_t i = 0; i < op.groups.size() && i < next_map.size(); ++i) {
            const Expression& e = op.groups[i].expression;
            if (e && e->NodeKind() == TypeTag::kColumnValue) {
              const int off =
                  cur_schema->Offset(e->AsColumnValue().GetColumnName());
              if (off >= 0 && static_cast<size_t>(off) < cur_map.size()) {
                next_map[i] = cur_map[static_cast<size_t>(off)];
              }
            }
          }
          cur_map = std::move(next_map);
          cur_schema = &op.schema;
          break;
        }
        default:
          return nullptr;
      }
    }
    if (out_to_child_slot != nullptr) {
      *out_to_child_slot = std::move(cur_map);
    }
    return child;
  }
  const Plan child;
  const HighProgram::Tail code;

 private:
  TableStatistics OutputStats() const {
    if (!child) {
      const auto& scan = code.front().scan;
      return plan_detail::MakeSchemaStats(
          GetSchema(),
          scan && scan->vector_search ? scan->vector_search->top_k : 1);
    }
    auto stats = child->GetStats();
    const Schema* source = &child->GetSchema();
    for (const auto& op : code) {
      if (op.op == HighOp::kReduce) {
        const size_t rows =
            op.groups.empty()
                ? 1
                : (op.group_domain ? op.group_domain : stats.Rows());
        stats = plan_detail::GroupedStats(stats, *source, op.groups, op.schema,
                                          rows);
      } else if (op.op == HighOp::kMap) {
        stats =
            plan_detail::ProjectedStats(stats, *source, op.columns, op.schema);
      } else if (op.op == HighOp::kSlice || op.op == HighOp::kTopN) {
        size_t rows = stats.Rows() - std::min(stats.Rows(), op.offset);
        if (op.has_limit && !op.with_ties) rows = std::min(rows, op.limit);
        stats = stats.ScaleCardinality(rows);
      } else if (op.schema.ColumnCount() != stats.Columns()) {
        stats = plan_detail::MakeSchemaStats(op.schema, stats.Rows());
      }
      source = &op.schema;
    }
    return stats;
  }
  TableStatistics stats_;
};
bool HasUnestimatedInput(  // NOLINT(misc-no-recursion)
    const PlanBase* base, size_t depth = 0) noexcept {
  if (base == nullptr || depth >= 64) {
    return false;
  }
  if (const PlanBase* c = StreamingUnaryChild(base)) {
    return HasUnestimatedInput(c, depth + 1);
  }
  if (const PlanBase* c = WholeChildBufferedInput(base)) {
    return HasUnestimatedInput(c, depth + 1);
  }
  switch (base->NodeKind()) {
    case PK::kOther:
      return true;
    case PK::kSetOperation:
      return rg::any_of(As<SetOperationPlan>(base)->Children(),
                        [depth](const Plan& ch) {
                          return HasUnestimatedInput(ch.get(), depth + 1);
                        });
    case PK::kTopN:
      return HasUnestimatedInput(As<TopNPlan>(base)->Child().get(), depth + 1);
    case PK::kDistinct:
      return HasUnestimatedInput(As<DistinctPlan>(base)->Child().get(),
                                 depth + 1);
    default:
      return false;
  }
}

size_t FloorIfUnknown(size_t own, const PlanBase* child) noexcept {
  if (HasUnestimatedInput(child)) {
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
    case PK::kOther: {
      const auto* part = dynamic_cast<const BoundFragment*>(base);
      return part ? EstimatePlanMemoryBytes(part->child.get(), depth + 1) : 0;
    }
    case PK::kTopN: {
      const auto* topn = As<TopNPlan>(base);
      const PlanBase* child = topn->Child().get();
      const bool unknown_child = HasUnestimatedInput(child);
      const size_t child_rows = child != nullptr ? child->EmitRowCount() : 0;
      const size_t keep_cap = SaturatingAdd(topn->Limit(), topn->Offset());
      const size_t buffered =
          topn->WithTies()
              ? child_rows
              : (unknown_child ? keep_cap : std::min(child_rows, keep_cap));
      const size_t cols =
          (child != nullptr ? child : base)->GetSchema().ColumnCount();
      size_t own = EstimateRowSetMemoryBytes(buffered, cols);
      if (topn->WithTies()) {
        own = FloorIfUnknown(own, child);
      } else if (unknown_child) {
        // Bound fragments can have uncertain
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

void BindHighProperties(const PlanBase& plan, HighProgram::Node& ins) {
  if (ins.op == HighOp::kDistinct) {
    const auto& dist = static_cast<const DistinctPlan&>(plan);
    if (!dist.HasDistinctOn() && ChildOrderedOnAllColumns(dist.Child()))
      ins.op = HighOp::kUniqueAdjacent;
    else
      ins.ordered = ChildHasAnyOrder(dist.Child());
  } else if (ins.op == HighOp::kWindow) {
    const auto& win = static_cast<const WindowPlan&>(plan);
    ins.spill_capable = win.SpillCapable();
    ins.budget = win.Memory().memory_budget_bytes;
    ins.ordered = !ins.spill_capable && ChildHasAnyOrder(win.GetSource());
    if (win.CallsShareOnePartitionKey() && !ins.columns.empty()) {
      const auto& first = ins.columns[0].expression;
      if (first && first->Type() == TT::kWindowFunctionExp)
        ins.partition_ordered = ChildOrderedOnExpressions(
            win.GetSource(),
            first->AsWindowFunctionCallExpression().partition_by);
    }
  } else if (ins.op == HighOp::kReduce) {
    const auto& agg = static_cast<const AggregationPlan&>(plan);
    ins.label = agg.StrategyName();
    if (agg.Child() && !agg.GroupKeys().empty()) {
      ins.input_rows = agg.Child()->EmitRowCount();
      ins.group_domain = agg.EmitRowCount();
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
            ins.group_domain =
                std::max(ins.group_domain,
                         SaturatingAdd(c.Distinct(), c.NullCount() != 0));
        }
      }
    }
    ins.explain = agg.ToString();
    ins.ordered = agg.Strategy() != AggregationStrategy::kHash;
    ins.case_insensitive = agg.OrderCollation() == Collation::kCaseInsensitive;
    if (agg.Strategy() == AggregationStrategy::kStream && agg.Child() &&
        !ins.groups.empty()) {
      auto keys = ExtractGroupKeyExprs(ins.groups);
      ins.stream_aggregate =
          ins.case_insensitive ==
              (agg.Child()->OrderCollation() == Collation::kCaseInsensitive) &&
          agg.Child()->IsOrderedBy(keys, vector<bool>(keys.size(), true),
                                   vector<optional<bool>>(keys.size(), true));
    }
  } else if (ins.op == HighOp::kZigZagJoin) {
    const auto& join = static_cast<const ZigZagJoinPlan&>(plan);
    auto info = make_shared<HighJoin>();
    info->comparison = join.Operation();
    info->left_index = ZigZagIndexOf(join.Left());
    info->index = ZigZagIndexOf(join.Right());
    ins.join = std::move(info);
  }
}

}  // namespace
Status PipelineLowering::LowerNode(const Plan& plan, TransactionContext& ctx,
                                   const HighBinder& hook, PipelineGraph* graph,
                                   LoweredStream* out) {
  return LowerOutput(ctx, graph, out, ImportHigh(plan, {}, hook));
}

HighQuery PipelineLowering::Bind(
    const Plan& plan, TransactionContext& ctx, const HighBinder& binder,
    HighProgram::Tail tail, const PipelineContext::SubqueryExecuteFn& scope) {
  HighQuery query{ImportHigh(plan, std::move(tail), binder), {}, {}};
  query.program.BindRegions(ctx, scope.bind,
                            scope.outer_alias ? &*scope.outer_alias : nullptr);
  query.memory.working_set = EstimatePlanMemoryBytes(plan.get());
  // A shared producer contributes once, even across multiple set inputs.
  const auto main_end =
      query.program.Valid() && !query.program.Instructions().empty()
          ? query.program.Output().producer + 1
          : 0;
  for (const auto& node : query.program.Instructions().first(main_end)) {
    query.memory.working_set =
        SaturatingAdd(query.memory.working_set, node.working_set_bytes);
  }
  query.memory.stream = EstimateStreamMemoryBytes(plan.get());
  query.memory.known_empty = IsKnownZeroRowPlan(plan.get());
  if (!plan || EnvOff("TINYLAMB_DISABLE_RPT")) return query;
  RptTransferOptions options;
  if (EnvOff("TINYLAMB_DISABLE_RPT_BACKWARD")) options.enable_backward = false;
  auto rpt = ExtractRptForwardPlan(plan, options);
  for (auto& edge : rpt.edges) {
    if (!edge.dst_leaf || edge.src_key_slots.empty()) continue;
    HighTransfer transfer;
    if (const auto* join = edge.producer_join) {
      transfer.build = join->ResourceId();
      transfer.build_left = edge.producer_builds_left;
    } else {
      if (!edge.src_subtree || !edge.src_leaf) continue;
      transfer.source = edge.src_leaf->ResourceId();
      transfer.input = ImportHigh(edge.src_subtree, {}, binder);
    }
    transfer.target = edge.dst_leaf->ResourceId();
    transfer.src_key_slots = std::move(edge.src_key_slots);
    transfer.dst_key_slots = std::move(edge.dst_key_slots);
    transfer.key_types = std::move(edge.key_types);
    transfer.backward = edge.direction == RptTransferDirection::kBackward;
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
    auto& n = append(options.post_distinct_key_cols.empty() &&
                             ChildOrderedOnAllColumns(plan)
                         ? HighOp::kUniqueAdjacent
                         : HighOp::kDistinct);
    n.key_slots = options.post_distinct_key_cols;
    n.ordered = options.post_sort_keys.empty() && ChildHasAnyOrder(plan);
  }
  if (!options.post_sort_keys.empty() || options.post_limit ||
      options.post_offset) {
    auto& n = append(options.post_sort_keys.empty() ? HighOp::kSlice
                     : options.post_limit           ? HighOp::kTopN
                                                    : HighOp::kOrder);
    n.has_limit = options.post_limit.has_value();
    n.limit = options.post_limit.value_or(0);
    n.offset = options.post_offset;
    n.label = "Sort";
    for (const auto& k : options.post_sort_keys)
      n.order.push_back({k.expression, k.ascending, k.nulls_first, k.collation,
                         k.column_slot});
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
  auto tail = BindOutput(plan, options);
  size_t extra_est =
      (options.apply_post_distinct || !options.post_sort_keys.empty())
          ? EstimateStreamMemoryBytes(plan.get())
          : 0;
  if ((options.apply_post_distinct || !options.post_sort_keys.empty()) &&
      HasUnestimatedInput(plan.get())) {
    const size_t unknown_floor =
        (!options.apply_post_distinct && options.post_limit.has_value())
            ? size_t{4} << 20
            : kUnknownCardinalityGrantFloor;
    extra_est = std::max(extra_est, unknown_floor);
  }
  auto query = Bind(plan, ctx, options.bind_high, std::move(tail),
                    graph.subquery_executor);
  query.memory.extra = extra_est;
  RETURN_IF_FAIL(LowerHigh(query, ctx, &graph));
  return graph;
}

StatusOr<Executor> PipelineLowering::LowerToExecutor(
    const Plan& plan, TransactionContext& ctx,
    const PipelineLoweringOptions& options) {
  ASSIGN_OR_RETURN(PipelineGraph, graph, Lower(plan, ctx, options));
  return Executor(make_shared<PipelineExecutor>(&ctx, std::move(graph)));
}

Plan BindHighTail(Plan input, HighProgram::Tail tail) {
  if (tail.empty()) return input;
  return std::make_shared<BoundFragment>(std::move(input), std::move(tail));
}
Plan BindHighLeaf(HighProgram::Node leaf) {
  HighProgram::Tail code;
  code.push_back(std::move(leaf));
  return BindHighTail({}, std::move(code));
}

namespace {
using Kind = PlanKind;
HighOp ImportOp(PlanKind kind) {
  switch (kind) {
    case Kind::kOther:
      return HighOp::kInvalid;
    case Kind::kFullScan:
      return HighOp::kScan;
    case Kind::kIndexScan:
      return HighOp::kIndexScan;
    case Kind::kIndexOnlyScan:
      return HighOp::kIndexOnlyScan;
    case Kind::kIndexSkipScan:
      return HighOp::kIndexSkipScan;
    case Kind::kBitmapScan:
      return HighOp::kBitmapScan;
    case Kind::kMultiIndexCoveringScan:
      return HighOp::kMultiIndexCoveringScan;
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
      return HighOp::kDistinct;
    case Kind::kSortDistinct:
      return HighOp::kUniqueAdjacent;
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
    case Kind::kZigZagJoin:
      return HighOp::kZigZagJoin;
    case Kind::kLateMaterializationJoin:
      return HighOp::kLateMaterializationJoin;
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
  switch (p.NodeKind()) {
    case Kind::kFullScan: {
      const auto& scan = static_cast<const FullScanPlan&>(p);
      s.max_rows = scan.MaxRows();
      s.projection = scan.Projection();
      s.peek = scan.PeekCompares();
      s.lock_rows = scan.LockRows();
      s.wait = scan.WaitForWriteIntent();
      s.clustered = scan.ClusteredColumn();
      s.reports_order = scan.ReportsClusteredOrder();
      s.stats_rows = scan.GetStats().Rows();
      s.parallel_size = s.stats_rows >= kParallelScanMinRows;
      s.generation = scan.GetStats().LayoutGeneration();
      break;
    }
    case Kind::kIndexScan: {
      const auto& scan = static_cast<const IndexScanPlan&>(p);
      seek(scan);
      s.lock_rows = scan.LockRows();
      s.wait = scan.WaitForWriteIntent();
      s.points = scan.PointRanges();
      s.estimated_rows = scan.EmitRowCount();
      s.max_rows = scan.LimitHint();
      break;
    }
    case Kind::kIndexOnlyScan:
      seek(static_cast<const IndexOnlyScanPlan&>(p));
      break;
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
    default:
      break;
  }
  return s;
}

namespace {
struct Importer {
  using Node = HighProgram::Node;
  std::vector<Node> nodes_;
  std::unordered_map<const PlanBase*, size_t> ids_;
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
  std::vector<Node> Build(const Plan& root, HighProgram::Tail tail) {
    if (!root) return {};
    Append(Add(root), std::move(tail));
    return std::move(nodes_);
  }
};
}  // namespace

HighProgram ImportHigh(const Plan& plan, HighProgram::Tail tail,
                       const HighBinder& binder) {
  return HighProgram(Importer(binder).Build(plan, std::move(tail)));
}

size_t Importer::Add(const Plan& binding) {
  const auto* p = binding.get();
  if (const auto it = ids_.find(p); it != ids_.end()) return it->second;
  auto append = [&](const Plan& child, HighProgram::Tail tail) {
    std::optional<size_t> producer;
    if (child) producer = Add(child);
    const auto id = Append(producer, std::move(tail));
    nodes_[id].resource_id = p->ResourceId();
    ids_.emplace(p, id);
    return id;
  };
  if (p->NodeKind() == Kind::kOther) {
    if (const auto* part = dynamic_cast<const BoundFragment*>(p))
      return append(part->child, part->code);
  }
  if (binder) {
    auto expansion = binder(binding);
    if (!expansion.empty()) {
      Plan child;
      if (p->NodeKind() == Kind::kGroupBy)
        child = static_cast<const GroupByPlan*>(p)->Child();
      return append(child, std::move(expansion));
    }
  }
  Node node;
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
  auto binary = [&](const auto& join) {
    input(join.Left());
    input(join.Right());
  };
  switch (p->NodeKind()) {
    case Kind::kGroupBy:
      // Only the SQL binder knows how to expand an unbound grouped statement.
      // Leave it without operands so verification rejects it before execution.
      break;
    case Kind::kOther:
      break;  // Unknown nodes have no executable representation.
    case Kind::kFullScan:
    case Kind::kIndexScan:
    case Kind::kIndexOnlyScan:
    case Kind::kSkipScanDistinct:
    case Kind::kBitmapScan:
    case Kind::kMultiIndexCoveringScan:
      node.scan = std::make_shared<HighScan>(ImportScan(*p));
      node.label = p->ToString();
      break;
    case Kind::kValues:
      node.rows = static_cast<const ValuesPlan*>(p)->SharedRows();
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
      break;
    }
    case Kind::kLimit: {
      const auto& ins = *static_cast<const LimitPlan*>(p);
      node.limit = ins.LimitCount();
      node.has_limit = node.limit > 0;
      node.offset = ins.LimitOffset();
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
      node.source = std::move(source);
      if (ins.IsSharedCte() && ins.GetSource())
        node.shared_cte = ins.GetSource()->ResourceId();
      node.label = ins.ToString();
      input(ins.GetSource());
      break;
    }
    case Kind::kWindow: {
      const auto& ins = *static_cast<const WindowPlan*>(p);
      node.columns = ins.WindowOutputs();
      input(ins.GetSource());
      break;
    }
    case Kind::kSort: {
      const auto& ins = *static_cast<const SortPlan*>(p);
      order(ins.Keys(), node.order);
      node.label = ins.StrategyName();
      input(ins.Child());
      break;
    }
    case Kind::kIncrementalSort: {
      const auto& ins = *static_cast<const IncrementalSortPlan*>(p);
      order(ins.PrefixKeys(), node.order);
      order(ins.SuffixKeys(), node.suffix);
      input(ins.Child());
      break;
    }
    case Kind::kTopN: {
      const auto& ins = *static_cast<const TopNPlan*>(p);
      order(ins.Keys(), node.order);
      node.limit = ins.Limit();
      node.offset = ins.Offset();
      node.with_ties = ins.WithTies();
      input(ins.Child());
      break;
    }
    case Kind::kDistinct:
      node.readers = static_cast<const DistinctPlan*>(p)->DistinctOn();
      input(static_cast<const DistinctPlan*>(p)->Child());
      break;
    case Kind::kSortDistinct:
      input(static_cast<const SortDistinctPlan*>(p)->Child());
      break;
    case Kind::kAggregation: {
      const auto& ins = *static_cast<const AggregationPlan*>(p);
      node.columns = ins.Aggregates();
      node.groups = ins.GroupKeys();
      node.predicate = ins.Having();
      input(ins.Child());
      break;
    }
    case Kind::kSample: {
      const auto& ins = *static_cast<const SamplePlan*>(p);
      auto source = std::make_shared<HighSource>();
      source->sample = ins.Spec();
      node.source = std::move(source);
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
      node.source = std::move(source);
      input(ins.Child());
      break;
    }
    case Kind::kProduct: {
      const auto& ins = *static_cast<const ProductPlan*>(p);
      node.join_kind = ins.Kind();
      node.left_keys = ins.LeftKeys();
      node.right_keys = ins.RightKeys();
      node.predicate = ins.ResidualNote();
      auto join = std::make_shared<HighJoin>();
      join->table = ins.RightTable();
      join->index = ins.RightIndex();
      join->lookup = ins.Lookup();
      join->null_safe = ins.KeyNullSafe();
      join->nested_loop = ins.PrefersBatchNestedLoop();
      join->dynamic_filter = ins.PrefersDynamicFilter();
      join->semi_reduction = ins.PrefersSemiReduction();
      join->build_left = ins.BuildLeft();
      join->left_rows = ins.Left() ? ins.Left()->EmitRowCount() : 1;
      join->right_rows = ins.Right() ? ins.Right()->EmitRowCount() : 1;
      node.join = std::move(join);
      binary(ins);
      break;
    }
    case Kind::kMergeJoin: {
      const auto& ins = *static_cast<const MergeJoinPlan*>(p);
      node.left_keys = ins.LeftKeys();
      node.right_keys = ins.RightKeys();
      node.join_kind = ins.Kind();
      node.predicate = ins.Residual();
      binary(ins);
      break;
    }
    case Kind::kBandJoin: {
      const auto& ins = *static_cast<const BandJoinPlan*>(p);
      node.left_keys = ins.LeftKeys();
      node.right_keys = ins.RightKeys();
      node.join_kind = ins.Kind();
      node.predicate = ins.Predicate();
      auto join = std::make_shared<HighJoin>();
      join->comparison = ins.Comparison();
      node.join = std::move(join);
      binary(ins);
      break;
    }
    case Kind::kZigZagJoin: {
      const auto& ins = *static_cast<const ZigZagJoinPlan*>(p);
      node.left_keys = ins.LeftKeys();
      node.right_keys = ins.RightKeys();
      node.predicate = ins.Predicate();
      binary(ins);
      break;
    }
    case Kind::kLateMaterializationJoin: {
      const auto& ins = *static_cast<const LateMaterializationJoinPlan*>(p);
      node.left_keys = ins.LeftKeys();
      node.right_keys = ins.RightKeys();
      node.predicate = ins.Predicate();
      auto join = std::make_shared<HighJoin>();
      join->table = ins.RightTable();
      join->index = ins.RightIndex();
      join->identity = ins.Identity();
      join->unique = ins.UniqueWinner();
      join->row_id = ins.RowId();
      join->projection = ins.RightProjection();
      node.join = std::move(join);
      node.label = ins.ToString();
      input(ins.Left());
      break;
    }
    case Kind::kApply: {
      const auto& apply = *static_cast<const ApplyPlan*>(p);
      auto source = std::make_shared<HighSource>();
      source->query = apply.InnerQuery();
      source->alias = apply.Alias();
      source->has_outer = apply.Child() != nullptr;
      source->has_inner = apply.InnerChild() != nullptr;
      node.join_kind = apply.Kind();
      node.predicate = apply.Predicate();
      node.source = std::move(source);
      input(apply.Child());
      input(apply.InnerChild());
      break;
    }
    case Kind::kRecursiveCte: {
      const auto& cte = *static_cast<const RecursiveCtePlan*>(p);
      auto source = std::make_shared<HighSource>();
      source->query = cte.Body();
      source->name = cte.CteName();
      source->depth = cte.DepthSpec();
      node.source = std::move(source);
      input(cte.Child());
      input(cte.RecursiveChild());
      break;
    }
    case Kind::kSetOperation: {
      const auto& ins = *static_cast<const SetOperationPlan*>(p);
      node.set_operation = ins.Operation();
      order(ins.OrderKeys(), node.order);
      for (const auto& c : ins.Children()) input(c);
      break;
    }
    case Kind::kIndexSkipScan:
      input(static_cast<const IndexSkipScanPlan*>(p)->GetSource());
      break;
    case Kind::kMinMaxIndex:
      node.offset = static_cast<const MinMaxIndexPlan*>(p)->ValueSlot();
      input(static_cast<const MinMaxIndexPlan*>(p)->Child());
      break;
    default:
      break;
  }
  BindHighProperties(*p, node);
  const size_t id = nodes_.size();
  nodes_.push_back(std::move(node));

  ids_.emplace(p, id);
  return id;
}

}  // namespace tinylamb
