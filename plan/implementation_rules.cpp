/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/implementation_rules.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <iterator>
#include <mutex>
#include <ranges>
#include <set>
#include <span>
#include <sstream>
#include <tuple>

#include "aggregation_plan.hpp"
#include "apply_plan.hpp"
#include "band_join_plan.hpp"
#include "bitmap_scan_plan.hpp"
#include "common/fulltext_analyzer.hpp"
#include "common/join_kind.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/set_operation.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "distinct_plan.hpp"
#include "empty_plan.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/lowering_admission.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/search_predicate.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/op_traits.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "full_scan_plan.hpp"
#include "incremental_sort_plan.hpp"
#include "index/index.hpp"
#include "index_only_scan_plan.hpp"
#include "index_scan_plan.hpp"
#include "late_materialization_join_plan.hpp"
#include "limit_plan.hpp"
#include "merge_join_plan.hpp"
#include "minmax_index_plan.hpp"
#include "multi_index_covering_scan_plan.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/derived_input_plan.hpp"
#include "plan/free_join_plan.hpp"
#include "plan/join_ce.hpp"
#include "plan/optimizer.hpp"
#include "plan/order_util.hpp"
#include "plan/output_statistics.hpp"
#include "plan/product_plan.hpp"
#include "plan/query_data.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/rpt_transfer_pass.hpp"
#include "plan/search/order_fsm.hpp"
#include "projection_plan.hpp"
#include "recursive_cte_plan.hpp"
#include "sample_plan.hpp"
#include "selection_plan.hpp"
#include "set_operation_plan.hpp"
#include "skip_scan_distinct_plan.hpp"
#include "sort_distinct_plan.hpp"
#include "sort_plan.hpp"
#include "table/parachute.hpp"
#include "table/stats/lp_bound.hpp"
#include "table/tlcs_file.hpp"
#include "topn_plan.hpp"
#include "type/constraint.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "unnest_plan.hpp"
#include "values_plan.hpp"
#include "vector_search_plan.hpp"
#include "window_plan.hpp"

namespace tinylamb {

struct StatsFilterCache {
  static constexpr size_t kMaxFilterEntries = 128;
  static constexpr size_t kMaxSelectivityEntries = 512;
  static constexpr size_t kMaxPlanScOrderEntries = 1024;

  struct StatsIdentity {
    std::shared_ptr<const TableStatistics> owner;
    std::shared_ptr<const RowSampleData> sample;
    std::shared_ptr<const std::vector<ExtendedStatEntry>> ext_stats;
    std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>> fds;
    size_t rows{0};
    size_t cols{0};
    uint64_t layout_gen{0};
    uint64_t mod_count{0};
    uint64_t deleted_mod_count{0};
    bool measured{false};
    bool sampled{false};

    [[nodiscard]] bool Matches(const TableStatistics& st) const noexcept {
      return owner.get() == &st &&
             sample.get() == st.RowSampleDataPtr().get() &&
             ext_stats.get() == st.ExtendedStatsPtr().get() &&
             fds.get() == st.FunctionalDepsPtr().get() && rows == st.Rows() &&
             cols == st.Columns() && layout_gen == st.LayoutGeneration() &&
             mod_count == st.ModificationCount() &&
             deleted_mod_count == st.DeletedModificationCount() &&
             measured == st.IsMeasured() && sampled == st.IsSampled();
    }
  };
  struct FilterEntry {
    StatsIdentity id;
    Schema schema;
    Expression pred;
    TableStatistics result;
  };
  struct SelEntry {
    StatsIdentity id;
    Schema schema;
    Expression pred;
    double sel{1.0};
  };
  struct FilterData {
    std::mutex mu;
    std::unordered_map<std::string, std::vector<FilterEntry>> filters;
    std::unordered_map<std::string, std::vector<SelEntry>> sels;
    size_t filter_count{0};
    size_t sel_count{0};
  };
  struct GroupVersion {
    uint64_t filter_version{0};
    uint64_t merge_epoch{0};
    size_t fd_count{0};
    size_t tec_count{0};
    constexpr bool operator==(const GroupVersion&) const noexcept = default;
  };
  struct PlanScColSig {
    std::string schema;
    std::string name;
    uint8_t collation{0};
    bool not_null{false};
    bool operator==(const PlanScColSig&) const noexcept = default;
  };
  struct PlanScGroupCtx {
    GroupVersion ver{};
    uint64_t schema_hash{0};
    std::string schema_name;
    std::vector<PlanScColSig> cols;
    cascades::OrderDfsa::GroupContext ctx{};
  };
  struct OrderDfsaBinding {
    cascades::OrderDfsa* dfsa{nullptr};
    const cascades::Memo* memo{nullptr};
    void* engine_ctx{nullptr};
    ScopedOrderDfsaCache::BaseGroupCtxFn get_base_ctx{nullptr};
    size_t revision{0};
    FlatHashMap<cascades::GroupId, GroupVersion> table_schema_only;
    FlatHashMap<cascades::GroupId, std::vector<PlanScGroupCtx>> plan_sc_ctx;
    size_t plan_sc_entries{0};
    size_t cache_hits{0};
    size_t context_builds{0};
  };

  std::shared_ptr<FilterData> filter_data;
  OrderDfsaBinding order_binding{};
};

std::shared_ptr<StatsFilterCache> MakeStatsFilterCache() {
  auto c = std::make_shared<StatsFilterCache>();
  c->filter_data = std::make_shared<StatsFilterCache::FilterData>();
  return c;
}

ScopedOrderDfsaCache::ScopedOrderDfsaCache(
    std::shared_ptr<StatsFilterCache>* slot, cascades::OrderDfsa* dfsa,
    const cascades::Memo* memo, void* engine_ctx, BaseGroupCtxFn get_base_ctx)
    : slot_(slot) {
  if (slot_ == nullptr || dfsa == nullptr || memo == nullptr ||
      get_base_ctx == nullptr) {
    slot_ = nullptr;
    return;
  }
  prev_ = *slot_;
  bound_ = std::make_shared<StatsFilterCache>();
  if (prev_ != nullptr) {
    bound_->filter_data = prev_->filter_data;
  }
  bound_->order_binding.dfsa = dfsa;
  bound_->order_binding.memo = memo;
  bound_->order_binding.engine_ctx = engine_ctx;
  bound_->order_binding.get_base_ctx = get_base_ctx;
  bound_->order_binding.revision = memo->Revision();
  *slot_ = bound_;
}

ScopedOrderDfsaCache::~ScopedOrderDfsaCache() {
  if (bound_ != nullptr) {
    bound_->order_binding.dfsa = nullptr;
    bound_->order_binding.memo = nullptr;
    bound_->order_binding.engine_ctx = nullptr;
    bound_->order_binding.get_base_ctx = nullptr;
    bound_->order_binding.table_schema_only.clear();
    bound_->order_binding.plan_sc_ctx.clear();
    bound_->order_binding.plan_sc_entries = 0;
  }
  if (slot_ != nullptr) {
    *slot_ = std::move(prev_);
  }
}

size_t ScopedOrderDfsaCache::CacheHitsForTest() const noexcept {
  return bound_ != nullptr ? bound_->order_binding.cache_hits : 0;
}

size_t ScopedOrderDfsaCache::ContextBuildsForTest() const noexcept {
  return bound_ != nullptr ? bound_->order_binding.context_builds : 0;
}

namespace {

namespace c = cascades;
namespace rg = std::ranges;
using std::make_shared;
using Alt = c::PlanAlternative;
using Alts = std::vector<Alt>;
using BO = BinaryOperation;
using BP = c::BestPlan;
using BPs = std::vector<BP>;
using Bools = std::vector<bool>;
using CN = ColumnName;
using ColPair = std::pair<CN, CN>;
using ColPairs = std::vector<ColPair>;
using Cols = std::vector<CN>;
using Expr = Expression;
using Exprs = std::vector<Expr>;
using GroupId = c::GroupId;
using JK = JoinKind;
using KeyRange = std::pair<std::vector<Value>, std::vector<Value>>;
using LE = c::LogicalExpression;
using LO = c::LogicalOperator;
using Memo = c::Memo;
using NE = NamedExpression;
using NEs = std::vector<NE>;
using OptBools = std::vector<std::optional<bool>>;
using OptExpr = std::optional<Expr>;
using PP = c::PhysicalProperties;
using RC = c::RuleContext;
using SlotSet = std::unordered_set<slot_t>;
using StrSet = std::unordered_set<std::string>;
using TS = TableStatistics;
using TT = TypeTag;
using Vals = std::vector<Value>;
using VT = ValueType;

constexpr size_t kNoLimit = std::numeric_limits<size_t>::max();
constexpr double kIndexRangeClusteringPenalty = 2.0;
constexpr double kCoveringIndexCostFactor = 0.5;
double CalibratedHeapFetchCost(const c::RuleContext& ctx, const Schema& sc) {
  const double base = cost_model::kDefaultWeights.random_heap_fetch;
  const size_t row_bytes = c::EffectiveEstimatedRowBytes(ctx, sc, 64);
  if (row_bytes <= 256) {
    return base;
  }
  return base * std::min(4.0, static_cast<double>(row_bytes) / 256.0);
}
constexpr double kOrderedLookupProbeFactor = 0.75;
constexpr double kDynamicFilterBuildRowCost = 0.5;
constexpr double kDynamicFilterProbeMembershipCost = 0.25;
constexpr double kDynamicFilterPrunedRowSaving = 0.75;
constexpr auto kCiByte = static_cast<uint8_t>(Collation::kCaseInsensitive);
constexpr auto kBinByte = static_cast<uint8_t>(Collation::kBinary);

double ToD(auto x) { return static_cast<double>(x); }
size_t ToSz(auto x) { return static_cast<size_t>(x); }
slot_t ToSlot(auto x) { return static_cast<slot_t>(x); }

Alt MkAlt(Plan p, double cost, double rows, std::optional<double> cc = {}) {
  return {.plan = std::move(p),
          .local_cost = cost,
          .estimated_rows = rows,
          .child_cost_override = cc};
}
Alts One(Plan p, double cost, double rows, std::optional<double> cc = {}) {
  return {MkAlt(std::move(p), cost, rows, cc)};
}
constexpr size_t kMaxEquiDsuCols = 512;

bool ColumnMayHoldRuntimeCollation(const PlanBase* root, size_t slot,
                                   uint8_t declared_collation);

// True when `col` at `slot` of `plan` cannot carry an unexpected runtime
// collation tag (`und:ci` or `binary` hiding under static `kNone`, or the
// opposite collation under a declared collation). Non-VARCHAR columns are
// always safe; null/unknown plans fail closed for VARCHAR.
bool ColumnSafeForEcCollation(const PlanBase* plan, const Column& col,
                              size_t slot) {
  return col.Type() != VT::kVarChar ||
         !ColumnMayHoldRuntimeCollation(plan, slot, col.GetCollation());
}

// Exact equivalence-domain compatibility for sound non-null-safe `=`
// transitivity. Rejects NULL/ARRAY/STRUCT, cross-type/signedness/bool/vector
// pairs, mixed VARCHAR collations, and mismatched DOUBLE/NUMERIC declared
// kinds or NUMERIC scales. Callers unifying VARCHAR columns must also check
// `ColumnSafeForEcCollation` so runtime-collated values under static `kNone`
// never break transitivity or suppress collation-conflict errors.
bool SameEquivJoinColumn(const Column& a, const Column& b) {
  if (a.Type() == VT::kNull || a.Type() == VT::kArray ||
      a.Type() == VT::kStruct || a.Type() != b.Type() ||
      a.IsUnsigned() != b.IsUnsigned() || a.IsBool() != b.IsBool() ||
      a.IsVector() != b.IsVector()) {
    return false;
  }
  if (a.Type() == VT::kVarChar && a.GetCollation() != b.GetCollation()) {
    return false;
  }
  if ((a.Type() == VT::kDouble || a.Type() == VT::kNumeric) &&
      a.GetDeclaredNumericKind() != b.GetDeclaredNumericKind()) {
    return false;
  }
  if (a.Type() == VT::kNumeric && a.NumericScale() != b.NumericScale()) {
    return false;
  }
  return true;
}

bool SameEquivJoinColumnsOnPlans(const Plan& lplan, const Schema& lsc, int lo,
                                 const Plan& rplan, const Schema& rsc, int ro) {
  if (lo < 0 || ro < 0 || ToSz(lo) >= lsc.ColumnCount() ||
      ToSz(ro) >= rsc.ColumnCount()) {
    return false;
  }
  const Column& lcol = lsc.GetColumn(ToSz(lo));
  const Column& rcol = rsc.GetColumn(ToSz(ro));
  if (!SameEquivJoinColumn(lcol, rcol)) {
    return false;
  }
  if (lcol.Type() != VT::kVarChar) {
    return true;
  }
  const PlanBase* lp =
      (lplan && lplan->GetSchema().ColumnCount() == lsc.ColumnCount())
          ? lplan.get()
          : nullptr;
  const PlanBase* rp =
      (rplan && rplan->GetSchema().ColumnCount() == rsc.ColumnCount())
          ? rplan.get()
          : nullptr;
  return ColumnSafeForEcCollation(lp, lcol, ToSz(lo)) &&
         ColumnSafeForEcCollation(rp, rcol, ToSz(ro));
}

int FindUniqueSchemaOffset(const Schema& sc, const CN& cn) {
  int found = -1;
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const CN& sc_cn = sc.GetColumn(i).Name();
    const bool match = cn.schema.empty()
                           ? IdentifierEquals(sc_cn.name, cn.name)
                           : (IdentifierEquals(sc_cn.schema, cn.schema) &&
                              IdentifierEquals(sc_cn.name, cn.name));
    if (match) {
      if (found >= 0) {
        return -1;
      }
      found = static_cast<int>(i);
    }
  }
  return found;
}

struct EquiDsu {
  std::vector<uint16_t> parent;
  EquiDsu() = default;
  explicit EquiDsu(size_t n) : parent(n) {
    for (size_t i = 0; i < n; ++i) {
      parent[i] = static_cast<uint16_t>(i);
    }
  }
  size_t Find(size_t x) {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  }
  bool Same(size_t a, size_t b) {
    return a < parent.size() && b < parent.size() && Find(a) == Find(b);
  }
  void Unite(size_t a, size_t b) {
    if (a >= parent.size() || b >= parent.size()) {
      return;
    }
    const size_t ra = Find(a);
    const size_t rb = Find(b);
    if (ra != rb) {
      parent[rb] = static_cast<uint16_t>(ra);
    }
  }
};

// Collects non-null-safe column equality classes (a = b strictly TRUE, so both
// endpoints are non-NULL and non-NaN in one exact `SameEquivJoinColumn` domain)
// guaranteed on every output row of `plan`.
// Implements the child-equivalence side of
// `lean/TinylambOpt/Optimizer/TransitiveEquivPredicatePushdownAndDupKeyDrop.lean`.
EquiDsu CollectPlanEquiClasses(const Plan& plan,  // NOLINT(misc-no-recursion)
                               int depth = 0) {
  if (!plan || depth > 16) {
    return {};
  }
  const Schema& sc = plan->GetSchema();
  const size_t n = sc.ColumnCount();
  if (n < 2 || n > kMaxEquiDsuCols) {
    return {};
  }
  EquiDsu dsu(n);
  const auto unite_checked = [&](size_t a, size_t b) {
    if (a != b && a < n && b < n &&
        SameEquivJoinColumn(sc.GetColumn(a), sc.GetColumn(b)) &&
        ColumnSafeForEcCollation(plan.get(), sc.GetColumn(a), a) &&
        ColumnSafeForEcCollation(plan.get(), sc.GetColumn(b), b)) {
      dsu.Unite(a, b);
    }
  };
  const auto copy_prefix = [&](const Plan& child, size_t dst_offset) {
    if (!child) {
      return;
    }
    const size_t cn = child->GetSchema().ColumnCount();
    if (dst_offset > n || cn > n - dst_offset || cn < 2 ||
        cn > kMaxEquiDsuCols) {
      return;
    }
    EquiDsu cd = CollectPlanEquiClasses(child, depth + 1);
    if (cd.parent.size() != cn) {
      return;
    }
    for (size_t i = 0; i < cn; ++i) {
      const size_t r = cd.Find(i);
      if (r != i) {
        unite_checked(dst_offset + r, dst_offset + i);
      }
    }
  };
  const auto copy_mapped = [&](const Plan& src, const NEs& cols, size_t count) {
    if (!src || count < 2 || count > n || count > cols.size()) {
      return;
    }
    const Schema& src_sc = src->GetSchema();
    const size_t sn = src_sc.ColumnCount();
    if (sn < 2 || sn > kMaxEquiDsuCols) {
      return;
    }
    EquiDsu cd = CollectPlanEquiClasses(src, depth + 1);
    if (cd.parent.size() != sn) {
      return;
    }
    // Require distinct source offsets (`so != first_src[r]`) so duplicating an
    // unconstrained column (`SELECT x AS a, x AS b`) never synthesizes `a = b`
    // (which would drop a NULL/NaN-rejecting self-equality).
    constexpr size_t kUnset = std::numeric_limits<size_t>::max();
    std::vector<size_t> first_out(sn, kUnset);
    std::vector<size_t> first_src(sn, kUnset);
    for (size_t i = 0; i < count; ++i) {
      const Expr& e = cols[i].expression;
      if (!e || e->Type() != TT::kColumnValue) {
        continue;
      }
      const int so =
          FindUniqueSchemaOffset(src_sc, e->AsColumnValue().GetColumnName());
      if (so < 0 || ToSz(so) >= sn) {
        continue;
      }
      const size_t uso = ToSz(so);
      const size_t r = cd.Find(uso);
      if (first_out[r] == kUnset) {
        first_out[r] = i;
        first_src[r] = uso;
      } else if (uso != first_src[r]) {
        unite_checked(first_out[r], i);
      }
    }
  };
  const auto add_pred_eqs = [&](const Expr& pred) {
    if (!pred) {
      return;
    }
    for (const Expr& conj : SplitConjuncts(pred)) {
      if (!conj || conj->Type() != TT::kBinaryExp ||
          conj->AsBinaryExpression().Op() != BO::kEquals ||
          !conj->AsBinaryExpression().Left() ||
          conj->AsBinaryExpression().Left()->Type() != TT::kColumnValue ||
          !conj->AsBinaryExpression().Right() ||
          conj->AsBinaryExpression().Right()->Type() != TT::kColumnValue) {
        continue;
      }
      const int o1 = FindUniqueSchemaOffset(
          sc,
          conj->AsBinaryExpression().Left()->AsColumnValue().GetColumnName());
      const int o2 = FindUniqueSchemaOffset(
          sc,
          conj->AsBinaryExpression().Right()->AsColumnValue().GetColumnName());
      if (o1 >= 0 && o2 >= 0) {
        unite_checked(ToSz(o1), ToSz(o2));
      }
    }
  };
  const auto copy_binary_join = [&](const Plan& left, const Plan& right,
                                    JK kind, const Cols* lk, const Cols* rk,
                                    const Bools* ns) {
    if (!left) {
      return;
    }
    const Schema& lsc = left->GetSchema();
    const size_t ln = lsc.ColumnCount();
    const bool preserves_left = kind == JK::kInner || kind == JK::kLeftOuter ||
                                kind == JK::kSemi || kind == JK::kAnti ||
                                kind == JK::kNullAwareAnti ||
                                kind == JK::kMark || kind == JK::kSingle;
    if (kind == JK::kSemi || kind == JK::kAnti || kind == JK::kNullAwareAnti) {
      if (n == ln) {
        copy_prefix(left, 0);
      }
      return;
    }
    if (kind == JK::kMark) {
      if (n == ln + 1) {
        copy_prefix(left, 0);
      }
      return;
    }
    if (!right) {
      return;
    }
    const Schema& rsc = right->GetSchema();
    if (ln > n || rsc.ColumnCount() != n - ln) {
      return;
    }
    if (preserves_left) {
      copy_prefix(left, 0);
    }
    if (kind == JK::kInner || kind == JK::kRightOuter) {
      copy_prefix(right, ln);
    }
    if (kind == JK::kInner && lk != nullptr && rk != nullptr &&
        lk->size() == rk->size()) {
      for (size_t i = 0; i < lk->size(); ++i) {
        if (ns != nullptr && i < ns->size() && (*ns)[i]) {
          continue;
        }
        const int lo = FindUniqueSchemaOffset(lsc, (*lk)[i]);
        const int ro = FindUniqueSchemaOffset(rsc, (*rk)[i]);
        if (lo >= 0 && ro >= 0) {
          unite_checked(ToSz(lo), ln + ToSz(ro));
        }
      }
    }
  };

  const PlanBase* cur = plan.get();
  switch (cur->NodeKind()) {
    case PlanKind::kRelationRename: {
      const auto& src =
          static_cast<const RelationRenamePlan*>(cur)->GetSource();
      if (src && src->GetSchema().ColumnCount() == n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kSelection: {
      const auto* sel = static_cast<const SelectionPlan*>(cur);
      if (sel->Src() && sel->Src()->GetSchema().ColumnCount() == n) {
        copy_prefix(sel->Src(), 0);
        add_pred_eqs(sel->Predicate());
      }
      break;
    }
    case PlanKind::kProjection: {
      const auto* proj = static_cast<const ProjectionPlan*>(cur);
      if (proj->Columns().size() == n) {
        copy_mapped(proj->GetSource(), proj->Columns(), n);
      }
      break;
    }
    case PlanKind::kAggregation: {
      const auto* agg = static_cast<const AggregationPlan*>(cur);
      // AggregationPlan represents a single grouping set (multi-set GROUPING
      // SETS / ROLLUP / CUBE expand to UNION ALL before Cascades) and outputs
      // `group_keys_` followed by `aggregates_`.
      if (agg->GroupKeys().size() + agg->Aggregates().size() == n) {
        copy_mapped(agg->Child(), agg->GroupKeys(), agg->GroupKeys().size());
      }
      break;
    }
    case PlanKind::kLimit: {
      const auto& src = static_cast<const LimitPlan*>(cur)->Src();
      if (src && src->GetSchema().ColumnCount() == n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kSort: {
      const auto& src = static_cast<const SortPlan*>(cur)->Child();
      if (src && src->GetSchema().ColumnCount() == n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kIncrementalSort: {
      const auto& src = static_cast<const IncrementalSortPlan*>(cur)->Child();
      if (src && src->GetSchema().ColumnCount() == n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kTopN: {
      const auto& src = static_cast<const TopNPlan*>(cur)->Child();
      if (src && src->GetSchema().ColumnCount() == n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kDistinct: {
      const auto& src = static_cast<const DistinctPlan*>(cur)->Child();
      if (src && src->GetSchema().ColumnCount() == n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kSortDistinct: {
      const auto& src = static_cast<const SortDistinctPlan*>(cur)->Child();
      if (src && src->GetSchema().ColumnCount() == n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kSample: {
      const auto& src = static_cast<const SamplePlan*>(cur)->Child();
      if (src && src->GetSchema().ColumnCount() <= n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kWindow: {
      const auto& src = static_cast<const WindowPlan*>(cur)->GetSource();
      if (src && src->GetSchema().ColumnCount() <= n) {
        copy_prefix(src, 0);
      }
      break;
    }
    case PlanKind::kProduct: {
      const auto* prod = static_cast<const ProductPlan*>(cur);
      if (prod->RightIndex() == nullptr) {
        copy_binary_join(prod->Left(), prod->Right(), prod->Kind(),
                         &prod->LeftKeys(), &prod->RightKeys(),
                         &prod->KeyNullSafe());
      } else if (prod->Left()) {
        const JK kind = prod->Kind();
        const Schema& lsc = prod->Left()->GetSchema();
        const size_t ln = lsc.ColumnCount();
        const bool preserves_left =
            kind == JK::kInner || kind == JK::kLeftOuter || kind == JK::kSemi ||
            kind == JK::kAnti || kind == JK::kNullAwareAnti ||
            kind == JK::kMark || kind == JK::kSingle;
        if (preserves_left && ln <= n) {
          copy_prefix(prod->Left(), 0);
        }
        // Only the index-enforced lookup prefix is guaranteed by the IndexJoin
        // itself (remaining conjuncts are enforced by any enclosing Selection).
        if (kind == JK::kInner && prod->RightTable() != nullptr &&
            prod->Lookup().has_value() &&
            rg::none_of(prod->KeyNullSafe(), std::identity{})) {
          const Schema& rphys = prod->RightTable()->GetSchema();
          const Index& idx = *prod->RightIndex();
          const auto& lk = *prod->Lookup();
          if (ln <= n && rphys.ColumnCount() == n - ln &&
              lk.left_columns.size() == lk.right_columns.size()) {
            // Stop before `range_position`: `SetLookupRange` appends `<`/`<=`/
            // `>`/`>=` bounds onto `left_columns`/`right_columns`.
            const size_t eq_len =
                std::min({lk.left_columns.size(), idx.sc_.key_.size(),
                          lk.range_position.value_or(lk.left_columns.size())});
            for (size_t i = 0; i < eq_len; ++i) {
              const int lo = FindUniqueSchemaOffset(lsc, lk.left_columns[i]);
              const int ro = FindUniqueSchemaOffset(rphys, lk.right_columns[i]);
              if (lo < 0 || ro < 0) {
                continue;
              }
              const size_t ulo = ToSz(lo);
              const size_t uro = ToSz(ro);
              const Column& lc = lsc.GetColumn(ulo);
              const Column& rc = rphys.GetColumn(uro);
              const bool l_ci =
                  CollationOf(lc.GetCollation()) == Collation::kCaseInsensitive;
              const bool idx_ci =
                  idx.sc_.KeyCollation(i) == Collation::kCaseInsensitive;
              if (l_ci == idx_ci &&
                  IdentifierEquals(sc.GetColumn(ln + uro).Name().name,
                                   rc.Name().name) &&
                  SameEquivJoinColumn(lc, rc)) {
                unite_checked(ulo, ln + uro);
              }
            }
          }
        }
      }
      break;
    }
    case PlanKind::kMergeJoin: {
      const auto* mj = static_cast<const MergeJoinPlan*>(cur);
      copy_binary_join(mj->Left(), mj->Right(), mj->Kind(), &mj->LeftKeys(),
                       &mj->RightKeys(), &mj->KeyNullSafe());
      break;
    }
    case PlanKind::kBandJoin: {
      const auto* bj = static_cast<const BandJoinPlan*>(cur);
      copy_binary_join(bj->Left(), bj->Right(), bj->Kind(), nullptr, nullptr,
                       nullptr);
      break;
    }
    case PlanKind::kLateMaterializationJoin: {
      const auto* lm = static_cast<const LateMaterializationJoinPlan*>(cur);
      if (lm->Left() && lm->Left()->GetSchema().ColumnCount() <= n) {
        const Schema& lsc = lm->Left()->GetSchema();
        const size_t ln = lsc.ColumnCount();
        copy_prefix(lm->Left(), 0);
        const auto& rproj = lm->RightProjection();
        if (lm->RightTable() != nullptr && lm->RightIndex() != nullptr &&
            !lm->RightIndex()->sc_.HasCaseInsensitiveKey() &&
            rproj.size() == n - ln &&
            lm->LeftKeys().size() == lm->RightKeys().size()) {
          const Schema& rphys = lm->RightTable()->GetSchema();
          for (size_t i = 0; i < lm->LeftKeys().size(); ++i) {
            const int lo = FindUniqueSchemaOffset(lsc, lm->LeftKeys()[i]);
            const int ro = FindUniqueSchemaOffset(rphys, lm->RightKeys()[i]);
            if (lo < 0 || ro < 0) {
              continue;
            }
            const auto it = rg::find(rproj, static_cast<slot_t>(ro));
            if (it == rproj.end()) {
              continue;
            }
            const size_t out_r = ln + static_cast<size_t>(it - rproj.begin());
            const Column& lc = lsc.GetColumn(ToSz(lo));
            const Column& rc = rphys.GetColumn(ToSz(ro));
            if (CollationOf(lc.GetCollation()) != Collation::kCaseInsensitive &&
                IdentifierEquals(sc.GetColumn(out_r).Name().name,
                                 rc.Name().name) &&
                SameEquivJoinColumn(lc, rc)) {
              unite_checked(ToSz(lo), out_r);
            }
          }
        }
      }
      break;
    }
    case PlanKind::kFreeJoin: {
      const auto* fj = static_cast<const FreeJoinPlan*>(cur);
      const auto& atoms = fj->Atoms();
      const auto& omap = fj->OutputMap();
      if (atoms.empty() || omap.size() != n) {
        break;
      }
      std::vector<size_t> base(atoms.size(), 0);
      size_t total = 0;
      bool fits = true;
      for (size_t ai = 0; ai < atoms.size(); ++ai) {
        if (!atoms[ai].input) {
          fits = false;
          break;
        }
        const size_t an = atoms[ai].input->GetSchema().ColumnCount();
        if (an > kMaxEquiDsuCols || total > (kMaxEquiDsuCols * 2) - an) {
          fits = false;
          break;
        }
        base[ai] = total;
        total += an;
      }
      if (!fits || total < 2) {
        break;
      }
      EquiDsu adsu(total);
      std::vector<const Column*> acols(total, nullptr);
      std::vector<uint8_t> atom_col_safe(total, 1);
      for (size_t ai = 0; ai < atoms.size(); ++ai) {
        const Schema& asc = atoms[ai].input->GetSchema();
        for (size_t ci = 0; ci < asc.ColumnCount(); ++ci) {
          const size_t gid = base[ai] + ci;
          acols[gid] = &asc.GetColumn(ci);
          if (!ColumnSafeForEcCollation(atoms[ai].input.get(), *acols[gid],
                                        ci)) {
            atom_col_safe[gid] = 0;
          }
        }
        EquiDsu cd = CollectPlanEquiClasses(atoms[ai].input, depth + 1);
        if (cd.parent.size() == asc.ColumnCount()) {
          for (size_t ci = 0; ci < asc.ColumnCount(); ++ci) {
            const size_t r = cd.Find(ci);
            if (r != ci) {
              adsu.Unite(base[ai] + r, base[ai] + ci);
            }
          }
        }
      }
      constexpr size_t kUnset = std::numeric_limits<size_t>::max();
      std::vector<size_t> var_rep(fj->NumVars(), kUnset);
      std::vector<uint8_t> var_bad(fj->NumVars(), 0);
      std::vector<std::pair<size_t, size_t>> var_edges;
      for (size_t ai = 0; ai < atoms.size(); ++ai) {
        const auto& atom = atoms[ai];
        const Schema& asc = atom.input->GetSchema();
        if (atom.key_vars.size() != atom.key_cols.size()) {
          continue;
        }
        for (size_t ki = 0; ki < atom.key_vars.size(); ++ki) {
          const size_t v = atom.key_vars[ki];
          if (v >= var_rep.size()) {
            continue;
          }
          const int co = FindUniqueSchemaOffset(asc, atom.key_cols[ki]);
          if (co < 0 || ToSz(co) >= asc.ColumnCount()) {
            var_bad[v] = 1;
            continue;
          }
          const size_t gid = base[ai] + ToSz(co);
          if (acols[gid] == nullptr || atom_col_safe[gid] == 0) {
            var_bad[v] = 1;
            continue;
          }
          if (var_rep[v] == kUnset) {
            var_rep[v] = gid;
          } else if (SameEquivJoinColumn(*acols[var_rep[v]], *acols[gid])) {
            var_edges.emplace_back(v, gid);
          } else {
            var_bad[v] = 1;
          }
        }
      }
      for (const auto& [v, gid] : var_edges) {
        if (var_bad[v] == 0 && var_rep[v] != kUnset) {
          adsu.Unite(var_rep[v], gid);
        }
      }
      std::vector<size_t> first_out(total, kUnset);
      std::vector<size_t> first_src(total, kUnset);
      for (size_t i = 0; i < n; ++i) {
        const FreeJoinOutputRef ref = omap[i];
        if (ref.atom >= atoms.size() ||
            ref.col >= atoms[ref.atom].input->GetSchema().ColumnCount()) {
          continue;
        }
        const size_t gid = base[ref.atom] + ref.col;
        const size_t r = adsu.Find(gid);
        if (first_out[r] == kUnset) {
          first_out[r] = i;
          first_src[r] = gid;
        } else if (gid != first_src[r]) {
          unite_checked(first_out[r], i);
        }
      }
      add_pred_eqs(fj->Residual());
      break;
    }
    default:
      break;
  }
  return dsu;
}

bool PredEnforcedByEquiJoin(const Plan& plan, int o1, int o2) {
  if (!plan || o1 < 0 || o2 < 0 || o1 == o2) {
    return false;
  }
  EquiDsu dsu = CollectPlanEquiClasses(plan);
  return dsu.Same(ToSz(o1), ToSz(o2));
}
bool IsRedundantEquiJoinConj(const Plan& plan, const Schema& psc,
                             const Expr& conj) {
  if (!conj || conj->Type() != TT::kBinaryExp ||
      conj->AsBinaryExpression().Op() != BO::kEquals ||
      !conj->AsBinaryExpression().Left() ||
      conj->AsBinaryExpression().Left()->Type() != TT::kColumnValue ||
      !conj->AsBinaryExpression().Right() ||
      conj->AsBinaryExpression().Right()->Type() != TT::kColumnValue) {
    return false;
  }
  const int o1 = psc.Offset(
      conj->AsBinaryExpression().Left()->AsColumnValue().GetColumnName());
  const int o2 = psc.Offset(
      conj->AsBinaryExpression().Right()->AsColumnValue().GetColumnName());
  if (o1 < 0 || o2 < 0) {
    return false;
  }
  const Column& col1 = psc.GetColumn(ToSz(o1));
  const Column& col2 = psc.GetColumn(ToSz(o2));
  const bool safe_type =
      col1.Type() == col2.Type() && col1.IsUnsigned() == col2.IsUnsigned() &&
      (col1.Type() == VT::kInt64 || col1.Type() == VT::kDate ||
       col1.Type() == VT::kTimestamp || col1.Type() == VT::kDatetime ||
       col1.Type() == VT::kTime || col1.Type() == VT::kInterval ||
       (col1.Type() == VT::kVarChar &&
        col1.GetCollation() == col2.GetCollation()));
  return safe_type && PredEnforcedByEquiJoin(plan, o1, o2);
}
// Per-call evaluation units (multiplied by
// `cost_model::kDefaultWeights.expr_eval_unit`) grouped by general built-in
// `ScalarFunctionId` tier (with `kUnknown` priced as a UDF).
constexpr double kFnLightUnits = 2.0;
constexpr double kFnDefaultUnits = 6.0;
constexpr double kFnSubstringUnits = 8.0;
constexpr double kFnCryptoHashUnits = 12.0;
constexpr double kFnJsonUnits = 20.0;
constexpr double kFnVectorUnits = 32.0;
constexpr double kFnRegexUnits = 40.0;
constexpr double kFnUdfUnits = 50.0;

double ScalarFunctionEvalUnits(ScalarFunctionId id) noexcept {
  if (IsIntegerDatePart(id)) {
    return kFnLightUnits;
  }
  using enum ScalarFunctionId;
  switch (id) {
    case kUnknown:
      return kFnUdfUnits;
    case kAbs:
    case kArrayElementOffset:
    case kArrayElementOrdinal:
    case kArrayElementSafeOffset:
    case kArrayElementSafeOrdinal:
    case kArrayFirst:
    case kArrayLast:
    case kArrayLength:
    case kAscii:
    case kBitCastToInt64:
    case kBitCastToUint64:
    case kBitCount:
    case kBool:
    case kByteLength:
    case kCeil:
    case kCeiling:
    case kCoalesce:
    case kCollate:
    case kCurrentDate:
    case kCurrentDatetime:
    case kCurrentTime:
    case kCurrentTimestamp:
    case kCurrentUser:
    case kDate:
    case kDateFromUnixDate:
    case kDatetime:
    case kDiv:
    case kElement:
    case kExtractDate:
    case kExtractDatetime:
    case kExtractOther:
    case kExtractTime:
    case kExtractWeekWithParam:
    case kFloat64:
    case kFloor:
    case kGetField:
    case kGreatest:
    case kIeeeDivide:
    case kIf:
    case kIferror:
    case kIfnull:
    case kInt64:
    case kInternalBetween:
    case kInternalBitAnd:
    case kInternalBitOr:
    case kInternalBitXor:
    case kInternalBoolTag:
    case kInternalGetFieldSafe:
    case kInternalShiftLeft:
    case kInternalShiftRight:
    case kIsInf:
    case kIsNan:
    case kIserror:
    case kLaxBool:
    case kLaxFloat64:
    case kLaxInt64:
    case kLaxString:
    case kLeast:
    case kMod:
    case kNullif:
    case kNulliferror:
    case kOctetLength:
    case kOffset:
    case kOrdinal:
    case kPi:
    case kRound:
    case kSafeAdd:
    case kSafeDivide:
    case kSafeMultiply:
    case kSafeNegate:
    case kSafeSubtract:
    case kSessionUser:
    case kSign:
    case kString:
    case kTime:
    case kTimestamp:
    case kTrunc:
    case kTruncate:
    case kUnixDate:
    case kUnixMicros:
    case kUnixMillis:
    case kUnixSeconds:
    case kUser:
    case kWeek:
      return kFnLightUnits;
    case kContainsSubstr:
    case kSearchSubstring:
      return kFnSubstringUnits;
    case kGenerateUuid:
    case kInitcap:
    case kMd5:
    case kNormalize:
    case kNormalizeAndCasefold:
    case kSha1:
    case kSha256:
    case kSha512:
      return kFnCryptoHashUnits;
    case kInternalStructJson:
    case kJsonArray:
    case kJsonArrayLength:
    case kJsonExists:
    case kJsonExtract:
    case kJsonExtractArray:
    case kJsonExtractScalar:
    case kJsonExtractStringArray:
    case kJsonInsert:
    case kJsonKeys:
    case kJsonObject:
    case kJsonQuery:
    case kJsonQueryArray:
    case kJsonRemove:
    case kJsonReplace:
    case kJsonSet:
    case kJsonType:
    case kJsonValue:
    case kJsonValueArray:
    case kParseJson:
    case kToJson:
    case kToJsonString:
      return kFnJsonUnits;
    case kCosineDistance:
    case kEuclideanDistance:
      return kFnVectorUnits;
    case kByteRegexpExtract:
    case kByteRegexpExtractAll:
    case kByteRegexpInstr:
    case kByteRegexpMatch:
    case kByteRegexpReplace:
    case kEditDistance:
    case kRegexpContains:
    case kRegexpExtract:
    case kRegexpExtractAll:
    case kRegexpExtractGroups:
    case kRegexpInstr:
    case kRegexpMatch:
    case kRegexpReplace:
    case kRegexpSubstr:
      return kFnRegexUnits;
    default:
      return kFnDefaultUnits;
  }
}

// Estimates per-row evaluation cost of `expr` in sequential-row-scan units
// (scaled by `cost_model::kDefaultWeights.expr_eval_unit`).
double EstimateExprEvalCost(const Expr& expr) {
  if (!expr) {
    return 0.0;
  }
  const double unit = cost_model::kDefaultWeights.expr_eval_unit;
  double units = 0.0;
  std::vector<Expr> stack{expr};
  while (!stack.empty()) {
    Expr cur = std::move(stack.back());
    stack.pop_back();
    if (!cur) {
      continue;
    }
    switch (cur->Type()) {
      case TT::kConstantValue:
      case TT::kColumnValue:
        break;
      case TT::kUnaryExp:
        units += 1.0;
        break;
      case TT::kBinaryExp: {
        const BO op = cur->AsBinaryExpression().Op();
        if (op == BO::kLike || op == BO::kNotLike) {
          units += 8.0;
        } else if (op == BO::kDivide || op == BO::kModulo) {
          units += 3.0;
        } else {
          units += 1.0;
        }
        break;
      }
      case TT::kInExp:
        units += 2.0 + std::log2(std::max<double>(
                           2.0, ToD(cur->AsInExpression().list_.size())));
        break;
      case TT::kCastExp:
        units += 2.0;
        break;
      case TT::kCaseExp:
        units += 3.0;
        break;
      case TT::kFunctionCallExp:
        units +=
            ScalarFunctionEvalUnits(cur->AsFunctionCallExpression().FuncId());
        break;
      case TT::kQueryExp:
        // Un-decorrelated subquery is dramatically costlier than a scalar op.
        units += 200.0;
        continue;
      case TT::kAggregateExp:
      case TT::kWindowFunctionExp:
        units += 4.0;
        break;
      default:
        units += 2.0;
        break;
    }
    // Avoid copying shared_ptrs beyond a bounded AST walk.
    if (units >= 1e5) {
      break;
    }
    for (Expr& ch : ExpressionChildren(cur)) {
      if (ch) {
        stack.push_back(std::move(ch));
      }
    }
  }
  return units * unit;
}

// Reorders contiguous pure, non-throwing, parameter-slot-free conjunct runs by
// Hellerstein-Stonebraker `cost_model::PredicateRank(eval_cost, selectivity)`
// (lower rank first) when measured statistics are available. Preserves
// short-circuit error guards, volatile order, and parameter-slot bind order.
bool SameSchemaExact(const Schema& a, const Schema& b) {
  if (a.Name() != b.Name() || a.ColumnCount() != b.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < a.ColumnCount(); ++i) {
    if (!c::ColumnStructEquals(a.GetColumn(i), b.GetColumn(i))) {
      return false;
    }
  }
  return true;
}

std::shared_ptr<const TS> FindCtxOwnedStats(const RC* ctx, const TS& st) {
  if (ctx == nullptr) {
    return nullptr;
  }
  for (const auto& [rel, ptr] : ctx->statistics) {
    if (ptr.get() == &st) {
      return ptr;
    }
  }
  return nullptr;
}

bool CanCacheStatsPred(const TS& st, const Expr& pred) {
  return pred != nullptr && st.RowSampleDataPtr() != nullptr &&
         !ContainsParameterSlot(pred) && !ContainsVolatileCall(pred) &&
         !ExpressionContainsQuery(pred);
}

StatsFilterCache::StatsIdentity CaptureStatsIdentity(
    std::shared_ptr<const TS> owner, const TS& st) {
  return StatsFilterCache::StatsIdentity{
      .owner = std::move(owner),
      .sample = st.RowSampleDataPtr(),
      .ext_stats = st.ExtendedStatsPtr(),
      .fds = st.FunctionalDepsPtr(),
      .rows = st.Rows(),
      .cols = st.Columns(),
      .layout_gen = st.LayoutGeneration(),
      .mod_count = st.ModificationCount(),
      .deleted_mod_count = st.DeletedModificationCount(),
      .measured = st.IsMeasured(),
      .sampled = st.IsSampled(),
  };
}

TS CachedFilterStats(const RC* ctx, const TS& st, const Schema& sc,
                     const Expr& pred) {
  if (ctx == nullptr || ctx->stats_filter_cache == nullptr ||
      ctx->stats_filter_cache->filter_data == nullptr ||
      !CanCacheStatsPred(st, pred)) {
    return st.Filter(sc, pred);
  }
  std::shared_ptr<const TS> owner = FindCtxOwnedStats(ctx, st);
  if (!owner) {
    return st.Filter(sc, pred);
  }
  StatsFilterCache::FilterData& cache = *ctx->stats_filter_cache->filter_data;
  const std::string key = pred->ToString();
  {
    std::lock_guard<std::mutex> lk(cache.mu);
    if (const auto it = cache.filters.find(key); it != cache.filters.end()) {
      for (const auto& e : it->second) {
        if (e.id.Matches(st) && SameSchemaExact(e.schema, sc) &&
            c::ExprStructEquals(e.pred, pred)) {
          return e.result;
        }
      }
    }
  }
  TS computed = st.Filter(sc, pred);
  {
    std::lock_guard<std::mutex> lk(cache.mu);
    if (cache.filter_count < StatsFilterCache::kMaxFilterEntries) {
      auto& bucket = cache.filters[key];
      const bool dup = rg::any_of(bucket, [&](const auto& e) {
        return e.id.Matches(st) && SameSchemaExact(e.schema, sc) &&
               c::ExprStructEquals(e.pred, pred);
      });
      if (!dup) {
        bucket.push_back(StatsFilterCache::FilterEntry{
            CaptureStatsIdentity(std::move(owner), st), sc, pred, computed});
        ++cache.filter_count;
      }
    }
  }
  return computed;
}

double CachedSelectivity(const RC* ctx, const TS& st, const Schema& sc,
                         const Expr& pred) {
  if (!pred) {
    return 1.0;
  }
  if (ctx == nullptr || ctx->stats_filter_cache == nullptr ||
      ctx->stats_filter_cache->filter_data == nullptr ||
      !CanCacheStatsPred(st, pred)) {
    return std::clamp(st.EstimateSelectivity(sc, pred), 0.0, 1.0);
  }
  std::shared_ptr<const TS> owner = FindCtxOwnedStats(ctx, st);
  if (!owner) {
    return std::clamp(st.EstimateSelectivity(sc, pred), 0.0, 1.0);
  }
  StatsFilterCache::FilterData& cache = *ctx->stats_filter_cache->filter_data;
  const std::string key = pred->ToString();
  {
    std::lock_guard<std::mutex> lk(cache.mu);
    if (const auto it = cache.sels.find(key); it != cache.sels.end()) {
      for (const auto& e : it->second) {
        if (e.id.Matches(st) && SameSchemaExact(e.schema, sc) &&
            c::ExprStructEquals(e.pred, pred)) {
          return e.sel;
        }
      }
    }
  }
  const double sel = std::clamp(st.EstimateSelectivity(sc, pred), 0.0, 1.0);
  {
    std::lock_guard<std::mutex> lk(cache.mu);
    if (cache.sel_count < StatsFilterCache::kMaxSelectivityEntries) {
      auto& bucket = cache.sels[key];
      const bool dup = rg::any_of(bucket, [&](const auto& e) {
        return e.id.Matches(st) && SameSchemaExact(e.schema, sc) &&
               c::ExprStructEquals(e.pred, pred);
      });
      if (!dup) {
        bucket.push_back(StatsFilterCache::SelEntry{
            CaptureStatsIdentity(std::move(owner), st), sc, pred, sel});
        ++cache.sel_count;
      }
    }
  }
  return sel;
}

bool OrderConjunctsByPredicateRank(Exprs* conjs, const Schema& sc, const TS& st,
                                   const RC* ctx = nullptr) {
  if (conjs == nullptr || conjs->size() < 2 || !st.IsMeasured() ||
      st.Rows() == 0) {
    return false;
  }
  const auto safe = [&](const Expr& c) {
    return c && !ContainsParameterSlot(c) &&
           SafeToReduceEvaluationCountWithSchema(c, sc);
  };
  bool changed = false;
  for (size_t i = 0; i < conjs->size();) {
    if (!safe((*conjs)[i])) {
      ++i;
      continue;
    }
    size_t j = i + 1;
    while (j < conjs->size() && safe((*conjs)[j])) {
      ++j;
    }
    if (j - i > 1) {
      struct Ranked {
        double rank;
        size_t orig;
        Expr expr;
      };
      std::vector<Ranked> run;
      run.reserve(j - i);
      for (size_t k = i; k < j; ++k) {
        const double ec = std::max(cost_model::kDefaultWeights.expr_eval_unit,
                                   EstimateExprEvalCost((*conjs)[k]));
        const double raw_sel = CachedSelectivity(ctx, st, sc, (*conjs)[k]);
        const double sel =
            std::isfinite(raw_sel) ? std::clamp(raw_sel, 0.0, 1.0) : 0.5;
        run.push_back(Ranked{.rank = cost_model::PredicateRank(ec, sel),
                             .orig = k,
                             .expr = (*conjs)[k]});
      }
      std::stable_sort(
          run.begin(), run.end(),
          [](const Ranked& a, const Ranked& b) { return a.rank < b.rank; });
      for (size_t k = 0; k < run.size(); ++k) {
        if (run[k].orig != i + k) {
          changed = true;
        }
        (*conjs)[i + k] = std::move(run[k].expr);
      }
    }
    i = j;
  }
  return changed;
}

Plan WrapSel(Plan p, const Expr& pred) {
  Expr eff_pred = pred;
  if (p && pred && !ContainsVolatileCall(pred)) {
    const Schema& psc = p->GetSchema();
    const Exprs conjs = SplitConjuncts(pred);
    Exprs kept;
    kept.reserve(conjs.size());
    for (const Expr& conj : conjs) {
      if (!IsRedundantEquiJoinConj(p, psc, conj)) {
        kept.push_back(conj);
      }
    }
    if (kept.empty()) {
      return p;
    }
    const bool reordered = kept.size() >= 2 && OrderConjunctsByPredicateRank(
                                                   &kept, psc, p->GetStats());
    if (kept.size() < conjs.size() || reordered) {
      eff_pred = CombineConjuncts(kept);
    }
  }
  return make_shared<SelectionPlan>(std::move(p), eff_pred);
}
bool IsCi(const Column& col) { return col.GetCollation() == kCiByte; }
bool IsCol(const Expr& e) { return e && e->Type() == TT::kColumnValue; }
bool IsConst(const Expr& e) { return e && e->Type() == TT::kConstantValue; }
bool IsBin(const Expr& e) { return e && e->Type() == TT::kBinaryExp; }
const CN& AsCol(const Expr& e) { return e->AsColumnValue().GetColumnName(); }
const Value& AsConst(const Expr& e) { return e->AsConstantValue().GetValue(); }
bool IsConstTrue(const Expr& e) { return IsConst(e) && AsConst(e).Truthy(); }
bool IsConstFalseOrNull(const Expr& e) {
  if (IsConst(e)) {
    return AsConst(e).IsNull() || !AsConst(e).Truthy();
  }
  return e && e->Type() == TT::kCastExp &&
         IsConst(e->AsCastExpression().Child()) &&
         AsConst(e->AsCastExpression().Child()).IsNull();
}
int ColOff(const Expr& e, const Schema& sc) {
  return IsCol(e) ? sc.Offset(AsCol(e)) : -1;
}
const Column* FindCol(const Schema& sc, const CN& name) {
  const int off = sc.Offset(name);
  return off >= 0 ? &sc.GetColumn(ToSz(off)) : nullptr;
}
const ColumnStats* FindColStats(const Plan& p, const CN& name) {
  const int off = p->GetSchema().Offset(name);
  const auto& st = p->GetStats();
  return (off >= 0 && ToSz(off) < st.Columns()) ? &st.Column(ToSz(off))
                                                : nullptr;
}
StrSet ExprTextSet(const Exprs& es) {
  StrSet out;
  out.reserve(es.size());
  for (const Expr& e : es) {
    out.insert(e->ToString());
  }
  return out;
}
void DedupAppend(Exprs* dst, StrSet* seen, const Exprs& src) {
  for (const Expr& e : src) {
    if (e && seen->insert(e->ToString()).second) {
      dst->push_back(e);
    }
  }
}
size_t RowEstimate(double r) {
  return std::isnan(r) ? 0
                       : ((!std::isfinite(r) || r >= ToD(kNoLimit))
                              ? kNoLimit
                              : (r <= 0.0 ? 0 : ToSz(std::ceil(r))));
}
double Selectivity(const TS& st, const Schema& sc, const Expr& pred,
                   const RC* ctx = nullptr) {
  return CachedSelectivity(ctx, st, sc, pred);
}
// Estimates filtered row count over `st.LiveRows()` without double-scaling
// appended OOR rows: `EstimateSelectivity` already adds
// `OorModificationCount()` extrapolation into its numerator divided by
// `Rows()`.
double LiveFilteredRows(const TS& st, const Schema& sc, const Expr& pred,
                        const RC* ctx = nullptr) {
  const size_t base = st.Rows();
  const size_t live = st.LiveRows();
  if (live == 0) {
    return 0.0;
  }
  if (!pred || IsConstTrue(pred)) {
    return ToD(live);
  }
  if (IsConstFalseOrNull(pred)) {
    return 0.0;
  }
  if (live == base) {
    return ToD(CachedFilterStats(ctx, st, sc, pred).Rows());
  }
  const double sel = Selectivity(st, sc, pred, ctx);
  if (!(sel > 0.0) || !std::isfinite(sel)) {
    return 0.0;
  }
  if (base == 0 || st.OorModificationCount() == 0) {
    return std::clamp(ToD(live) * sel, 0.0, ToD(live));
  }
  // Keep `ModificationCount()` unchanged while zeroing `OorModificationCount()`
  // so exact full-sample guards in `EstimateSelectivity` stay identical.
  TS no_oor = st;
  no_oor.SetDeletedModificationCount(st.ModificationCount());
  const double sel_no_oor = Selectivity(no_oor, sc, pred, nullptr);
  if (sel > sel_no_oor + 1e-12) {
    return std::clamp(std::max(ToD(base) * sel, ToD(live) * sel_no_oor), 0.0,
                      ToD(live));
  }
  return std::clamp(ToD(live) * sel, 0.0, ToD(live));
}
TS LiveFilterStats(const RC* ctx, const TS& st, const Schema& sc,
                   const Expr& pred) {
  TS res = CachedFilterStats(ctx, st, sc, pred);
  const size_t live = st.LiveRows();
  if (live == st.Rows() || (st.Rows() > 0 && res.Rows() == 0)) {
    return res;
  }
  const double est = LiveFilteredRows(st, sc, pred, ctx);
  const size_t target =
      est > 0.0 ? std::clamp<size_t>(RowEstimate(est), 1, live) : size_t{0};
  return res.ScaleCardinality(target, /*is_subset=*/target <= res.Rows());
}
Expr CombineOrNull(const Exprs& es) {
  return es.empty() ? nullptr : CombineConjuncts(es);
}

using c::EffectivePlannerDop;

bool HasUsableLSTableStore(const Table& tbl, const PP& req, const RC& ctx,
                           bool narrow) {
  if (req.require_row_position || tbl.RowsRewrittenInPlace()) {
    return false;
  }
  const auto check_store = [&](const std::shared_ptr<const LSTableStore>& ls) {
    if (ls == nullptr ||
        ls->layout_generation.load(std::memory_order_acquire) !=
            tbl.LayoutGeneration() ||
        ls->first_pid != tbl.FirstPageId()) {
      return false;
    }
    if (ctx.transaction != nullptr) {
      const Transaction& txn = ctx.transaction->txn_;
      if (ls->uncommitted_owner_txn != 0) {
        if (ls->uncommitted_owner_txn != txn.ID()) {
          return false;
        }
      } else if (!txn.IsReadOnly() && !txn.WriteSetEmpty()) {
        return false;
      }
    } else if (ls->uncommitted_owner_txn != 0) {
      return false;
    }
    return true;
  };
  if (const auto tlcs = tbl.GetBackingTlcsStore();
      tlcs && check_store(tlcs->ResidentStore())) {
    return true;
  }
  if (check_store(tbl.GetLSTableStore())) {
    return true;
  }
  return narrow && check_store(tbl.GetProjectedLSTableStore());
}

// Estimates expected per-row CPU cost of `pred` along its conjunct order,
// attenuating later conjuncts by cumulative selectivity (floored at `min_sel`,
// the joint surviving row fraction, so correlated conjuncts never drop below
// the filtered output estimate). Matches Hellerstein-Stonebraker ordering from
// `OrderConjunctsByPredicateRank` so in-scan filters are not charged for rows
// already rejected by earlier conjuncts (e.g. against `in_list_to_semi_join`).
double EstimateScanFilterPerRow(const Expr& pred, const Schema& sc,
                                const TS& st, double min_sel, const RC* ctx) {
  if (!pred || IsConstTrue(pred)) {
    return 0.0;
  }
  const double floor_sel = std::clamp(min_sel, 0.0, 1.0);
  const bool can_sel = st.IsMeasured() && st.Rows() > 0;
  double cum_sel = 1.0;
  double total = 0.0;
  for (const Expr& conj : SplitConjuncts(pred)) {
    if (!conj || IsConstTrue(conj)) {
      continue;
    }
    const double ec = std::max(cost_model::kDefaultWeights.expr_eval_unit,
                               EstimateExprEvalCost(conj));
    total += cum_sel * ec;
    if (can_sel && !ContainsParameterSlot(conj) &&
        !ContainsVolatileCall(conj)) {
      const double s = CachedSelectivity(ctx, st, sc, conj);
      if (std::isfinite(s)) {
        cum_sel = std::max(floor_sel, cum_sel * std::clamp(s, 0.0, 1.0));
      }
    }
  }
  return total;
}

cost_model::PlanCost ComputeFullScanPlanCost(
    const Table& tbl, const TS& st, const FullScanPlan& base,
    size_t access_rows, bool narrow, const PP& req, size_t scan_limit,
    const RC& ctx,
    const std::vector<IntegerPeekCompare>* zm_int_peeks = nullptr,
    const std::vector<VarcharPeekCompare>* zm_vc_peeks = nullptr,
    double* out_surviving_frac = nullptr, double* out_dfac = nullptr) {
  const size_t tb = std::max<size_t>(
      1, plan_detail::EstimatePlanRowBytes(tbl.GetSchema(), &st, 0));
  const size_t rb =
      narrow ? std::min(tb, std::max<size_t>(
                                1, plan_detail::EstimatePlanRowBytes(
                                       base.GetSchema(), &base.GetStats(), 0)))
             : tb;
  const double wscale = std::clamp(std::sqrt(ToD(tb) / 128.0), 1.0, 4.0);
  const auto tlcs = tbl.GetBackingTlcsStore();
  const bool has_usable_ls = HasUsableLSTableStore(tbl, req, ctx, narrow);
  const bool is_columnar = tlcs != nullptr || has_usable_ls;
  double ratio = std::clamp(ToD(rb) / ToD(tb), 0.1, 1.0);
  if (tlcs && narrow && st.Columns() == tbl.GetSchema().ColumnCount()) {
    double total_comp = 0.0;
    bool all_comp = st.Columns() > 0;
    for (size_t c = 0; c < st.Columns(); ++c) {
      const uint64_t cb = st.Column(c).CompressedBytes();
      if (cb == 0) {
        all_comp = false;
        break;
      }
      total_comp += ToD(cb);
    }
    if (all_comp && total_comp > 0.0) {
      double kept_comp = 0.0;
      bool kept_ok = true;
      for (size_t i = 0; i < base.GetSchema().ColumnCount(); ++i) {
        const int off =
            tbl.GetSchema().Offset(base.GetSchema().GetColumn(i).Name());
        if (off < 0 || ToSz(off) >= st.Columns()) {
          kept_ok = false;
          break;
        }
        kept_comp += ToD(st.Column(ToSz(off)).CompressedBytes());
      }
      if (kept_ok) {
        ratio = std::clamp(kept_comp / total_comp, 0.1, 1.0);
      }
    }
  }
  const double pfac =
      is_columnar ? (0.15 + (0.85 * ratio)) : (0.4 + (0.6 * ratio));
  double tfac = tlcs ? cost_model::kDefaultWeights.tlcs_column_decode : 1.0;
  if (tlcs && st.PhysicalStats().has_value()) {
    const PhysicalTableStats& phys = *st.PhysicalStats();
    if (phys.tlcs_compressed_bytes > 0 && phys.tlcs_uncompressed_bytes > 0) {
      tfac *= std::clamp(
          ToD(phys.tlcs_compressed_bytes) / ToD(phys.tlcs_uncompressed_bytes),
          0.1, 1.0);
    }
  }
  if (has_usable_ls) {
    // Resident in-memory columnar arrays (LSTableStore / TLCS ResidentStore)
    // avoid row deserialization (and block decompression for TLCS).
    tfac = tlcs ? std::max(0.08, tfac * 0.75) : 0.85;
  }
  const uint32_t blks = tlcs ? tlcs->BlockCount() : 0;
  const std::vector<IntegerPeekCompare>* eff_int_peeks =
      (zm_int_peeks != nullptr && !zm_int_peeks->empty())
          ? zm_int_peeks
          : (!base.PeekCompares().empty() ? &base.PeekCompares() : nullptr);
  const std::vector<VarcharPeekCompare>* eff_vc_peeks =
      (zm_vc_peeks != nullptr && !zm_vc_peeks->empty()) ? zm_vc_peeks : nullptr;
  double zm_surv = 1.0;
  if (blks > 0 && (eff_int_peeks != nullptr || eff_vc_peeks != nullptr)) {
    const uint32_t step = blks <= 64 ? 1 : (blks + 63) / 64;
    uint32_t sampled = 0, matched = 0;
    for (uint32_t b = 0; b < blks; b += step, ++sampled) {
      matched +=
          tlcs->BlockMatchesZoneMaps(b, eff_int_peeks, nullptr, std::nullopt,
                                     eff_vc_peeks, &tbl.GetSchema())
              ? 1U
              : 0U;
    }
    zm_surv = sampled > 0 ? std::max(0.05, ToD(matched) / ToD(sampled)) : 1.0;
    tfac *= zm_surv;
  }
  const bool can_parallel =
      !req.require_row_position && scan_limit == kNoLimit &&
      st.LiveRows() >= kParallelScanMinRows &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN");
  const double dop_rows = std::max(ToD(st.LiveRows()), ToD(blks) * 16384.0);
  const size_t dop = EffectivePlannerDop(ctx, dop_rows, can_parallel);
  const double dfac =
      dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(dop, 0.85));
  if (out_surviving_frac != nullptr) {
    *out_surviving_frac = zm_surv;
  }
  if (out_dfac != nullptr) {
    *out_dfac = dfac;
  }
  const double scan_work = ToD(access_rows) * wscale * pfac * tfac * dfac;
  return cost_model::PlanCost{
      .startup = 16.0,
      .total = 16.0 + scan_work,
      .seq_io = scan_work,
  };
}

struct SearchIndexEstimate {
  size_t distinct_bigrams{0};
  double selectivity{1.0};
};

SearchIndexEstimate EstimateSearchIndexSelectivity(const TS& st,
                                                   slot_t col_slot,
                                                   std::string_view query,
                                                   double nominal_rows = 0.0) {
  std::set<std::string> bigrams;
  for (const std::string& term : fulltext::SplitTerms(query)) {
    for (std::string& g : fulltext::TermBigrams(fulltext::FoldAscii(term))) {
      bigrams.insert(std::move(g));
    }
  }
  if (bigrams.empty()) {
    return {};
  }
  const double rows =
      std::max(1.0, nominal_rows > 0.0 ? nominal_rows : ToD(st.LiveRows()));
  const double min_sel = std::max(1.0 / rows, 0.0005);
  if (col_slot < st.Columns()) {
    const ColumnStats& cs = st.Column(col_slot);
    if (cs.BigramDf() != nullptr) {
      if (const auto sel = cs.EstimateBigramSelectivity(query, st.IsSampled());
          sel.has_value()) {
        return SearchIndexEstimate{
            .distinct_bigrams = bigrams.size(),
            .selectivity = std::clamp(*sel, min_sel, 1.0)};
      }
    }
  }
  double avg_len = 64.0;
  if (col_slot < st.Columns()) {
    const double w = st.Column(col_slot).AvgWidthBytes();
    if (std::isfinite(w) && w > 0.0) {
      avg_len = w;
    }
  }
  // Fallback when BigramDfStats is absent (un-analyzed or synthetic stats):
  // approximate single-bigram hit rate over the 26x26 folded-ASCII letter grid.
  constexpr double kAsciiLetterBigrams = 26.0 * 26.0;
  const double clamped_len = std::clamp(avg_len, 2.0, 4096.0);
  const double p_gram =
      std::clamp((clamped_len - 1.0) / kAsciiLetterBigrams, 0.005, 0.85);
  // Adjacent bigrams are correlated, so attenuate additional grams with 0.5
  // weight capped to avoid collapsing selectivity on long literals.
  const double w_eff = 1.0 + (0.5 * std::min(6.0, ToD(bigrams.size() - 1)));
  return SearchIndexEstimate{
      .distinct_bigrams = bigrams.size(),
      .selectivity = std::clamp(std::pow(p_gram, w_eff), min_sel, 1.0)};
}

struct SearchIndexCandidate {
  FullScanPlan::SearchIndexChoice choice;
  cost_model::PlanCost cost{};
  double selectivity{1.0};
  bool has_cost{false};
};

std::optional<SearchIndexCandidate> ChooseSearchIndexCandidate(
    const Table& tbl, const TS& st, const Expr& filter, const PP& req,
    const RC& ctx) {
  const bool measured = st.IsMeasured();
  if (tbl.SearchIndexCount() == 0 || !filter || req.require_row_position ||
      (measured && st.LiveRows() == 0) ||
      platform::EnvTruthy("TINYLAMB_DISABLE_SEARCH_INDEX")) {
    return std::nullopt;
  }
  // Un-analyzed tables have Rows() == 0; rank matching search indexes using a
  // nominal row floor without altering FullScan's cost estimate.
  constexpr double kUnmeasuredNominalRows = 10000.0;
  const double est_rows =
      measured ? ToD(st.LiveRows()) : kUnmeasuredNominalRows;
  const Schema& sc = tbl.GetSchema();
  std::optional<SearchIndexCandidate> best;
  for (const Expr& conj : SplitConjuncts(filter)) {
    const auto matched = relational_detail::MatchSearchIndexPredicate(conj);
    if (!matched) {
      // Mirror BuildFullScanAlt's IntegerPeekCompare barrier: never hoist a
      // search index ahead of a preceding throwing or volatile conjunct.
      if (!SafeToReduceEvaluationCountWithSchema(conj, sc)) {
        break;
      }
      continue;
    }
    const int off = sc.Offset(matched->column);
    if (off < 0) {
      continue;
    }
    const slot_t tcol = ToSlot(off);
    if (!matched->exact && sc.GetColumn(tcol).GetCollation() != 0) {
      continue;
    }
    std::optional<size_t> idx_pos;
    for (size_t i = 0; i < tbl.SearchIndexCount(); ++i) {
      const auto& keys = tbl.GetSearchIndex(i).sc_.key_;
      if (!keys.empty() && keys.front() == tcol) {
        idx_pos = i;
        break;
      }
    }
    if (!idx_pos.has_value()) {
      continue;
    }
    const SearchIndexEstimate est = EstimateSearchIndexSelectivity(
        st, tcol, matched->query, measured ? 0.0 : kUnmeasuredNominalRows);
    if (est.distinct_bigrams == 0 || est.selectivity >= 1.0) {
      continue;
    }
    // Mirrors kLikeCandidateShare = 4 in ParallelTableScanSource::OpenParallel:
    // non-exact LIKE falls back to full scan when candidates exceed 25% of
    // rows.
    if (!matched->exact && est.selectivity > 0.25) {
      continue;
    }
    FullScanPlan::SearchIndexChoice choice{
        .index_pos = *idx_pos,
        .index_name = tbl.GetSearchIndex(*idx_pos).sc_.name_,
        .query = matched->query,
        .exact = matched->exact};
    if (!measured) {
      if (!best.has_value() || est.selectivity < best->selectivity) {
        best = SearchIndexCandidate{.choice = std::move(choice),
                                    .selectivity = est.selectivity,
                                    .has_cost = false};
      }
      continue;
    }
    const double cand_rows = std::max(1.0, est_rows * est.selectivity);
    const double startup = 16.0 + (ToD(est.distinct_bigrams) * 4.0) +
                           (cand_rows * ToD(est.distinct_bigrams) * 0.15);
    const bool can_parallel =
        !req.require_row_position && cand_rows >= 256.0 &&
        !platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN");
    const size_t dop = EffectivePlannerDop(ctx, cand_rows, can_parallel);
    const double dfac =
        dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(dop, 0.85));
    const double fetch_cost =
        cand_rows * CalibratedHeapFetchCost(ctx, sc) * dfac;
    const cost_model::PlanCost cand{.startup = startup,
                                    .total = startup + fetch_cost,
                                    .rand_io = fetch_cost};
    if (!best.has_value() || cand.total < best->cost.total) {
      best = SearchIndexCandidate{.choice = std::move(choice),
                                  .cost = cand,
                                  .selectivity = est.selectivity,
                                  .has_cost = true};
    }
  }
  return best;
}

bool JoinCardinalityDebug() {
  static const bool on =
      platform::GetEnv("TINYLAMB_JOIN_CARD_DEBUG") != nullptr;
  return on;
}
bool ContainsExprKind(const Expr& e, TT kind) {
  return e && (e->Type() == kind ||
               rg::any_of(ExpressionChildren(e), [&](const Expr& ch) {
                 return ContainsExprKind(ch, kind);
               }));
}
bool HasAgg(const Expr& e) { return ContainsExprKind(e, TT::kAggregateExp); }
bool IsHolistic(const Expr& e) {
  return HasAgg(e) || ContainsExprKind(e, TT::kWindowFunctionExp);
}
bool CanShortCircuitUnorderedLimit(const QueryData& q, const PP& req) {
  return q.from_.size() == 1 && q.outer_joins_.empty() &&
         q.join_tree_ == nullptr && q.lifted_ctes_.recursive.empty() &&
         q.lifted_ctes_.covered.empty() && !q.lifted_ctes_.fully_covered &&
         q.derived_plans_.empty() && !q.where_ && !q.having_ && !q.qualify_ &&
         !q.with_ties_ && q.limit_count_.has_value() && *q.limit_count_ != 0 &&
         !q.distinct_ && q.grouping_keys_.empty() &&
         q.order_expressions_.empty() && q.samples_.empty() &&
         req.limit_hint != kNoLimit && req.limit_hint != 0 &&
         !rg::any_of(q.select_, [](const auto& o) {
           return IsHolistic(o.expression) ||
                  ExpressionContainsQuery(o.expression);
         });
}

using FilterRange = plan_detail::FilterRange;
using FilterRangeMap = plan_detail::FilterRangeMap;

bool Covered(const SlotSet& avail, const SlotSet& req) {
  return rg::all_of(req, [&](slot_t s) { return avail.contains(s); });
}
template <typename Set>
void AddTouchedSlots(const Expr& e, const Schema& sc, Set* out) {
  if (!e) {
    return;
  }
  for (const CN& col : e->TouchedColumns()) {
    if (const int off = sc.Offset(col); off >= 0) {
      out->insert(ToSlot(off));
    }
  }
}
SlotSet CollectTouchedSlots(const Expr& pred, const NEs& sel,
                            const Schema& sc) {
  SlotSet out;
  AddTouchedSlots(pred, sc, &out);
  for (const auto& item : sel) {
    AddTouchedSlots(item.expression, sc, &out);
  }
  return out;
}

thread_local size_t tls_impl_rule_depth = 0;
struct DepthGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
  bool entered{tls_impl_rule_depth < 512};
  DepthGuard() { tls_impl_rule_depth += entered ? 1 : 0; }
  ~DepthGuard() { tls_impl_rule_depth -= entered ? 1 : 0; }
};

template <typename Fn>
Expr RewriteColumns(const Expr& e, Fn&& fn, bool* truncated = nullptr) {
  DepthGuard guard;
  if (!e) {
    return e;
  }
  if (!guard.entered) {
    if (truncated != nullptr) {
      *truncated = true;
    }
    return e;
  }
  if (e->Type() == TT::kColumnValue) {
    return fn(e, AsCol(e));
  }
  const Exprs orig = ExpressionChildren(e);
  Exprs out;
  out.reserve(orig.size());
  bool changed = false;
  for (const Expr& ch : orig) {
    Expr next = RewriteColumns(ch, fn, truncated);
    changed |= next.get() != ch.get();
    out.push_back(std::move(next));
  }
  return changed ? WithExpressionChildren(e, std::move(out)) : e;
}

Expr RewriteQualifiers(const Expr& e, std::string_view from,
                       std::string_view to) {
  if (!e || from == to) {
    return e;
  }
  return RewriteColumns(e, [&](const Expr& cur, CN col) {
    if (col.schema != from) {
      return cur;
    }
    col.schema = to;
    return ColumnValueExp(col);
  });
}

bool HasAmbiguousColumn(const Schema& sc, const CN& col, int first) {
  if (first < 0) {
    return false;
  }
  for (size_t i = ToSz(first) + 1; i < sc.ColumnCount(); ++i) {
    const CN& other = sc.GetColumn(i).Name();
    if (IdentifierEquals(other.name, col.name) &&
        (col.schema.empty() || IdentifierEquals(other.schema, col.schema))) {
      return true;
    }
  }
  return false;
}

// Check before any remapping: opaque nodes (including lambdas/subqueries)
// and incomplete walks cannot prove that two filters bind the same columns.
bool ComparableFilter(const Expr& e) {
  DepthGuard guard;
  if (!guard.entered || !e) {
    return false;
  }
  switch (e->Type()) {
    case TT::kColumnValue:
    case TT::kIntervalExp:
      return true;
    case TT::kConstantValue:
      // ExprStructEquals checks the typed payload but not collation provenance.
      return !e->AsConstantValue().FromColumn();
    case TT::kCaseExp:
      // WithExpressionChildren rebuilds a CASE without its IF marker.
      if (e->AsCaseExpression().IsFromIf()) {
        return false;
      }
      [[fallthrough]];
    case TT::kBinaryExp:
    case TT::kUnaryExp:
    case TT::kFunctionCallExp:
    case TT::kCastExp:
    case TT::kInExp:
    case TT::kArrayExp:
      return rg::all_of(ExpressionChildren(e), ComparableFilter);
    default:
      return false;
  }
}

Expr CanonicalizeFilterColumns(const Expr& e, const Schema& sc) {
  bool incomplete = false;
  Expr result = RewriteColumns(
      e,
      [&](const Expr& ref, const CN& col) {
        const int off = sc.Offset(col);
        if (off < 0 || HasAmbiguousColumn(sc, col, off)) {
          incomplete = true;
          return ref;
        }
        return ColumnValueExp(CN("", "#" + std::to_string(off)));
      },
      &incomplete);
  return incomplete ? nullptr : result;
}

bool SameFilterIgnoringQualifier(const Expr& l, const Expr& r,
                                 const Schema& lsc, const Schema& rsc) {
  const Expr cl = CanonicalizeFilterColumns(l, lsc);
  const Expr cr = CanonicalizeFilterColumns(r, rsc);
  if (!cl || !cr) {
    return false;
  }
  // Rendering loses Value tags (including BOOL), collation, floating-point
  // bits and parameter identity. Use the memo's recursive structural equality.
  if (c::ExprStructEquals(cl, cr)) {
    return true;
  }
  // WrapSel may reorder contiguous safe runs. Check safety on the original
  // columns and compare the corresponding canonical multisets, never moving
  // a predicate across a potentially throwing or parameterized barrier.
  const Exprs lc = SplitConjuncts(l);
  const Exprs rc = SplitConjuncts(r);
  if (lc.size() != rc.size() || lc.size() < 2) {
    return false;
  }
  const Exprs left = SplitConjuncts(cl);
  const Exprs right = SplitConjuncts(cr);
  const auto safe = [](const Expr& e, const Schema& sc) {
    return !ContainsParameterSlot(e) &&
           SafeToReduceEvaluationCountWithSchema(e, sc);
  };
  for (size_t i = 0; i < lc.size();) {
    const size_t start = i;
    while (i < lc.size() && safe(lc[i], lsc) && safe(rc[i], rsc)) {
      ++i;
    }
    if (i == start) {
      if (!c::ExprStructEquals(left[i], right[i])) {
        return false;
      }
      ++i;
    } else if (!rg::is_permutation(std::span(left).subspan(start, i - start),
                                   std::span(right).subspan(start, i - start),
                                   c::ExprStructEquals)) {
      return false;
    }
  }
  return true;
}

bool ChildAlreadyEnforcesPredicate(const Plan& child, const Expr& pred) {
  if (!child || !ComparableFilter(pred) || ContainsVolatileCall(pred)) {
    return false;
  }
  Plan ip = child;
  Expr cur = pred;
  bool remapped = false;
  while (ip) {
    const PlanKind k = ip->NodeKind();
    if (k == PlanKind::kRelationRename) {
      const auto& ren = static_cast<const RelationRenamePlan&>(*ip);
      const Plan& src = ren.GetSource();
      if (!src) {
        return false;
      }
      const Schema& rsc = ren.GetSchema();
      const Schema& ssc = src->GetSchema();
      if (rsc.ColumnCount() == ssc.ColumnCount()) {
        bool ok = true;
        bool truncated = false;
        Expr next = RewriteColumns(
            cur,
            [&](const Expr& e, const CN& col) {
              if (!ok) {
                return e;
              }
              const int off = rsc.Offset(col);
              if (HasAmbiguousColumn(rsc, col, off)) {
                ok = false;
                return e;
              }
              if (off >= 0 && ToSz(off) < ssc.ColumnCount()) {
                return ColumnValueExp(ssc.GetColumn(ToSz(off)).Name());
              }
              if (const int soff = ssc.Offset(col);
                  !remapped && soff >= 0 &&
                  !HasAmbiguousColumn(ssc, col, soff)) {
                return e;
              }
              ok = false;
              return e;
            },
            &truncated);
        if (!ok || truncated) {
          return false;
        }
        cur = std::move(next);
        remapped = true;
      } else {
        return false;
      }
      ip = src;
      continue;
    }
    if (k == PlanKind::kProjection) {
      const auto& pr = static_cast<const ProjectionPlan&>(*ip);
      const Plan& src = pr.GetSource();
      if (!src) {
        return false;
      }
      const Schema& psc = pr.GetSchema();
      const Schema& ssc = src->GetSchema();
      const NEs& pcols = pr.Columns();
      if (psc.ColumnCount() != pcols.size()) {
        return false;
      }
      bool ok = true;
      bool truncated = false;
      Expr next = RewriteColumns(
          cur,
          [&](const Expr& e, const CN& col) {
            if (!ok) {
              return e;
            }
            const int off = psc.Offset(col);
            if (off < 0 || HasAmbiguousColumn(psc, col, off) ||
                ToSz(off) >= pcols.size() ||
                !IsCol(pcols[ToSz(off)].expression)) {
              ok = false;
              return e;
            }
            const CN& src_col = AsCol(pcols[ToSz(off)].expression);
            const int soff = ssc.Offset(src_col);
            if (soff < 0 || HasAmbiguousColumn(ssc, src_col, soff)) {
              ok = false;
              return e;
            }
            return ColumnValueExp(ssc.GetColumn(ToSz(soff)).Name());
          },
          &truncated);
      if (!ok || truncated) {
        return false;
      }
      cur = std::move(next);
      remapped = true;
      ip = src;
      continue;
    }
    const Schema& cur_sc = remapped ? ip->GetSchema() : child->GetSchema();
    const auto matches = [&](const Expr& enforced) {
      return ComparableFilter(enforced) && !IsConstTrue(enforced) &&
             !ContainsVolatileCall(enforced) &&
             SameFilterIgnoringQualifier(enforced, cur, ip->GetSchema(),
                                         cur_sc);
    };
    if (k == PlanKind::kSelection) {
      const auto& sel = static_cast<const SelectionPlan&>(*ip);
      if (matches(sel.Predicate())) {
        return true;
      }
      ip = sel.Src();
      continue;
    }
    if (k == PlanKind::kIndexScan) {
      return matches(static_cast<const IndexScanPlan&>(*ip).ScanPredicate());
    }
    if (k == PlanKind::kIndexOnlyScan) {
      return matches(
          static_cast<const IndexOnlyScanPlan&>(*ip).ScanPredicate());
    }
    if (k == PlanKind::kBitmapScan) {
      return matches(static_cast<const BitmapScanPlan&>(*ip).Where());
    }
    return false;
  }
  return false;
}

Plan RenameToRelation(Plan p, const std::string& rel, std::string_view phys) {
  return rel == phys ? std::move(p)
                     : make_shared<RelationRenamePlan>(std::move(p), rel,
                                                       std::string(phys));
}

bool IsIdentityProjection(const Schema& sc, const NEs& cols) {
  return cols.size() == sc.ColumnCount() &&
         rg::all_of(std::views::iota(size_t{0}, cols.size()), [&](size_t i) {
           return ColOff(cols[i].expression, sc) == static_cast<int>(i);
         });
}

Plan RemoveIdentityProjection(Plan child, const NEs& cols) {
  Plan proj = make_shared<ProjectionPlan>(child, cols);
  const Schema& csc = child->GetSchema();
  const Schema& psc = proj->GetSchema();
  const bool same_layout =
      psc.ColumnCount() == csc.ColumnCount() &&
      rg::all_of(std::views::iota(size_t{0}, csc.ColumnCount()), [&](size_t i) {
        return psc.GetColumn(i).Name() == csc.GetColumn(i).Name();
      });
  return (IsIdentityProjection(csc, cols) && same_layout) ? std::move(child)
                                                          : std::move(proj);
}

Cols IndexKeyNames(const Index& idx, const Schema& sc, size_t start = 0) {
  Cols out;
  out.reserve(idx.sc_.key_.size() - start);
  for (size_t k = start; k < idx.sc_.key_.size(); ++k) {
    out.push_back(sc.GetColumn(idx.sc_.key_[k]).Name());
  }
  return out;
}
Exprs ToColumnExprs(const Cols& cols) {
  Exprs out;
  out.reserve(cols.size());
  for (const CN& col : cols) {
    out.push_back(ColumnValueExp(col));
  }
  return out;
}

double EstimateDistinctRows(const Plan& input, const Exprs& cols) {
  const TS& st = input->GetStats();
  const double rows = ToD(st.LiveRows());
  if (rows <= 0.0 || cols.empty() || st.Rows() == 0) {
    return rows;
  }
  return std::min(
      rows, plan_detail::EstimateDistinctExprs(st, input->GetSchema(), cols));
}

double LimitOutputRows(double in, std::optional<size_t> lim, size_t off) {
  if (lim.has_value() && *lim == 0) {
    return 0.0;
  }
  const double rem = in - ToD(off);
  return in <= ToD(off) ? 0
                        : (!lim.has_value() ? rem : std::min(rem, ToD(*lim)));
}
double LimitReadRows(double in, std::optional<size_t> lim, size_t off) {
  if (lim.has_value() && *lim == 0) {
    return 0.0;
  }
  return !lim.has_value() ? in : std::min(in, ToD(off) + ToD(*lim));
}

Plan BuildIndexScan(const Table& tbl, const Index& idx, const TS& st, Vals beg,
                    Vals end, bool asc, const Expr& pred, const NEs& sel,
                    const PP& req, Cols order, size_t limit_hint = kNoLimit) {
  if (!req.require_row_position && !idx.RetainsDeletedEntries() &&
      !idx.sc_.HasCaseInsensitiveKey() &&
      Covered(idx.CoveredColumns(),
              CollectTouchedSlots(pred, sel, tbl.GetSchema()))) {
    return make_shared<IndexOnlyScanPlan>(tbl, idx, st, std::move(beg),
                                          std::move(end), asc, pred,
                                          std::move(order));
  }
  return make_shared<IndexScanPlan>(
      tbl, idx, st, std::move(beg), std::move(end), asc, pred, std::move(order),
      req.require_row_position, req.wait_for_write_intent, limit_hint);
}

double RangeClusteringPenalty(const TS& st, slot_t s) {
  const double corr =
      s < st.Columns() ? st.Column(s).ClusteringStrength() : 1.0;
  return 1.0 + (kIndexRangeClusteringPenalty * (1.0 - corr));
}

double EstimateSingleTableFilterUncertainty(const TS& st) {
  if (!st.IsMeasured()) {
    return 0.5;
  }
  if (st.ModificationCount() == 0) {
    return 0.0;
  }
  const double staleness =
      ToD(st.ModificationCount()) / std::max(1.0, ToD(st.Rows()));
  if (staleness <= 0.25) {
    return 0.0;
  }
  return std::clamp(0.25 * std::log2(1.0 + staleness), 0.0, 0.75);
}

const IndexStats* FindIndexStats(const TS& st, const Index& idx) {
  const auto* indexes = st.Indexes();
  if (indexes == nullptr) {
    return nullptr;
  }
  const uint64_t root = static_cast<uint64_t>(idx.Root());
  for (const IndexStats& is : *indexes) {
    if (root != 0 && is.root_pid != 0) {
      if (is.root_pid == root) {
        return &is;
      }
      continue;
    }
    if (!idx.sc_.name_.empty() &&
        IdentifierEquals(is.index_name, idx.sc_.name_)) {
      return &is;
    }
  }
  return nullptr;
}

double IndexBloatFactor(const TS& st, const Index& idx) {
  const IndexStats* is = FindIndexStats(st, idx);
  if (is == nullptr || is->entry_count == 0) {
    return 1.0;
  }
  const double bloat = is->BloatRatio();
  return std::isfinite(bloat) ? std::clamp(bloat, 1.0, 4.0) : 1.0;
}

// Prefers measured per-index clustering_factor() from Stats v9 IndexStats
// (captures composite index key order vs physical scan order), falling back to
// single-column ClusteringStrength() when clustering stats are absent.
double IndexClusteringPenalty(const TS& st, const Index& idx,
                              std::optional<slot_t> fallback_slot = {}) {
  if (const IndexStats* is = FindIndexStats(st, idx);
      is != nullptr && is->has_clustering_factor() &&
      std::isfinite(is->clustering_factor())) {
    const double cf = std::clamp(is->clustering_factor(), 0.0, 1.0);
    return 1.0 + (kIndexRangeClusteringPenalty * (1.0 - cf));
  }
  return fallback_slot.has_value() ? RangeClusteringPenalty(st, *fallback_slot)
                                   : 1.0;
}

// Sequential leaf-page scan I/O for a secondary index scan touching `acc_rows`
// out of `total_rows`. Fails closed to 0.0 when `leaf_pages()` is absent.
double IndexLeafPageIoCost(const TS& st, const Index& idx, double acc_rows,
                           double total_rows, double bloat) {
  const IndexStats* is = FindIndexStats(st, idx);
  if (is == nullptr || is->leaf_pages() == 0) {
    return 0.0;
  }
  const double frac =
      total_rows > 0.0 ? std::clamp(acc_rows / total_rows, 0.0, 1.0) : 1.0;
  const double io = ToD(is->leaf_pages()) * frac * 0.5 * bloat;
  return (std::isfinite(io) && io > 0.0) ? io : 0.0;
}

// Lookup descent scale for deeper / wider-leaf indexes (1.0x up to 16 leaf
// pages; log2(leaf_pages)/4 above). Fails closed to 1.0 when absent.
double IndexLeafProbeScale(const TS& st, const Index& idx) {
  const IndexStats* is = FindIndexStats(st, idx);
  if (is == nullptr || is->leaf_pages() == 0) {
    return 1.0;
  }
  const double scale = std::log2(std::max(2.0, ToD(is->leaf_pages()))) / 4.0;
  return std::isfinite(scale) ? std::max(1.0, scale) : 1.0;
}

double EqualityPrefixRows(const TS& st, const Index& idx, const Vals& eq_vals) {
  const size_t live_sz = st.LiveRows();
  if (live_sz == 0) {
    return 0;
  }
  const double live = ToD(live_sz);
  const size_t n = std::min(eq_vals.size(), idx.sc_.key_.size());
  if (st.Rows() == 0) {
    return std::min(live, std::max(1.0, live * std::pow(0.1, ToD(n))));
  }
  // Keep analyzed `st.Rows()` as the `ColumnStats` ratio denominator.
  const double base_total = ToD(st.Rows());
  double rows = live;
  double min_single = live;
  for (size_t k = 0; k < n && idx.sc_.key_[k] < st.Columns(); ++k) {
    const ColumnStats& cs = st.Column(idx.sc_.key_[k]);
    const double sel = std::clamp(
        cs.Unmeasured() ? 1.0 : cs.EstimateEqual(eq_vals[k]) / base_total, 0.0,
        1.0);
    rows *= sel;
    min_single = std::min(min_single, live * sel);
  }
  if (n >= 2 && rows > 0.0) {
    if (const IndexStats* is = FindIndexStats(st, idx);
        is != nullptr && n - 1 < is->prefix_ndv.size() &&
        is->prefix_ndv[n - 1] > 0) {
      // Guard correlated composite prefixes against independence
      // under-estimation without inflating above any single-column estimate,
      // while still preserving exact 0-row and MCV skew.
      const double pndv_rows =
          std::min(min_single, live / ToD(is->prefix_ndv[n - 1]));
      rows = std::max(rows, pndv_rows);
    }
  }
  return rows;
}

bool ExtractColConst(const BinaryExpression& bin, const CN** col,
                     const Value** val, bool* rhs_out = nullptr) {
  const bool lr = IsCol(bin.Left()) && IsConst(bin.Right());
  if (!lr && !(IsCol(bin.Right()) && IsConst(bin.Left()))) {
    return false;
  }
  *col = &AsCol(lr ? bin.Left() : bin.Right());
  *val = &AsConst(lr ? bin.Right() : bin.Left());
  if (rhs_out != nullptr) {
    *rhs_out = lr;
  }
  return true;
}

bool IsConsumedRangeConj(const Expr& conj, const Schema& sc,
                         const SlotSet& consumed) {
  if (!conj || !IsBin(conj)) {
    return false;
  }
  const auto& b = conj->AsBinaryExpression();
  if (b.Op() != BO::kEquals && b.Op() != BO::kLessThan &&
      b.Op() != BO::kLessThanEquals && b.Op() != BO::kGreaterThan &&
      b.Op() != BO::kGreaterThanEquals) {
    return false;
  }
  const CN* col = nullptr;
  const Value* val = nullptr;
  if (!ExtractColConst(b, &col, &val) || val->IsNull() ||
      ContainsParameterSlot(conj)) {
    return false;
  }
  const int off = sc.Offset(*col);
  return off >= 0 && consumed.contains(ToSlot(off)) &&
         plan_detail::BoundForCol(sc.GetColumn(ToSz(off)), *val).has_value();
}

bool IsConsumedEqConj(const Expr& conj, const Schema& sc,
                      const SlotSet& slots) {
  return IsBin(conj) && conj->AsBinaryExpression().Op() == BO::kEquals &&
         IsConsumedRangeConj(conj, sc, slots);
}

bool IsConsumedInConj(const Expr& conj, const Schema& sc, slot_t in_slot) {
  if (!conj || conj->Type() != TT::kInExp) {
    return false;
  }
  const auto& in = conj->AsInExpression();
  if (in.list_.empty() || !IsCol(in.child_)) {
    return false;
  }
  const int off = sc.Offset(AsCol(in.child_));
  if (off < 0 || ToSlot(off) != in_slot) {
    return false;
  }
  const Column& col = sc.GetColumn(ToSz(off));
  return rg::all_of(in.list_, [&](const Expr& item) {
    if (!IsConst(item) || ContainsParameterSlot(item)) {
      return false;
    }
    const Value& v = AsConst(item);
    return v.IsNull() || plan_detail::BoundForCol(col, v).has_value();
  });
}

double EstimateResidualScanFilterCpu(Exprs res_conjs, const Schema& sc,
                                     const TS& st, double eval_rows,
                                     double min_sel, bool allow_reorder,
                                     const RC& ctx) {
  if (res_conjs.empty() || !(eval_rows > 0.0) || !std::isfinite(eval_rows)) {
    return 0.0;
  }
  if (allow_reorder && res_conjs.size() >= 2) {
    OrderConjunctsByPredicateRank(&res_conjs, sc, st, &ctx);
  }
  const double per_row = EstimateScanFilterPerRow(CombineConjuncts(res_conjs),
                                                  sc, st, min_sel, &ctx);
  const double cpu = eval_rows * per_row;
  return (std::isfinite(cpu) && cpu > 0.0) ? cpu : 0.0;
}

std::optional<std::vector<Vals>> DisjunctiveIndexPrefixes(const Expr& filter,
                                                          const Schema& sc,
                                                          const Index& idx) {
  const Exprs disjs = relational_detail::SplitDisjuncts(filter);
  if (disjs.size() < 2) {
    return std::nullopt;
  }
  std::vector<Vals> prefixes;
  size_t common = 0;
  for (const Expr& disj : disjs) {
    std::unordered_map<slot_t, Value> eqs;
    for (const Expr& conj : SplitConjuncts(disj)) {
      const CN* col = nullptr;
      const Value* val = nullptr;
      if (!IsBin(conj) || conj->AsBinaryExpression().Op() != BO::kEquals ||
          !ExtractColConst(conj->AsBinaryExpression(), &col, &val)) {
        continue;
      }
      const int off = sc.Offset(*col);
      if (const auto b =
              off >= 0 ? plan_detail::BoundForCol(sc.GetColumn(ToSz(off)), *val)
                       : std::nullopt) {
        eqs.insert_or_assign(ToSlot(off), *b);
      }
    }
    Vals pref;
    for (const slot_t s : idx.sc_.key_) {
      const auto it = eqs.find(s);
      if (it == eqs.end()) {
        break;
      }
      pref.push_back(it->second);
    }
    if (pref.empty() || (common != 0 && pref.size() != common)) {
      return std::nullopt;
    }
    common = pref.size();
    prefixes.push_back(std::move(pref));
  }
  const auto cmp_prefix = [](const Vals& a, const Vals& b) {
    const size_t n = std::min(a.size(), b.size());
    for (size_t i = 0; i < n; ++i) {
      if (const int c = CompareForOrderBy(a[i], b[i]); c != 0) {
        return c;
      }
    }
    return a.size() < b.size() ? -1 : (a.size() > b.size() ? 1 : 0);
  };
  rg::sort(prefixes,
           [&](const Vals& a, const Vals& b) { return cmp_prefix(a, b) < 0; });
  prefixes.erase(
      rg::unique(prefixes, [&](const Vals& a,
                               const Vals& b) { return cmp_prefix(a, b) == 0; })
          .begin(),
      prefixes.end());
  return prefixes.size() == disjs.size() ? std::optional(std::move(prefixes))
                                         : std::nullopt;
}

BitmapIndexRange MakeBitmapRange(const Index& idx, const FilterRange& r) {
  return {.index = &idx,
          .begin_key = r.min ? Vals{*r.min} : Vals{},
          .end_key = r.max ? Vals{*r.max} : Vals{}};
}
double EstimateBitmapRangeRows(const TS& st, const BitmapIndexRange& r) {
  if (r.index == nullptr || r.index->sc_.key_.empty()) {
    return 1.0;
  }
  const slot_t s = r.index->sc_.key_.front();
  const Value lo = r.begin_key.empty() ? Value() : r.begin_key.front();
  const Value hi = r.end_key.empty() ? Value() : r.end_key.front();
  if (!lo.IsNull() && !hi.IsNull() && lo == hi) {
    return std::max(1.0, EqualityPrefixRows(st, *r.index, {lo}));
  }
  const size_t live_sz = st.LiveRows();
  const double total = std::max(1.0, ToD(live_sz));
  if (live_sz == 0 || st.Rows() == 0 || ToSz(s) >= st.Columns() ||
      st.Column(s).Unmeasured()) {
    return total;
  }
  double est = st.EstimateCount(static_cast<int>(s), lo, hi);
  if (!std::isfinite(est)) {
    return total;
  }
  if (lo.IsNull() && !hi.IsNull()) {
    est += ToD(st.Column(s).NullCount());
  }
  if (live_sz != st.Rows()) {
    est *= ToD(live_sz) / ToD(st.Rows());
  }
  return std::clamp(est, 1.0, total);
}
const FilterRange* LeadingKeyRange(const Index& idx,
                                   const FilterRangeMap& ranges) {
  const auto it =
      idx.sc_.key_.empty() ? ranges.end() : ranges.find(idx.sc_.key_.front());
  return (it != ranges.end() && (it->second.min || it->second.max))
             ? &it->second
             : nullptr;
}
std::vector<BitmapIndexRange> CollectLeadingBitmapRanges(
    const Table& tbl, const FilterRangeMap& ranges, bool covering_only,
    SlotSet* seen_out) {
  std::vector<BitmapIndexRange> out;
  SlotSet local_seen;
  SlotSet& seen = seen_out != nullptr ? *seen_out : local_seen;
  for (size_t i = 0; i < tbl.IndexCount(); ++i) {
    const Index& idx = tbl.GetIndex(i);
    if (covering_only &&
        (idx.RetainsDeletedEntries() || idx.sc_.HasCaseInsensitiveKey())) {
      continue;
    }
    const FilterRange* r = LeadingKeyRange(idx, ranges);
    if (r != nullptr && seen.insert(idx.sc_.key_.front()).second) {
      out.push_back(MakeBitmapRange(idx, *r));
    }
  }
  return out;
}

std::string ResolveScanRelation(const c::Group& grp, const std::string& base,
                                const RC& ctx) {
  std::string rel = base;
  constexpr std::string_view kPref = "self_join_win_base:";
  if (grp.tag.starts_with(kPref)) {
    const size_t colon = grp.tag.find(':', kPref.size());
    if (colon != std::string::npos && colon > kPref.size()) {
      size_t len = 0;
      bool ok = true;
      for (size_t i = kPref.size(); i < colon && ok; ++i) {
        ok = grp.tag[i] >= '0' && grp.tag[i] <= '9';
        len = ok ? (len * 10) + ToSz(grp.tag[i] - '0') : len;
      }
      if (ok && colon + 1 + len <= grp.tag.size()) {
        rel = grp.tag.substr(colon + 1, len);
      }
    }
  }
  if (ctx.tables.contains(rel) && ctx.statistics.contains(rel)) {
    return rel;
  }
  for (const std::string& cand : grp.relations) {
    const auto ct = ctx.tables.find(cand);
    if (ct != ctx.tables.end() && ctx.statistics.contains(cand) &&
        ct->second->GetSchema().Name() == base) {
      return cand;
    }
  }
  return {};
}

std::optional<Alt> BuildMultiIndexCovering(
    const Table& tbl, const TS& st, const FilterRangeMap& ranges,
    const Expr& filter, const Expr& scan_pred, const NEs& fb_sel, double fsel,
    const std::string& rel, const RC& ctx) {
  const Schema& sc = tbl.GetSchema();
  const SlotSet touched = CollectTouchedSlots(filter, fb_sel, sc);
  auto parts = CollectLeadingBitmapRanges(tbl, ranges, true, nullptr);
  std::vector<BitmapIndexRange> chosen;
  SlotSet covered;
  Bools used(parts.size(), false);
  const auto add_cov = [&](const Index& idx, SlotSet* dst) {
    for (const slot_t s : idx.CoveredColumns()) {
      if (touched.contains(s)) {
        dst->insert(s);
      }
    }
  };
  while (!Covered(covered, touched)) {
    size_t best = parts.size(), best_gain = 0;
    for (size_t i = 0; i < parts.size(); ++i) {
      const size_t gain =
          used[i] ? 0
                  : ToSz(rg::count_if(
                        parts[i].index->CoveredColumns(), [&](slot_t s) {
                          return touched.contains(s) && !covered.contains(s);
                        }));
      if (gain > best_gain) {
        best_gain = gain;
        best = i;
      }
    }
    if (best == parts.size()) {
      return std::nullopt;
    }
    used[best] = true;
    add_cov(*parts[best].index, &covered);
    chosen.push_back(std::move(parts[best]));
  }
  for (bool pruned = true; pruned && chosen.size() > 2;) {
    pruned = false;
    for (size_t i = 0; i < chosen.size(); ++i) {
      SlotSet others;
      for (size_t j = 0; j < chosen.size(); ++j) {
        if (i != j) {
          add_cov(*chosen[j].index, &others);
        }
      }
      if (rg::all_of(chosen[i].index->CoveredColumns(), [&](slot_t s) {
            return !touched.contains(s) || others.contains(s);
          })) {
        chosen.erase(chosen.begin() + static_cast<std::ptrdiff_t>(i));
        pruned = true;
        break;
      }
    }
  }
  if (chosen.size() < 2) {
    return std::nullopt;
  }
  const size_t live_sz = st.LiveRows();
  const double live = ToD(live_sz);
  const auto rrows = [&](const BitmapIndexRange& r) {
    return EstimateBitmapRangeRows(st, r);
  };
  rg::stable_sort(chosen, {}, rrows);
  const double crows = std::max(1.0, live * fsel);
  double access = 0.0;
  double index_io = 0.0;
  double min_rr = std::numeric_limits<double>::infinity();
  SlotSet cov_slots;
  for (const BitmapIndexRange& r : chosen) {
    const double rr = std::max(1.0, rrows(r));
    min_rr = std::min(min_rr, rr);
    access += rr;
    index_io += rr * kCoveringIndexCostFactor * IndexBloatFactor(st, *r.index);
    if (r.index != nullptr && !r.index->sc_.key_.empty()) {
      cov_slots.insert(r.index->sc_.key_.front());
    }
  }
  access = std::max(access, crows * ToD(chosen.size()));
  index_io = std::max(index_io, access * kCoveringIndexCostFactor);
  Exprs consumed_conjs;
  Exprs res_conjs;
  if (filter) {
    for (const Expr& conj : SplitConjuncts(filter)) {
      if (!conj || IsConstTrue(conj)) {
        continue;
      }
      if (IsConsumedRangeConj(conj, sc, cov_slots)) {
        consumed_conjs.push_back(conj);
      } else {
        res_conjs.push_back(conj);
      }
    }
  }
  const double cov_eval_rows =
      (live_sz > 0 && !consumed_conjs.empty())
          ? std::clamp(LiveFilteredRows(st, sc,
                                        CombineConjuncts(consumed_conjs), &ctx),
                       crows, std::max(crows, live))
          : std::max(crows, min_rr);
  const double cov_min_sel =
      (st.IsMeasured() && live_sz > 0 && cov_eval_rows > 0.0)
          ? std::clamp((live * fsel) / cov_eval_rows, 0.0, 1.0)
          : 0.0;
  const double filter_cpu = EstimateResidualScanFilterCpu(
      std::move(res_conjs), sc, st, cov_eval_rows, cov_min_sel,
      filter && !ContainsVolatileCall(filter), ctx);
  Plan cov = make_shared<MultiIndexCoveringScanPlan>(
      tbl, st, std::move(chosen), scan_pred, RowEstimate(crows),
      RowEstimate(access + crows));
  const Schema cov_sc = cov->GetSchema();
  cov = RenameToRelation(RemoveIdentityProjection(std::move(cov), fb_sel), rel,
                         sc.Name());
  const double sort_cpu = access * std::log2(std::max(2.0, access)) *
                          cost_model::kDefaultWeights.sort_compare * 0.5;
  const double merge_cpu = crows * 0.25;
  const size_t cov_budget = c::EffectiveOperatorMemoryBudgetBytes(
      ctx,
      c::DefaultPlannerOperatorMemoryBudgetBytes(ctx.concurrent_blocking_ops));
  const size_t cov_row_bytes =
      c::EffectiveEstimatedRowBytes(ctx, cov_sc, kSortEstimatedRowBytes);
  c::MemoryBudget cov_mb;
  cov_mb.max_memory_bytes = ToD(cov_budget);
  cov_mb.row_size_bytes = ToD(cov_row_bytes);
  const double spill_io =
      c::EstimateMemorySpillCost(c::OperatorCostKind::kSort, access, cov_mb);
  const double cost =
      std::max(1.0, index_io + sort_cpu + merge_cpu + spill_io) + filter_cpu;
  Alt alt = MkAlt(std::move(cov), cost, crows);
  // Multi-index covering scan intersects/sorts all index ranges before
  // emitting the first row.
  alt.startup_cost = cost;
  alt.has_startup_cost = true;
  alt.cost_breakdown = {.startup = cost,
                        .total = cost,
                        .cpu = sort_cpu + merge_cpu + filter_cpu,
                        .seq_io = index_io,
                        .spill_io = spill_io};
  return alt;
}

Alt BuildFullScanAlt(const Table& tbl, const TS& st, const Expr& filter,
                     const NEs& fb_sel, const std::string& rel, const PP& req,
                     const RC& ctx) {
  const Schema& sc = tbl.GetSchema();
  const size_t lim = (!filter && ctx.query != nullptr &&
                      CanShortCircuitUnorderedLimit(*ctx.query, req))
                         ? req.limit_hint
                         : kNoLimit;
  relational_detail::CompiledScanFilter pf;
  for (const Expr& conj : filter ? SplitConjuncts(filter) : Exprs{}) {
    const Expr unq = RewriteQualifiers(conj, sc.Name(), "");
    if (!ContainsParameterSlot(conj)) {
      if (auto s = relational_detail::TryCompileSimpleCompare(unq, sc)) {
        pf.simple.push_back(std::move(*s));
        continue;
      }
    } else if (relational_detail::IsNonThrowingScanComparison(unq, sc)) {
      continue;
    }
    // Mirror CompileScanFilter's seen_may_throw barrier: never hoist an integer
    // peek ahead of a preceding throwing or volatile conjunct.
    if (!SafeToReduceEvaluationCountWithSchema(conj, sc)) {
      break;
    }
  }
  auto peeks = relational_detail::BuildIntegerPeeks(pf, nullptr, sc);
  std::vector<IntegerPeekCompare> zm_int_peeks = peeks;
  std::vector<VarcharPeekCompare> zm_vc_peeks =
      relational_detail::BuildVarcharPeeks(pf, nullptr, sc);
  for (const auto& sp : pf.simple) {
    if (sp.column >= sc.ColumnCount() || sp.constant.IsNull()) {
      continue;
    }
    const Column& col = sc.GetColumn(sp.column);
    if (col.Type() == VT::kTime && sp.constant.type == VT::kTime) {
      zm_int_peeks.push_back({sp.column, sp.op, sp.constant.value.int_value});
    } else if (col.Type() == VT::kInt64 && col.IsUnsigned() &&
               sp.constant.type == VT::kInt64 &&
               (!sp.constant.IsUnsigned() ||
                static_cast<uint64_t>(sp.constant.value.int_value) <=
                    static_cast<uint64_t>(
                        std::numeric_limits<int64_t>::max()))) {
      zm_int_peeks.push_back({sp.column, sp.op, sp.constant.value.int_value});
    } else if (sp.op == BO::kLike && col.Type() == VT::kVarChar &&
               sp.constant.type == VT::kVarChar &&
               !sp.constant.IsCaseInsensitive() &&
               CollationOf(col.GetCollation()) != Collation::kCaseInsensitive) {
      zm_vc_peeks.push_back(VarcharPeekCompare{
          .column = sp.column,
          .op = BO::kLike,
          .constant = std::string(sp.constant.value.varchar_value)});
    }
  }
  const bool keep_clust = !req.ordering.empty() &&
                          ClusteredOrderColumn(tbl, st) != kNoClusteredColumn;
  const bool filter_has_query = filter && ExpressionContainsQuery(filter);
  bool narrow = ScanProjectionEnabled() && !req.require_row_position &&
                !keep_clust && !filter_has_query &&
                fb_sel.size() < sc.ColumnCount();
  std::set<slot_t> needed;
  if (narrow) {
    const auto add = [&](int off) {
      if (off >= 0) {
        needed.insert(ToSlot(off));
      }
      return off >= 0;
    };
    narrow = rg::all_of(
                 fb_sel,
                 [&](const NE& n) { return add(ColOff(n.expression, sc)); }) &&
             (!filter ||
              rg::all_of(filter->TouchedColumns(),
                         [&](const CN& col) { return add(sc.Offset(col)); })) &&
             rg::all_of(peeks,
                        [&](const auto& pk) {
                          return add(pk.column < sc.ColumnCount()
                                         ? static_cast<int>(pk.column)
                                         : -1);
                        }) &&
             needed.size() < sc.ColumnCount();
  }
  auto base = make_shared<FullScanPlan>(tbl, st, std::move(peeks), lim,
                                        req.require_row_position,
                                        req.wait_for_write_intent);
  if (req.ordering.empty()) {
    base->DisableClusteredOrder();
  }
  if (narrow) {
    base = make_shared<FullScanPlan>(
        *base, std::vector<slot_t>(needed.begin(), needed.end()));
  }
  Plan fs;
  Expr eff_pred;
  if (filter) {
    eff_pred = filter;
    if (!ContainsVolatileCall(filter)) {
      const Exprs conjs = SplitConjuncts(filter);
      Exprs kept;
      kept.reserve(conjs.size());
      for (const Expr& conj : conjs) {
        if (!IsRedundantEquiJoinConj(base, base->GetSchema(), conj)) {
          kept.push_back(conj);
        }
      }
      if (kept.empty()) {
        eff_pred = nullptr;
      } else {
        const bool reordered =
            kept.size() >= 2 &&
            OrderConjunctsByPredicateRank(&kept, sc, st, &ctx);
        if (kept.size() < conjs.size() || reordered) {
          eff_pred = CombineConjuncts(kept);
        }
      }
    }
    const bool dml_shifted = st.LiveRows() != st.Rows();
    const bool precompute_full =
        CanCacheStatsPred(st, filter) ||
        (dml_shifted && !ContainsParameterSlot(filter) &&
         !ContainsVolatileCall(filter) && !ExpressionContainsQuery(filter));
    const bool precompute_eff =
        eff_pred && (CanCacheStatsPred(st, eff_pred) ||
                     (dml_shifted && !ContainsParameterSlot(eff_pred) &&
                      !ContainsVolatileCall(eff_pred) &&
                      !ExpressionContainsQuery(eff_pred)));
    if (!eff_pred) {
      fs = Plan(base);
    } else if (narrow && precompute_full) {
      const TS full_filt = LiveFilterStats(&ctx, st, sc, filter);
      std::vector<Column> pcols;
      std::vector<ColumnStats> cstats;
      std::vector<int> out_to_src;
      pcols.reserve(needed.size());
      cstats.reserve(needed.size());
      out_to_src.reserve(needed.size());
      for (const slot_t s : needed) {
        const Column& col = sc.GetColumn(s);
        pcols.push_back(col);
        const bool has_st = s < full_filt.Columns();
        cstats.push_back(has_st ? full_filt.Column(s)
                                : ColumnStats(col.Type()));
        out_to_src.push_back(has_st ? static_cast<int>(s) : -1);
      }
      TableStatistics proj_filt(Schema(sc.Name(), std::move(pcols)));
      proj_filt.Assign(full_filt.Rows(), std::move(cstats),
                       full_filt.LayoutGeneration(), full_filt.IsMeasured(),
                       plan_detail::RemapRowSample(
                           full_filt.RowSampleDataPtr().get(), out_to_src),
                       plan_detail::RemapFunctionalDeps(
                           full_filt.FunctionalDeps(), out_to_src));
      fs = make_shared<SelectionPlan>(base, eff_pred, std::move(proj_filt),
                                      SelectionPlan::PrecomputedStatsTag{});
    } else if (!narrow && precompute_eff) {
      TS pre = LiveFilterStats(&ctx, st, sc, eff_pred);
      fs = make_shared<SelectionPlan>(base, eff_pred, std::move(pre),
                                      SelectionPlan::PrecomputedStatsTag{});
    } else {
      fs = make_shared<SelectionPlan>(base, eff_pred);
    }
  } else {
    fs = Plan(base);
  }
  if (!IsIdentityProjection(fs->GetSchema(), fb_sel)) {
    fs = make_shared<ProjectionPlan>(std::move(fs), fb_sel);
  }
  fs = RenameToRelation(std::move(fs), rel, sc.Name());
  const size_t raw_access_rows =
      (fs->AccessRowCount() == 0 && !st.IsMeasured() && st.Rows() == 0)
          ? std::min(lim, plan_detail::EstimateUnmeasuredTableRows(tbl))
          : fs->AccessRowCount();
  const size_t fs_access_rows =
      (!filter && ctx.cardinality_override.has_value())
          ? std::min(lim, RowEstimate(*ctx.cardinality_override))
          : raw_access_rows;
  double zm_surv = 1.0;
  double scan_dfac = 1.0;
  cost_model::PlanCost scan_cost = ComputeFullScanPlanCost(
      tbl, st, *base, fs_access_rows, narrow, req, lim, ctx, &zm_int_peeks,
      &zm_vc_peeks, &zm_surv, &scan_dfac);
  const double min_filter_sel =
      (st.IsMeasured() && st.LiveRows() > 0)
          ? std::clamp(ToD(fs->GetStats().LiveRows()) / ToD(st.LiveRows()), 0.0,
                       1.0)
          : 0.0;
  const double filter_per_row =
      EstimateScanFilterPerRow(eff_pred, sc, st, min_filter_sel, &ctx);
  if (filter_per_row > 0.0) {
    const double filter_cpu =
        ToD(fs_access_rows) * zm_surv * filter_per_row * scan_dfac;
    if (std::isfinite(filter_cpu) && filter_cpu > 0.0) {
      scan_cost.cpu += filter_cpu;
      scan_cost.total += filter_cpu;
    }
  }
  if (req.require_row_position) {
    scan_cost.total = 2.0 * std::max(1.0, scan_cost.total);
    scan_cost.seq_io =
        std::max(0.0, scan_cost.total - scan_cost.startup - scan_cost.cpu);
  }
  if (req.access_method == c::AccessMethod::kPreferIndex &&
      tbl.IndexCount() > 0) {
    scan_cost.total *= 2.0;
    scan_cost.seq_io *= 2.0;
  }
  bool used_search_index = false;
  cost_model::PlanCost chosen = scan_cost;
  if (tbl.SearchIndexCount() > 0 && filter && !base->ReportsClusteredOrder() &&
      !ContainsParameterSlot(filter)) {
    auto search_cand = ChooseSearchIndexCandidate(tbl, st, filter, req, ctx);
    if (search_cand.has_value() && search_cand->has_cost &&
        filter_per_row > 0.0) {
      const double cand_rows =
          std::max(1.0, ToD(fs_access_rows) * search_cand->selectivity);
      const bool can_parallel =
          !req.require_row_position && cand_rows >= 256.0 &&
          !platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN");
      const size_t sdop = EffectivePlannerDop(ctx, cand_rows, can_parallel);
      const double sdfac =
          sdop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(sdop, 0.85));
      const double cand_cpu = cand_rows * filter_per_row * sdfac;
      if (std::isfinite(cand_cpu) && cand_cpu > 0.0) {
        search_cand->cost.cpu += cand_cpu;
        search_cand->cost.total += cand_cpu;
      }
    }
    if (search_cand.has_value() &&
        (!search_cand->has_cost || search_cand->cost.total < scan_cost.total)) {
      base->SetSearchIndexChoice(search_cand->choice);
      if (search_cand->has_cost) {
        chosen = search_cand->cost;
        used_search_index = true;
      }
    } else {
      base->SetSearchIndexChoice(std::nullopt);
    }
  }
  double cost = chosen.total;
  const double rows = ctx.cardinality_override.value_or(
      ctx.group_rows.value_or(ToD(fs->GetStats().LiveRows())));
  if (used_search_index && std::isfinite(cost)) {
    cost = std::max(cost, chosen.startup);
  }
  // A measured clustered order still pays for the full chain (no LIMIT
  // early-stop discount), and an already-capped unordered `lim` scan must not
  // be discounted a second time by ScoreForLimitProps.
  const bool no_limit_discount =
      lim != kNoLimit || (!req.ordering.empty() && fs->OrderIsMeasured());
  c::PlanAlternative alt = MkAlt(std::move(fs), cost, rows);
  if (std::isfinite(cost) && cost >= 0.0) {
    alt.startup_cost =
        no_limit_discount ? cost : std::clamp(chosen.startup, 0.0, cost);
    alt.has_startup_cost = true;
  }
  alt.cost_breakdown = chosen;
  alt.cost_breakdown.startup = alt.has_startup_cost ? alt.startup_cost : 0.0;
  alt.cost_breakdown.total = cost;
  return alt;
}

Alts ScanAlternatives(const Memo& memo, GroupId group, const LE& logical,
                      const PP& req, const RC& ctx, bool inc_idx, bool inc_fs) {
  const auto& grp = memo.Get(group);
  const std::string rel =
      grp.sample_barrier ? "" : ResolveScanRelation(grp, logical.table, ctx);
  if (rel.empty()) {
    return {};
  }
  const Table& tbl = *ctx.tables.at(rel);
  if (inc_idx && !inc_fs && tbl.IndexCount() == 0) {
    return {};
  }
  // The group's filter is qualified by its own relation, which differs from
  // the resolved context key for an aliased scan even when that alias also
  // names a context table (e.g. a CTE-inlined `$ci` copy).
  const std::string& out_rel =
      (grp.relations.size() == 1 && !grp.relations[0].empty() &&
       grp.relations[0] != rel)
          ? grp.relations[0]
          : rel;
  const TS& st = *ctx.statistics.at(rel);
  const Schema& sc = tbl.GetSchema();
  const std::string_view phys = sc.Name();
  Expr raw_f = RewriteQualifiers(grp.filter, out_rel, phys);
  if (out_rel != rel) {
    raw_f = RewriteQualifiers(raw_f, rel, phys);
  }
  const Expr filter = IsConstTrue(raw_f) ? nullptr : std::move(raw_f);
  const Expr scan_pred = filter ? filter : ConstantValueExp(Value(true));
  NEs fb_sel;
  if (const auto it = ctx.scan_projections.find(rel);
      out_rel == rel && it != ctx.scan_projections.end() &&
      !grp.tag.starts_with("self_join_win_base:")) {
    fb_sel = it->second;
  } else {
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      fb_sel.emplace_back(sc.GetColumn(i).Name());
    }
  }
  const std::optional<double> card_ov = ctx.cardinality_override;
  const std::optional<double> known_rows =
      card_ov.has_value() ? card_ov : ctx.group_rows;
  const size_t live_rows_sz = st.LiveRows();
  const double live_rows = ToD(live_rows_sz);
  const double fsel =
      !filter ? 1.0
      : (known_rows.has_value() && live_rows_sz > 0 &&
         (card_ov.has_value() || *known_rows > 0.0))
          ? std::clamp(*known_rows / live_rows, 0.0, 1.0)
          : (live_rows_sz > 0 && live_rows_sz != st.Rows()
                 ? std::clamp(
                       LiveFilteredRows(st, sc, filter, &ctx) / live_rows, 0.0,
                       1.0)
                 : Selectivity(st, sc, filter, &ctx));
  if (!inc_idx) {
    return inc_fs ? Alts{BuildFullScanAlt(tbl, st, filter, fb_sel, out_rel, req,
                                          ctx)}
                  : Alts{};
  }
  Alts out;
  // stats_minmax_empty_prune (#statsprune): when exact, unsampled, DML-clean
  // table statistics prove a pure top-level filter conjunct is disjoint from
  // the column's [min, max] range (and the current transaction has no
  // uncommitted writes), offer a zero-cost EmptyPlan alternative alongside
  // normal scan alternatives.
  if (filter && !ContainsParameterSlot(filter) && !req.require_row_position &&
      st.IsMeasured() && !st.IsSampled() && st.ModificationCount() == 0 &&
      st.OorModificationCount() == 0 && st.Rows() > 0 &&
      st.LayoutGeneration() != 0 &&
      st.LayoutGeneration() == tbl.LayoutGeneration() &&
      (ctx.transaction == nullptr ||
       (!ctx.transaction->HasUncommittedStatsUpdate() &&
        ctx.transaction->txn_.WriteSetEmpty())) &&
      SafeToReduceEvaluationCountWithSchema(filter, sc)) {
    bool provably_empty = false;
    for (const Expr& conj : SplitConjuncts(filter)) {
      const Expr unq = RewriteQualifiers(conj, sc.Name(), "");
      auto sp_opt = relational_detail::TryCompileSimpleCompare(unq, sc);
      if (!sp_opt || sp_opt->column >= st.Columns() ||
          sp_opt->constant.IsNull() || sp_opt->constant.type != VT::kInt64 ||
          sp_opt->constant.IsUnsigned()) {
        continue;
      }
      const ColumnStats& cs = st.Column(sp_opt->column);
      if (cs.Type() != VT::kInt64 || cs.IsUnsigned() ||
          cs.NonNullCount() == 0 || !cs.MinMax().has_value() ||
          !cs.MinMax()->min_exact || !cs.MinMax()->max_exact ||
          cs.MinMax()->min_value.IsNull() || cs.MinMax()->max_value.IsNull() ||
          cs.MinMax()->min_value.type != VT::kInt64 ||
          cs.MinMax()->max_value.type != VT::kInt64) {
        continue;
      }
      const int64_t lo = cs.MinMax()->min_value.value.int_value;
      const int64_t hi = cs.MinMax()->max_value.value.int_value;
      const int64_t v = sp_opt->constant.value.int_value;
      if ((sp_opt->op == BO::kGreaterThan && v >= hi) ||
          (sp_opt->op == BO::kGreaterThanEquals && v > hi) ||
          (sp_opt->op == BO::kLessThan && v <= lo) ||
          (sp_opt->op == BO::kLessThanEquals && v < lo) ||
          (sp_opt->op == BO::kEquals && (v < lo || v > hi))) {
        provably_empty = true;
        break;
      }
    }
    if (provably_empty) {
      Plan emp = make_shared<EmptyPlan>(sc);
      emp->MarkDependsOnSnapshotProof();
      if (fb_sel.size() != sc.ColumnCount()) {
        emp = make_shared<ProjectionPlan>(std::move(emp), fb_sel);
      }
      out.push_back(
          MkAlt(RenameToRelation(std::move(emp), out_rel, phys), 0.0, 0.0));
    }
  }
  const auto fin = [&](Plan p, bool proj) {
    if (proj && fb_sel.size() != p->GetSchema().ColumnCount()) {
      p = make_shared<ProjectionPlan>(std::move(p), fb_sel);
    }
    return RenameToRelation(std::move(p), out_rel, phys);
  };
  const auto push = [&](Plan p, double cost, double rows,
                        bool covering_io = false, double filter_cpu = 0.0) {
    const double cpu =
        (std::isfinite(filter_cpu) && filter_cpu > 0.0) ? filter_cpu : 0.0;
    const double total = cost + cpu;
    Alt alt = MkAlt(std::move(p), total, rows);
    alt.cost_breakdown =
        covering_io
            ? cost_model::PlanCost{.total = total, .cpu = cpu, .seq_io = cost}
            : cost_model::PlanCost{.total = total, .cpu = cpu, .rand_io = cost};
    out.push_back(std::move(alt));
  };
  const auto scan_uncertainty_mult = [&](bool covering) -> double {
    if (covering || !filter || card_ov.has_value()) {
      return 1.0;
    }
    const double u_scan = EstimateSingleTableFilterUncertainty(st);
    return u_scan > 0.0 ? (1.0 + (0.20 * u_scan)) : 1.0;
  };
  const auto push_bm = [&](std::vector<BitmapIndexRange> br, BitmapCombine comb,
                           double br_rows, double acc,
                           const Expr& consumed_disj = nullptr) {
    if (!lowering_admission::CanLowerBitmapScan(br.size(), scan_pred)) {
      return;
    }
    if (card_ov.has_value()) {
      br_rows = std::max(br_rows, *card_ov);
      acc = std::max(acc, br_rows);
    }
    double bloat_sum = 0.0;
    double leaf_io = 0.0;
    SlotSet bm_slots;
    const double per_idx_acc = br.empty() ? 0.0 : (acc / ToD(br.size()));
    for (const BitmapIndexRange& r : br) {
      const double r_bloat =
          r.index != nullptr ? IndexBloatFactor(st, *r.index) : 1.0;
      bloat_sum += r_bloat;
      if (r.index != nullptr) {
        leaf_io +=
            IndexLeafPageIoCost(st, *r.index, per_idx_acc, live_rows, r_bloat);
        if (!r.index->sc_.key_.empty()) {
          bm_slots.insert(r.index->sc_.key_.front());
        }
      }
    }
    Exprs bm_res;
    bool disj_consumed = false;
    if (filter) {
      const std::string consumed_disj_text =
          consumed_disj ? consumed_disj->ToString() : std::string{};
      for (const Expr& conj : SplitConjuncts(filter)) {
        if (!conj || IsConstTrue(conj)) {
          continue;
        }
        if (comb == BitmapCombine::kAnd) {
          if (IsConsumedRangeConj(conj, sc, bm_slots)) {
            continue;
          }
        } else if (consumed_disj &&
                   (conj.get() == consumed_disj.get() ||
                    conj->ToString() == consumed_disj_text) &&
                   rg::all_of(relational_detail::SplitDisjuncts(conj),
                              [&](const Expr& part) {
                                return rg::all_of(
                                    SplitConjuncts(part), [&](const Expr& pc) {
                                      return !pc || IsConstTrue(pc) ||
                                             IsConsumedRangeConj(pc, sc,
                                                                 bm_slots);
                                    });
                              })) {
          disj_consumed = true;
          continue;
        }
        bm_res.push_back(conj);
      }
    }
    double bm_eval_rows = br_rows;
    if (comb == BitmapCombine::kOr && consumed_disj && !bm_res.empty()) {
      const double cap = live_rows_sz > 0 ? std::min(acc, live_rows) : acc;
      const double union_est =
          (disj_consumed && live_rows_sz > 0)
              ? std::min(cap, LiveFilteredRows(st, sc, consumed_disj, &ctx))
              : cap;
      bm_eval_rows = std::max(br_rows, union_est);
    }
    const double bm_min_sel =
        (st.IsMeasured() && live_rows_sz > 0 && bm_eval_rows > 0.0)
            ? std::clamp((live_rows * fsel) / bm_eval_rows, 0.0, 1.0)
            : 0.0;
    const double bm_fcpu = EstimateResidualScanFilterCpu(
        std::move(bm_res), sc, st, bm_eval_rows, bm_min_sel,
        filter && !ContainsVolatileCall(filter), ctx);
    const double avg_bloat = br.empty() ? 1.0 : (bloat_sum / ToD(br.size()));
    Plan bm = make_shared<BitmapScanPlan>(tbl, st, std::move(br), comb,
                                          scan_pred, RowEstimate(br_rows),
                                          RowEstimate(acc + br_rows));
    const double index_io =
        (acc * kCoveringIndexCostFactor * avg_bloat) + leaf_io;
    const double sort_cpu = acc * std::log2(std::max(2.0, acc)) *
                            cost_model::kDefaultWeights.sort_compare * 0.5;
    const c::MemoryBudget bm_mb = c::EffectiveMemoryBudget(
        ctx, sc,
        c::DefaultPlannerOperatorMemoryBudgetBytes(ctx.concurrent_blocking_ops),
        64);
    const double spill_io =
        c::EstimateMemorySpillCost(c::OperatorCostKind::kSort, acc, bm_mb);
    // BitmapScan reads surviving heap rows via Table::Read in sorted
    // RowPosition order: page locality reduces random seeks smoothly as match
    // density rises, while still paying calibrated row-width heap-fetch cost.
    const double heap_fetch = CalibratedHeapFetchCost(ctx, sc);
    const double density =
        live_rows_sz > 0 ? std::clamp(br_rows / live_rows, 0.0, 1.0) : 0.0;
    const double fetch_io =
        br_rows * heap_fetch * (1.0 - (0.5 * std::sqrt(density)));
    const double u_mult = scan_uncertainty_mult(/*covering=*/false);
    const double cost =
        std::max(1.0, (index_io + sort_cpu + fetch_io + spill_io) * u_mult) +
        bm_fcpu;
    Alt alt = MkAlt(fin(std::move(bm), true), cost, br_rows);
    // BitmapScan materializes and sorts all matching RowPositions before
    // emitting rows.
    alt.startup_cost = cost;
    alt.has_startup_cost = true;
    alt.cost_breakdown = {.startup = cost,
                          .total = cost,
                          .cpu = (sort_cpu * u_mult) + bm_fcpu,
                          .seq_io = index_io * u_mult,
                          .rand_io = fetch_io * u_mult,
                          .spill_io = spill_io * u_mult};
    out.push_back(std::move(alt));
  };
  const bool wants_desc =
      !req.ordering.empty() &&
      (!req.sort_ascending.empty()
           ? !req.sort_ascending.front()
           : (ctx.query != nullptr &&
              ctx.query->order_ascending_.size() >= req.ordering.size() &&
              !ctx.query->order_ascending_.front()));
  const auto push_pts = [&](const Index& idx, std::vector<KeyRange> rs,
                            std::optional<double> er,
                            const SlotSet& eq_pref_slots,
                            std::optional<slot_t> in_slot, bool disj_consumed) {
    const double heap_fetch = CalibratedHeapFetchCost(ctx, tbl.GetSchema());
    const double bloat = IndexBloatFactor(st, idx);
    const bool covering_pts =
        !req.require_row_position && !idx.RetainsDeletedEntries() &&
        !idx.sc_.HasCaseInsensitiveKey() &&
        Covered(idx.CoveredColumns(),
                CollectTouchedSlots(scan_pred, fb_sel, sc));
    Exprs pts_res;
    if (filter) {
      for (const Expr& conj : SplitConjuncts(filter)) {
        if (!conj || IsConstTrue(conj)) {
          continue;
        }
        if (disj_consumed) {
          const bool is_consumed_disj =
              IsBin(conj) && conj->AsBinaryExpression().Op() == BO::kOr &&
              rg::all_of(relational_detail::SplitDisjuncts(conj),
                         [&](const Expr& part) {
                           return rg::all_of(
                               SplitConjuncts(part), [&](const Expr& pc) {
                                 return !pc || IsConstTrue(pc) ||
                                        IsConsumedEqConj(pc, sc, eq_pref_slots);
                               });
                         });
          if (is_consumed_disj) {
            continue;
          }
        } else if (IsConsumedEqConj(conj, sc, eq_pref_slots) ||
                   (in_slot.has_value() &&
                    IsConsumedInConj(conj, sc, *in_slot))) {
          continue;
        }
        pts_res.push_back(conj);
      }
    }
    const bool allow_reorder = filter && !ContainsVolatileCall(filter);
    for (const bool asc : {true, false}) {
      if (!asc && !wants_desc) {
        break;
      }
      Plan base =
          covering_pts
              ? Plan(make_shared<IndexOnlyScanPlan>(
                    tbl, idx, st, rs, asc, scan_pred, IndexKeyNames(idx, sc)))
              : Plan(make_shared<IndexScanPlan>(
                    tbl, idx, st, rs, asc, scan_pred, IndexKeyNames(idx, sc),
                    req.require_row_position, req.wait_for_write_intent));
      Plan p = fin(std::move(base), true);
      double acc_est = er.value_or(ToD(p->AccessRowCount()));
      double emit_est = er.value_or(ToD(p->EmitRowCount()));
      if (card_ov.has_value()) {
        const bool covers_all =
            !filter || rg::all_of(filter->TouchedColumns(), [&](const CN& col) {
              const int off = sc.Offset(col);
              return off >= 0 &&
                     rg::find(idx.sc_.key_, ToSlot(off)) != idx.sc_.key_.end();
            });
        acc_est = covers_all ? *card_ov : std::max(acc_est, *card_ov);
        emit_est = *card_ov;
      }
      const double per_row =
          covering_pts ? kCoveringIndexCostFactor : heap_fetch;
      const double leaf_io =
          IndexLeafPageIoCost(st, idx, acc_est, live_rows, bloat);
      const double pts_out_est =
          (st.IsMeasured() && live_rows_sz > 0 && !card_ov.has_value())
              ? std::min(emit_est, live_rows * fsel)
              : emit_est;
      const double pts_min_sel =
          (st.IsMeasured() && live_rows_sz > 0 && acc_est > 0.0)
              ? std::clamp(pts_out_est / acc_est, 0.0, 1.0)
              : 0.0;
      const double pts_fcpu = EstimateResidualScanFilterCpu(
          pts_res, sc, st, acc_est, pts_min_sel, allow_reorder, ctx);
      push(std::move(p),
           std::max(1.0, ((acc_est * per_row * bloat) + leaf_io) *
                             scan_uncertainty_mult(covering_pts)),
           emit_est, covering_pts, pts_fcpu);
    }
  };
  std::unordered_map<slot_t, Vals> pt_sets;
  Exprs disjs, rpreds;
  const FilterRangeMap ranges =
      plan_detail::ExtractFilterBounds(filter, sc, &pt_sets, &disjs, &rpreds);
  const bool can_pre = !ranges.empty() &&
                       (!disjs.empty() || !pt_sets.empty()) &&
                       SafeToReduceEvaluationCountWithSchema(filter, sc);
  const bool ord_lim = !req.ordering.empty() && req.limit_hint != kNoLimit;
  const bool one_disj =
      filter && relational_detail::SplitDisjuncts(filter).size() == 1;
  bool and_bm_done = false;

  for (size_t ioff = 0; ioff < tbl.IndexCount(); ++ioff) {
    const Index& idx = tbl.GetIndex(ioff);
    const auto& ks = idx.sc_.key_;
    if (!filter || ord_lim) {
      const Cols full_ord = IndexKeyNames(idx, sc);
      for (const bool asc : {true, false}) {
        if (!asc && !wants_desc) {
          break;
        }
        Plan p = BuildIndexScan(tbl, idx, st, {}, {}, asc, scan_pred, fb_sel,
                                req, full_ord, req.limit_hint);
        const bool cov = p->NodeKind() == PlanKind::kIndexOnlyScan;
        const double unmeasured_rows =
            (!st.IsMeasured() && st.Rows() == 0)
                ? ToD(plan_detail::EstimateUnmeasuredTableRows(tbl))
                : live_rows;
        const double base_rows =
            (!filter && card_ov.has_value()) ? *card_ov : unmeasured_rows;
        double cost = base_rows * (cov ? kCoveringIndexCostFactor
                                       : (CalibratedHeapFetchCost(ctx, sc) *
                                          IndexClusteringPenalty(st, idx)));
        if (cov && !ks.empty()) {
          // Calibrated LSM distinct-key navigation cost (1.5N total for
          // unfiltered distinct IndexOnlyScan, down from 4.5N).
          const double raw_ndv =
              st.EstimateDistinctRows({ks.begin(), ks.end()});
          const double ndv =
              (st.Rows() == 0 && raw_ndv <= 0.0) ? unmeasured_rows : raw_ndv;
          cost +=
              1.0 * ((!filter && card_ov.has_value()) ? std::min(ndv, base_rows)
                                                      : ndv);
        }
        const double bloat = IndexBloatFactor(st, idx);
        cost = (cost * bloat) +
               IndexLeafPageIoCost(st, idx, base_rows,
                                   std::max(1.0, unmeasured_rows), bloat);
        const double out_rows = card_ov.value_or(unmeasured_rows * fsel);
        const double ord_fcpu =
            base_rows * EstimateScanFilterPerRow(filter, sc, st, fsel, &ctx);
        push(fin(std::move(p), false), cost, out_rows, cov, ord_fcpu);
      }
    }
    if (!and_bm_done && !req.require_row_position && filter &&
        LeadingKeyRange(idx, ranges) != nullptr) {
      and_bm_done = true;
      SlotSet seen;
      auto ar = CollectLeadingBitmapRanges(tbl, ranges, false, &seen);
      if (ar.size() >= 2 && one_disj) {
        Exprs ipreds;
        for (const Expr& conj : rpreds) {
          std::optional<slot_t> only;
          bool ok = true;
          for (const CN& col : conj->TouchedColumns()) {
            const int off = sc.Offset(col);
            if (off < 0 || (only && *only != ToSlot(off))) {
              ok = false;
              break;
            }
            only = ToSlot(off);
          }
          if (ok && only && seen.contains(*only)) {
            ipreds.push_back(conj);
          }
        }
        const double br = std::max(
            1.0, LiveFilteredRows(st, sc, CombineConjuncts(ipreds), &ctx));
        double acc = 0.0;
        for (const BitmapIndexRange& r : ar) {
          acc += EstimateBitmapRangeRows(st, r);
        }
        push_bm(std::move(ar), BitmapCombine::kAnd, br, std::max(1.0, acc));
      }
    }
    if (!req.require_row_position && ks.size() == 1) {
      for (const Expr& disj : disjs) {
        if (disj != filter && !can_pre) {
          continue;
        }
        const auto parts = relational_detail::SplitDisjuncts(disj);
        std::vector<BitmapIndexRange> ors;
        for (const Expr& part : parts) {
          const auto dr = plan_detail::ExtractFilterBounds(part, sc);
          const FilterRange* r = LeadingKeyRange(idx, dr);
          if (r == nullptr) {
            ors.clear();
            break;
          }
          ors.push_back(MakeBitmapRange(idx, *r));
        }
        if (ors.size() == parts.size()) {
          double acc = 0.0;
          for (const BitmapIndexRange& r : ors) {
            acc += EstimateBitmapRangeRows(st, r);
          }
          push_bm(std::move(ors), BitmapCombine::kOr,
                  std::max(1.0, fsel * live_rows), std::max(1.0, acc), disj);
        }
      }
    }
    if (const auto prefs = DisjunctiveIndexPrefixes(filter, sc, idx)) {
      std::vector<KeyRange> rs;
      double acc = 0;
      for (const Vals& p : *prefs) {
        rs.emplace_back(p, p);
        acc += EqualityPrefixRows(st, idx, p);
      }
      SlotSet pref_slots;
      const size_t plen = rs.empty() ? 0 : rs.front().first.size();
      for (size_t k = 0; k < plen && k < ks.size(); ++k) {
        pref_slots.insert(ks[k]);
      }
      push_pts(idx, std::move(rs), acc, pref_slots, std::nullopt,
               /*disj_consumed=*/true);
    }
    Vals eq_vals;
    if (auto rs = plan_detail::BuildIndexPointRanges(idx, ranges, pt_sets,
                                                     can_pre, &eq_vals);
        !rs.empty()) {
      SlotSet eq_pref_slots;
      for (size_t k = 0; k < eq_vals.size() && k < ks.size(); ++k) {
        eq_pref_slots.insert(ks[k]);
      }
      const std::optional<slot_t> in_slot =
          eq_vals.size() < ks.size() ? std::optional<slot_t>(ks[eq_vals.size()])
                                     : std::nullopt;
      push_pts(idx, std::move(rs), std::nullopt, eq_pref_slots, in_slot,
               /*disj_consumed=*/false);
    }
    Vals beg, end;
    SlotSet consumed, eq_slots;
    size_t eq_pref = 0;
    for (const slot_t s : ks) {
      const auto it = ranges.find(s);
      if (it == ranges.end() ||
          (!it->second.min && !it->second.max && beg.empty())) {
        break;
      }
      if (it->second.min) {
        beg.push_back(*it->second.min);
      }
      if (it->second.max) {
        end.push_back(*it->second.max);
      }
      consumed.insert(s);
      if (!it->second.IsEq()) {
        break;
      }
      eq_slots.insert(s);
      ++eq_pref;
    }
    if (beg.empty() && end.empty()) {
      // Non-leading IndexSkipScan (Q32): composite index (k0, k1, ...) where k0
      // is unconstrained with low NDV and k1 has a non-NULL literal bound.
      if (!req.require_row_position && !idx.RetainsDeletedEntries() && filter &&
          !ContainsParameterSlot(filter) && ks.size() >= 2 && st.IsMeasured() &&
          st.Rows() > 0 && ToSz(ks[0]) < st.Columns() &&
          st.Column(ks[0]).IsMeasured()) {
        const auto s1_it = ranges.find(ks[1]);
        const bool has_valid_s1 =
            s1_it != ranges.end() && (s1_it->second.min || s1_it->second.max) &&
            (!s1_it->second.min || !s1_it->second.min->IsNull()) &&
            (!s1_it->second.max || !s1_it->second.max->IsNull());
        if (has_valid_s1) {
          const double lead_ndv =
              std::max(1.0, ToD(st.Column(ks[0]).Distinct()) +
                                (st.Column(ks[0]).NullCount() > 0 ? 1.0 : 0.0));
          if (lead_ndv <= 100.0 && lead_ndv * 4.0 < live_rows) {
            Vals sbeg, send;
            if (s1_it->second.min) {
              sbeg.push_back(*s1_it->second.min);
            }
            if (s1_it->second.max) {
              send.push_back(*s1_it->second.max);
            }
            Plan sp = make_shared<IndexScanPlan>(
                tbl, idx, st, std::move(sbeg), std::move(send),
                /*ascending=*/true, scan_pred, Cols{}, req.require_row_position,
                req.wait_for_write_intent, req.limit_hint,
                /*skip_prefix_cols=*/1);
            const double acc = ToD(sp->AccessRowCount());
            const double emit_rows =
                card_ov.value_or(ToD(sp->GetStats().LiveRows()));
            const double heap_fetch =
                CalibratedHeapFetchCost(ctx, tbl.GetSchema());
            const double bloat = IndexBloatFactor(st, idx);
            const double seek_cpu =
                lead_ndv * std::max(1.0, std::log2(std::max(2.0, live_rows))) *
                IndexLeafProbeScale(st, idx) * bloat;
            const double fetch_io =
                (acc * heap_fetch * IndexClusteringPenalty(st, idx) * bloat) +
                IndexLeafPageIoCost(st, idx, acc, live_rows, bloat);
            const SlotSet skip_consumed{ks[1]};
            Exprs skip_res;
            for (const Expr& conj : SplitConjuncts(filter)) {
              if (conj && !IsConstTrue(conj) &&
                  !IsConsumedRangeConj(conj, sc, skip_consumed)) {
                skip_res.push_back(conj);
              }
            }
            const double skip_out_est =
                (st.IsMeasured() && live_rows_sz > 0 && !card_ov.has_value())
                    ? std::min(emit_rows, live_rows * fsel)
                    : emit_rows;
            const double skip_min_sel =
                (st.IsMeasured() && live_rows_sz > 0 && acc > 0.0)
                    ? std::clamp(skip_out_est / acc, 0.0, 1.0)
                    : 0.0;
            const double skip_fcpu = EstimateResidualScanFilterCpu(
                std::move(skip_res), sc, st, acc, skip_min_sel,
                !ContainsVolatileCall(filter), ctx);
            const double u_mult = scan_uncertainty_mult(/*covering=*/false);
            const double cost =
                std::max(1.0, (seek_cpu + fetch_io) * u_mult) + skip_fcpu;
            Alt salt = MkAlt(fin(std::move(sp), true), cost, emit_rows);
            salt.cost_breakdown = {.total = cost,
                                   .cpu = (seek_cpu * u_mult) + skip_fcpu,
                                   .rand_io = fetch_io * u_mult};
            out.push_back(std::move(salt));
          }
        }
      }
      continue;
    }
    const Cols pord = IndexKeyNames(idx, sc, eq_pref);
    const bool fcov =
        !filter || rg::all_of(filter->TouchedColumns(), [&](const CN& col) {
          const int off = sc.Offset(col);
          return off >= 0 && eq_slots.contains(ToSlot(off));
        });
    bool has_rng = false;
    double rpen = 1.0;
    const IndexStats* idx_st = FindIndexStats(st, idx);
    const bool has_idx_cf =
        idx_st != nullptr && idx_st->has_clustering_factor();
    for (const slot_t s : consumed) {
      if (!eq_slots.contains(s)) {
        has_rng = true;
        if (!has_idx_cf) {
          rpen *= RangeClusteringPenalty(st, s);
        }
      }
    }
    if (has_rng && has_idx_cf) {
      rpen = IndexClusteringPenalty(st, idx);
    }
    for (const bool asc : {true, false}) {
      if (!asc && (!wants_desc || pord.empty())) {
        break;
      }
      Plan p = BuildIndexScan(tbl, idx, st, beg, end, asc, scan_pred, fb_sel,
                              req, pord, req.limit_hint);
      const bool cov = p->NodeKind() == PlanKind::kIndexOnlyScan;
      if (!fcov) {
        if (cov) {
          const Schema& out_sc = p->GetSchema();
          std::vector<ColumnStats> proj_cols;
          proj_cols.reserve(out_sc.ColumnCount());
          for (size_t i = 0; i < out_sc.ColumnCount(); ++i) {
            const int off = sc.Offset(out_sc.GetColumn(i).Name());
            proj_cols.push_back(
                (off >= 0 && static_cast<size_t>(off) < st.Columns())
                    ? st.Column(static_cast<size_t>(off))
                    : ColumnStats(out_sc.GetColumn(i).Type()));
          }
          TableStatistics projected(Schema("", {}));
          projected.Assign(st.Rows(), std::move(proj_cols),
                           /*layout_generation=*/0, st.IsMeasured());
          projected.SetModificationCount(st.ModificationCount());
          projected.SetDeletedModificationCount(st.DeletedModificationCount());
          TS cov_pre = LiveFilterStats(&ctx, projected, out_sc, filter);
          p = make_shared<SelectionPlan>(std::move(p), filter,
                                         std::move(cov_pre),
                                         SelectionPlan::PrecomputedStatsTag{});
        } else {
          TS pre = LiveFilterStats(&ctx, st, p->GetSchema(), filter);
          p = make_shared<SelectionPlan>(std::move(p), filter, std::move(pre),
                                         SelectionPlan::PrecomputedStatsTag{});
        }
      }
      p = fin(std::move(p), true);
      const size_t acc = p->AccessRowCount();
      const double heap_fetch = CalibratedHeapFetchCost(ctx, tbl.GetSchema());
      const auto is_consumed_conj = [&](const Expr& conj) {
        return IsConsumedRangeConj(conj, sc, consumed);
      };
      const bool range_covers_filter =
          fcov || (one_disj && disjs.empty() && pt_sets.empty() &&
                   rg::all_of(SplitConjuncts(filter), is_consumed_conj));
      double eff_acc =
          (has_rng && acc > 0)
              ? ToD(acc)
              : std::max(1.0, std::min(std::max(1.0, ToD(acc)),
                                       EqualityPrefixRows(st, idx, eq_vals)));
      if (card_ov.has_value()) {
        eff_acc = range_covers_filter ? *card_ov : std::max(eff_acc, *card_ov);
      }
      const double bloat = IndexBloatFactor(st, idx);
      double cost = (has_rng && (acc > 0 || card_ov.has_value()))
                        ? eff_acc * (cov ? 1.0 : rpen * heap_fetch)
                        : std::max(1.0, eff_acc) * (cov ? 1.0 : heap_fetch);
      cost = std::max(
          1.0, (cost * (cov ? kCoveringIndexCostFactor : 1.0) * bloat) +
                   IndexLeafPageIoCost(st, idx, eff_acc, live_rows, bloat));
      cost *= scan_uncertainty_mult(cov);
      const double rows = card_ov.value_or(ToD(p->GetStats().LiveRows()));
      double rng_fcpu = 0.0;
      if (filter) {
        Exprs rng_res;
        for (const Expr& conj : SplitConjuncts(filter)) {
          if (conj && !IsConstTrue(conj) && !is_consumed_conj(conj)) {
            rng_res.push_back(conj);
          }
        }
        const double rng_out_est =
            (st.IsMeasured() && live_rows_sz > 0 && !card_ov.has_value())
                ? std::min(rows, live_rows * fsel)
                : rows;
        const double rng_min_sel =
            (st.IsMeasured() && live_rows_sz > 0 && eff_acc > 0.0)
                ? std::clamp(rng_out_est / eff_acc, 0.0, 1.0)
                : 0.0;
        rng_fcpu = EstimateResidualScanFilterCpu(
            std::move(rng_res), sc, st, eff_acc, rng_min_sel,
            !ContainsVolatileCall(filter), ctx);
      }
      push(std::move(p), cost, rows, cov, rng_fcpu);
    }
  }
  if (!req.require_row_position && tbl.IndexCount() >= 2 && !disjs.empty()) {
    for (const Expr& disj : disjs) {
      if (disj != filter && !can_pre) {
        continue;
      }
      const auto parts = relational_detail::SplitDisjuncts(disj);
      if (parts.size() < 2) {
        continue;
      }
      std::vector<BitmapIndexRange> ors;
      std::unordered_set<const Index*> used_idxs;
      double sum_part_rows = 0.0;
      for (const Expr& part : parts) {
        const auto dr = plan_detail::ExtractFilterBounds(part, sc);
        const Index* best_idx = nullptr;
        const FilterRange* best_r = nullptr;
        double best_est = std::numeric_limits<double>::infinity();
        for (size_t ioff = 0; ioff < tbl.IndexCount(); ++ioff) {
          const Index& cand_idx = tbl.GetIndex(ioff);
          const FilterRange* r = LeadingKeyRange(cand_idx, dr);
          if (r == nullptr) {
            continue;
          }
          const double est =
              r->IsEq() ? EqualityPrefixRows(st, cand_idx, {*r->min})
                        : std::max(1.0, LiveFilteredRows(st, sc, part, &ctx));
          if (est < best_est) {
            best_est = est;
            best_idx = &cand_idx;
            best_r = r;
          }
        }
        if (best_idx == nullptr || best_r == nullptr) {
          ors.clear();
          break;
        }
        used_idxs.insert(best_idx);
        sum_part_rows += std::max(1.0, best_est);
        ors.push_back(MakeBitmapRange(*best_idx, *best_r));
      }
      if (ors.size() == parts.size() && used_idxs.size() >= 2) {
        push_bm(std::move(ors), BitmapCombine::kOr,
                std::max(1.0, fsel * live_rows), std::max(1.0, sum_part_rows),
                disj);
      }
    }
  }
  if (!req.require_row_position && one_disj) {
    if (auto alt = BuildMultiIndexCovering(tbl, st, ranges, filter, scan_pred,
                                           fb_sel, fsel, out_rel, ctx)) {
      out.push_back(std::move(*alt));
    }
  }
  if (inc_fs) {
    out.push_back(BuildFullScanAlt(tbl, st, filter, fb_sel, out_rel, req, ctx));
  }
  return out;
}

int ResolveResidualCol(const Schema& sc, const CN& col) {
  const int off = col.schema.empty() ? -1 : sc.Offset(col);
  return off >= 0 ? off : sc.Offset(CN("", col.name));
}

Plan UnwrapUnaryChild(const Plan& cur, bool* filtered = nullptr) {
  const PlanBase* b = cur.get();
  Plan out;
  const auto try_as = [&]<typename T>(auto get, bool mark) {
    if (const auto* p = dynamic_cast<const T*>(b)) {
      if (mark && filtered != nullptr) {
        *filtered = true;
      }
      out = get(p);
      return true;
    }
    return false;
  };
  const auto src = [](const auto* p) { return p->Src(); };
  const auto gsrc = [](const auto* p) { return p->GetSource(); };
  const auto ch = [](const auto* p) { return p->Child(); };
  const bool hit =
      try_as.template operator()<SelectionPlan>(src, true) ||
      try_as.template operator()<ProjectionPlan>(gsrc, false) ||
      try_as.template operator()<RelationRenamePlan>(gsrc, false) ||
      try_as.template operator()<LimitPlan>(src, true) ||
      try_as.template operator()<SortPlan>(ch, false) ||
      try_as.template operator()<IncrementalSortPlan>(ch, false) ||
      try_as.template operator()<TopNPlan>(ch, true) ||
      try_as.template operator()<DistinctPlan>(ch, true) ||
      try_as.template operator()<SortDistinctPlan>(ch, true);
  return hit ? out : nullptr;
}

bool IsBaseScanKind(PlanKind k) noexcept {
  return k == PlanKind::kFullScan || k == PlanKind::kIndexScan ||
         k == PlanKind::kIndexOnlyScan || k == PlanKind::kBitmapScan ||
         k == PlanKind::kMultiIndexCoveringScan;
}

const TS* LookupBaseTableStats(const RC* ctx, const Table* tbl,
                               const Memo* memo, GroupId group) {
  if (ctx == nullptr || tbl == nullptr) {
    return nullptr;
  }
  if (memo != nullptr && group != c::kInvalidGroup &&
      group < memo->GroupCount()) {
    const auto& rels = memo->Get(group).relations;
    if (rels.size() == 1) {
      const auto tit = ctx->tables.find(rels.front());
      const auto sit = ctx->statistics.find(rels.front());
      if (tit != ctx->tables.end() && tit->second.get() == tbl &&
          sit != ctx->statistics.end() && sit->second != nullptr) {
        return sit->second.get();
      }
    }
  }
  for (const auto& [rel, tptr] : ctx->tables) {
    if (tptr.get() == tbl) {
      const auto sit = ctx->statistics.find(rel);
      if (sit != ctx->statistics.end() && sit->second != nullptr) {
        return sit->second.get();
      }
    }
  }
  for (const auto& [rel, tptr] : ctx->tables) {
    if (tptr != nullptr &&
        IdentifierEquals(tptr->GetSchema().Name(), tbl->GetSchema().Name()) &&
        tptr->FirstPageId() == tbl->FirstPageId()) {
      const auto sit = ctx->statistics.find(rel);
      if (sit != ctx->statistics.end() && sit->second != nullptr) {
        return sit->second.get();
      }
    }
  }
  return nullptr;
}

// Traces `col` through non-expanding unary wrappers (including column-only
// projections and relation renames) back to a physical slot on a base scan.
int TraceColumnToBaseSlot(const Plan& root, const CN& col,
                          const Table** out_tbl = nullptr,
                          const PlanBase** out_leaf = nullptr) {
  CN cur_col = col;
  for (Plan cur = root; cur != nullptr;) {
    const PlanKind k = cur->NodeKind();
    if (k == PlanKind::kProjection) {
      const auto& proj = static_cast<const ProjectionPlan&>(*cur);
      const int off = ResolveResidualCol(cur->GetSchema(), cur_col);
      if (off < 0 || ToSz(off) >= proj.Columns().size()) {
        return -1;
      }
      const Expr& e = proj.Columns()[ToSz(off)].expression;
      if (!e || e->Type() != TT::kColumnValue) {
        return -1;
      }
      cur_col = e->AsColumnValue().GetColumnName();
      cur = proj.GetSource();
      continue;
    }
    if (k == PlanKind::kRelationRename) {
      const auto& ren = static_cast<const RelationRenamePlan&>(*cur);
      const Plan& src = ren.GetSource();
      const int off = ResolveResidualCol(cur->GetSchema(), cur_col);
      if (!src || off < 0 || ToSz(off) >= src->GetSchema().ColumnCount()) {
        return -1;
      }
      cur_col = src->GetSchema().GetColumn(ToSz(off)).Name();
      cur = src;
      continue;
    }
    if (IsBaseScanKind(k)) {
      const Table* tbl = cur->ScanSource();
      if (tbl == nullptr) {
        return -1;
      }
      if (out_tbl != nullptr) {
        *out_tbl = tbl;
      }
      if (out_leaf != nullptr) {
        *out_leaf = cur.get();
      }
      return ResolveResidualCol(tbl->GetSchema(), cur_col);
    }
    cur = UnwrapUnaryChild(cur);
  }
  return -1;
}

// True when the type of `col` declares und:ci text, itself or nested.
bool DeclaresCiText(const Column& col) {  // NOLINT(misc-no-recursion)
  return IsCi(col) || (col.HasNestedType() &&
                       rg::any_of(col.NestedColumns(), DeclaresCiText));
}

constexpr uint8_t kCollMaskBinary = 1U << 0;
constexpr uint8_t kCollMaskCi = 1U << 1;
constexpr uint8_t kCollMaskAnyRuntime = kCollMaskBinary | kCollMaskCi;

uint8_t CollationMaskOf(Collation coll) noexcept {
  switch (coll) {
    case Collation::kBinary:
      return kCollMaskBinary;
    case Collation::kCaseInsensitive:
      return kCollMaskCi;
    case Collation::kNone:
    default:
      return 0;
  }
}

bool DeclaresCollationInMask(const Column& col,  // NOLINT(misc-no-recursion)
                             uint8_t mask) {
  if (col.Type() == VT::kVarChar &&
      (CollationMaskOf(CollationOf(col.GetCollation())) & mask) != 0) {
    return true;
  }
  return col.HasNestedType() &&
         rg::any_of(col.NestedColumns(), [&](const Column& nc) {
           return DeclaresCollationInMask(nc, mask);
         });
}

bool ValueHoldsCollationInMask(const Value& value,  // NOLINT(misc-no-recursion)
                               uint8_t mask) noexcept {
  if (value.type == VT::kArray) {
    return rg::any_of(value.ArrayElements(), [&](const Value& elem) {
      return ValueHoldsCollationInMask(elem, mask);
    });
  }
  if (value.type == VT::kStruct) {
    return rg::any_of(value.StructFields(), [&](const auto& field) {
      return ValueHoldsCollationInMask(field.second, mask);
    });
  }
  return value.type == VT::kVarChar &&
         (CollationMaskOf(CollationOf(value)) & mask) != 0;
}

bool ExprHasPartialAggregate(const Expr& expr,  // NOLINT(misc-no-recursion)
                             int depth = 0) {
  if (!expr || depth > 32) {
    return true;
  }
  if (expr->Type() == TT::kAggregateExp) {
    return expr->AsAggregateExpression().GetPartialMode() !=
           PartialAggMode::kNone;
  }
  return rg::any_of(ExpressionChildren(expr), [&](const Expr& child) {
    return ExprHasPartialAggregate(child, depth + 1);
  });
}

bool ExprMayProduceCollationMask(
    const Expr& expr, uint8_t mask, bool fail_closed,
    const std::function<bool(const CN&)>& col_may_carry) {
  if (!expr) {
    return fail_closed;
  }
  if (fail_closed && ContainsParameterSlot(expr)) {
    return true;
  }
  if ((mask & kCollMaskCi) != 0 &&
      ExpressionMayProduceCollation(expr, Collation::kCaseInsensitive,
                                    col_may_carry)) {
    return true;
  }
  if ((mask & kCollMaskBinary) != 0 &&
      ExpressionMayProduceCollation(expr, Collation::kBinary, col_may_carry)) {
    return true;
  }
  return false;
}

// True when output column `slot` of `root` may produce a value (or nested text
// inside ARRAY/STRUCT) carrying a collation in `want_mask`.
// When `fail_closed == true` (EC transitivity), null/unknown/opaque plans,
// ambiguous column lookups, parameter slots, depth overflow, and base-scan
// container/untyped columns conservatively return true.
bool ColumnSlotMayHoldCollation(  // NOLINT(misc-no-recursion)
    const PlanBase* root, size_t slot, uint8_t want_mask, bool fail_closed,
    int depth) {
  if (root == nullptr || depth > 32) {
    return fail_closed;
  }
  const Schema& sc = root->GetSchema();
  if (slot >= sc.ColumnCount()) {
    return fail_closed;
  }
  const Column& out = sc.GetColumn(slot);
  if (DeclaresCollationInMask(out, want_mask)) {
    return true;
  }
  // kNull is a column whose type only its values know.
  if (out.Type() != VT::kVarChar && out.Type() != VT::kStruct &&
      out.Type() != VT::kArray && out.Type() != VT::kNull) {
    return false;
  }
  if (!fail_closed && out.Type() == VT::kVarChar &&
      out.GetCollation() == kBinByte && (want_mask & kCollMaskBinary) == 0) {
    return false;
  }
  const auto col_in_child = [&](const PlanBase* child, const CN& in) -> bool {
    if (child == nullptr) {
      return fail_closed;
    }
    const int child_off = fail_closed
                              ? FindUniqueSchemaOffset(child->GetSchema(), in)
                              : ResolveResidualCol(child->GetSchema(), in);
    if (child_off < 0) {
      return fail_closed;
    }
    return ColumnSlotMayHoldCollation(child, ToSz(child_off), want_mask,
                                      fail_closed, depth + 1);
  };
  const auto traces_to = [&](const Expr& expr, const PlanBase* child) {
    return ExprMayProduceCollationMask(
        expr, want_mask, fail_closed,
        [&](const CN& in) { return col_in_child(child, in); });
  };
  const auto item_traces_to = [&](const NEs& items, const PlanBase* child,
                                  size_t item_slot) {
    return item_slot >= items.size() ||
           traces_to(items[item_slot].expression, child);
  };
  const auto same_slot = [&](const PlanBase* child, size_t child_slot) {
    if (child == nullptr) {
      return true;
    }
    const Schema& in = child->GetSchema();
    return child_slot >= in.ColumnCount() ||
           ColumnSlotMayHoldCollation(child, child_slot, want_mask, fail_closed,
                                      depth + 1);
  };
  const auto binary_join_slot = [&](const Plan& left, const Plan& right,
                                    JK kind) -> bool {
    if (!left) {
      return true;
    }
    const size_t ln = left->GetSchema().ColumnCount();
    if (slot < ln) {
      return same_slot(left.get(), slot);
    }
    if (kind == JK::kSemi || kind == JK::kAnti || kind == JK::kNullAwareAnti ||
        kind == JK::kMark || !right ||
        right->GetSchema().ColumnCount() != sc.ColumnCount() - ln) {
      return fail_closed;
    }
    return same_slot(right.get(), slot - ln);
  };
  const std::vector<const PlanBase*> children = root->PlanChildren();
  switch (root->NodeKind()) {
    case PlanKind::kDummyScan:
    case PlanKind::kEmpty:
      return false;
    case PlanKind::kFullScan:
    case PlanKind::kIndexScan:
    case PlanKind::kIndexOnlyScan:
    case PlanKind::kBitmapScan:
    case PlanKind::kMultiIndexCoveringScan:
    case PlanKind::kVectorSearch:
      // Base-table VARCHAR rows always decode with the column's declared
      // collation; ARRAY/STRUCT elements serialize per-Value collation tags.
      return fail_closed && out.Type() != VT::kVarChar;
    case PlanKind::kSkipScanDistinct: {
      const auto& skip = static_cast<const SkipScanDistinctPlan&>(*root);
      if (skip.ScanSource() == nullptr || slot >= skip.SelectItems().size()) {
        return true;
      }
      const Schema& table = skip.ScanSource()->GetSchema();
      return ExprMayProduceCollationMask(
          skip.SelectItems()[slot].expression, want_mask, fail_closed,
          [&](const CN& in) {
            const int at = fail_closed ? FindUniqueSchemaOffset(table, in)
                                       : ResolveResidualCol(table, in);
            if (at < 0) {
              return true;
            }
            const Column& tc = table.GetColumn(ToSz(at));
            return DeclaresCollationInMask(tc, want_mask) ||
                   (fail_closed &&
                    (tc.Type() == VT::kArray || tc.Type() == VT::kStruct ||
                     tc.Type() == VT::kNull));
          });
    }
    case PlanKind::kMinMaxIndex: {
      const auto& mm = static_cast<const MinMaxIndexPlan&>(*root);
      return (fail_closed && slot != 0) ||
             traces_to(mm.Aggregate().expression, mm.Child().get());
    }
    case PlanKind::kValues:
      if (fail_closed && out.Type() != VT::kVarChar &&
          want_mask != kCollMaskAnyRuntime) {
        return true;
      }
      return rg::any_of(
          static_cast<const ValuesPlan&>(*root).Rows(), [&](const Row& row) {
            if (slot >= row.Count()) {
              return true;
            }
            const Value& v = row[slot];
            if (ValueHoldsCollationInMask(v, want_mask)) {
              return true;
            }
            if (!fail_closed || out.Type() != VT::kVarChar || v.IsNull()) {
              return false;
            }
            if (v.type != VT::kVarChar) {
              return true;
            }
            return out.GetCollation() == kCiByte &&
                   CollationOf(v) != Collation::kCaseInsensitive;
          });
    case PlanKind::kProjection: {
      const auto& proj = static_cast<const ProjectionPlan&>(*root);
      return item_traces_to(proj.Columns(), proj.GetSource().get(), slot);
    }
    case PlanKind::kAggregation: {
      const auto& agg = static_cast<const AggregationPlan&>(*root);
      if (slot < agg.GroupKeys().size()) {
        return item_traces_to(agg.GroupKeys(), agg.Child().get(), slot);
      }
      const size_t agg_slot = slot - agg.GroupKeys().size();
      if (agg_slot >= agg.Aggregates().size()) {
        return true;
      }
      const Expr& ae = agg.Aggregates()[agg_slot].expression;
      if (fail_closed && ExprHasPartialAggregate(ae)) {
        return true;
      }
      return traces_to(ae, agg.Child().get());
    }
    case PlanKind::kWindow: {
      const auto& window = static_cast<const WindowPlan&>(*root);
      const PlanBase* child = window.GetSource().get();
      if (child == nullptr) {
        return true;
      }
      const size_t width = child->GetSchema().ColumnCount();
      if (slot < width) {
        return same_slot(child, slot);
      }
      return item_traces_to(window.WindowOutputs(), child, slot - width);
    }
    case PlanKind::kUnnest: {
      const auto& unnest = static_cast<const UnnestPlan&>(*root);
      const PlanBase* child = unnest.Child().get();
      return child != nullptr && slot < child->GetSchema().ColumnCount()
                 ? same_slot(child, slot)
                 : traces_to(unnest.UnnestExpr(), child);
    }
    case PlanKind::kRelationRename: {
      const auto& ren = static_cast<const RelationRenamePlan&>(*root);
      const PlanBase* child = ren.GetSource().get();
      return child == nullptr ||
             child->GetSchema().ColumnCount() != sc.ColumnCount() ||
             same_slot(child, slot);
    }
    case PlanKind::kSetOperation:
      return children.empty() ||
             rg::any_of(children, [&](const PlanBase* child) {
               return child == nullptr ||
                      child->GetSchema().ColumnCount() != sc.ColumnCount() ||
                      same_slot(child, slot);
             });
    case PlanKind::kSelection:
    case PlanKind::kLimit:
    case PlanKind::kSort:
    case PlanKind::kIncrementalSort:
    case PlanKind::kTopN:
    case PlanKind::kDistinct:
    case PlanKind::kSortDistinct:
    case PlanKind::kSample:
      return children.size() != 1 || same_slot(children[0], slot);
    case PlanKind::kProduct: {
      const auto& prod = static_cast<const ProductPlan&>(*root);
      if (prod.RightIndex() == nullptr) {
        return binary_join_slot(prod.Left(), prod.Right(), prod.Kind());
      }
      if (!prod.Left()) {
        return true;
      }
      const size_t ln = prod.Left()->GetSchema().ColumnCount();
      if (slot < ln) {
        return same_slot(prod.Left().get(), slot);
      }
      if (prod.RightTable() == nullptr) {
        return fail_closed;
      }
      const Schema& rphys = prod.RightTable()->GetSchema();
      if (rphys.ColumnCount() != sc.ColumnCount() - ln) {
        return fail_closed;
      }
      const Column& rc = rphys.GetColumn(slot - ln);
      return DeclaresCollationInMask(rc, want_mask) ||
             (fail_closed && rc.Type() != VT::kVarChar);
    }
    case PlanKind::kMergeJoin: {
      const auto& mj = static_cast<const MergeJoinPlan&>(*root);
      return binary_join_slot(mj.Left(), mj.Right(), mj.Kind());
    }
    case PlanKind::kBandJoin: {
      const auto& bj = static_cast<const BandJoinPlan&>(*root);
      return binary_join_slot(bj.Left(), bj.Right(), bj.Kind());
    }
    case PlanKind::kLateMaterializationJoin: {
      const auto& lm = static_cast<const LateMaterializationJoinPlan&>(*root);
      if (!lm.Left()) {
        return true;
      }
      const size_t ln = lm.Left()->GetSchema().ColumnCount();
      if (slot < ln) {
        return same_slot(lm.Left().get(), slot);
      }
      const auto& rproj = lm.RightProjection();
      const size_t ridx = slot - ln;
      if (lm.RightTable() == nullptr || ridx >= rproj.size()) {
        return fail_closed;
      }
      const Schema& rphys = lm.RightTable()->GetSchema();
      if (rproj[ridx] >= rphys.ColumnCount()) {
        return fail_closed;
      }
      const Column& rc = rphys.GetColumn(rproj[ridx]);
      return DeclaresCollationInMask(rc, want_mask) ||
             (fail_closed && rc.Type() != VT::kVarChar);
    }
    case PlanKind::kFreeJoin: {
      const auto& fj = static_cast<const FreeJoinPlan&>(*root);
      const auto& atoms = fj.Atoms();
      const auto& omap = fj.OutputMap();
      if (slot >= omap.size()) {
        return fail_closed;
      }
      const FreeJoinOutputRef ref = omap[slot];
      if (ref.atom >= atoms.size() || !atoms[ref.atom].input) {
        return fail_closed;
      }
      return same_slot(atoms[ref.atom].input.get(), ref.col);
    }
    case PlanKind::kApply:
    case PlanKind::kRecursiveCte:
    case PlanKind::kGroupBy:
    case PlanKind::kDerivedInput:
    case PlanKind::kOther:
      return true;
  }
  return true;
}

bool ColumnMayHoldRuntimeCollation(const PlanBase* root, size_t slot,
                                   uint8_t declared_collation) {
  if (root == nullptr) {
    return true;
  }
  uint8_t want_mask = kCollMaskAnyRuntime;
  if (declared_collation == kCiByte) {
    want_mask = kCollMaskBinary;
  } else if (declared_collation == kBinByte) {
    want_mask = kCollMaskCi;
  } else if (declared_collation != 0) {
    return true;
  }
  return ColumnSlotMayHoldCollation(root, slot, want_mask, /*fail_closed=*/true,
                                    0);
}

// True when `col` of `root` can hold und:ci values, including where a
// conditional over an und:ci branch declares no collation. Plans that hide the
// expression behind an undeclared text column count as able to; only columns
// traced to a plain base table, row or expression do not.
bool ColumnMayHoldCiText(const PlanBase* root, const CN& col) {
  if (root == nullptr) {
    return false;
  }
  const int off = ResolveResidualCol(root->GetSchema(), col);
  if (off < 0) {
    return false;
  }
  return ColumnSlotMayHoldCollation(root, ToSz(off), kCollMaskCi,
                                    /*fail_closed=*/false, 0);
}

// True when `root` deduplicates to at most one row per value of `col`
// (including at most one NULL row) via a single-key GROUP BY or DISTINCT.
bool IsSingleKeyDedupColumn(const Plan& root, const CN& col) {
  CN cur_col = col;
  for (Plan cur = root; cur != nullptr;) {
    const PlanKind k = cur->NodeKind();
    if (k == PlanKind::kAggregation) {
      const auto& agg = static_cast<const AggregationPlan&>(*cur);
      if (agg.GroupKeys().size() != 1) {
        return false;
      }
      return ResolveResidualCol(agg.GetSchema(), cur_col) == 0;
    }
    if (k == PlanKind::kDistinct) {
      const auto& d = static_cast<const DistinctPlan&>(*cur);
      const int off = ResolveResidualCol(d.GetSchema(), cur_col);
      if (off >= 0) {
        if (d.DistinctOn().empty() && d.GetSchema().ColumnCount() == 1) {
          return true;
        }
        if (d.DistinctOn().size() == 1 && d.DistinctOn()[0] &&
            d.DistinctOn()[0]->Type() == TT::kColumnValue &&
            ResolveResidualCol(
                d.GetSchema(),
                d.DistinctOn()[0]->AsColumnValue().GetColumnName()) == off) {
          return true;
        }
      }
      cur = d.Child();
      continue;
    }
    if (k == PlanKind::kSortDistinct) {
      if (cur->GetSchema().ColumnCount() == 1 &&
          ResolveResidualCol(cur->GetSchema(), cur_col) == 0) {
        return true;
      }
      cur = static_cast<const SortDistinctPlan&>(*cur).Child();
      continue;
    }
    if (k == PlanKind::kProjection) {
      const auto& proj = static_cast<const ProjectionPlan&>(*cur);
      const int off = ResolveResidualCol(cur->GetSchema(), cur_col);
      if (off < 0 || ToSz(off) >= proj.Columns().size()) {
        return false;
      }
      const Expr& e = proj.Columns()[ToSz(off)].expression;
      if (!e || e->Type() != TT::kColumnValue) {
        return false;
      }
      cur_col = e->AsColumnValue().GetColumnName();
      cur = proj.GetSource();
      continue;
    }
    if (k == PlanKind::kRelationRename) {
      const auto& ren = static_cast<const RelationRenamePlan&>(*cur);
      const Plan& src = ren.GetSource();
      const int off = ResolveResidualCol(cur->GetSchema(), cur_col);
      if (!src || off < 0 || ToSz(off) >= src->GetSchema().ColumnCount()) {
        return false;
      }
      cur_col = src->GetSchema().GetColumn(ToSz(off)).Name();
      cur = src;
      continue;
    }
    if (IsBaseScanKind(k)) {
      return false;
    }
    cur = UnwrapUnaryChild(cur);
  }
  return false;
}

bool IsSideUniqueOnKeys(const BP& side, const Cols& keys,
                        const Bools* null_safe, const Memo* memo) {
  if (!side.plan || keys.empty()) {
    return false;
  }
  const auto is_ns = [&](size_t k) {
    return null_safe != nullptr && k < null_safe->size() && (*null_safe)[k];
  };
  const Schema& sc = side.plan->GetSchema();
  const c::LogicalProperties* lp =
      (memo != nullptr && side.group != c::kInvalidGroup &&
       side.group < memo->GroupCount())
          ? &memo->Get(side.group).logical_properties
          : nullptr;
  if (lp != nullptr && lp->max_1_row) {
    return true;
  }
  // Single-key GROUP BY / DISTINCT collapses NULLs to one row, so it is unique
  // even under IS NOT DISTINCT FROM.
  if (rg::any_of(keys, [&](const CN& k) {
        return IsSingleKeyDedupColumn(side.plan, k);
      })) {
    return true;
  }
  if (lp != nullptr) {
    StrSet key_set;
    for (size_t k = 0; k < keys.size(); ++k) {
      const int off = sc.Offset(keys[k]);
      const bool col_nn =
          (off >= 0 && sc.GetColumn(ToSz(off)).IsNotNull()) ||
          lp->IsNotNull(keys[k].ToString()) ||
          (off >= 0 &&
           lp->IsNotNull(sc.GetColumn(ToSz(off)).Name().ToString()));
      // SQL UNIQUE allows multiple NULLs; exclude nullable null-safe keys.
      if (is_ns(k) && !col_nn) {
        continue;
      }
      key_set.insert(keys[k].ToString());
      if (off >= 0) {
        key_set.insert(sc.GetColumn(ToSz(off)).Name().ToString());
      }
    }
    if (!key_set.empty() && lp->IsUniqueOn(key_set)) {
      return true;
    }
  }
  const Table* base_tbl = nullptr;
  std::set<slot_t> slots;
  for (size_t k = 0; k < keys.size(); ++k) {
    const Table* tbl = nullptr;
    const int slot = TraceColumnToBaseSlot(side.plan, keys[k], &tbl);
    if (slot < 0 || tbl == nullptr ||
        (base_tbl != nullptr && tbl != base_tbl)) {
      continue;
    }
    base_tbl = tbl;
    const Column& pcol = tbl->GetSchema().GetColumn(ToSz(slot));
    const bool not_null = pcol.IsNotNull() ||
                          pcol.GetConstraint().ctype == Constraint::kPrimaryKey;
    if (is_ns(k) && !not_null) {
      continue;
    }
    if (pcol.GetConstraint().IsUnique()) {
      return true;
    }
    slots.insert(ToSlot(slot));
  }
  if (base_tbl != nullptr && !slots.empty()) {
    for (size_t i = 0; i < base_tbl->IndexCount(); ++i) {
      const Index& idx = base_tbl->GetIndex(i);
      if (idx.IsUnique() && !idx.sc_.key_.empty() &&
          rg::all_of(idx.sc_.key_,
                     [&](slot_t s) { return slots.contains(s); })) {
        return true;
      }
    }
  }
  return false;
}

bool MergeJoinCollationCompatible(const Schema& lsc, const CN& l,
                                  const Schema& rsc, const CN& r) {
  const Column* lc = FindCol(lsc, l);
  const Column* rc = FindCol(rsc, r);
  if (lc == nullptr || rc == nullptr) {
    return false;
  }
  if ((CollationOf(lc->GetCollation()) == Collation::kCaseInsensitive) !=
      (CollationOf(rc->GetCollation()) == Collation::kCaseInsensitive)) {
    return false;
  }
  if (lc->Type() == VT::kStruct || lc->Type() == VT::kArray ||
      rc->Type() == VT::kStruct || rc->Type() == VT::kArray) {
    return SamePhysicalJoinColumn(*lc, *rc, 0, false,
                                  /*require_equal_top_collation=*/false);
  }
  return true;
}

// True when joining `side_key` against `peer_key` resolves to a coarser
// collation than `side_key`'s own uniqueness domain (e.g. non-CI VARCHAR
// UNIQUE joined with und:ci VARCHAR folds 'a' and 'A' together).
bool PeerCoarsensKeyCollation(const Schema& side_sc, const CN& side_key,
                              const Schema& peer_sc, const CN& peer_key) {
  const Column* sc = FindCol(side_sc, side_key);
  const Column* pc = FindCol(peer_sc, peer_key);
  if (sc == nullptr || pc == nullptr || sc->Type() != VT::kVarChar ||
      pc->Type() != VT::kVarChar) {
    return false;
  }
  return CollationOf(sc->GetCollation()) != Collation::kCaseInsensitive &&
         CollationOf(pc->GetCollation()) == Collation::kCaseInsensitive;
}

bool IsJoinSideUniqueOnEquiKeys(const BP& side, const BP& peer,
                                const ColPairs& eqs, bool side_is_left,
                                const Bools* null_safe, const Memo* memo) {
  if (!side.plan || !peer.plan || eqs.empty()) {
    return false;
  }
  if (memo != nullptr && side.group != c::kInvalidGroup &&
      side.group < memo->GroupCount() &&
      memo->Get(side.group).logical_properties.max_1_row) {
    return true;
  }
  const Schema& ssc = side.plan->GetSchema();
  const Schema& psc = peer.plan->GetSchema();
  Cols keys;
  Bools ns;
  keys.reserve(eqs.size());
  if (null_safe != nullptr) {
    ns.reserve(eqs.size());
  }
  for (size_t k = 0; k < eqs.size(); ++k) {
    const CN& sk = side_is_left ? eqs[k].first : eqs[k].second;
    const CN& pk = side_is_left ? eqs[k].second : eqs[k].first;
    if (PeerCoarsensKeyCollation(ssc, sk, psc, pk)) {
      continue;
    }
    keys.push_back(sk);
    if (null_safe != nullptr) {
      ns.push_back(k < null_safe->size() && (*null_safe)[k]);
    }
  }
  return IsSideUniqueOnKeys(side, keys, null_safe != nullptr ? &ns : nullptr,
                            memo);
}

bool IsForeignKeyTo(const BP& fk_side, const CN& fk_col, const BP& pk_side,
                    const CN& pk_col, const Memo* memo) {
  if (!fk_side.plan || !pk_side.plan ||
      !IsSideUniqueOnKeys(pk_side, {pk_col}, nullptr, memo)) {
    return false;
  }
  const Table* fk_tbl = nullptr;
  const int fk_slot = TraceColumnToBaseSlot(fk_side.plan, fk_col, &fk_tbl);
  const Table* pk_tbl = nullptr;
  const int pk_slot = TraceColumnToBaseSlot(pk_side.plan, pk_col, &pk_tbl);
  if (fk_tbl == nullptr || fk_slot < 0 || pk_tbl == nullptr || pk_slot < 0) {
    return false;
  }
  const std::string& child_col =
      fk_tbl->GetSchema().GetColumn(ToSz(fk_slot)).Name().name;
  const std::string_view parent_tbl = pk_tbl->GetSchema().Name();
  const std::string& parent_col =
      pk_tbl->GetSchema().GetColumn(ToSz(pk_slot)).Name().name;
  // Strictly Estimate-only: JoinCardinality CE may use NOT ENFORCED FKs;
  // never call IsForeignKeyTo from rewrite/elimination rules.
  for (const TableForeignKey& fk : fk_tbl->AllForeignKeysForEstimation()) {
    if (fk.child_columns.size() == 1 && fk.parent_columns.size() == 1 &&
        IdentifierEquals(fk.child_columns[0], child_col) &&
        IdentifierEquals(fk.parent_table, parent_tbl) &&
        IdentifierEquals(fk.parent_columns[0], parent_col)) {
      return true;
    }
  }
  return false;
}

double FindCompositeUniqueBaseRows(const BP& side, const ColPairs& eqs,
                                   bool take_left, const RC* ctx,
                                   const Memo* memo) {
  if (!side.plan) {
    return 0.0;
  }
  const Table* base_tbl = nullptr;
  const PlanBase* leaf = nullptr;
  std::set<slot_t> slots;
  for (const auto& pr : eqs) {
    const Table* tbl = nullptr;
    const PlanBase* lf = nullptr;
    const int off = TraceColumnToBaseSlot(
        side.plan, take_left ? pr.first : pr.second, &tbl, &lf);
    if (off >= 0 && tbl != nullptr &&
        (base_tbl == nullptr || tbl == base_tbl)) {
      base_tbl = tbl;
      leaf = lf;
      slots.insert(ToSlot(off));
    }
  }
  if (base_tbl == nullptr || slots.size() < 2) {
    return 0.0;
  }
  // Always read unfiltered base-table stats (never post-Selection/IndexScan).
  const TS* base_st = LookupBaseTableStats(ctx, base_tbl, memo, side.group);
  if (base_st == nullptr && leaf != nullptr &&
      leaf->NodeKind() == PlanKind::kFullScan) {
    base_st = &leaf->GetStats();
  }
  if (base_st == nullptr || base_st->LiveRows() == 0) {
    return 0.0;
  }
  const double rows = ToD(base_st->LiveRows());
  for (size_t i = 0; i < base_tbl->IndexCount(); ++i) {
    const Index& idx = base_tbl->GetIndex(i);
    if (idx.IsUnique() && idx.sc_.key_.size() >= 2 &&
        rg::all_of(idx.sc_.key_, [&](slot_t s) { return slots.contains(s); })) {
      return rows;
    }
  }
  return 0.0;
}

struct LpShape {
  bool unexpanded{false};
  bool layout_fresh{false};
  std::optional<uint64_t> delta_rows{};
  const Table* base_table{nullptr};
  const TS* base_stats{nullptr};
  std::vector<Expr> filter_conjs;
};

double RoundUpAdd(double a, double b) noexcept {
  const long double sum =
      static_cast<long double>(a) + static_cast<long double>(b);
  if (!std::isfinite(sum) ||
      sum > static_cast<long double>(std::numeric_limits<double>::max())) {
    return std::numeric_limits<double>::infinity();
  }
  double out = static_cast<double>(sum);
  if (static_cast<long double>(out) < sum) {
    out = std::nextafter(out, std::numeric_limits<double>::infinity());
  }
  return out;
}

void CollectFilterConjuncts(const Expr& pred, std::vector<Expr>* out) {
  if (!pred || IsConstTrue(pred)) {
    return;
  }
  for (const Expr& c : SplitConjuncts(pred)) {
    if (c && !IsConstTrue(c)) {
      out->push_back(c);
    }
  }
}

LpShape AnalyzeLpSubtree(const BP& side, const RC* ctx, const Memo* memo) {
  std::vector<Expr> filters;
  bool saw_proj_or_agg = false;
  for (Plan cur = side.plan; cur != nullptr;) {
    const PlanKind k = cur->NodeKind();
    if (k == PlanKind::kSelection && !saw_proj_or_agg) {
      CollectFilterConjuncts(
          static_cast<const SelectionPlan&>(*cur).Predicate(), &filters);
      cur = static_cast<const SelectionPlan&>(*cur).Src();
      continue;
    }
    if (k == PlanKind::kProjection || k == PlanKind::kDistinct ||
        k == PlanKind::kSortDistinct) {
      saw_proj_or_agg = true;
    }
    if (k == PlanKind::kRelationRename && !saw_proj_or_agg) {
      const Plan& rsrc =
          static_cast<const RelationRenamePlan&>(*cur).GetSource();
      if (!rsrc ||
          rsrc->GetSchema().ColumnCount() != cur->GetSchema().ColumnCount()) {
        saw_proj_or_agg = true;
      } else {
        for (size_t i = 0; i < cur->GetSchema().ColumnCount(); ++i) {
          if (cur->GetSchema().GetColumn(i).Name().name !=
              rsrc->GetSchema().GetColumn(i).Name().name) {
            saw_proj_or_agg = true;
            break;
          }
        }
      }
    }
    if (k == PlanKind::kAggregation) {
      const auto& agg = static_cast<const AggregationPlan&>(*cur);
      if (agg.GroupKeys().size() != 1) {
        return LpShape{};
      }
      saw_proj_or_agg = true;
      cur = agg.Child();
      continue;
    }
    if (IsBaseScanKind(k)) {
      const Table* tbl = cur->ScanSource();
      if (k == PlanKind::kIndexScan) {
        CollectFilterConjuncts(
            static_cast<const IndexScanPlan&>(*cur).ScanPredicate(), &filters);
      } else if (k == PlanKind::kIndexOnlyScan) {
        CollectFilterConjuncts(
            static_cast<const IndexOnlyScanPlan&>(*cur).ScanPredicate(),
            &filters);
      } else if (k == PlanKind::kBitmapScan) {
        CollectFilterConjuncts(static_cast<const BitmapScanPlan&>(*cur).Where(),
                               &filters);
      }
      if (!saw_proj_or_agg && memo != nullptr &&
          side.group != c::kInvalidGroup && side.group < memo->GroupCount()) {
        const auto& grp = memo->Get(side.group);
        if (grp.tag.empty() && grp.relations.size() == 1 && grp.filter) {
          CollectFilterConjuncts(grp.filter, &filters);
        }
      }
      const TS* bst = LookupBaseTableStats(ctx, tbl, memo, side.group);
      if (bst == nullptr && k == PlanKind::kFullScan && tbl != nullptr &&
          !static_cast<const FullScanPlan&>(*cur).Projection().has_value() &&
          cur->GetStats().Columns() == tbl->GetSchema().ColumnCount()) {
        bst = &cur->GetStats();
      }
      const uint64_t gen =
          (bst != nullptr && tbl != nullptr) ? bst->LayoutGeneration() : 0;
      const std::optional<uint64_t> delta =
          (tbl != nullptr && bst != nullptr && bst->IsMeasured() && gen != 0)
              ? tbl->UnanalyzedMutationUpperBound(gen)
              : std::nullopt;
      return {.unexpanded = true,
              .layout_fresh = delta.has_value(),
              .delta_rows = delta,
              .base_table = tbl,
              .base_stats = bst,
              .filter_conjs = std::move(filters)};
    }
    cur = UnwrapUnaryChild(cur);
  }
  return LpShape{};
}

// Resolves a join key on an unexpanded subtree to its unfiltered base-table
// ColumnStats (only when layout_fresh) and checks whether the key is provably
// unique (single-key GROUP BY / DISTINCT or declared single-column UNIQUE/PK).
void ResolveLpKey(const BP& side, const LpShape& sh, const CN& col,
                  const ColumnStats** out_base_col, bool* out_proven_unique,
                  std::optional<uint16_t>* out_base_slot = nullptr) {
  *out_base_col = nullptr;
  *out_proven_unique = false;
  if (out_base_slot != nullptr) {
    out_base_slot->reset();
  }
  if (!sh.unexpanded || sh.base_table == nullptr) {
    return;
  }
  CN cur_col = col;
  for (Plan cur = side.plan; cur != nullptr;) {
    const PlanKind k = cur->NodeKind();
    if (k == PlanKind::kAggregation) {
      const auto& agg = static_cast<const AggregationPlan&>(*cur);
      if (agg.GroupKeys().size() != 1 ||
          ResolveResidualCol(agg.GetSchema(), cur_col) != 0) {
        return;
      }
      *out_proven_unique = true;
      const Expr& gk = agg.GroupKeys()[0].expression;
      if (!gk || gk->Type() != TT::kColumnValue) {
        return;
      }
      cur_col = gk->AsColumnValue().GetColumnName();
      cur = agg.Child();
      continue;
    }
    if (k == PlanKind::kDistinct) {
      const auto& d = static_cast<const DistinctPlan&>(*cur);
      const int off = ResolveResidualCol(d.GetSchema(), cur_col);
      if (off >= 0 &&
          ((d.DistinctOn().empty() && d.GetSchema().ColumnCount() == 1) ||
           (d.DistinctOn().size() == 1 && d.DistinctOn()[0] &&
            d.DistinctOn()[0]->Type() == TT::kColumnValue &&
            ResolveResidualCol(
                d.GetSchema(),
                d.DistinctOn()[0]->AsColumnValue().GetColumnName()) == off))) {
        *out_proven_unique = true;
      }
      cur = d.Child();
      continue;
    }
    if (k == PlanKind::kSortDistinct) {
      if (cur->GetSchema().ColumnCount() == 1 &&
          ResolveResidualCol(cur->GetSchema(), cur_col) == 0) {
        *out_proven_unique = true;
      }
      cur = static_cast<const SortDistinctPlan&>(*cur).Child();
      continue;
    }
    if (k == PlanKind::kProjection) {
      const auto& proj = static_cast<const ProjectionPlan&>(*cur);
      const int off = ResolveResidualCol(cur->GetSchema(), cur_col);
      if (off < 0 || ToSz(off) >= proj.Columns().size()) {
        return;
      }
      const Expr& e = proj.Columns()[ToSz(off)].expression;
      if (!e || e->Type() != TT::kColumnValue) {
        return;
      }
      cur_col = e->AsColumnValue().GetColumnName();
      cur = proj.GetSource();
      continue;
    }
    if (k == PlanKind::kRelationRename) {
      const auto& ren = static_cast<const RelationRenamePlan&>(*cur);
      const Plan& src = ren.GetSource();
      const int off = ResolveResidualCol(cur->GetSchema(), cur_col);
      if (!src || off < 0 || ToSz(off) >= src->GetSchema().ColumnCount()) {
        return;
      }
      cur_col = src->GetSchema().GetColumn(ToSz(off)).Name();
      cur = src;
      continue;
    }
    if (IsBaseScanKind(k)) {
      const Schema& phys = sh.base_table->GetSchema();
      const int slot = ResolveResidualCol(phys, cur_col);
      if (slot < 0) {
        return;
      }
      const auto s = ToSlot(slot);
      if (phys.GetColumn(ToSz(slot)).GetConstraint().IsUnique()) {
        *out_proven_unique = true;
      } else {
        for (size_t i = 0; i < sh.base_table->IndexCount(); ++i) {
          const Index& idx = sh.base_table->GetIndex(i);
          if (idx.IsUnique() && idx.sc_.key_.size() == 1 &&
              idx.sc_.key_.front() == s) {
            *out_proven_unique = true;
            break;
          }
        }
      }
      if (sh.layout_fresh && sh.base_stats != nullptr &&
          ToSz(slot) < sh.base_stats->Columns() &&
          sh.base_stats->Column(ToSz(slot)).IsMeasured()) {
        *out_base_col = &sh.base_stats->Column(ToSz(slot));
        if (out_base_slot != nullptr) {
          *out_base_slot = static_cast<uint16_t>(slot);
        }
      }
      return;
    }
    cur = UnwrapUnaryChild(cur);
  }
}

double SoundLinfUpper(const ColumnStats& base_col, double base_l1,
                      const LpShape& sh, bool proven_unique) {
  if (!sh.unexpanded || !sh.layout_fresh || base_l1 <= 0.0) {
    return 0.0;
  }
  double best = proven_unique ? std::min(1.0, base_l1) : 0.0;
  if (base_col.NormsExactUpper() || base_col.LinfExactUpper()) {
    if (const double linf = base_col.DegreeLinfNorm();
        std::isfinite(linf) && linf > 0.0) {
      const double clamped = std::min(linf, base_l1);
      best = best > 0.0 ? std::min(best, clamped) : clamped;
    }
  }
  return best;
}

double SoundL2Upper(const ColumnStats& base_col, double base_l1,
                    const LpShape& sh, bool proven_unique) {
  if (!sh.unexpanded || !sh.layout_fresh || base_l1 <= 0.0) {
    return 0.0;
  }
  double best = proven_unique ? std::sqrt(base_l1) : 0.0;
  if (base_col.NormsExactUpper()) {
    if (const double l2 = base_col.DegreeL2Norm();
        std::isfinite(l2) && l2 > 0.0) {
      const double clamped = std::min(l2, base_l1);
      best = best > 0.0 ? std::min(best, clamped) : clamped;
    }
  }
  if (base_col.NormsExactUpper() || base_col.LinfExactUpper()) {
    if (const double linf = base_col.DegreeLinfNorm();
        std::isfinite(linf) && linf > 0.0 && linf <= 1.0 + 1e-9) {
      const double unit_l2 = std::sqrt(base_l1);
      best = best > 0.0 ? std::min(best, unit_l2) : unit_l2;
    }
  }
  return best;
}

double SoundL4Upper(const ColumnStats& base_col, double base_l1,
                    const LpShape& sh, bool proven_unique) {
  if (!sh.unexpanded || !sh.layout_fresh || base_l1 <= 0.0) {
    return 0.0;
  }
  double best = proven_unique ? std::sqrt(std::sqrt(base_l1)) : 0.0;
  if (best > 0.0) {
    const auto b_ld = static_cast<long double>(best);
    if ((b_ld * b_ld) * (b_ld * b_ld) < static_cast<long double>(base_l1)) {
      best = std::nextafter(best, std::numeric_limits<double>::infinity());
    }
  }
  if (base_col.NormsExactUpper()) {
    if (const double l4 = base_col.DegreeL4Norm();
        std::isfinite(l4) && l4 > 0.0) {
      const double clamped = std::min(l4, base_l1);
      best = best > 0.0 ? std::min(best, clamped) : clamped;
    }
  }
  return best;
}

// Tightens non-null-key sound L_p norms (l1, l2, l4, linf) using Stats v9
// TLSTEXT9 ConditionalLpNorms entries whose `exact_flags != 0` and whose
// conditioning predicate is implied by `filter_conjs` (equality or IS NULL),
// relaxed via Minkowski delta for bounded unanalyzed mutations.
// Caller MUST guarantee `bst` is unsampled and measured and the join key is
// non-null-safe (`=`).
void TightenNormsFromConditionalLp(const Table& tbl, const TS& bst,
                                   uint16_t key_slot,
                                   const std::vector<Expr>& filter_conjs,
                                   double* l1, double* l2, double* l4,
                                   double* linf, bool* norms_exact,
                                   bool* linf_exact) {
  if (filter_conjs.empty() || bst.ExtendedStats() == nullptr ||
      bst.ExtendedStats()->empty() || bst.IsSampled() ||
      bst.LayoutGeneration() == 0) {
    return;
  }
  const std::optional<uint64_t> delta_opt =
      tbl.UnanalyzedMutationUpperBound(bst.LayoutGeneration());
  if (!delta_opt.has_value()) {
    return;
  }
  const double delta_rows = static_cast<double>(*delta_opt);
  const Schema& phys = tbl.GetSchema();
  auto min_pos = [](double* dst, double v) {
    if (!std::isfinite(v) || v < 0.0) {
      return;
    }
    if (*dst <= 0.0 || v < *dst) {
      *dst = v;
    }
  };
  auto apply_bucket = [&](const ConditionalLpBucket& b) {
    if (b.exact_flags == 0 || !std::isfinite(b.l1) || b.l1 < 0.0) {
      return;
    }
    const stats::JoinKeyNorms raw{
        .l1 = b.l1,
        .l2 = b.l2,
        .linf = b.linf,
        .exact_upper = (b.exact_flags & 0x01U) != 0,
        .l4 = b.l4,
        .linf_exact_upper = (b.exact_flags & 0x03U) != 0,
    };
    const stats::JoinKeyNorms relaxed =
        stats::RelaxJoinKeyNormsForDelta(raw, delta_rows);
    if ((!relaxed.exact_upper && !relaxed.linf_exact_upper) ||
        !std::isfinite(relaxed.l1) || relaxed.l1 < 0.0) {
      return;
    }
    if (relaxed.l1 == 0.0) {
      *l1 = 0.0;
      *l2 = 0.0;
      *l4 = 0.0;
      *linf = 0.0;
      *norms_exact = true;
      *linf_exact = true;
      return;
    }
    if (relaxed.l1 < *l1) {
      *l1 = relaxed.l1;
      if (*l2 > *l1) *l2 = *l1;
      if (*l4 > *l1) *l4 = *l1;
      if (*linf > *l1) *linf = *l1;
    }
    if (relaxed.exact_upper) {
      min_pos(l2, relaxed.l2);
      min_pos(l4, relaxed.l4);
      min_pos(linf, relaxed.linf);
      *norms_exact = true;
      *linf_exact = true;
    } else if (relaxed.linf_exact_upper) {
      min_pos(linf, relaxed.linf);
      *linf_exact = true;
    }
  };
  for (const ExtendedStatEntry& entry : *bst.ExtendedStats()) {
    if (entry.is_sampled || entry.cols.size() != 1 ||
        entry.cols[0] != key_slot) {
      continue;
    }
    const auto* lp = std::get_if<ConditionalLpNorms>(&entry.payload);
    if (lp == nullptr || lp->cond_col == kUnconditionalLpCondCol ||
        lp->cond_col >= phys.ColumnCount() || lp->buckets.empty()) {
      continue;
    }
    const Column& ccol = phys.GetColumn(lp->cond_col);
    const Collation coll = CollationOf(ccol.GetCollation());
    const ConditionalLpBucket* residual = nullptr;
    const ConditionalLpBucket* null_b = nullptr;
    bool has_range_or_trunc_eq = false;
    for (const ConditionalLpBucket& b : lp->buckets) {
      if (b.cond_kind == 1 ||
          (b.cond_kind == 0 && (b.bucket_flags & 0x04U) != 0)) {
        has_range_or_trunc_eq = true;
      } else if (b.cond_kind == 2 && b.exact_flags != 0) {
        residual = &b;
      } else if (b.cond_kind == 3 && b.exact_flags != 0) {
        null_b = &b;
      }
    }
    // Fail closed: skip residual fallback whenever range or truncated equality
    // buckets are present, since an unmatched literal may belong to them.
    if (has_range_or_trunc_eq) {
      residual = nullptr;
    }
    for (const Expr& conj : filter_conjs) {
      if (!conj) {
        continue;
      }
      if (conj->Type() == TT::kUnaryExp) {
        const auto& u = conj->AsUnaryExpression();
        if (u.Op() == UnaryOperation::kIsNull && u.Child() &&
            u.Child()->Type() == TT::kColumnValue && null_b != nullptr) {
          const int off = ResolveResidualCol(
              phys, u.Child()->AsColumnValue().GetColumnName());
          if (off == static_cast<int>(lp->cond_col)) {
            apply_bucket(*null_b);
          }
        }
        continue;
      }
      if (conj->Type() != TT::kBinaryExp) {
        continue;
      }
      const auto& bin = conj->AsBinaryExpression();
      if (bin.Op() != BO::kEquals) {
        continue;
      }
      const Expr* col_e = nullptr;
      const Expr* lit_e = nullptr;
      if (bin.Left() && bin.Right() && bin.Left()->Type() == TT::kColumnValue &&
          bin.Right()->Type() == TT::kConstantValue &&
          !ContainsParameterSlot(bin.Right())) {
        col_e = &bin.Left();
        lit_e = &bin.Right();
      } else if (bin.Left() && bin.Right() &&
                 bin.Right()->Type() == TT::kColumnValue &&
                 bin.Left()->Type() == TT::kConstantValue &&
                 !ContainsParameterSlot(bin.Left())) {
        col_e = &bin.Right();
        lit_e = &bin.Left();
      } else {
        continue;
      }
      const int off =
          ResolveResidualCol(phys, (*col_e)->AsColumnValue().GetColumnName());
      if (off != static_cast<int>(lp->cond_col)) {
        continue;
      }
      const Value& lv = (*lit_e)->AsConstantValue().GetValue();
      if (lv.IsNull() || lv.type != ccol.Type() ||
          (lv.type == VT::kDouble && std::isnan(lv.value.double_value)) ||
          (lv.type == VT::kInt64 && lv.IsUnsigned() != ccol.IsUnsigned())) {
        continue;
      }
      const ConditionalLpBucket* matched = nullptr;
      for (const ConditionalLpBucket& b : lp->buckets) {
        if (b.cond_kind == 0 && b.exact_flags != 0 &&
            (b.bucket_flags & 0x04U) == 0 &&
            CompareUnderCollation(b.val_lo, lv, coll) == 0) {
          matched = &b;
          break;
        }
      }
      if (matched != nullptr) {
        apply_bucket(*matched);
      } else if (residual != nullptr) {
        apply_bucket(*residual);
      }
    }
  }
}

bool LookupCompositeLpNorms(const Table& tbl, const TS& bst,
                            const std::vector<uint16_t>& sorted_slots,
                            stats::JoinKeyNorms* out) {
  if (sorted_slots.size() < 2 || bst.IsSampled() ||
      bst.LayoutGeneration() == 0) {
    return false;
  }
  const std::optional<uint64_t> delta_opt =
      tbl.UnanalyzedMutationUpperBound(bst.LayoutGeneration());
  if (!delta_opt.has_value()) {
    return false;
  }
  const double delta_rows = static_cast<double>(*delta_opt);
  const Schema& phys = tbl.GetSchema();
  bool found = false;
  stats::JoinKeyNorms best;
  best.l1 = ToD(bst.Rows());
  for (const uint16_t s : sorted_slots) {
    if (s < bst.Columns() && bst.Column(s).IsMeasured()) {
      best.l1 = std::min(best.l1, ToD(bst.Column(s).NonNullCount()));
    }
  }
  if (bst.ExtendedStats() != nullptr) {
    for (const ExtendedStatEntry& entry : *bst.ExtendedStats()) {
      if (entry.is_sampled || entry.cols != sorted_slots) {
        continue;
      }
      const auto* lp = std::get_if<ConditionalLpNorms>(&entry.payload);
      if (lp == nullptr || lp->cond_col != kUnconditionalLpCondCol ||
          lp->buckets.size() != 1 || lp->buckets[0].cond_kind != 4 ||
          lp->buckets[0].exact_flags == 0) {
        continue;
      }
      const ConditionalLpBucket& b = lp->buckets[0];
      best.l1 = std::min(best.l1, b.l1);
      if ((b.exact_flags & 0x01U) != 0) {
        best.l2 = best.l2 > 0.0 ? std::min(best.l2, b.l2) : b.l2;
        best.l4 = best.l4 > 0.0 ? std::min(best.l4, b.l4) : b.l4;
        best.linf = best.linf > 0.0 ? std::min(best.linf, b.linf) : b.linf;
        best.exact_upper = true;
        best.linf_exact_upper = true;
        found = true;
      } else if ((b.exact_flags & 0x02U) != 0) {
        best.linf = best.linf > 0.0 ? std::min(best.linf, b.linf) : b.linf;
        best.linf_exact_upper = true;
        found = true;
      }
    }
  }
  // Enforced unique composite index (without DOUBLE NaN duplicates) gives
  // linf == 1 on all-non-null key tuples.
  bool any_double = false;
  for (const uint16_t s : sorted_slots) {
    if (s < phys.ColumnCount() && phys.GetColumn(s).Type() == VT::kDouble) {
      any_double = true;
    }
  }
  if (!any_double) {
    for (size_t i = 0; i < tbl.IndexCount(); ++i) {
      const Index& idx = tbl.GetIndex(i);
      if (!idx.IsUnique() || idx.sc_.key_.size() < 2 ||
          idx.sc_.key_.size() > sorted_slots.size()) {
        continue;
      }
      const bool covered = rg::all_of(idx.sc_.key_, [&](slot_t ks) {
        return rg::binary_search(sorted_slots, static_cast<uint16_t>(ks));
      });
      if (covered) {
        best.linf = best.l1 > 0.0 ? 1.0 : 0.0;
        const double u_l2 = std::sqrt(best.l1);
        const double u_l4 = std::sqrt(u_l2);
        best.l2 = best.l2 > 0.0 ? std::min(best.l2, u_l2) : u_l2;
        best.l4 = best.l4 > 0.0 ? std::min(best.l4, u_l4) : u_l4;
        best.exact_upper = true;
        best.linf_exact_upper = true;
        found = true;
        break;
      }
    }
  }
  if (found) {
    const stats::JoinKeyNorms relaxed =
        stats::RelaxJoinKeyNormsForDelta(best, delta_rows);
    if (!relaxed.exact_upper && !relaxed.linf_exact_upper) {
      return false;
    }
    *out = relaxed;
  }
  return found;
}

bool EnvFlagEnabled(const char* name) noexcept {
  return platform::EnvTruthy(name);
}

bool SameSideEc(const BP& side, const CN& a, const CN& b, const Memo* memo) {
  const Schema& sc = side.plan->GetSchema();
  const int oa = sc.Offset(a);
  const int ob = sc.Offset(b);
  if (oa >= 0 && oa == ob) {
    return true;
  }
  if (memo != nullptr && side.group != c::kInvalidGroup &&
      side.group < memo->GroupCount()) {
    return memo->Get(side.group)
        .logical_properties.AreEqual(a.ToString(), b.ToString());
  }
  return a == b;
}

// Classifies which join side(s) `expr` touches, matching qualified names
// strictly first so `a.x = 5` is not misclassified as cross-table when the
// right side also has a column named `x`.
bool ClassifyJoinExprSides(const BP& left, const BP& right, const Expr& expr,
                           bool* touches_left, bool* touches_right) {
  *touches_left = false;
  *touches_right = false;
  for (const CN& col : expr->TouchedColumns()) {
    int lo = left.plan->GetSchema().Offset(col);
    int ro = right.plan->GetSchema().Offset(col);
    if (lo < 0 && ro < 0 && !col.schema.empty()) {
      lo = left.plan->GetSchema().Offset(CN("", col.name));
      ro = right.plan->GetSchema().Offset(CN("", col.name));
    }
    if (lo < 0 && ro < 0) {
      return false;
    }
    *touches_left = *touches_left || lo >= 0;
    *touches_right = *touches_right || ro >= 0;
  }
  return true;
}

struct AffineColRef {
  bool is_left{false};
  int col_off{-1};
  VT type{VT::kNull};
  bool is_unsigned{false};
  long double offset{0.0L};
};

int AffineTypeFamily(VT t) noexcept {
  switch (t) {
    case VT::kInt64:
    case VT::kDouble:
    case VT::kNumeric:
      return 1;
    case VT::kDate:
      return 2;
    case VT::kTime:
      return 3;
    case VT::kTimestamp:
      return 4;
    case VT::kDatetime:
      return 5;
    default:
      return 0;
  }
}

std::optional<long double> ScalarToLongDouble(const Value& v, VT expected_t) {
  if (v.IsNull()) {
    return std::nullopt;
  }
  long double out = 0.0L;
  switch (v.type) {
    case VT::kInt64:
      out = v.IsUnsigned() ? static_cast<long double>(
                                 static_cast<uint64_t>(v.value.int_value))
                           : static_cast<long double>(v.value.int_value);
      break;
    case VT::kDouble:
      out = static_cast<long double>(v.value.double_value);
      break;
    case VT::kNumeric:
      out = static_cast<long double>(v.AsNumeric().ToDouble());
      break;
    case VT::kDate:
      if (expected_t != VT::kDate) {
        return std::nullopt;
      }
      out = static_cast<long double>(v.AsDateDays());
      break;
    case VT::kTime:
      if (expected_t != VT::kTime) {
        return std::nullopt;
      }
      out = static_cast<long double>(v.AsTimeNanos());
      break;
    case VT::kTimestamp: {
      if (expected_t != VT::kTimestamp) {
        return std::nullopt;
      }
      const TimestampValue tv = v.AsTimestamp();
      out = (static_cast<long double>(tv.seconds) * 1e9L) +
            static_cast<long double>(tv.nanos);
      break;
    }
    case VT::kDatetime: {
      if (expected_t != VT::kDatetime) {
        return std::nullopt;
      }
      const TimestampValue tv = v.AsDatetime();
      out = (static_cast<long double>(tv.seconds) * 1e9L) +
            static_cast<long double>(tv.nanos);
      break;
    }
    default:
      return std::nullopt;
  }
  return std::isfinite(out) ? std::optional<long double>(out) : std::nullopt;
}

std::optional<long double> AffineOffsetToLongDouble(const Value& v, VT col_t) {
  if (v.IsNull()) {
    return std::nullopt;
  }
  const int fam = AffineTypeFamily(col_t);
  if (fam == 1) {
    if (v.type == VT::kInt64 || v.type == VT::kDouble ||
        v.type == VT::kNumeric) {
      return ScalarToLongDouble(v, v.type);
    }
    return std::nullopt;
  }
  if (fam == 2) {
    if (v.type == VT::kInt64) {
      return ScalarToLongDouble(v, VT::kInt64);
    }
    if (v.type == VT::kInterval) {
      const IntervalValue& iv = v.AsInterval();
      return (static_cast<long double>(iv.months) * 30.4375L) +
             static_cast<long double>(iv.days) +
             (static_cast<long double>(iv.nanos) / 86400e9L);
    }
    return std::nullopt;
  }
  if (fam == 3 || fam == 4 || fam == 5) {
    if (v.type == VT::kInterval) {
      const IntervalValue& iv = v.AsInterval();
      return (((static_cast<long double>(iv.months) * 30.4375L) +
               static_cast<long double>(iv.days)) *
              86400e9L) +
             static_cast<long double>(iv.nanos);
    }
    return std::nullopt;
  }
  return std::nullopt;
}

std::optional<AffineColRef> ParseAffineCol(const Expr& e, const Schema& lsc,
                                           const Schema& rsc) {
  if (!e || ContainsParameterSlot(e)) {
    return std::nullopt;
  }
  const auto resolve_col = [&](const Expr& ce) -> std::optional<AffineColRef> {
    if (!ce || ce->Type() != TT::kColumnValue) {
      return std::nullopt;
    }
    const CN& cn = ce->AsColumnValue().GetColumnName();
    const int lo = lsc.Offset(cn);
    const int ro = rsc.Offset(cn);
    if ((lo >= 0) == (ro >= 0)) {
      return std::nullopt;
    }
    const bool is_left = lo >= 0;
    const int off = is_left ? lo : ro;
    const Column& col = (is_left ? lsc : rsc).GetColumn(ToSz(off));
    if (AffineTypeFamily(col.Type()) == 0) {
      return std::nullopt;
    }
    return AffineColRef{.is_left = is_left,
                        .col_off = off,
                        .type = col.Type(),
                        .is_unsigned = col.IsUnsigned(),
                        .offset = 0.0L};
  };
  if (auto r = resolve_col(e)) {
    return r;
  }
  if (e->Type() != TT::kBinaryExp) {
    return std::nullopt;
  }
  const auto& b = e->AsBinaryExpression();
  if (b.Op() != BO::kAdd && b.Op() != BO::kSubtract) {
    return std::nullopt;
  }
  if (b.Left() && b.Right() && b.Right()->Type() == TT::kConstantValue) {
    auto r = resolve_col(b.Left());
    if (!r) {
      return std::nullopt;
    }
    const auto c = AffineOffsetToLongDouble(
        b.Right()->AsConstantValue().GetValue(), r->type);
    if (!c) {
      return std::nullopt;
    }
    r->offset = (b.Op() == BO::kAdd) ? *c : -*c;
    return r;
  }
  if (b.Op() == BO::kAdd && b.Left() && b.Right() &&
      b.Left()->Type() == TT::kConstantValue) {
    auto r = resolve_col(b.Right());
    if (!r) {
      return std::nullopt;
    }
    const auto c = AffineOffsetToLongDouble(
        b.Left()->AsConstantValue().GetValue(), r->type);
    if (!c) {
      return std::nullopt;
    }
    r->offset = *c;
    return r;
  }
  return std::nullopt;
}

struct DistSeg {
  long double lo{0.0L};
  long double hi{0.0L};
  double mass{0.0};
  bool point{false};
};

std::vector<DistSeg> BuildDistSegs(const ColumnStats& cs, bool discrete,
                                   double* total_mass_out) {
  std::vector<DistSeg> pts;
  std::vector<DistSeg> ranges;
  const double ds = cs.DistScale();
  const VT vt = cs.Type();
  double total = 0.0;
  for (const ValueFrequency& vf : cs.MostCommonValues()) {
    if (vf.count == 0) {
      continue;
    }
    const auto x = ScalarToLongDouble(vf.value, vt);
    const double m = ToD(vf.count) * ds;
    if (x && m > 0.0 && std::isfinite(m)) {
      pts.push_back(DistSeg{*x, *x, m, true});
      total += m;
    }
  }
  const auto& hist = cs.Histogram();
  for (size_t bi = 0; bi < hist.size(); ++bi) {
    const HistogramBucket& b = hist[bi];
    if (b.count == 0) {
      continue;
    }
    const auto lo = ScalarToLongDouble(b.lower, vt);
    const auto hi = ScalarToLongDouble(b.upper, vt);
    if (!lo || !hi || *lo > *hi) {
      continue;
    }
    const size_t rep = std::min(b.repeat_count, b.count);
    const size_t interior = b.count - rep;
    if (rep > 0) {
      const double m = ToD(rep) * ds;
      if (m > 0.0 && std::isfinite(m)) {
        pts.push_back(DistSeg{*hi, *hi, m, true});
        total += m;
      }
    }
    if (interior > 0) {
      const double m = ToD(interior) * ds;
      if (m > 0.0 && std::isfinite(m)) {
        long double rlo = *lo;
        long double rhi = *hi;
        if (discrete) {
          if (bi > 0 && rlo + 1.0L <= rhi) {
            rlo += 1.0L;
          }
          if (rep > 0 && rhi - 1.0L >= rlo) {
            rhi -= 1.0L;
          }
        }
        ranges.push_back(DistSeg{rlo, rhi, m, rlo >= rhi});
        total += m;
      }
    }
  }
  const double nn_d = ToD(cs.NonNullCount());
  if ((pts.empty() && ranges.empty()) || (hist.empty() && total < nn_d)) {
    std::optional<long double> min_v;
    std::optional<long double> max_v;
    for (const auto* list : {&cs.LowestValues(), &cs.HighestValues()}) {
      for (const ValueFrequency& vf : *list) {
        if (const auto x = ScalarToLongDouble(vf.value, vt)) {
          min_v = min_v ? std::min(*min_v, *x) : *x;
          max_v = max_v ? std::max(*max_v, *x) : *x;
        }
      }
    }
    const double rem = (pts.empty() && ranges.empty()) ? nn_d : (nn_d - total);
    if (min_v && max_v && *min_v <= *max_v && rem > 0.0 && std::isfinite(rem)) {
      ranges.push_back(DistSeg{*min_v, *max_v, rem, *min_v >= *max_v});
      total += rem;
    }
  }
  constexpr size_t kMaxSegs = 64;
  constexpr size_t kKeepPts = 16;
  std::vector<DistSeg> out;
  if (pts.size() + ranges.size() <= kMaxSegs) {
    out.reserve(pts.size() + ranges.size());
    out.insert(out.end(), pts.begin(), pts.end());
    out.insert(out.end(), ranges.begin(), ranges.end());
  } else {
    rg::stable_sort(pts, [](const DistSeg& a, const DistSeg& b) {
      return a.mass > b.mass;
    });
    const size_t keep = std::min(kKeepPts, pts.size());
    out.reserve(kMaxSegs);
    for (size_t i = 0; i < keep; ++i) {
      out.push_back(pts[i]);
    }
    for (size_t i = keep; i < pts.size(); ++i) {
      ranges.push_back(pts[i]);
    }
    rg::sort(ranges, [](const DistSeg& a, const DistSeg& b) {
      return a.lo != b.lo ? a.lo < b.lo : a.hi < b.hi;
    });
    const size_t budget = kMaxSegs - keep;
    const size_t n = ranges.size();
    for (size_t g = 0; g < budget && g < n; ++g) {
      const size_t s0 = (g * n) / budget;
      const size_t s1 = ((g + 1) * n) / budget;
      if (s0 >= s1) {
        continue;
      }
      DistSeg merged = ranges[s0];
      for (size_t i = s0 + 1; i < s1; ++i) {
        merged.lo = std::min(merged.lo, ranges[i].lo);
        merged.hi = std::max(merged.hi, ranges[i].hi);
        merged.mass += ranges[i].mass;
      }
      merged.point = merged.lo >= merged.hi;
      out.push_back(merged);
    }
  }
  *total_mass_out = total;
  return out;
}

// Exact, cancellation-free P(d_lo <= X - Y <= d_hi) for independent uniform
// (or point-mass) segments A and B via the 3-piece non-negative trapezoid
// convolution of S = (X - a0) + (b1 - Y).
double SegPairBandProb(const DistSeg& a, const DistSeg& b, bool discrete,
                       bool has_lo, long double d_lo, bool lo_inc, bool has_hi,
                       long double d_hi, bool hi_inc) noexcept {
  if (discrete) {
    const long double a0 = std::nearbyint(a.lo);
    const long double a1 = std::max(a0, std::nearbyint(a.hi));
    const long double b0 = std::nearbyint(b.lo);
    const long double b1 = std::max(b0, std::nearbyint(b.hi));
    const long double wa = (a1 - a0) + 1.0L;
    const long double wb = (b1 - b0) + 1.0L;
    const long double s_max = wa + wb - 2.0L;
    long double s_lo = 0.0L;
    long double s_hi = s_max;
    if (has_lo) {
      const long double ilo =
          lo_inc ? std::ceil(d_lo) : (std::floor(d_lo) + 1.0L);
      s_lo = std::max(s_lo, ilo - a0 + b1);
    }
    if (has_hi) {
      const long double ihi =
          hi_inc ? std::floor(d_hi) : (std::ceil(d_hi) - 1.0L);
      s_hi = std::min(s_hi, ihi - a0 + b1);
    }
    if (s_lo > s_hi) {
      return 0.0;
    }
    const long double m = std::min(wa, wb);
    const long double big = std::max(wa, wb);
    long double count = 0.0L;
    // Piece 1: [0, m - 1], f(s) = s + 1.
    if (const long double u = std::max(s_lo, 0.0L),
        v = std::min(s_hi, m - 1.0L);
        u <= v) {
      count += ((v - u) + 1.0L) * ((u + 1.0L) + (v + 1.0L)) * 0.5L;
    }
    // Piece 2: [m, big - 1], f(s) = m.
    if (const long double u = std::max(s_lo, m), v = std::min(s_hi, big - 1.0L);
        u <= v) {
      count += ((v - u) + 1.0L) * m;
    }
    // Piece 3: [big, m + big - 2], f(s) = (m + big - 1) - s.
    if (const long double u = std::max(s_lo, big), v = std::min(s_hi, s_max);
        u <= v) {
      const long double top = m + big - 1.0L;
      count += ((v - u) + 1.0L) * ((top - u) + (top - v)) * 0.5L;
    }
    const long double prob = count / (wa * wb);
    return std::isfinite(prob) ? std::clamp(static_cast<double>(prob), 0.0, 1.0)
                               : 0.0;
  }

  const long double wa = a.point ? 0.0L : std::max(0.0L, a.hi - a.lo);
  const long double wb = b.point ? 0.0L : std::max(0.0L, b.hi - b.lo);
  if (wa <= 0.0L && wb <= 0.0L) {
    const long double d = a.lo - b.lo;
    const bool ok_l = !has_lo || (lo_inc ? d >= d_lo : d > d_lo);
    const bool ok_u = !has_hi || (hi_inc ? d <= d_hi : d < d_hi);
    return (ok_l && ok_u) ? 1.0 : 0.0;
  }
  if (wa <= 0.0L) {
    const long double y_lo = has_hi ? std::max(b.lo, a.lo - d_hi) : b.lo;
    const long double y_hi = has_lo ? std::min(b.hi, a.lo - d_lo) : b.hi;
    return y_hi > y_lo
               ? std::clamp(static_cast<double>((y_hi - y_lo) / wb), 0.0, 1.0)
               : 0.0;
  }
  if (wb <= 0.0L) {
    const long double x_lo = has_lo ? std::max(a.lo, b.lo + d_lo) : a.lo;
    const long double x_hi = has_hi ? std::min(a.hi, b.lo + d_hi) : a.hi;
    return x_hi > x_lo
               ? std::clamp(static_cast<double>((x_hi - x_lo) / wa), 0.0, 1.0)
               : 0.0;
  }
  const long double s_max = wa + wb;
  const long double s_lo = has_lo ? std::max(0.0L, d_lo - a.lo + b.hi) : 0.0L;
  const long double s_hi = has_hi ? std::min(s_max, d_hi - a.lo + b.hi) : s_max;
  if (s_lo >= s_hi) {
    return 0.0;
  }
  const long double m = std::min(wa, wb);
  const long double big = std::max(wa, wb);
  long double area = 0.0L;
  if (const long double u = std::max(s_lo, 0.0L), v = std::min(s_hi, m);
      u < v) {
    area += 0.5L * (v - u) * (u + v);
  }
  if (const long double u = std::max(s_lo, m), v = std::min(s_hi, big); u < v) {
    area += m * (v - u);
  }
  if (const long double u = std::max(s_lo, big), v = std::min(s_hi, s_max);
      u < v) {
    area += 0.5L * (v - u) * ((s_max - u) + (s_max - v));
  }
  const long double prob = area / (wa * wb);
  return std::isfinite(prob) ? std::clamp(static_cast<double>(prob), 0.0, 1.0)
                             : 0.0;
}

std::optional<double> EstimateAffineBandSelectivity(
    const ColumnStats& lcs, const ColumnStats& rcs, bool discrete, bool has_lo,
    long double d_lo, bool lo_inc, bool has_hi, long double d_hi, bool hi_inc) {
  if (lcs.Unmeasured() || rcs.Unmeasured()) {
    return std::nullopt;
  }
  const double lt = ToD(lcs.NonNullCount()) + ToD(lcs.NullCount());
  const double rt = ToD(rcs.NonNullCount()) + ToD(rcs.NullCount());
  if (lt <= 0.0 || rt <= 0.0) {
    return 0.0;
  }
  if (lcs.NonNullCount() == 0 || rcs.NonNullCount() == 0) {
    return 0.0;
  }
  if (has_lo && has_hi &&
      (d_lo > d_hi || (d_lo == d_hi && (!lo_inc || !hi_inc)))) {
    return 0.0;
  }
  double l_mass = 0.0;
  double r_mass = 0.0;
  const auto l_segs = BuildDistSegs(lcs, discrete, &l_mass);
  const auto r_segs = BuildDistSegs(rcs, discrete, &r_mass);
  if (l_segs.empty() || r_segs.empty() || !(l_mass > 0.0) || !(r_mass > 0.0)) {
    return std::nullopt;
  }
  double matched = 0.0;
  for (const DistSeg& a : l_segs) {
    for (const DistSeg& b : r_segs) {
      const double p = SegPairBandProb(a, b, discrete, has_lo, d_lo, lo_inc,
                                       has_hi, d_hi, hi_inc);
      if (p > 0.0) {
        matched += a.mass * b.mass * p;
      }
    }
  }
  const double nn_frac =
      (ToD(lcs.NonNullCount()) / lt) * (ToD(rcs.NonNullCount()) / rt);
  const double cond = matched / (l_mass * r_mass);
  return std::isfinite(cond)
             ? std::optional<double>(std::clamp(cond * nn_frac, 0.0, 1.0))
             : std::nullopt;
}

std::optional<double> TryEstimateStringCrossIneq(const ColumnStats& lcs,
                                                 const ColumnStats& rcs,
                                                 BO op_l_vs_r) {
  if (lcs.Unmeasured() || rcs.Unmeasured() || lcs.Type() != rcs.Type() ||
      (lcs.Type() != VT::kVarChar && lcs.Type() != VT::kBytes) ||
      lcs.CollationId() != rcs.CollationId() || lcs.HasTruncatedValues() ||
      rcs.HasTruncatedValues()) {
    return std::nullopt;
  }
  const double lt = ToD(lcs.NonNullCount()) + ToD(lcs.NullCount());
  const double rt = ToD(rcs.NonNullCount()) + ToD(rcs.NullCount());
  if (lt <= 0.0 || rt <= 0.0 || lcs.NonNullCount() == 0 ||
      rcs.NonNullCount() == 0) {
    return 0.0;
  }
  const double nn_frac =
      (ToD(lcs.NonNullCount()) / lt) * (ToD(rcs.NonNullCount()) / rt);
  const Collation coll = CollationOf(lcs.CollationId());
  const bool l_lt =
      op_l_vs_r == BO::kLessThan || op_l_vs_r == BO::kLessThanEquals;
  const bool inc =
      op_l_vs_r == BO::kLessThanEquals || op_l_vs_r == BO::kGreaterThanEquals;
  if (!lcs.LowestValues().empty() && !lcs.HighestValues().empty() &&
      !rcs.LowestValues().empty() && !rcs.HighestValues().empty()) {
    const Value& l_lo = lcs.LowestValues().front().value;
    const Value& l_hi = lcs.HighestValues().back().value;
    const Value& r_lo = rcs.LowestValues().front().value;
    const Value& r_hi = rcs.HighestValues().back().value;
    if (l_lt) {
      const int c_all = CompareUnderCollation(l_hi, r_lo, coll);
      if (inc ? c_all <= 0 : c_all < 0) {
        return nn_frac;
      }
      const int c_none = CompareUnderCollation(l_lo, r_hi, coll);
      if (inc ? c_none > 0 : c_none >= 0) {
        return 0.0;
      }
    } else {
      const int c_all = CompareUnderCollation(l_lo, r_hi, coll);
      if (inc ? c_all >= 0 : c_all > 0) {
        return nn_frac;
      }
      const int c_none = CompareUnderCollation(l_hi, r_lo, coll);
      if (inc ? c_none < 0 : c_none <= 0) {
        return 0.0;
      }
    }
  }
  if ((lcs.Histogram().empty() && lcs.MostCommonValues().empty()) ||
      (rcs.Histogram().empty() && rcs.MostCommonValues().empty())) {
    return std::nullopt;
  }
  const auto r_match = [&](const Value& lv) -> double {
    // l < r <=> r > l; l > r <=> r < l.
    return l_lt ? rcs.EstimateRange(lv, inc, std::nullopt, false)
                : rcs.EstimateRange(std::nullopt, false, lv, inc);
  };
  const double lds = lcs.DistScale();
  double l_mass = 0.0;
  double matched = 0.0;
  for (const ValueFrequency& vf : lcs.MostCommonValues()) {
    if (vf.count == 0 || vf.truncated) {
      continue;
    }
    const double m = ToD(vf.count) * lds;
    l_mass += m;
    matched += m * r_match(vf.value);
  }
  const auto& lh = lcs.Histogram();
  const size_t step = lh.size() > 64 ? (lh.size() + 63) / 64 : 1;
  for (size_t i = 0; i < lh.size(); i += step) {
    double m = 0.0;
    const size_t end = std::min(lh.size(), i + step);
    for (size_t j = i; j < end; ++j) {
      m += ToD(lh[j].count) * lds;
    }
    if (m <= 0.0) {
      continue;
    }
    l_mass += m;
    matched += m * 0.5 * (r_match(lh[i].lower) + r_match(lh[end - 1].upper));
  }
  if (!(l_mass > 0.0)) {
    return std::nullopt;
  }
  return std::clamp((matched / (l_mass * ToD(rcs.NonNullCount()))) * nn_frac,
                    0.0, 1.0);
}

struct AffineCrossBound {
  int l_off{-1};
  int r_off{-1};
  bool discrete{false};
  bool is_lower{false};
  bool inclusive{false};
  long double delta{0.0L};
};

std::optional<AffineCrossBound> ParseAffineCrossIneq(const BinaryExpression& b,
                                                     const Schema& lsc,
                                                     const Schema& rsc) {
  const BO op = b.Op();
  if (op != BO::kLessThan && op != BO::kLessThanEquals &&
      op != BO::kGreaterThan && op != BO::kGreaterThanEquals) {
    return std::nullopt;
  }
  const auto a = ParseAffineCol(b.Left(), lsc, rsc);
  const auto c = ParseAffineCol(b.Right(), lsc, rsc);
  if (!a || !c || a->is_left == c->is_left ||
      AffineTypeFamily(a->type) != AffineTypeFamily(c->type)) {
    return std::nullopt;
  }
  const AffineColRef& lr = a->is_left ? *a : *c;
  const AffineColRef& rr = a->is_left ? *c : *a;
  const long double delta = rr.offset - lr.offset;
  if (!std::isfinite(delta)) {
    return std::nullopt;
  }
  const bool discrete = (lr.type == VT::kInt64 && rr.type == VT::kInt64) ||
                        (lr.type == VT::kDate && rr.type == VT::kDate) ||
                        (lr.type == VT::kTime && rr.type == VT::kTime);
  const bool a_lt_c = op == BO::kLessThan || op == BO::kLessThanEquals;
  const bool inc = op == BO::kLessThanEquals || op == BO::kGreaterThanEquals;
  // a is left and a <= c -> L - R <= delta (upper); a is right and a <= c ->
  // R + c_r <= L + c_l -> L - R >= delta (lower).
  const bool is_lower = a->is_left ? !a_lt_c : a_lt_c;
  return AffineCrossBound{.l_off = lr.col_off,
                          .r_off = rr.col_off,
                          .discrete = discrete,
                          .is_lower = is_lower,
                          .inclusive = inc,
                          .delta = delta};
}

std::optional<double> TryEstimateSingleCrossCmp(const BP& left, const BP& right,
                                                const BinaryExpression& b) {
  if (!left.plan || !right.plan || !b.Left() || !b.Right()) {
    return std::nullopt;
  }
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  const TS& lst = left.plan->GetStats();
  const TS& rst = right.plan->GetStats();
  if (!plan_detail::HasUsableMeasuredColumns(lst) ||
      !plan_detail::HasUsableMeasuredColumns(rst)) {
    return std::nullopt;
  }
  const BO op = b.Op();
  if (const auto ab = ParseAffineCrossIneq(b, lsc, rsc)) {
    if (ToSz(ab->l_off) < lst.Columns() && ToSz(ab->r_off) < rst.Columns()) {
      return EstimateAffineBandSelectivity(
          lst.Column(ToSz(ab->l_off)), rst.Column(ToSz(ab->r_off)),
          ab->discrete, ab->is_lower, ab->delta, ab->inclusive, !ab->is_lower,
          ab->delta, ab->inclusive);
    }
    return std::nullopt;
  }
  // Bare column != / IS DISTINCT FROM / string inequality.
  if (b.Left()->Type() == TT::kColumnValue &&
      b.Right()->Type() == TT::kColumnValue) {
    const CN& c0 = b.Left()->AsColumnValue().GetColumnName();
    const CN& c1 = b.Right()->AsColumnValue().GetColumnName();
    int lo = lsc.Offset(c0);
    int ro = rsc.Offset(c1);
    bool swapped = false;
    if (lo < 0 || ro < 0) {
      lo = lsc.Offset(c1);
      ro = rsc.Offset(c0);
      swapped = true;
    }
    if (lo >= 0 && ro >= 0 && ToSz(lo) < lst.Columns() &&
        ToSz(ro) < rst.Columns()) {
      const ColumnStats& lcs = lst.Column(ToSz(lo));
      const ColumnStats& rcs = rst.Column(ToSz(ro));
      if (lcs.IsMeasured() && rcs.IsMeasured()) {
        const double lt = ToD(lcs.NonNullCount()) + ToD(lcs.NullCount());
        const double rt = ToD(rcs.NonNullCount()) + ToD(rcs.NullCount());
        if (op == BO::kNotEquals || op == BO::kIsDistinctFrom) {
          if (lt <= 0.0 || rt <= 0.0) {
            return 0.0;
          }
          const bool ns = op == BO::kIsDistinctFrom;
          const double eq_sel = std::clamp(
              lcs.EstimateJoinMatches(rcs, ns) / (lt * rt), 0.0, 1.0);
          const double base = ns ? 1.0
                                 : (ToD(lcs.NonNullCount()) / lt) *
                                       (ToD(rcs.NonNullCount()) / rt);
          return std::clamp(base - eq_sel, 0.0, 1.0);
        }
        if (op == BO::kLessThan || op == BO::kLessThanEquals ||
            op == BO::kGreaterThan || op == BO::kGreaterThanEquals) {
          BO norm = op;
          if (swapped) {
            norm = op == BO::kLessThan         ? BO::kGreaterThan
                   : op == BO::kLessThanEquals ? BO::kGreaterThanEquals
                   : op == BO::kGreaterThan    ? BO::kLessThan
                                               : BO::kLessThanEquals;
          }
          return TryEstimateStringCrossIneq(lcs, rcs, norm);
        }
      }
    }
  }
  // Affine equality / inequality: L + c_l = R + c_r (or !=).
  if (op == BO::kEquals || op == BO::kNotEquals) {
    const auto a = ParseAffineCol(b.Left(), lsc, rsc);
    const auto c = ParseAffineCol(b.Right(), lsc, rsc);
    if (a && c && a->is_left != c->is_left &&
        AffineTypeFamily(a->type) == AffineTypeFamily(c->type)) {
      const AffineColRef& lr = a->is_left ? *a : *c;
      const AffineColRef& rr = a->is_left ? *c : *a;
      if (ToSz(lr.col_off) < lst.Columns() &&
          ToSz(rr.col_off) < rst.Columns()) {
        const ColumnStats& lcs = lst.Column(ToSz(lr.col_off));
        const ColumnStats& rcs = rst.Column(ToSz(rr.col_off));
        if (lcs.IsMeasured() && rcs.IsMeasured()) {
          const double lt = ToD(lcs.NonNullCount()) + ToD(lcs.NullCount());
          const double rt = ToD(rcs.NonNullCount()) + ToD(rcs.NullCount());
          if (lt <= 0.0 || rt <= 0.0) {
            return 0.0;
          }
          const double nn_frac =
              (ToD(lcs.NonNullCount()) / lt) * (ToD(rcs.NonNullCount()) / rt);
          const long double delta = rr.offset - lr.offset;
          const bool discrete =
              (lr.type == VT::kInt64 && rr.type == VT::kInt64) ||
              (lr.type == VT::kDate && rr.type == VT::kDate) ||
              (lr.type == VT::kTime && rr.type == VT::kTime);
          std::optional<double> eq_sel;
          if (discrete && std::isfinite(delta)) {
            eq_sel = EstimateAffineBandSelectivity(lcs, rcs, true, true, delta,
                                                   true, true, delta, true);
          } else if (lcs.NonNullCount() > 0 && rcs.NonNullCount() > 0 &&
                     (lcs.Distinct() > 0 || rcs.Distinct() > 0)) {
            const double max_ndv =
                std::max(1.0, ToD(std::max(lcs.Distinct(), rcs.Distinct())));
            eq_sel = nn_frac / max_ndv;
          }
          if (eq_sel.has_value()) {
            return op == BO::kEquals ? *eq_sel
                                     : std::clamp(nn_frac - *eq_sel, 0.0, 1.0);
          }
        }
      }
    }
  }
  return std::nullopt;
}

double CrossTableResidualSelectivity(const BP& left, const BP& right,
                                     const Expr& conj, int depth = 0) {
  if (!conj || depth > 16) {
    return 0.25;
  }
  if (conj->Type() == TT::kConstantValue && !ContainsParameterSlot(conj)) {
    const Value& v = conj->AsConstantValue().GetValue();
    return (!v.IsNull() && v.Truthy()) ? 1.0 : 0.0;
  }
  if (depth > 0) {
    bool tl = false, tr = false;
    if (ClassifyJoinExprSides(left, right, conj, &tl, &tr) && (tl != tr)) {
      const BP& side = tr ? right : left;
      return Selectivity(side.plan->GetStats(), side.plan->GetSchema(), conj);
    }
  }
  if (conj->Type() == TT::kBinaryExp) {
    const auto& b = conj->AsBinaryExpression();
    if (const auto est = TryEstimateSingleCrossCmp(left, right, b)) {
      return *est;
    }
    switch (b.Op()) {
      case BO::kLessThan:
      case BO::kLessThanEquals:
      case BO::kGreaterThan:
      case BO::kGreaterThanEquals:
        return 1.0 / 3.0;
      case BO::kNotEquals:
      case BO::kIsDistinctFrom:
      case BO::kNotLike:
        return 0.9;
      case BO::kEquals:
      case BO::kIsNotDistinctFrom:
      case BO::kLike:
        return 0.1;
      case BO::kAnd:
        return CrossTableResidualSelectivity(left, right, b.Left(), depth + 1) *
               CrossTableResidualSelectivity(left, right, b.Right(), depth + 1);
      case BO::kOr: {
        const double sl =
            CrossTableResidualSelectivity(left, right, b.Left(), depth + 1);
        const double sr =
            CrossTableResidualSelectivity(left, right, b.Right(), depth + 1);
        return 1.0 - ((1.0 - sl) * (1.0 - sr));
      }
      default:
        return 0.25;
    }
  }
  if (conj->Type() == TT::kUnaryExp) {
    const auto& u = conj->AsUnaryExpression();
    switch (u.Op()) {
      case UnaryOperation::kNot:
        return 1.0 -
               CrossTableResidualSelectivity(left, right, u.Child(), depth + 1);
      case UnaryOperation::kIsNull:
        return 0.05;
      case UnaryOperation::kIsNotNull:
        return 0.95;
      default:
        return 0.25;
    }
  }
  return 0.25;
}

double CrossTableResidualSelectivity(const BP& left, const BP& right,
                                     const Expr& conj, int depth);

struct AppliedFilter {
  Expr expr;
  const TS* pre_stats{nullptr};
  const Schema* pre_schema{nullptr};
};

void CollectAppliedFilterConjuncts(
    const Plan& plan, std::vector<AppliedFilter>* out,
    int depth = 0) {  // NOLINT(misc-no-recursion)
  if (!plan || depth > 32) {
    return;
  }
  switch (plan->NodeKind()) {
    case PlanKind::kSelection: {
      const auto& sel = static_cast<const SelectionPlan&>(*plan);
      if (sel.Predicate()) {
        const TS* pre_stats = sel.Src() ? &sel.Src()->GetStats() : nullptr;
        const Schema* pre_schema =
            sel.Src() ? &sel.Src()->GetSchema() : nullptr;
        for (const Expr& c : SplitConjuncts(sel.Predicate())) {
          if (c) {
            out->push_back(AppliedFilter{
                .expr = c, .pre_stats = pre_stats, .pre_schema = pre_schema});
          }
        }
      }
      CollectAppliedFilterConjuncts(sel.Src(), out, depth + 1);
      return;
    }
    case PlanKind::kIndexScan: {
      const auto& idx = static_cast<const IndexScanPlan&>(*plan);
      if (idx.ScanPredicate()) {
        for (const Expr& c : SplitConjuncts(idx.ScanPredicate())) {
          if (c) {
            out->push_back(AppliedFilter{.expr = c});
          }
        }
      }
      return;
    }
    case PlanKind::kIndexOnlyScan: {
      const auto& idx = static_cast<const IndexOnlyScanPlan&>(*plan);
      if (idx.ScanPredicate()) {
        for (const Expr& c : SplitConjuncts(idx.ScanPredicate())) {
          if (c) {
            out->push_back(AppliedFilter{.expr = c});
          }
        }
      }
      return;
    }
    case PlanKind::kRelationRename: {
      const auto& ren = static_cast<const RelationRenamePlan&>(*plan);
      CollectAppliedFilterConjuncts(ren.GetSource(), out, depth + 1);
      return;
    }
    case PlanKind::kProjection: {
      const auto& proj = static_cast<const ProjectionPlan&>(*plan);
      CollectAppliedFilterConjuncts(proj.GetSource(), out, depth + 1);
      return;
    }
    case PlanKind::kProduct: {
      const auto& p = static_cast<const ProductPlan&>(*plan);
      const JK k = p.Kind();
      if (k == JK::kInner || k == JK::kSemi || k == JK::kAnti ||
          k == JK::kNullAwareAnti || k == JK::kLeftOuter) {
        CollectAppliedFilterConjuncts(p.Left(), out, depth + 1);
      }
      if (k == JK::kInner || k == JK::kRightOuter) {
        CollectAppliedFilterConjuncts(p.Right(), out, depth + 1);
      }
      return;
    }
    case PlanKind::kMergeJoin: {
      const auto& m = static_cast<const MergeJoinPlan&>(*plan);
      const JK k = m.Kind();
      if (k == JK::kInner || k == JK::kSemi || k == JK::kAnti ||
          k == JK::kNullAwareAnti || k == JK::kLeftOuter) {
        CollectAppliedFilterConjuncts(m.Left(), out, depth + 1);
      }
      if (k == JK::kInner || k == JK::kRightOuter) {
        CollectAppliedFilterConjuncts(m.Right(), out, depth + 1);
      }
      return;
    }
    case PlanKind::kFreeJoin: {
      const auto& fj = static_cast<const FreeJoinPlan&>(*plan);
      for (const FreeJoinAtom& a : fj.Atoms()) {
        CollectAppliedFilterConjuncts(a.input, out, depth + 1);
      }
      return;
    }
    default:
      return;
  }
}

bool MatchColConstEq(const Expr& e, const Schema& sc, int* col_off,
                     Value* val) {
  if (!e || e->Type() != TT::kBinaryExp ||
      e->AsBinaryExpression().Op() != BO::kEquals) {
    return false;
  }
  const auto& b = e->AsBinaryExpression();
  const auto extract = [&](const Expr& c_expr, const Expr& v_expr) {
    if (!c_expr || c_expr->Type() != TT::kColumnValue || !v_expr ||
        v_expr->Type() != TT::kConstantValue || ContainsParameterSlot(v_expr)) {
      return false;
    }
    const int off = sc.Offset(c_expr->AsColumnValue().GetColumnName());
    if (off < 0) {
      return false;
    }
    const Value& v = v_expr->AsConstantValue().GetValue();
    if (v.IsNull()) {
      return false;
    }
    *col_off = off;
    *val = v;
    return true;
  };
  return extract(b.Left(), b.Right()) || extract(b.Right(), b.Left());
}

bool ExtractOrEqValues(const Expr& e, const Schema& sc, int* col_off_out,
                       std::unordered_set<std::string>* vals_out) {
  int col_off = -1;
  vals_out->clear();
  for (const Expr& d : relational_detail::SplitDisjuncts(e)) {
    int cur = -1;
    Value v;
    if (!MatchColConstEq(d, sc, &cur, &v) || (col_off >= 0 && cur != col_off)) {
      return false;
    }
    col_off = cur;
    vals_out->insert(
        cascades::rule_detail::ExpressionIdentity(ConstantValueExp(v)));
  }
  if (col_off < 0 || vals_out->empty()) {
    return false;
  }
  *col_off_out = col_off;
  return true;
}

bool ExtractFilterEqOrInValues(const Expr& f, const Schema& sc, int col_off,
                               std::unordered_set<std::string>* vals_out) {
  vals_out->clear();
  if (!f) {
    return false;
  }
  if (f->Type() == TT::kInExp) {
    const auto& in = f->AsInExpression();
    if (!in.child_ || in.child_->Type() != TT::kColumnValue ||
        sc.Offset(in.child_->AsColumnValue().GetColumnName()) != col_off ||
        in.list_.empty()) {
      return false;
    }
    for (const Expr& item : in.list_) {
      if (!item || item->Type() != TT::kConstantValue ||
          ContainsParameterSlot(item)) {
        return false;
      }
      const Value& v = item->AsConstantValue().GetValue();
      if (!v.IsNull()) {
        vals_out->insert(cascades::rule_detail::ExpressionIdentity(item));
      }
    }
    return !vals_out->empty();
  }
  int cur = -1;
  if (!ExtractOrEqValues(f, sc, &cur, vals_out) || cur != col_off) {
    vals_out->clear();
    return false;
  }
  return true;
}

std::string DisjunctSetSig(const Expr& e) {
  std::vector<std::string> parts;
  for (const Expr& d : relational_detail::SplitDisjuncts(e)) {
    if (d) {
      parts.push_back(cascades::rule_detail::ExpressionIdentity(d));
    }
  }
  rg::sort(parts);
  parts.erase(std::unique(parts.begin(), parts.end()), parts.end());
  std::string sig;
  for (const std::string& p : parts) {
    sig += IntegerToString(p.size()) + ':' + p + ';';
  }
  return sig;
}

const AppliedFilter* FindImplyingFilterForOrEnv(
    const std::vector<AppliedFilter>& filters, const Expr& env,
    const Schema& sc) {
  if (!env || filters.empty()) {
    return nullptr;
  }
  const std::string env_sig = DisjunctSetSig(env);
  int col_off = -1;
  std::unordered_set<std::string> env_vals;
  const bool is_eq_or = ExtractOrEqValues(env, sc, &col_off, &env_vals);
  const AppliedFilter* fallback = nullptr;
  for (const AppliedFilter& af : filters) {
    if (!af.expr) {
      continue;
    }
    bool matches = (DisjunctSetSig(af.expr) == env_sig);
    if (!matches && is_eq_or) {
      std::unordered_set<std::string> f_vals;
      matches = ExtractFilterEqOrInValues(af.expr, sc, col_off, &f_vals) &&
                rg::all_of(f_vals, [&](const std::string& v) {
                  return env_vals.contains(v);
                });
    }
    if (!matches) {
      continue;
    }
    if (af.pre_stats != nullptr && af.pre_schema != nullptr) {
      return &af;
    }
    if (fallback == nullptr) {
      fallback = &af;
    }
  }
  return fallback;
}

bool BranchesProvablyDisjoint(const std::vector<Exprs>& l_branches,
                              const std::vector<Exprs>& r_branches,
                              const Schema& lsc, const Schema& rsc) {
  const auto collect_eqs = [](const Exprs& terms, const Schema& sc) {
    std::vector<std::pair<int, Value>> eqs;
    for (const Expr& t : terms) {
      int off = -1;
      Value v;
      if (MatchColConstEq(t, sc, &off, &v)) {
        eqs.emplace_back(off, std::move(v));
      }
    }
    return eqs;
  };
  const auto conflict = [](const std::vector<std::pair<int, Value>>& a,
                           const std::vector<std::pair<int, Value>>& b,
                           const Schema& sc) {
    for (const auto& [oa, va] : a) {
      for (const auto& [ob, vb] : b) {
        if (oa != ob || va.type != vb.type) {
          continue;
        }
        const Collation coll =
            CollationOf(sc.GetColumn(ToSz(oa)).GetCollation());
        if (va.Collation() == 0 && vb.Collation() == 0 &&
            CompareUnderCollation(va, vb, coll) != 0) {
          return true;
        }
      }
    }
    return false;
  };
  const size_t n = l_branches.size();
  std::vector<std::vector<std::pair<int, Value>>> leqs(n), reqs(n);
  for (size_t i = 0; i < n; ++i) {
    leqs[i] = collect_eqs(l_branches[i], lsc);
    reqs[i] = collect_eqs(r_branches[i], rsc);
  }
  for (size_t i = 0; i < n; ++i) {
    for (size_t j = i + 1; j < n; ++j) {
      if (!conflict(leqs[i], leqs[j], lsc) &&
          !conflict(reqs[i], reqs[j], rsc)) {
        return false;
      }
    }
  }
  return true;
}

std::optional<double> EstimateDiscountedOrResidual(const BP& left,
                                                   const BP& right,
                                                   const Expr& conj) {
  if (!conj || conj->Type() != TT::kBinaryExp ||
      conj->AsBinaryExpression().Op() != BO::kOr) {
    return std::nullopt;
  }
  const Exprs branches = relational_detail::SplitDisjuncts(conj);
  if (branches.size() < 2 || branches.size() > 64) {
    return std::nullopt;
  }
  std::vector<Exprs> l_terms(branches.size());
  std::vector<Exprs> r_terms(branches.size());
  std::vector<Exprs> c_terms(branches.size());
  for (size_t i = 0; i < branches.size(); ++i) {
    for (const Expr& t : SplitConjuncts(branches[i])) {
      bool tl = false, tr = false;
      if (!ClassifyJoinExprSides(left, right, t, &tl, &tr)) {
        return std::nullopt;
      }
      if (tl && !tr) {
        l_terms[i].push_back(t);
      } else if (!tl && tr) {
        r_terms[i].push_back(t);
      } else if (tl && tr) {
        c_terms[i].push_back(t);
      }
    }
  }
  const auto build_env = [](const std::vector<Exprs>& side_terms) -> Expr {
    Exprs disjs;
    disjs.reserve(side_terms.size());
    for (const Exprs& ts : side_terms) {
      if (ts.empty()) {
        return nullptr;
      }
      disjs.push_back(CombineConjuncts(ts));
    }
    Expr out = disjs.front();
    for (size_t i = 1; i < disjs.size(); ++i) {
      out = BinaryExpressionExp(std::move(out), BO::kOr, disjs[i]);
    }
    return out;
  };
  const Expr env_l = build_env(l_terms);
  const Expr env_r = build_env(r_terms);
  if (!env_l && !env_r) {
    return std::nullopt;
  }
  std::vector<AppliedFilter> l_filters, r_filters;
  if (env_l) {
    CollectAppliedFilterConjuncts(left.plan, &l_filters);
  }
  if (env_r) {
    CollectAppliedFilterConjuncts(right.plan, &r_filters);
  }
  const AppliedFilter* l_impl =
      FindImplyingFilterForOrEnv(l_filters, env_l, left.plan->GetSchema());
  const AppliedFilter* r_impl =
      FindImplyingFilterForOrEnv(r_filters, env_r, right.plan->GetSchema());
  const auto all_cols_in = [](const Expr& e, const Schema& sc) {
    return e && rg::all_of(e->TouchedColumns(),
                           [&](const CN& col) { return sc.Offset(col) >= 0; });
  };
  const auto usable_without_prestats = [&](const AppliedFilter* af,
                                           const std::vector<Exprs>& terms,
                                           const Schema& sc) {
    if (!af) {
      return false;
    }
    if (af->pre_stats != nullptr && af->pre_schema != nullptr &&
        all_cols_in(af->expr, *af->pre_schema)) {
      return true;
    }
    for (const Exprs& ts : terms) {
      if (ts.empty()) {
        continue;
      }
      int b_off = -1;
      Value b_val;
      std::unordered_set<std::string> f_vals;
      if (ts.size() != 1 || !MatchColConstEq(ts[0], sc, &b_off, &b_val) ||
          IsCi(sc.GetColumn(ToSz(b_off))) ||
          !ExtractFilterEqOrInValues(af->expr, sc, b_off, &f_vals)) {
        return false;
      }
    }
    return true;
  };
  if (l_impl &&
      !usable_without_prestats(l_impl, l_terms, left.plan->GetSchema())) {
    l_impl = nullptr;
  }
  if (r_impl &&
      !usable_without_prestats(r_impl, r_terms, right.plan->GetSchema())) {
    r_impl = nullptr;
  }
  if (!l_impl && !r_impl) {
    return std::nullopt;
  }
  // Evaluate conditional branch probabilities P(branch | impl_f) on the
  // pre-filter stats where impl_f was applied, never on post-filter stats.
  // For exact eq-OR envelopes, sum disjunct selectivities directly to avoid
  // 1 - (1 - s) cancellation turning 0.5 into 0.5 + 2e-16 before ceil().
  const auto pre_denom = [&](const AppliedFilter* af, const Schema& sc) {
    if (!af || !af->pre_stats || !af->pre_schema) {
      return 1.0;
    }
    int col_off = -1;
    std::unordered_set<std::string> env_vals;
    if (af->expr && af->expr->Type() == TT::kBinaryExp &&
        af->expr->AsBinaryExpression().Op() == BO::kOr &&
        ExtractOrEqValues(af->expr, sc, &col_off, &env_vals) &&
        !IsCi(sc.GetColumn(ToSz(col_off))) &&
        all_cols_in(af->expr, *af->pre_schema)) {
      double total = 0.0;
      std::unordered_set<std::string> added;
      for (const Expr& d : relational_detail::SplitDisjuncts(af->expr)) {
        int cur = -1;
        Value v;
        if (MatchColConstEq(d, sc, &cur, &v) &&
            added
                .insert(cascades::rule_detail::ExpressionIdentity(
                    ConstantValueExp(v)))
                .second) {
          total += Selectivity(*af->pre_stats, *af->pre_schema, d);
        }
      }
      if (total > 0.0) {
        return std::min(1.0, total);
      }
    }
    return Selectivity(*af->pre_stats, *af->pre_schema, af->expr);
  };
  const double denom_l = pre_denom(l_impl, left.plan->GetSchema());
  const double denom_r = pre_denom(r_impl, right.plan->GetSchema());
  if (denom_l <= 0.0 || !std::isfinite(denom_l) || denom_r <= 0.0 ||
      !std::isfinite(denom_r)) {
    return std::nullopt;
  }
  const auto side_prob = [&](const BP& side, const Exprs& ts,
                             const AppliedFilter* impl_f,
                             double denom) -> double {
    if (ts.empty()) {
      return 1.0;
    }
    const Expr b_expr = CombineConjuncts(ts);
    const Schema& sc = side.plan->GetSchema();
    if (!impl_f) {
      return std::clamp(Selectivity(side.plan->GetStats(), sc, b_expr), 0.0,
                        1.0);
    }
    // If the side filter is a strict subset of an eq-OR envelope (e.g. col=a
    // while OR has col=a, col=b), zero branches not matching the filter.
    std::unordered_set<std::string> f_vals;
    int b_off = -1;
    Value b_val;
    if (ts.size() == 1 && MatchColConstEq(ts[0], sc, &b_off, &b_val) &&
        !IsCi(sc.GetColumn(ToSz(b_off))) &&
        ExtractFilterEqOrInValues(impl_f->expr, sc, b_off, &f_vals)) {
      if (!f_vals.contains(cascades::rule_detail::ExpressionIdentity(
              ConstantValueExp(b_val)))) {
        return 0.0;
      }
      if (!impl_f->pre_stats || !impl_f->pre_schema) {
        return std::clamp(1.0 / static_cast<double>(f_vals.size()), 0.0, 1.0);
      }
    }
    if (impl_f->pre_stats && impl_f->pre_schema &&
        all_cols_in(b_expr, *impl_f->pre_schema)) {
      const double raw =
          Selectivity(*impl_f->pre_stats, *impl_f->pre_schema, b_expr);
      return std::clamp(raw / denom, 0.0, 1.0);
    }
    return std::clamp(Selectivity(side.plan->GetStats(), sc, b_expr), 0.0, 1.0);
  };
  const bool disjoint = BranchesProvablyDisjoint(
      l_terms, r_terms, left.plan->GetSchema(), right.plan->GetSchema());
  double sum = 0.0;
  double miss = 1.0;
  for (size_t i = 0; i < branches.size(); ++i) {
    const double pl = side_prob(left, l_terms[i], l_impl, denom_l);
    const double pr = side_prob(right, r_terms[i], r_impl, denom_r);
    double pc = 1.0;
    for (const Expr& ct : c_terms[i]) {
      pc *= CrossTableResidualSelectivity(left, right, ct, 1);
    }
    const double p = std::clamp(pl * pr * pc, 0.0, 1.0);
    sum += p;
    miss *= (1.0 - p);
  }
  return std::clamp(disjoint ? sum : (1.0 - miss), 0.0, 1.0);
}

double EstimateResidualSelectivity(const BP& left, const BP& right,
                                   const Expr& residual) {
  if (!residual) {
    return 1.0;
  }
  double fac = 1.0;
  struct RangeConj {
    std::string lower_expr;
    std::string upper_expr;
    Expr raw;
    bool paired{false};
  };
  struct BandAccum {
    int l_off{-1};
    int r_off{-1};
    bool discrete{false};
    bool has_lo{false};
    bool lo_inc{false};
    long double d_lo{0.0L};
    bool has_hi{false};
    bool hi_inc{false};
    long double d_hi{0.0L};
    std::vector<RangeConj> fallback;
  };
  std::vector<BandAccum> bands;
  std::vector<RangeConj> cross_ranges;
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  const TS& lst = left.plan->GetStats();
  const TS& rst = right.plan->GetStats();
  const bool can_measure_band = plan_detail::HasUsableMeasuredColumns(lst) &&
                                plan_detail::HasUsableMeasuredColumns(rst);
  for (const Expr& conj : SplitConjuncts(residual)) {
    if (!conj) {
      continue;
    }
    if (IsConstFalseOrNull(conj)) {
      return 0.0;
    }
    if (IsConstTrue(conj)) {
      continue;
    }
    bool tl = false, tr = false;
    if (!ClassifyJoinExprSides(left, right, conj, &tl, &tr)) {
      continue;
    }
    if (!tl || !tr) {
      const BP& side = tr ? right : left;
      fac *= Selectivity(side.plan->GetStats(), side.plan->GetSchema(), conj);
      continue;
    }
    // Group affine cross-table inequalities by (l_off, r_off) so paired bands
    // (e.g. f.ts >= d.ts AND f.ts <= d.ts + 5) integrate P(d_lo <= L - R <=
    // d_hi) directly without independence error or cancellation.
    if (conj->Type() == TT::kBinaryExp) {
      const auto& b = conj->AsBinaryExpression();
      if (b.Left() && b.Right() &&
          (b.Op() == BO::kLessThan || b.Op() == BO::kLessThanEquals ||
           b.Op() == BO::kGreaterThan || b.Op() == BO::kGreaterThanEquals)) {
        const bool is_lt =
            b.Op() == BO::kLessThan || b.Op() == BO::kLessThanEquals;
        RangeConj rc{is_lt ? b.Left()->ToString() : b.Right()->ToString(),
                     is_lt ? b.Right()->ToString() : b.Left()->ToString(), conj,
                     false};
        if (const auto ab = ParseAffineCrossIneq(b, lsc, rsc);
            can_measure_band && ab.has_value() &&
            ToSz(ab->l_off) < lst.Columns() &&
            ToSz(ab->r_off) < rst.Columns() &&
            lst.Column(ToSz(ab->l_off)).IsMeasured() &&
            rst.Column(ToSz(ab->r_off)).IsMeasured()) {
          auto it = rg::find_if(bands, [&](const BandAccum& ba) {
            return ba.l_off == ab->l_off && ba.r_off == ab->r_off;
          });
          if (it == bands.end()) {
            BandAccum ba;
            ba.l_off = ab->l_off;
            ba.r_off = ab->r_off;
            ba.discrete = ab->discrete;
            bands.push_back(std::move(ba));
            it = bands.end() - 1;
          }
          if (ab->is_lower) {
            if (!it->has_lo || ab->delta > it->d_lo ||
                (ab->delta == it->d_lo && !ab->inclusive)) {
              it->has_lo = true;
              it->d_lo = ab->delta;
              it->lo_inc = ab->inclusive;
            }
          } else {
            if (!it->has_hi || ab->delta < it->d_hi ||
                (ab->delta == it->d_hi && !ab->inclusive)) {
              it->has_hi = true;
              it->d_hi = ab->delta;
              it->hi_inc = ab->inclusive;
            }
          }
          it->fallback.push_back(std::move(rc));
          continue;
        }
        cross_ranges.push_back(std::move(rc));
        continue;
      }
    }
    if (const auto disc = EstimateDiscountedOrResidual(left, right, conj);
        disc.has_value()) {
      fac *= *disc;
      continue;
    }
    fac *= CrossTableResidualSelectivity(left, right, conj);
  }
  for (BandAccum& ba : bands) {
    if (const auto est = EstimateAffineBandSelectivity(
            lst.Column(ToSz(ba.l_off)), rst.Column(ToSz(ba.r_off)), ba.discrete,
            ba.has_lo, ba.d_lo, ba.lo_inc, ba.has_hi, ba.d_hi, ba.hi_inc)) {
      fac *= *est;
    } else {
      for (RangeConj& rc : ba.fallback) {
        cross_ranges.push_back(std::move(rc));
      }
    }
  }
  for (size_t i = 0; i < cross_ranges.size(); ++i) {
    if (cross_ranges[i].paired) {
      continue;
    }
    bool matched_between = false;
    for (size_t j = i + 1; j < cross_ranges.size(); ++j) {
      if (cross_ranges[j].paired) {
        continue;
      }
      if (cross_ranges[i].upper_expr == cross_ranges[j].lower_expr ||
          cross_ranges[i].lower_expr == cross_ranges[j].upper_expr) {
        cross_ranges[i].paired = true;
        cross_ranges[j].paired = true;
        matched_between = true;
        break;
      }
    }
    if (matched_between) {
      fac *= 0.1;
    } else if (cross_ranges[i].raw &&
               cross_ranges[i].raw->Type() == TT::kBinaryExp) {
      const auto est = TryEstimateSingleCrossCmp(
          left, right, cross_ranges[i].raw->AsBinaryExpression());
      fac *= est.value_or(1.0 / 3.0);
    } else {
      fac *= 1.0 / 3.0;
    }
  }
  return std::clamp(fac, 0.0, 1.0);
}

size_t RoundRowEstimate(double r) noexcept {
  if (std::isnan(r) || r <= 0.0) {
    return 0;
  }
  const double rounded = std::floor(r + 0.5);
  return (!std::isfinite(rounded) || rounded >= ToD(kNoLimit)) ? kNoLimit
                                                               : ToSz(rounded);
}

double JoinCardinality(const BP& left, const BP& right, const ColPairs& eqs,
                       const Expr& residual = nullptr,
                       const Bools* null_safe = nullptr,
                       const RC* ctx = nullptr, const Memo* memo = nullptr) {
  const auto is_ns = [&](size_t k) {
    return null_safe != nullptr && k < null_safe->size() && (*null_safe)[k];
  };
  struct KeySel {
    size_t idx{0};
    double sel{1.0};
    int quality{0};
  };
  std::vector<KeySel> kept;
  kept.reserve(eqs.size());
  for (size_t k = 0; k < eqs.size(); ++k) {
    const auto* l = FindColStats(left.plan, eqs[k].first);
    const auto* r = FindColStats(right.plan, eqs[k].second);
    const double lt =
        l != nullptr ? ToD(l->NonNullCount()) + ToD(l->NullCount()) : 0.0;
    const double rt =
        r != nullptr ? ToD(r->NonNullCount()) + ToD(r->NullCount()) : 0.0;
    const bool lm = l != nullptr && l->IsMeasured() && lt > 0.0;
    const bool rm = r != nullptr && r->IsMeasured() && rt > 0.0;
    const bool ns = is_ns(k);
    double ksel = 1.0;
    int quality = 0;
    if (lm && rm) {
      quality = 2;
      const double pop = lt * rt;
      ksel = std::clamp(l->EstimateJoinMatches(*r, ns) / pop, 0.0, 1.0);
      // PK-FK join with filtered dimension/fact: |L'| * |R'| / D using the
      // unfiltered base_domain_ndv_ on the referenced PK/UNIQUE side.
      const bool l_fk_r =
          IsForeignKeyTo(left, eqs[k].first, right, eqs[k].second, memo);
      const bool r_fk_l = !l_fk_r && IsForeignKeyTo(right, eqs[k].second, left,
                                                    eqs[k].first, memo);
      if (l_fk_r || r_fk_l) {
        const ColumnStats* pk_cs = l_fk_r ? r : l;
        const ColumnStats* fk_cs = l_fk_r ? l : r;
        const Plan& pk_plan = l_fk_r ? right.plan : left.plan;
        const Plan& fk_plan = l_fk_r ? left.plan : right.plan;
        const CN& pk_col = l_fk_r ? eqs[k].second : eqs[k].first;
        const CN& fk_col = l_fk_r ? eqs[k].first : eqs[k].second;
        const bool same_key_dom =
            pk_cs->Type() == fk_cs->Type() && pk_cs->Type() != VT::kNull &&
            pk_cs->Type() != VT::kArray && pk_cs->Type() != VT::kStruct &&
            pk_cs->CollationId() == fk_cs->CollationId();
        const Collation coll = CollationOf(pk_cs->CollationId());
        // Skip the 1/D scaling when both sides are already pinned to the exact
        // same single key value (e.g. `dim.id = 5` propagated to `fact.dim_id
        // = 5` by infer_join_predicates), avoiding a D-fold underestimate.
        const bool same_pinned_key = [&]() {
          if (!same_key_dom || pk_cs->Distinct() != 1 ||
              fk_cs->Distinct() != 1 || pk_cs->LowestValues().size() != 1 ||
              pk_cs->HighestValues().size() != 1 ||
              fk_cs->LowestValues().size() != 1 ||
              fk_cs->HighestValues().size() != 1 ||
              pk_cs->LowestValues()[0].truncated ||
              fk_cs->LowestValues()[0].truncated ||
              pk_cs->HighestValues()[0].truncated ||
              fk_cs->HighestValues()[0].truncated) {
            return false;
          }
          const Value& pk_lo = pk_cs->LowestValues()[0].value;
          const Value& pk_hi = pk_cs->HighestValues()[0].value;
          const Value& fk_lo = fk_cs->LowestValues()[0].value;
          const Value& fk_hi = fk_cs->HighestValues()[0].value;
          if (pk_lo.IsNull() || (pk_lo.type == VT::kDouble &&
                                 std::isnan(pk_lo.value.double_value))) {
            return false;
          }
          return CompareUnderCollation(pk_lo, pk_hi, coll) == 0 &&
                 CompareUnderCollation(pk_lo, fk_lo, coll) == 0 &&
                 CompareUnderCollation(pk_hi, fk_hi, coll) == 0;
        }();
        if (pk_cs->BaseDomainNdv() > 0 && !same_pinned_key) {
          const double base_dom = ToD(std::max(
              {pk_cs->BaseDomainNdv(), pk_cs->Distinct(), fk_cs->Distinct()}));
          double eff_dom = base_dom;
          double mcv_floor_sel = 0.0;
          if (same_key_dom) {
            struct KeyFilterSummary {
              bool has_key_filter{false};
              bool has_non_key_filter{false};
              std::optional<Value> lo;
              bool lo_inc{false};
              std::optional<Value> hi;
              bool hi_inc{false};
              std::optional<std::vector<Value>> in_vals;
              const ColumnStats* pre_cs{nullptr};
            };
            const auto usable_val = [&](const Value& v) {
              return !v.IsNull() && v.type == pk_cs->Type() &&
                     !(v.type == VT::kDouble &&
                       std::isnan(v.value.double_value));
            };
            const auto summarize_key = [&](const Plan& p, const CN& key_cn) {
              KeyFilterSummary s;
              if (!p) {
                s.has_non_key_filter = true;
                return s;
              }
              const PlanBase* cur = p.get();
              while (cur != nullptr) {
                const PlanKind nk = cur->NodeKind();
                if (nk == PlanKind::kSelection || nk == PlanKind::kProjection ||
                    nk == PlanKind::kRelationRename || nk == PlanKind::kSort ||
                    nk == PlanKind::kIncrementalSort) {
                  const auto chs = cur->PlanChildren();
                  cur = chs.empty() ? nullptr : chs[0];
                } else {
                  if (nk != PlanKind::kFullScan && nk != PlanKind::kIndexScan &&
                      nk != PlanKind::kIndexOnlyScan &&
                      nk != PlanKind::kBitmapScan &&
                      nk != PlanKind::kMultiIndexCoveringScan &&
                      nk != PlanKind::kValues) {
                    s.has_non_key_filter = true;
                  }
                  break;
                }
              }
              std::vector<AppliedFilter> filters;
              CollectAppliedFilterConjuncts(p, &filters);
              const auto is_key_col = [&](const Expr& e, const Schema* sc) {
                if (!e || e->Type() != TT::kColumnValue) {
                  return false;
                }
                const CN& cn = e->AsColumnValue().GetColumnName();
                if (sc != nullptr) {
                  const int ko = sc->Offset(key_cn);
                  const int co = sc->Offset(cn);
                  if (ko >= 0 && co >= 0) {
                    return ko == co;
                  }
                }
                return IdentifierEquals(cn.name, key_cn.name) &&
                       (cn.schema.empty() || key_cn.schema.empty() ||
                        IdentifierEquals(cn.schema, key_cn.schema));
              };
              const auto tighten_in = [&](std::vector<Value> vals) {
                std::vector<Value> uniq;
                uniq.reserve(vals.size());
                for (Value& v : vals) {
                  if (rg::none_of(uniq, [&](const Value& u) {
                        return CompareUnderCollation(u, v, coll) == 0;
                      })) {
                    uniq.push_back(std::move(v));
                  }
                }
                if (!s.in_vals.has_value()) {
                  s.in_vals = std::move(uniq);
                } else {
                  std::vector<Value> inter;
                  for (const Value& u : *s.in_vals) {
                    if (rg::any_of(uniq, [&](const Value& v) {
                          return CompareUnderCollation(u, v, coll) == 0;
                        })) {
                      inter.push_back(u);
                    }
                  }
                  s.in_vals = std::move(inter);
                }
              };
              const auto tighten_lo = [&](const Value& v, bool inc) {
                if (!s.lo || CompareUnderCollation(v, *s.lo, coll) > 0 ||
                    (CompareUnderCollation(v, *s.lo, coll) == 0 && !inc)) {
                  s.lo = v;
                  s.lo_inc = inc;
                }
              };
              const auto tighten_hi = [&](const Value& v, bool inc) {
                if (!s.hi || CompareUnderCollation(v, *s.hi, coll) < 0 ||
                    (CompareUnderCollation(v, *s.hi, coll) == 0 && !inc)) {
                  s.hi = v;
                  s.hi_inc = inc;
                }
              };
              for (const AppliedFilter& af : filters) {
                if (af.pre_stats != nullptr && af.pre_schema != nullptr) {
                  const int ko = af.pre_schema->Offset(key_cn);
                  if (ko >= 0 && ToSz(ko) < af.pre_stats->Columns()) {
                    const ColumnStats& cand = af.pre_stats->Column(ToSz(ko));
                    if (cand.IsMeasured() &&
                        (s.pre_cs == nullptr ||
                         cand.NonNullCount() > s.pre_cs->NonNullCount())) {
                      s.pre_cs = &cand;
                    }
                  }
                }
                const Expr& e = af.expr;
                if (!e || ContainsParameterSlot(e)) {
                  s.has_non_key_filter = true;
                  continue;
                }
                if (e->Type() == TT::kUnaryExp &&
                    e->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull &&
                    is_key_col(e->AsUnaryExpression().Child(), af.pre_schema)) {
                  continue;
                }
                if (e->Type() == TT::kBinaryExp) {
                  const auto& b = e->AsBinaryExpression();
                  BO op = b.Op();
                  const Value* cv = nullptr;
                  if (is_key_col(b.Left(), af.pre_schema) && b.Right() &&
                      b.Right()->Type() == TT::kConstantValue) {
                    cv = &b.Right()->AsConstantValue().GetValue();
                  } else if (is_key_col(b.Right(), af.pre_schema) && b.Left() &&
                             b.Left()->Type() == TT::kConstantValue) {
                    cv = &b.Left()->AsConstantValue().GetValue();
                    if (op == BO::kLessThan) {
                      op = BO::kGreaterThan;
                    } else if (op == BO::kLessThanEquals) {
                      op = BO::kGreaterThanEquals;
                    } else if (op == BO::kGreaterThan) {
                      op = BO::kLessThan;
                    } else if (op == BO::kGreaterThanEquals) {
                      op = BO::kLessThanEquals;
                    }
                  }
                  if (cv != nullptr && usable_val(*cv)) {
                    if (op == BO::kEquals) {
                      s.has_key_filter = true;
                      tighten_lo(*cv, true);
                      tighten_hi(*cv, true);
                      tighten_in({*cv});
                      continue;
                    }
                    if (op == BO::kGreaterThan ||
                        op == BO::kGreaterThanEquals) {
                      s.has_key_filter = true;
                      tighten_lo(*cv, op == BO::kGreaterThanEquals);
                      continue;
                    }
                    if (op == BO::kLessThan || op == BO::kLessThanEquals) {
                      s.has_key_filter = true;
                      tighten_hi(*cv, op == BO::kLessThanEquals);
                      continue;
                    }
                  }
                } else if (e->Type() == TT::kInExp) {
                  const auto& in = e->AsInExpression();
                  if (is_key_col(in.child_, af.pre_schema) &&
                      in.List().size() <= 256) {
                    std::vector<Value> vals;
                    bool ok = true;
                    for (const Expr& item : in.List()) {
                      if (!item || item->Type() != TT::kConstantValue) {
                        ok = false;
                        break;
                      }
                      const Value& v = item->AsConstantValue().GetValue();
                      if (v.IsNull()) {
                        continue;
                      }
                      if (!usable_val(v)) {
                        ok = false;
                        break;
                      }
                      vals.push_back(v);
                    }
                    if (ok && !vals.empty()) {
                      s.has_key_filter = true;
                      tighten_in(std::move(vals));
                      continue;
                    }
                  }
                }
                s.has_non_key_filter = true;
              }
              return s;
            };
            const KeyFilterSummary pk_s = summarize_key(pk_plan, pk_col);
            const KeyFilterSummary fk_s = summarize_key(fk_plan, fk_col);
            // The 1/D rule assumes the surviving PK keys spread over the whole
            // PK domain like the FK values do. When the PK side's key range
            // narrowed (a key range, or a filter on a correlated column such
            // as `d_year`), the matches are the FK rows inside that range:
            // |FK| * frac_fk, i.e. an effective domain D * frac_pk / frac_fk.
            // A fact table spanning 5 of a dimension's 200 years then keeps
            // 1/5 of its rows for one year, not 1/200.
            const auto overlap_dom = [&]() -> std::optional<double> {
              const ColumnStats* pre = pk_s.pre_cs;
              const auto& mm = pk_cs->MinMax();
              if (pre == nullptr || pre->NonNullCount() == 0 ||
                  pre->Histogram().empty() || !mm.has_value() ||
                  mm->min_truncated || mm->max_truncated ||
                  !usable_val(mm->min_value) || !usable_val(mm->max_value) ||
                  fk_cs->NonNullCount() == 0 || fk_cs->Histogram().empty() ||
                  CompareUnderCollation(mm->min_value, mm->max_value, coll) >
                      0) {
                return std::nullopt;
              }
              const std::optional<Value> lo = mm->min_value;
              const std::optional<Value> hi = mm->max_value;
              const double frac_pk =
                  std::clamp(pre->EstimateRange(lo, true, hi, true) /
                                 ToD(pre->NonNullCount()),
                             0.0, 1.0);
              constexpr double kNarrowedDomain = 0.999;
              if (!(frac_pk > 0.0) || frac_pk >= kNarrowedDomain) {
                return std::nullopt;
              }
              const double fk_nn = ToD(fk_cs->NonNullCount());
              // Disjoint ranges keep a half-row floor rather than 0 / 0.
              const double frac_fk =
                  std::clamp(fk_cs->EstimateRange(lo, true, hi, true) / fk_nn,
                             0.5 / fk_nn, 1.0);
              return std::max(1.0, base_dom * frac_pk / frac_fk);
            }();
            if (overlap_dom.has_value() &&
                !(pk_s.has_key_filter && fk_s.has_key_filter)) {
              eff_dom = *overlap_dom;
            }
            // When both FK and PK carry a shared IN or range/BETWEEN filter
            // (e.g. propagated by infer_join_predicates), shrink the effective
            // PK domain from base_domain_ndv_ to the shared restricted domain
            // so we do not double-discount the filter.
            if (pk_s.has_key_filter && fk_s.has_key_filter) {
              if (pk_s.in_vals.has_value() && fk_s.in_vals.has_value()) {
                size_t union_sz = pk_s.in_vals->size();
                for (const Value& fv : *fk_s.in_vals) {
                  if (rg::none_of(*pk_s.in_vals, [&](const Value& pv) {
                        return CompareUnderCollation(pv, fv, coll) == 0;
                      })) {
                    ++union_sz;
                  }
                }
                if (union_sz > 0) {
                  eff_dom = std::min(eff_dom, ToD(union_sz));
                }
              } else {
                std::optional<Value> env_lo;
                bool env_lo_inc = false;
                if (pk_s.lo && fk_s.lo) {
                  const int c = CompareUnderCollation(*pk_s.lo, *fk_s.lo, coll);
                  env_lo = c <= 0 ? pk_s.lo : fk_s.lo;
                  env_lo_inc = c < 0 ? pk_s.lo_inc
                                     : (c > 0 ? fk_s.lo_inc
                                              : (pk_s.lo_inc || fk_s.lo_inc));
                }
                std::optional<Value> env_hi;
                bool env_hi_inc = false;
                if (pk_s.hi && fk_s.hi) {
                  const int c = CompareUnderCollation(*pk_s.hi, *fk_s.hi, coll);
                  env_hi = c >= 0 ? pk_s.hi : fk_s.hi;
                  env_hi_inc = c > 0 ? pk_s.hi_inc
                                     : (c < 0 ? fk_s.hi_inc
                                              : (pk_s.hi_inc || fk_s.hi_inc));
                }
                if (env_lo || env_hi) {
                  if (pk_s.pre_cs != nullptr &&
                      pk_s.pre_cs->NonNullCount() > 0 &&
                      !pk_s.pre_cs->Histogram().empty()) {
                    const double frac =
                        pk_s.pre_cs->EstimateRange(env_lo, env_lo_inc, env_hi,
                                                   env_hi_inc) /
                        ToD(pk_s.pre_cs->NonNullCount());
                    eff_dom = std::min(eff_dom, std::max(1.0, base_dom * frac));
                  } else if (env_lo && env_hi &&
                             (pk_cs->Type() == VT::kInt64 ||
                              pk_cs->Type() == VT::kDate)) {
                    const auto lo_d =
                        ScalarToLongDouble(*env_lo, pk_cs->Type());
                    const auto hi_d =
                        ScalarToLongDouble(*env_hi, pk_cs->Type());
                    if (lo_d && hi_d && *lo_d <= *hi_d) {
                      const long double span = (*hi_d - *lo_d) + 1.0L -
                                               (env_lo_inc ? 0.0L : 1.0L) -
                                               (env_hi_inc ? 0.0L : 1.0L);
                      if (span >= 1.0L) {
                        eff_dom = std::min(eff_dom, static_cast<double>(span));
                      }
                    }
                  } else if (!pk_s.has_non_key_filter &&
                             pk_cs->Distinct() > 0) {
                    eff_dom =
                        std::min(eff_dom, std::max(ToD(pk_cs->Distinct()),
                                                   ToD(fk_cs->Distinct())));
                  }
                }
              }
            }
            // Do not let the uniform 1/D cap crush exact hot-MCV matches when
            // the PK side has no non-key filter (e.g. `dim.id = 42` hitting a
            // heavy-hitter FK MCV).
            const bool pk_pinned_single =
                pk_cs->Distinct() == 1 && pk_cs->LowestValues().size() == 1 &&
                pk_cs->HighestValues().size() == 1 &&
                !pk_cs->LowestValues()[0].truncated &&
                !pk_cs->HighestValues()[0].truncated &&
                usable_val(pk_cs->LowestValues()[0].value) &&
                CompareUnderCollation(pk_cs->LowestValues()[0].value,
                                      pk_cs->HighestValues()[0].value,
                                      coll) == 0;
            if (!pk_s.has_non_key_filter &&
                (pk_s.has_key_filter || pk_pinned_single) &&
                !fk_cs->MostCommonValues().empty() &&
                pk_cs->NonNullCount() > 0) {
              const double fk_ds = fk_cs->DistScale();
              double mcv_pairs = 0.0;
              for (const ValueFrequency& vf : fk_cs->MostCommonValues()) {
                if (vf.count == 0 || vf.truncated || !usable_val(vf.value)) {
                  continue;
                }
                if (pk_s.in_vals.has_value() &&
                    rg::none_of(*pk_s.in_vals, [&](const Value& pv) {
                      return CompareUnderCollation(pv, vf.value, coll) == 0;
                    })) {
                  continue;
                }
                if (pk_s.lo) {
                  const int c = CompareUnderCollation(vf.value, *pk_s.lo, coll);
                  if (pk_s.lo_inc ? c < 0 : c <= 0) {
                    continue;
                  }
                }
                if (pk_s.hi) {
                  const int c = CompareUnderCollation(vf.value, *pk_s.hi, coll);
                  if (pk_s.hi_inc ? c > 0 : c >= 0) {
                    continue;
                  }
                }
                const double pk_eq =
                    pk_pinned_single
                        ? (CompareUnderCollation(vf.value,
                                                 pk_cs->LowestValues()[0].value,
                                                 coll) == 0
                               ? 1.0
                               : 0.0)
                        : std::min(1.0, pk_cs->EstimateEqual(vf.value));
                if (pk_eq > 0.0) {
                  mcv_pairs += (ToD(vf.count) * fk_ds) * pk_eq;
                }
              }
              mcv_floor_sel = std::clamp(mcv_pairs / pop, 0.0, 1.0);
            }
          }
          const double nn_sel = std::max(
              mcv_floor_sel,
              ((ToD(l->NonNullCount()) / lt) * (ToD(r->NonNullCount()) / rt)) /
                  std::max(1.0, eff_dom));
          const double null_sel =
              ns ? (ToD(l->NullCount()) / lt) * (ToD(r->NullCount()) / rt)
                 : 0.0;
          ksel = std::min(ksel, std::clamp(nn_sel + null_sel, 0.0, 1.0));
        }
      }
    } else if (lm != rm) {
      quality = 1;
      const ColumnStats* known = lm ? l : r;
      const double known_tot = lm ? lt : rt;
      const double known_ndv = ToD(known->Distinct());
      if (known->NonNullCount() == 0) {
        ksel = ns ? 0.1 : 0.0;
      } else if (known_ndv > 0.0) {
        const double nn_frac = ToD(known->NonNullCount()) / known_tot;
        ksel =
            ns ? (1.0 / std::max(1.0, known_ndv +
                                          (known->NullCount() > 0 ? 1.0 : 0.0)))
               : (nn_frac / std::max(1.0, known_ndv));
      } else {
        const double side_rows =
            lm ? left.estimated_rows : right.estimated_rows;
        ksel =
            std::isfinite(side_rows) ? (1.0 / std::max(1.0, side_rows)) : 0.1;
      }
    } else {
      quality = 0;
      const double max_lr = std::max(left.estimated_rows, right.estimated_rows);
      const Bools ns1{ns};
      const ColPairs eq1{eqs[k]};
      if (!std::isfinite(max_lr) || max_lr <= 0.0) {
        ksel = 0.1;
      } else if (IsJoinSideUniqueOnEquiKeys(left, right, eq1, true, &ns1,
                                            memo) ||
                 IsJoinSideUniqueOnEquiKeys(right, left, eq1, false, &ns1,
                                            memo)) {
        ksel = 1.0 / std::max(1.0, max_lr);
      } else {
        ksel = 1.0 / std::max(10.0, std::min(max_lr, 100.0));
      }
    }
    ksel = std::clamp(ksel, 0.0, 1.0);
    // Deduplicate transitive/cyclic equi-join predicates whose endpoints fall
    // in the same left and right equivalence classes (keep better-measured,
    // then tighter selectivity).
    bool merged = false;
    for (KeySel& prev : kept) {
      if (is_ns(prev.idx) == ns &&
          SameSideEc(left, eqs[prev.idx].first, eqs[k].first, memo) &&
          SameSideEc(right, eqs[prev.idx].second, eqs[k].second, memo)) {
        if (quality > prev.quality ||
            (quality == prev.quality && ksel < prev.sel)) {
          prev = KeySel{.idx = k, .sel = ksel, .quality = quality};
        }
        merged = true;
        break;
      }
    }
    if (!merged) {
      kept.push_back(KeySel{.idx = k, .sel = ksel, .quality = quality});
    }
  }
  std::vector<double> sels;
  sels.reserve(kept.size());
  for (const KeySel& ks : kept) {
    sels.push_back(ks.sel);
  }
  const double cross = left.estimated_rows * right.estimated_rows;
  double est = cross;
  if (!sels.empty()) {
    double sel = c::EstimateEquijoinSelectivity(sels);
    if (sels.size() >= 2) {
      const double ub =
          std::max(FindCompositeUniqueBaseRows(left, eqs, true, ctx, memo),
                   FindCompositeUniqueBaseRows(right, eqs, false, ctx, memo));
      if (ub > 0.0) {
        sel = std::max(sel, std::min(*rg::min_element(sels), 1.0 / ub));
      }
    }
    est = sel == 0.0 ? 0.0 : std::min(cross, cross * sel);
  }
  if (!eqs.empty()) {
    if (IsJoinSideUniqueOnEquiKeys(right, left, eqs, false, null_safe, memo)) {
      est = std::min(est, left.estimated_rows);
    }
    if (IsJoinSideUniqueOnEquiKeys(left, right, eqs, true, null_safe, memo)) {
      est = std::min(est, right.estimated_rows);
    }
  }
  // LpBound: cap with sound per-key Holder upper bounds using base-table counts
  // from a fresh LayoutGeneration (no in-place rewrite), exact-upper degree
  // norms (p = 1, 2, 4, inf), Stats v9 ConditionalLpNorms (equality/IS NULL),
  // and composite-key norms / declared uniqueness.
  if (!EnvFlagEnabled("TINYLAMB_DISABLE_LPBOUND") && !eqs.empty()) {
    const LpShape ls = AnalyzeLpSubtree(left, ctx, memo);
    const LpShape rs = AnalyzeLpSubtree(right, ctx, memo);
    double lp = cross;
    std::vector<std::pair<uint16_t, uint16_t>> compat_slot_pairs;
    for (size_t k = 0; k < eqs.size(); ++k) {
      const ColumnStats* lb = nullptr;
      const ColumnStats* rb = nullptr;
      bool l_uniq = false;
      bool r_uniq = false;
      std::optional<uint16_t> lslot;
      std::optional<uint16_t> rslot;
      ResolveLpKey(left, ls, eqs[k].first, &lb, &l_uniq, &lslot);
      ResolveLpKey(right, rs, eqs[k].second, &rb, &r_uniq, &rslot);
      const bool l_exact =
          ls.unexpanded && ls.layout_fresh && lb != nullptr && lb->IsMeasured();
      const bool r_exact =
          rs.unexpanded && rs.layout_fresh && rb != nullptr && rb->IsMeasured();
      const bool ns = is_ns(k);
      if (ns && (!l_exact || !r_exact)) {
        continue;
      }
      const double l_delta = static_cast<double>(ls.delta_rows.value_or(0));
      const double r_delta = static_cast<double>(rs.delta_rows.value_or(0));
      const double base_l1l = l_exact ? ToD(lb->NonNullCount()) : 0.0;
      const double base_l1r = r_exact ? ToD(rb->NonNullCount()) : 0.0;
      double l1l = l_exact ? RoundUpAdd(base_l1l, l_delta) : 0.0;
      double l1r = r_exact ? RoundUpAdd(base_l1r, r_delta) : 0.0;
      if (!ns && ((l_exact && l1l == 0.0) || (r_exact && l1r == 0.0))) {
        lp = 0.0;
        continue;
      }
      if (!l_exact || !r_exact || !std::isfinite(l1l) || !std::isfinite(l1r) ||
          lb->Type() != rb->Type() ||
          CollationOf(lb->CollationId()) != CollationOf(rb->CollationId()) ||
          !MergeJoinCollationCompatible(left.plan->GetSchema(), eqs[k].first,
                                        right.plan->GetSchema(),
                                        eqs[k].second)) {
        continue;
      }
      const stats::JoinKeyNorms base_l{
          .l1 = base_l1l,
          .l2 = SoundL2Upper(*lb, base_l1l, ls, l_uniq),
          .linf = SoundLinfUpper(*lb, base_l1l, ls, l_uniq),
          .exact_upper = lb->NormsExactUpper() || l_uniq,
          .l4 = SoundL4Upper(*lb, base_l1l, ls, l_uniq),
          .linf_exact_upper =
              lb->NormsExactUpper() || l_uniq || lb->LinfExactUpper(),
      };
      const stats::JoinKeyNorms base_r{
          .l1 = base_l1r,
          .l2 = SoundL2Upper(*rb, base_l1r, rs, r_uniq),
          .linf = SoundLinfUpper(*rb, base_l1r, rs, r_uniq),
          .exact_upper = rb->NormsExactUpper() || r_uniq,
          .l4 = SoundL4Upper(*rb, base_l1r, rs, r_uniq),
          .linf_exact_upper =
              rb->NormsExactUpper() || r_uniq || rb->LinfExactUpper(),
      };
      const stats::JoinKeyNorms rel_l =
          stats::RelaxJoinKeyNormsForDelta(base_l, l_delta);
      const stats::JoinKeyNorms rel_r =
          stats::RelaxJoinKeyNormsForDelta(base_r, r_delta);
      double lil = rel_l.linf;
      double lir = rel_r.linf;
      double l2l = rel_l.l2;
      double l2r = rel_r.l2;
      double l4l = rel_l.l4;
      double l4r = rel_r.l4;
      bool l_ne = rel_l.exact_upper;
      bool r_ne = rel_r.exact_upper;
      bool l_le = rel_l.linf_exact_upper;
      bool r_le = rel_r.linf_exact_upper;
      if (!ns && lslot.has_value() && ls.base_table != nullptr &&
          ls.base_stats != nullptr) {
        TightenNormsFromConditionalLp(*ls.base_table, *ls.base_stats, *lslot,
                                      ls.filter_conjs, &l1l, &l2l, &l4l, &lil,
                                      &l_ne, &l_le);
      }
      if (!ns && rslot.has_value() && rs.base_table != nullptr &&
          rs.base_stats != nullptr) {
        TightenNormsFromConditionalLp(*rs.base_table, *rs.base_stats, *rslot,
                                      rs.filter_conjs, &l1r, &l2r, &l4r, &lir,
                                      &r_ne, &r_le);
      }
      if (!ns && lslot.has_value() && rslot.has_value()) {
        compat_slot_pairs.emplace_back(*lslot, *rslot);
      }
      const std::array<stats::JoinKeyNorms, 2> norms = {
          stats::JoinKeyNorms{l1l, l2l, lil, l_ne, l4l, l_le},
          stats::JoinKeyNorms{l1r, l2r, lir, r_ne, l4r, r_le},
      };
      if (const auto bound = stats::ComputeExactLpUpperBound(norms);
          bound.has_value()) {
        const double np = ns ? (RoundUpAdd(ToD(lb->NullCount()), l_delta) *
                                RoundUpAdd(ToD(rb->NullCount()), r_delta))
                             : 0.0;
        lp = std::min(lp, *bound + np);
      }
    }
    if (compat_slot_pairs.size() >= 2 && ls.layout_fresh && rs.layout_fresh &&
        ls.base_table != nullptr && rs.base_table != nullptr &&
        ls.base_stats != nullptr && rs.base_stats != nullptr) {
      std::vector<uint16_t> lslots, rslots;
      for (const auto& [a, b] : compat_slot_pairs) {
        lslots.push_back(a);
        rslots.push_back(b);
      }
      rg::sort(lslots);
      lslots.erase(rg::unique(lslots).begin(), lslots.end());
      rg::sort(rslots);
      rslots.erase(rg::unique(rslots).begin(), rslots.end());
      stats::JoinKeyNorms lcn, rcn;
      if (lslots.size() >= 2 && rslots.size() >= 2 &&
          lslots.size() == rslots.size() &&
          LookupCompositeLpNorms(*ls.base_table, *ls.base_stats, lslots,
                                 &lcn) &&
          LookupCompositeLpNorms(*rs.base_table, *rs.base_stats, rslots,
                                 &rcn)) {
        // Sound whenever every pair (l_i, r_i) is a bijection of (lslots,
        // rslots) — both sides share the exact same key-tuple multiset domain.
        if (const auto cb = stats::ComputeExactLpUpperBound(
                std::array<stats::JoinKeyNorms, 2>{lcn, rcn});
            cb.has_value()) {
          lp = std::min(lp, *cb);
        }
      }
    }
    est = std::min(est, lp);
  }
  if (JoinCardinalityDebug()) {
    const auto fmt = [](const Plan& p, const CN& col) {
      const auto* cs = FindColStats(p, col);
      return col.ToString() +
             (cs ? " nn=" + std::to_string(cs->NonNullCount()) +
                       " ndv=" + std::to_string(cs->Distinct()) +
                       (cs->Unmeasured() ? " UNMEASURED" : "")
                 : " no-stats");
    };
    std::string keys;
    for (size_t k = 0; k < eqs.size(); ++k) {
      const auto it =
          rg::find_if(kept, [&](const KeySel& ks) { return ks.idx == k; });
      keys += " [" + fmt(left.plan, eqs[k].first) + "=" +
              fmt(right.plan, eqs[k].second) + " sel=" +
              (it != kept.end() ? std::to_string(it->sel) : "dropped") + "]";
    }
    LOG(INFO) << "join-card l_rows=" << left.estimated_rows
              << " r_rows=" << right.estimated_rows << " est=" << est << keys;
  }
  const double fac = EstimateResidualSelectivity(left, right, residual);
  return fac == 0.0 ? 0.0 : est * fac;
}

// Domain-based semi-join cardinality: MCV exact hits (respecting DistScale()
// and skipping truncated/NaN values) plus residual NDV containment over
// max(ndv_l, ndv_r, base_domain_ndv), plus L_null for null-safe keys.
std::optional<double> EstimateSemiJoinRows(const BP& left, const BP& right,
                                           const ColPairs& eqs,
                                           const Bools* null_safe,
                                           double residual_fac,
                                           double inner_est, const Memo* memo) {
  const double lr = left.estimated_rows;
  const double rr = right.estimated_rows;
  if (std::isnan(lr) || lr <= 0.0 || std::isnan(rr) || rr <= 0.0) {
    return 0.0;
  }
  if (!std::isfinite(lr) || eqs.empty()) {
    return std::nullopt;
  }
  const auto is_ns = [&](size_t k) {
    return null_safe != nullptr && k < null_safe->size() && (*null_safe)[k];
  };
  const auto is_nan = [](const Value& v) {
    return v.type == VT::kDouble && std::isnan(v.value.double_value);
  };
  std::vector<size_t> kept_idx;
  std::vector<double> probs;
  for (size_t k = 0; k < eqs.size(); ++k) {
    const ColumnStats* l = FindColStats(left.plan, eqs[k].first);
    const ColumnStats* r = FindColStats(right.plan, eqs[k].second);
    if (l == nullptr || r == nullptr || !l->IsMeasured() || !r->IsMeasured()) {
      continue;
    }
    const double lt = ToD(l->NonNullCount()) + ToD(l->NullCount());
    const double rt = ToD(r->NonNullCount()) + ToD(r->NullCount());
    if (lt <= 0.0 || rt <= 0.0) {
      continue;
    }
    const double l_nn = ToD(l->NonNullCount());
    const double r_nn = ToD(r->NonNullCount());
    const double l_null = ToD(l->NullCount());
    const double r_null = ToD(r->NullCount());
    double matched_l = 0.0;
    if (l_nn > 0.0 && r_nn > 0.0) {
      const Column* lc = FindCol(left.plan->GetSchema(), eqs[k].first);
      const Column* rc = FindCol(right.plan->GetSchema(), eqs[k].second);
      const bool same_dom =
          l->Type() == r->Type() && l->Type() != VT::kNull &&
          l->Type() != VT::kArray && l->Type() != VT::kStruct &&
          l->CollationId() == r->CollationId() &&
          (l->Type() != VT::kInt64 || lc == nullptr || rc == nullptr ||
           lc->IsUnsigned() == rc->IsUnsigned());
      const double base_dom =
          ToD(std::max(l->BaseDomainNdv(), r->BaseDomainNdv()));
      if (same_dom && !l->MostCommonValues().empty()) {
        const Collation coll = CollationOf(l->CollationId());
        const double l_scale = l->DistScale();
        const double r_scale = r->DistScale();
        double r_mcv_mass = 0.0;
        double r_mcv_ndv = 0.0;
        bool r_any_trunc = false;
        for (const ValueFrequency& rvf : r->MostCommonValues()) {
          r_any_trunc = r_any_trunc || rvf.truncated;
          const double r_cnt = std::max(0.0, ToD(rvf.count) * r_scale);
          r_mcv_mass += r_cnt;
          if (!rvf.truncated && !rvf.value.IsNull() && !is_nan(rvf.value)) {
            r_mcv_ndv += std::min(1.0, r_cnt);
          }
        }
        const bool r_all_in_mcv = !r_any_trunc && r->Histogram().empty() &&
                                  r_mcv_ndv >= ToD(r->Distinct()) - 1e-6 &&
                                  r_mcv_mass >= r_nn - 1e-6;
        const double ndv_r_non_mcv =
            std::max(0.0, ToD(r->Distinct()) - r_mcv_ndv);
        const double non_mcv_denom =
            std::max({ToD(l->Distinct()), ndv_r_non_mcv, base_dom});
        double l_mcv_mass = 0.0;
        double l_mcv_hit = 0.0;
        double l_mcv_ndv = 0.0;
        double r_mcv_hit_ndv = 0.0;
        for (const ValueFrequency& vf : l->MostCommonValues()) {
          if (vf.truncated || vf.value.IsNull() || is_nan(vf.value)) {
            continue;
          }
          const double cnt = std::min(std::max(0.0, l_nn - l_mcv_mass),
                                      ToD(vf.count) * l_scale);
          if (cnt <= 0.0) {
            continue;
          }
          l_mcv_mass += cnt;
          l_mcv_ndv += std::min(1.0, cnt);
          bool in_r_mcv = false;
          double r_hit_p = 0.0;
          for (const ValueFrequency& rvf : r->MostCommonValues()) {
            if (rvf.truncated || rvf.value.IsNull() || is_nan(rvf.value)) {
              continue;
            }
            const double r_cnt = ToD(rvf.count) * r_scale;
            if (r_cnt > 0.0 &&
                CompareUnderCollation(vf.value, rvf.value, coll) == 0) {
              in_r_mcv = true;
              r_hit_p = std::min(1.0, r_cnt);
              break;
            }
          }
          if (in_r_mcv) {
            l_mcv_hit += cnt * r_hit_p;
            r_mcv_hit_ndv += r_hit_p;
          } else if (!r_all_in_mcv && ndv_r_non_mcv > 0.0 &&
                     non_mcv_denom > 0.0) {
            // EstimateEqual returns expected multiplicity assuming presence
            // (not P(v in R)); gate on > 0 for range exclusion and weight by
            // residual domain containment.
            const double r_eq = r->EstimateEqual(vf.value);
            if (std::isfinite(r_eq) && r_eq > 0.0) {
              const double p_present =
                  std::min({1.0, r_eq, ndv_r_non_mcv / non_mcv_denom});
              l_mcv_hit += cnt * p_present;
            }
          }
        }
        const double l_nn_rem = std::max(0.0, l_nn - l_mcv_mass);
        const double ndv_l_rem = std::max(0.0, ToD(l->Distinct()) - l_mcv_ndv);
        const double ndv_r_rem =
            std::max(0.0, ToD(r->Distinct()) - r_mcv_hit_ndv);
        const double base_rem = std::max(0.0, base_dom - l_mcv_ndv);
        const double denom = std::max({ndv_l_rem, ndv_r_rem, base_rem});
        matched_l += l_mcv_hit;
        if (l_nn_rem > 0.0 && ndv_r_rem > 0.0 && denom > 0.0) {
          matched_l += l_nn_rem * std::min(1.0, ndv_r_rem / denom);
        }
      } else {
        const double ndv_l = ToD(l->Distinct());
        const double ndv_r = ToD(r->Distinct());
        const double denom = std::max({ndv_l, ndv_r, base_dom});
        if (ndv_r > 0.0 && denom > 0.0) {
          matched_l += l_nn * std::min(1.0, ndv_r / denom);
        }
      }
    }
    if (is_ns(k) && l_null > 0.0 && r_null > 0.0) {
      matched_l += l_null;
    }
    const double pk = std::clamp(matched_l / lt, 0.0, 1.0);
    bool merged = false;
    for (size_t j = 0; j < kept_idx.size(); ++j) {
      if (is_ns(kept_idx[j]) == is_ns(k) &&
          SameSideEc(left, eqs[kept_idx[j]].first, eqs[k].first, memo) &&
          SameSideEc(right, eqs[kept_idx[j]].second, eqs[k].second, memo)) {
        probs[j] = std::min(probs[j], pk);
        merged = true;
        break;
      }
    }
    if (!merged) {
      kept_idx.push_back(k);
      probs.push_back(pk);
    }
  }
  if (probs.empty()) {
    return std::nullopt;
  }
  double semi = lr * c::EstimateEquijoinSelectivity(probs) *
                std::clamp(residual_fac, 0.0, 1.0);
  if (std::isfinite(inner_est)) {
    semi = std::min(semi, std::max(0.0, inner_est));
  }
  return std::clamp(semi, 0.0, lr);
}

struct JoinCardEstimate {
  double inner_equi_only{0.0};
  double inner_full{0.0};
  double residual_fac{1.0};
  std::optional<size_t> left_matched{};
  std::optional<size_t> right_matched{};
  std::optional<size_t> unmatched_left{};
  std::optional<size_t> unmatched_right{};
  bool left_unique{false};
  bool right_unique{false};
  size_t out_rows{0};
};

JoinCardEstimate EstimateJoinOutput(JK kind, const BP& left, const BP& right,
                                    const ColPairs& eqs, const Expr& residual,
                                    const Bools* null_safe, const RC* ctx,
                                    const Memo* memo) {
  JoinCardEstimate res;
  if (kind == JK::kInner && ctx != nullptr && ctx->group_rows.has_value() &&
      std::isfinite(*ctx->group_rows)) {
    res.inner_full = std::max(0.0, *ctx->group_rows);
    res.out_rows = RowEstimate(res.inner_full);
    if (!residual || eqs.empty()) {
      res.inner_equi_only = res.inner_full;
    } else {
      res.inner_equi_only =
          JoinCardinality(left, right, eqs, nullptr, null_safe, ctx, memo);
    }
    if (!eqs.empty()) {
      res.left_unique =
          IsJoinSideUniqueOnEquiKeys(left, right, eqs, true, null_safe, memo);
      res.right_unique =
          IsJoinSideUniqueOnEquiKeys(right, left, eqs, false, null_safe, memo);
    }
    return res;
  }
  res.inner_equi_only =
      JoinCardinality(left, right, eqs, nullptr, null_safe, ctx, memo);
  res.residual_fac = EstimateResidualSelectivity(left, right, residual);
  res.inner_full =
      res.residual_fac == 0.0 ? 0.0 : res.inner_equi_only * res.residual_fac;
  if (!eqs.empty()) {
    res.left_unique =
        IsJoinSideUniqueOnEquiKeys(left, right, eqs, true, null_safe, memo);
    res.right_unique =
        IsJoinSideUniqueOnEquiKeys(right, left, eqs, false, null_safe, memo);
  }
  const size_t lr_sz = RowEstimate(left.estimated_rows);
  const size_t rr_sz = RowEstimate(right.estimated_rows);
  const size_t m_sz = RowEstimate(res.inner_full);
  if (kind == JK::kLeftOuter || kind == JK::kFullOuter) {
    if (res.right_unique) {
      // Each left row matches at most one right row (including with a residual;
      // IsJoinSideUniqueOnEquiKeys already guards null-safe nullable keys and
      // collation coarsening), so |L semi R| == |L join R|.
      res.left_matched = std::min(lr_sz, m_sz);
    } else if (const auto ls =
                   EstimateSemiJoinRows(left, right, eqs, null_safe,
                                        res.residual_fac, res.inner_full, memo);
               ls.has_value()) {
      res.left_matched = std::min(lr_sz, RoundRowEstimate(*ls));
    }
  } else if (kind == JK::kSemi || kind == JK::kAnti ||
             kind == JK::kNullAwareAnti) {
    if (const auto ls =
            EstimateSemiJoinRows(left, right, eqs, null_safe, res.residual_fac,
                                 res.inner_full, memo);
        ls.has_value()) {
      res.left_matched = std::min(lr_sz, RoundRowEstimate(*ls));
    }
  }
  if (kind == JK::kRightOuter || kind == JK::kFullOuter) {
    if (res.left_unique) {
      res.right_matched = std::min(rr_sz, m_sz);
    } else {
      ColPairs swapped;
      swapped.reserve(eqs.size());
      for (const auto& [lk, rk] : eqs) {
        swapped.emplace_back(rk, lk);
      }
      if (const auto rs =
              EstimateSemiJoinRows(right, left, swapped, null_safe,
                                   res.residual_fac, res.inner_full, memo);
          rs.has_value()) {
        res.right_matched = std::min(rr_sz, RoundRowEstimate(*rs));
      }
    }
  }
  const bool first_ns =
      null_safe != nullptr && !null_safe->empty() && (*null_safe)[0];
  if (kind == JK::kNullAwareAnti && eqs.size() == 1 && rr_sz > 0 && !first_ns &&
      !residual) {
    if (const ColumnStats* rcs = FindColStats(right.plan, eqs[0].second);
        rcs != nullptr && rcs->IsMeasured() && rcs->NullCount() > 0) {
      res.out_rows = 0;
      return res;
    }
    if (const ColumnStats* lcs = FindColStats(left.plan, eqs[0].first);
        lcs != nullptr && lcs->IsMeasured() && lcs->NullCount() > 0) {
      const double l_tot = ToD(lcs->NonNullCount()) + ToD(lcs->NullCount());
      if (l_tot > 0.0) {
        const size_t l_nn_rows = std::min(
            lr_sz,
            RoundRowEstimate(ToD(lr_sz) * (ToD(lcs->NonNullCount()) / l_tot)));
        const size_t matched =
            std::min(l_nn_rows, res.left_matched.value_or(m_sz));
        res.out_rows = l_nn_rows - matched;
        return res;
      }
    }
  }
  res.out_rows = EstimatedJoinRowCount(kind, lr_sz, rr_sz, m_sz,
                                       res.left_matched, res.right_matched);
  if (kind == JK::kLeftOuter || kind == JK::kFullOuter) {
    res.unmatched_left =
        lr_sz - std::min(lr_sz, res.left_matched.value_or(m_sz));
  }
  if (kind == JK::kRightOuter || kind == JK::kFullOuter) {
    res.unmatched_right =
        rr_sz - std::min(rr_sz, res.right_matched.value_or(m_sz));
  }
  return res;
}

bool SamePhysicalJoinType(const Schema& lsc, const CN& l, const Schema& rsc,
                          const CN& r) {
  const Column* lc = FindCol(lsc, l);
  const Column* rc = FindCol(rsc, r);
  return lc != nullptr && rc != nullptr &&
         SamePhysicalJoinColumn(*lc, *rc, 0, false,
                                /*require_equal_top_collation=*/false);
}
bool IsBandCmp(BO op) {
  return op == BO::kLessThan || op == BO::kLessThanEquals ||
         op == BO::kGreaterThan || op == BO::kGreaterThanEquals;
}
bool IsSignedIntOrDate(const Column* col) {
  return col != nullptr && !col->IsUnsigned() &&
         (col->Type() == VT::kInt64 || col->Type() == VT::kDate);
}

bool ExtractSpanningBin(const Expr& conj, const Schema& lsc, const Schema& rsc,
                        CN* lc, CN* rc, BO* op_out, bool mirror = true,
                        bool disjoint = false) {
  if (!IsBin(conj)) {
    return false;
  }
  const auto& bin = conj->AsBinaryExpression();
  if (!IsCol(bin.Left()) || !IsCol(bin.Right())) {
    return false;
  }
  const CN& lhs = AsCol(bin.Left());
  const CN& rhs = AsCol(bin.Right());
  const bool ll = lsc.Offset(lhs) >= 0, rr = rsc.Offset(rhs) >= 0;
  const bool lr = lsc.Offset(rhs) >= 0, rl = rsc.Offset(lhs) >= 0;
  const bool fwd = ll && rr && (!disjoint || (!lr && !rl));
  const bool rev = !fwd && lr && rl && (!disjoint || (!ll && !rr));
  if (!fwd && !rev) {
    return false;
  }
  *lc = fwd ? lhs : rhs;
  *rc = fwd ? rhs : lhs;
  *op_out = (rev && mirror) ? FlipComparison(bin.Op()) : bin.Op();
  return true;
}

template <typename Fn>
bool AnySpanningBin(const Expr& pred, const Plan& l, const Plan& r, Fn&& fn) {
  const Schema& ls = l->GetSchema();
  const Schema& rs = r->GetSchema();
  return rg::any_of(SplitConjuncts(pred), [&](const Expr& conj) {
    CN lc, rc;
    BO op = BO::kEquals;
    return ExtractSpanningBin(conj, ls, rs, &lc, &rc, &op, false) &&
           fn(ls, lc, rs, rc, op);
  });
}
bool HasCompatEquiPair(const Expr& pred, const Plan& l, const Plan& r) {
  return AnySpanningBin(
      pred, l, r,
      [](const Schema& ls, const CN& lc, const Schema& rs, const CN& rc,
         BO op) {
        return (op == BO::kEquals || op == BO::kIsNotDistinctFrom) &&
               SamePhysicalJoinType(ls, lc, rs, rc);
      });
}

c::MemoryBudget MakeMemBudget(size_t budget_bytes, size_t row_bytes) {
  c::MemoryBudget b;
  b.max_memory_bytes = ToD(budget_bytes);
  b.row_size_bytes = ToD(row_bytes);
  return b;
}
size_t DefaultOpMemBudget(const RC& ctx) noexcept {
  return c::DefaultPlannerOperatorMemoryBudgetBytes(
      ctx.concurrent_blocking_ops);
}
size_t EffectiveHashJoinMemoryBudgetBytes(const RC& ctx) noexcept {
  const size_t bb =
      c::EffectiveOperatorMemoryBudgetBytes(ctx, DefaultOpMemBudget(ctx));
  return cost_model::CapHashJoinMemoryBudgetBytes(
      bb, QueryMemoryBudget::Global().Limit(),
      ctx.operator_memory_budget_bytes > 0);
}
template <typename Policy>
Policy MakeMemPolicy(const Schema& sc, const RC& ctx, size_t def_b,
                     size_t def_r) {
  Policy m;
  m.memory_budget_bytes = c::EffectiveOperatorMemoryBudgetBytes(ctx, def_b);
  m.estimated_row_bytes = c::EffectiveEstimatedRowBytes(ctx, sc, def_r);
  return m;
}
SortMemoryPolicy MakeSortMem(const Schema& sc, const RC& ctx) {
  return MakeMemPolicy<SortMemoryPolicy>(sc, ctx, DefaultOpMemBudget(ctx),
                                         kSortEstimatedRowBytes);
}
AggregateMemoryPolicy MakeAggMem(const Schema& sc, const RC& ctx) {
  return MakeMemPolicy<AggregateMemoryPolicy>(sc, ctx, DefaultOpMemBudget(ctx),
                                              kAggregateEstimatedRowBytes);
}
double SpillCost(c::OperatorCostKind k, double rows, const auto& m) {
  return c::EstimateMemorySpillCost(
      k, rows, MakeMemBudget(m.memory_budget_bytes, m.estimated_row_bytes));
}
// Unified 1x per-spilled-stream I/O cost shared across Sort, HashAgg,
// HashDistinct, SetOp, Window, TopN, IncrementalSort, BitmapScan,
// MultiIndexCoveringScan, and explicit per-stream HashJoin build/probe pricing.
double SpillStreamCost(double rows, const c::MemoryBudget& mb) {
  return c::EstimateMemorySpillCost(c::OperatorCostKind::kSort, rows, mb);
}
double SpillStreamCost(double rows, const auto& m) {
  return SpillStreamCost(
      rows, MakeMemBudget(m.memory_budget_bytes, m.estimated_row_bytes));
}
size_t HashJoinRowBytesForMemory(const RC& ctx, const Schema& sc) {
  return c::EffectiveEstimatedRowBytes(ctx, sc, kSortEstimatedRowBytes);
}
double RowWidthScale(const RC& ctx, const Schema& sc, size_t fallback_bytes) {
  const double rb = ToD(c::EffectiveEstimatedRowBytes(ctx, sc, fallback_bytes));
  return std::sqrt(std::max(1.0, rb / 128.0));
}
double SortCmpCost(double r) {
  return r * std::log2(std::max(2.0, r)) *
         cost_model::kDefaultWeights.sort_compare;
}
cost_model::PlanCost SortPlanCost(double rows, const Schema& sc, const RC& ctx,
                                  const SortMemoryPolicy& m) {
  return c::EstimateSortPlanCost(
      rows, sc, ctx,
      MakeMemBudget(m.memory_budget_bytes, m.estimated_row_bytes));
}

bool SatisfiesExprsCollation(const Plan& plan, const Exprs& exprs,
                             const std::vector<Collation>* colls) {
  if (plan == nullptr) {
    return false;
  }
  const size_t skip = std::min(exprs.size(), plan->PinnedOrderSkip(exprs));
  for (size_t i = skip; i < exprs.size(); ++i) {
    const bool want_ci = colls != nullptr && i < colls->size() &&
                         (*colls)[i] == Collation::kCaseInsensitive;
    if ((plan->OrderCollationAt(i - skip) == Collation::kCaseInsensitive) !=
        want_ci) {
      return false;
    }
  }
  return true;
}

std::vector<Collation> CollationsOfExprs(const Exprs& exprs, const Schema& sc) {
  std::vector<Collation> out;
  out.reserve(exprs.size());
  for (const Expr& e : exprs) {
    out.push_back(CollationOfExpression(e, sc));
  }
  return out;
}

c::GroupId ResolveChildGroup(const Memo& memo, const BP& ch, const LE& le,
                             size_t idx) noexcept {
  if (ch.group < memo.GroupCount()) {
    return memo.FindGroup(ch.group);
  }
  if (idx < le.children.size() && le.children[idx] < memo.GroupCount()) {
    return memo.FindGroup(le.children[idx]);
  }
  return c::kInvalidGroup;
}

bool HasOrderDfsaFacts(const c::LogicalProperties& lp) noexcept {
  return !lp.constant_column_ids.Empty() ||
         !lp.typed_equivalence_classes.empty() ||
         !lp.functional_dependencies.empty() || !lp.not_null_column_ids.Empty();
}

uint64_t HashPlanScOrderSig(const Schema& sc) noexcept {
  uint64_t h = SplitMix64(0x504c414e53434f52ULL ^ sc.ColumnCount());
  h = HashCombine64(h, std::hash<std::string_view>{}(sc.Name()));
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const Column& c = sc.GetColumn(i);
    h = HashCombine64(h, std::hash<std::string_view>{}(c.Name().schema));
    h = HashCombine64(h, std::hash<std::string_view>{}(c.Name().name));
    const uint64_t flags = (static_cast<uint64_t>(c.GetCollation()) << 1U) |
                           static_cast<uint64_t>(c.IsNotNull() ? 1U : 0U);
    h = HashCombine64(h, SplitMix64(flags));
  }
  return h;
}

bool MatchesPlanScOrderSig(const StatsFilterCache::PlanScGroupCtx& entry,
                           uint64_t schema_hash, const Schema& sc) noexcept {
  if (entry.schema_hash != schema_hash ||
      entry.cols.size() != sc.ColumnCount() || entry.schema_name != sc.Name()) {
    return false;
  }
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const Column& c = sc.GetColumn(i);
    const auto& s = entry.cols[i];
    if (s.collation != c.GetCollation() || s.not_null != c.IsNotNull() ||
        s.schema != c.Name().schema || s.name != c.Name().name) {
      return false;
    }
  }
  return true;
}

template <typename Fn>
auto WithSharedOrderDfsa(const RC* ctx, const Memo& memo, GroupId canon_gid,
                         const c::Group& grp, const Schema& plan_sc, Fn&& fn) {
  if (ctx != nullptr && ctx->stats_filter_cache != nullptr) {
    auto& b = ctx->stats_filter_cache->order_binding;
    if (b.dfsa != nullptr && b.memo == &memo && b.get_base_ctx != nullptr) {
      const size_t rev = memo.Revision();
      if (b.revision != rev) {
        b.table_schema_only.clear();
        b.plan_sc_ctx.clear();
        b.plan_sc_entries = 0;
        b.revision = rev;
      }
      const c::LogicalProperties& lp = grp.logical_properties;
      const StatsFilterCache::GroupVersion ver{
          .filter_version = grp.filter_version,
          .merge_epoch = grp.merge_epoch,
          .fd_count = lp.functional_dependencies.size(),
          .tec_count = lp.typed_equivalence_classes.size()};
      if (lp.functional_dependencies.empty()) {
        ++b.cache_hits;
        return fn(*b.dfsa, b.get_base_ctx(b.engine_ctx, canon_gid));
      }
      if (const auto tit = b.table_schema_only.find(canon_gid);
          tit != b.table_schema_only.end() && tit->second == ver) {
        ++b.cache_hits;
        return fn(*b.dfsa, b.get_base_ctx(b.engine_ctx, canon_gid));
      }
      const uint64_t sh = HashPlanScOrderSig(plan_sc);
      if (const auto pit = b.plan_sc_ctx.find(canon_gid);
          pit != b.plan_sc_ctx.end()) {
        for (auto& entry : pit->second) {
          if (entry.ver == ver && MatchesPlanScOrderSig(entry, sh, plan_sc)) {
            ++b.cache_hits;
            return fn(*b.dfsa, entry.ctx);
          }
        }
      }
      c::OrderDfsa::GroupContext built;
      bool used_plan_sc = false;
      c::PopulateOrderDfsaGroupContext(memo, grp, &plan_sc, &built,
                                       &used_plan_sc);
      ++b.context_builds;
      if (!used_plan_sc) {
        b.table_schema_only[canon_gid] = ver;
        return fn(*b.dfsa, b.get_base_ctx(b.engine_ctx, canon_gid));
      }
      if (b.plan_sc_entries >= StatsFilterCache::kMaxPlanScOrderEntries) {
        b.plan_sc_ctx.clear();
        b.plan_sc_entries = 0;
      }
      StatsFilterCache::PlanScGroupCtx entry;
      entry.ver = ver;
      entry.schema_hash = sh;
      entry.schema_name = plan_sc.Name();
      entry.cols.reserve(plan_sc.ColumnCount());
      for (size_t i = 0; i < plan_sc.ColumnCount(); ++i) {
        const Column& c = plan_sc.GetColumn(i);
        entry.cols.push_back(
            StatsFilterCache::PlanScColSig{.schema = c.Name().schema,
                                           .name = c.Name().name,
                                           .collation = c.GetCollation(),
                                           .not_null = c.IsNotNull()});
      }
      entry.ctx = std::move(built);
      auto& bucket = b.plan_sc_ctx[canon_gid];
      bucket.push_back(std::move(entry));
      ++b.plan_sc_entries;
      return fn(*b.dfsa, bucket.back().ctx);
    }
  }
  c::OrderDfsa dfsa;
  c::OrderDfsa::GroupContext gctx;
  c::PopulateOrderDfsaGroupContext(memo, grp, &plan_sc, &gctx);
  return fn(dfsa, gctx);
}

bool OrderSatisfiedWithDfsa(const Memo* memo, GroupId child_gid,
                            const Plan& plan, const Exprs& exprs,
                            const Bools& asc, const OptBools& nf,
                            const std::vector<Collation>* colls,
                            bool* proven_by_dfsa = nullptr,
                            const RC* ctx = nullptr) {
  if (proven_by_dfsa != nullptr) {
    *proven_by_dfsa = false;
  }
  if (!plan) {
    return false;
  }
  if (exprs.empty()) {
    return true;
  }
  if (SatisfiesExprsCollation(plan, exprs, colls) &&
      plan->IsOrderedBy(exprs, asc, nf)) {
    return true;
  }
  if (plan->NodeKind() == PlanKind::kEmpty) {
    if (proven_by_dfsa != nullptr) {
      *proven_by_dfsa = true;
    }
    return true;
  }
  if (memo == nullptr || child_gid >= memo->GroupCount()) {
    return false;
  }
  const GroupId canon_gid = memo->FindGroup(child_gid);
  const c::Group& grp = memo->Get(canon_gid);
  if (!HasOrderDfsaFacts(grp.logical_properties)) {
    return false;
  }
  const Schema& sc = plan->GetSchema();
  std::vector<c::OrderAtom> req_atoms;
  req_atoms.reserve(exprs.size());
  for (size_t i = 0; i < exprs.size(); ++i) {
    const Collation coll = (colls != nullptr && i < colls->size())
                               ? (*colls)[i]
                               : CollationOfExpression(exprs[i], sc);
    const ExpressionBase* u = coll != Collation::kNone
                                  ? plan_detail::UnwrapCollateKey(exprs[i])
                                  : exprs[i].get();
    if (!u || u->Type() != TT::kColumnValue) {
      return false;
    }
    const CN& col_name = u->AsColumnValue().GetColumnName();
    const auto cid = c::ResolveOrderColumnId(*memo, grp, col_name, sc.Name());
    if (!cid.has_value() || !c::SearchEngine::PlanPreservesColumnIdentity(
                                *memo, grp, *plan, col_name, *cid)) {
      return false;
    }
    const bool asc_i = i < asc.size() ? asc[i] : true;
    const bool nf_i = (i < nf.size() && nf[i].has_value()) ? *nf[i] : asc_i;
    req_atoms.push_back(
        c::OrderAtom{*cid, asc_i, nf_i, c::CanonicalOrderCollation(coll)});
  }
  std::vector<c::OrderAtom> prov_atoms;
  (void)c::ExtractProvidedOrderAtoms(*memo, grp, *plan, &prov_atoms);
  const bool satisfied = WithSharedOrderDfsa(
      ctx, *memo, canon_gid, grp, sc,
      [&](c::OrderDfsa& dfsa, c::OrderDfsa::GroupContext& gctx) {
        const uint32_t prov_state = dfsa.Intern(prov_atoms);
        const uint32_t req_state = dfsa.Intern(req_atoms);
        return prov_state != c::OrderDfsa::kOverflowState &&
               req_state != c::OrderDfsa::kOverflowState &&
               dfsa.Satisfies(gctx, prov_state, req_state);
      });
  if (!satisfied) {
    return false;
  }
  if (proven_by_dfsa != nullptr) {
    *proven_by_dfsa = true;
  }
  return true;
}

bool DeliversProbeOrder(const Memo* memo, GroupId left_gid, const Plan& p,
                        const Cols& cols,
                        const std::vector<Collation>* colls = nullptr,
                        const RC* ctx = nullptr) {
  if (!p || cols.empty()) {
    return false;
  }
  const Exprs exprs = ToColumnExprs(cols);
  const Bools asc(cols.size(), true);
  if (colls == nullptr) {
    if (p->IsOrderedBy(exprs, asc)) {
      return true;
    }
    const std::vector<Collation> eff_colls =
        CollationsOfExprs(exprs, p->GetSchema());
    return OrderSatisfiedWithDfsa(memo, left_gid, p, exprs, asc, {}, &eff_colls,
                                  nullptr, ctx);
  }
  return OrderSatisfiedWithDfsa(memo, left_gid, p, exprs, asc, {}, colls,
                                nullptr, ctx);
}

bool EnsureOrderedInput(
    Plan* plan, double rows, const Exprs& ord,
    const std::vector<Collation>* colls, const RC& ctx, double* cost,
    double unknown_rows_floor = 0.0, const Bools* asc = nullptr,
    const std::vector<std::optional<bool>>* nulls_first = nullptr,
    cost_model::PlanCost* sort_bd = nullptr, const Memo* memo = nullptr,
    GroupId child_gid = c::kInvalidGroup) {
  const Bools eff_asc = asc != nullptr ? *asc : Bools(ord.size(), true);
  const std::vector<std::optional<bool>> eff_nf =
      nulls_first != nullptr ? *nulls_first
                             : std::vector<std::optional<bool>>{};
  if (OrderSatisfiedWithDfsa(memo, child_gid, *plan, ord, eff_asc, eff_nf,
                             colls, nullptr, &ctx)) {
    return true;
  }
  std::vector<SortKey> keys;
  keys.reserve(ord.size());
  for (size_t i = 0; i < ord.size(); ++i) {
    keys.push_back({ord[i], eff_asc[i],
                    i < eff_nf.size() ? eff_nf[i] : std::nullopt,
                    colls != nullptr ? (*colls)[i] : Collation::kNone});
  }
  const bool measured_zero = unknown_rows_floor > 0.0 && rows == 0.0 &&
                             (*plan)->GetStats().IsMeasured();
  const SortMemoryPolicy m = MakeSortMem((*plan)->GetSchema(), ctx);
  *plan = MakeSortPlan(std::move(*plan), std::move(keys), rows, m);
  // Only apply unknown_rows_floor when stats are unmeasured/NaN so a measured
  // empty (0-row) input is not charged for 1,000 rows.
  const double raw_rows = (unknown_rows_floor > 0.0 && !measured_zero &&
                           (std::isnan(rows) || rows < 1.0))
                              ? unknown_rows_floor
                              : rows;
  const double cost_rows =
      (std::isnan(raw_rows) || raw_rows < 0.0) ? 0.0 : raw_rows;
  const cost_model::PlanCost sc =
      SortPlanCost(cost_rows, (*plan)->GetSchema(), ctx, m);
  *cost += sc.total;
  if (sort_bd != nullptr) {
    *sort_bd += sc;
  }
  return false;
}

bool ShouldUseHybridHashJoinForPlan(double brows, const Schema& bsc,
                                    const RC& ctx,
                                    c::MemoryBudget* bout = nullptr) {
  const size_t rb = HashJoinRowBytesForMemory(ctx, bsc);
  const size_t lim = EffectiveHashJoinMemoryBudgetBytes(ctx);
  if (bout != nullptr) {
    *bout = MakeMemBudget(lim, rb);
  }
  return cost_model::ShouldUseHybridHashJoin(brows, ToD(rb), ToD(lim));
}

double EstimateHashJoinSpillCost(double br, const Schema& bsc, double pr,
                                 const Schema& psc, const RC& ctx,
                                 const c::MemoryBudget& ht_budget) {
  return cost_model::EstimateHashJoinSpillCost(cost_model::HashJoinCostInput{
      .build_rows = br,
      .probe_rows = pr,
      .build_row_bytes = ToD(HashJoinRowBytesForMemory(ctx, bsc)),
      .probe_row_bytes = ToD(HashJoinRowBytesForMemory(ctx, psc)),
      .mem_budget_bytes = ht_budget.max_memory_bytes,
      .io_spill_cost_multiplier = ht_budget.io_spill_cost_multiplier,
  });
}

double DynamicFilterSurvivalRate(const Plan& build, const Cols& bcols,
                                 double brows, const Plan& probe,
                                 const Cols& pcols, double prows) {
  if (!(brows >= 1.0) || !(prows >= 1.0) || !std::isfinite(brows) ||
      !std::isfinite(prows)) {
    return 1.0;
  }
  const double bd = JoinKeyDomainEstimate(build, bcols);
  const double pd = JoinKeyDomainEstimate(probe, pcols);
  const double eb = bd >= 1.0 ? std::min(bd, brows) : brows;
  const bool pjoin = probe && probe->NodeKind() == PlanKind::kProduct;
  const double ep = (!pjoin && pd >= 1.0) ? std::min(pd, prows) : prows;
  double surv = std::clamp(eb / ep, 0.0, 1.0);
  if (!build || !probe) {
    return surv;
  }
  for (size_t i = 0; i < std::min(bcols.size(), pcols.size()); ++i) {
    const auto* bc = FindColStats(build, bcols[i]);
    const auto* pc = FindColStats(probe, pcols[i]);
    if (bc == nullptr || pc == nullptr || pc->Unmeasured()) {
      continue;
    }
    const double tot = ToD(pc->NonNullCount() + pc->NullCount());
    double ub = tot > 0.0 ? ToD(pc->NonNullCount()) / tot : 1.0;
    if (bc != pc && !bc->Unmeasured() && bc->Type() == pc->Type() &&
        bc->Type() != VT::kArray && !bc->LowestValues().empty() &&
        !bc->HighestValues().empty() && !pc->LowestValues().empty() &&
        !pc->HighestValues().empty() && pc->NonNullCount() > 0) {
      const Value& lo = bc->LowestValues().front().value;
      const Value& hi = bc->HighestValues().back().value;
      if (!lo.IsNull() && !hi.IsNull() && lo.type == pc->Type() &&
          hi.type == pc->Type() &&
          (bc->Type() != VT::kDouble ||
           (std::isfinite(lo.value.double_value) &&
            std::isfinite(hi.value.double_value)))) {
        const auto& pc_lo_f = pc->LowestValues().front();
        const auto& pc_hi_f = pc->HighestValues().back();
        const Collation coll = CollationOf(pc->CollationId());
        auto cmp_fast = [&](const Value& a, const Value& b) -> int {
          if (a.type == VT::kInt64 && b.type == VT::kInt64 &&
              a.IsUnsigned() == b.IsUnsigned()) {
            if (a.IsUnsigned()) {
              const auto ua = static_cast<uint64_t>(a.value.int_value);
              const auto ubv = static_cast<uint64_t>(b.value.int_value);
              return ua < ubv ? -1 : (ua > ubv ? 1 : 0);
            }
            return a.value.int_value < b.value.int_value
                       ? -1
                       : (a.value.int_value > b.value.int_value ? 1 : 0);
          }
          return CompareUnderCollation(a, b, coll);
        };
        const bool pc_bounds_ok =
            !pc_lo_f.truncated && !pc_hi_f.truncated &&
            !pc_lo_f.value.IsNull() && !pc_hi_f.value.IsNull() &&
            pc_lo_f.value.type == pc->Type() &&
            pc_hi_f.value.type == pc->Type() &&
            (pc->Type() != VT::kDouble ||
             (std::isfinite(pc_lo_f.value.value.double_value) &&
              std::isfinite(pc_hi_f.value.value.double_value)));
        if (pc_bounds_ok && cmp_fast(lo, pc_lo_f.value) <= 0 &&
            cmp_fast(hi, pc_hi_f.value) >= 0) {
          // Build range covers the entire probe domain: range factor is 1.0.
        } else if (pc_bounds_ok && (cmp_fast(hi, pc_lo_f.value) < 0 ||
                                    cmp_fast(lo, pc_hi_f.value) > 0)) {
          ub = 0.0;
        } else {
          ub *= std::clamp(
              pc->EstimateRange(lo, true, hi, true) / ToD(pc->NonNullCount()),
              0.0, 1.0);
        }
      }
    }
    surv = std::min(surv, std::clamp(ub, 0.0, 1.0));
  }
  return std::clamp(surv, 0.0, 1.0);
}

enum class FilterProbe { kOther, kGrouped, kUnionAll };

FilterProbe FilterProbeKind(const Plan& p) {
  const PlanBase* cur = p.get();
  while (cur != nullptr) {
    switch (cur->NodeKind()) {
      case PlanKind::kRelationRename:
        cur = static_cast<const RelationRenamePlan*>(cur)->GetSource().get();
        break;
      case PlanKind::kProjection:
        cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
        break;
      case PlanKind::kSelection:
        cur = static_cast<const SelectionPlan*>(cur)->Src().get();
        break;
      case PlanKind::kAggregation: {
        const auto* agg = static_cast<const AggregationPlan*>(cur);
        return !agg->GroupKeys().empty() &&
                       agg->OrderCollation() != Collation::kCaseInsensitive
                   ? FilterProbe::kGrouped
                   : FilterProbe::kOther;
      }
      case PlanKind::kSetOperation: {
        const auto* set = static_cast<const SetOperationPlan*>(cur);
        return set->Operation() == SetOperationKind::kUnionAll &&
                       set->OrderKeys().empty()
                   ? FilterProbe::kUnionAll
                   : FilterProbe::kOther;
      }
      case PlanKind::kDerivedInput:
        return static_cast<const DerivedInputPlan*>(cur)
                       ->GroupDomains()
                       .has_value()
                   ? FilterProbe::kGrouped
                   : FilterProbe::kOther;
      default:
        return FilterProbe::kOther;
    }
  }
  return FilterProbe::kOther;
}

double ScaleNdvForFilterD(double base_ndv, double prev_rows,
                          double next_rows) noexcept {
  if (!(base_ndv >= 1.0) || !(next_rows >= 1.0) || !std::isfinite(base_ndv) ||
      !std::isfinite(prev_rows) || !std::isfinite(next_rows)) {
    return base_ndv;
  }
  if (prev_rows <= next_rows) {
    return std::min(base_ndv, next_rows);
  }
  if (base_ndv <= 1.0) {
    return 1.0;
  }
  if (base_ndv >= prev_rows) {
    return next_rows;
  }
  const double p = next_rows / prev_rows;
  if (p >= 1.0) {
    return std::min(base_ndv, next_rows);
  }
  const double mult = prev_rows / base_ndv;
  const double expected = base_ndv * (-std::expm1(mult * std::log1p(-p)));
  if (!std::isfinite(expected) || expected <= 1.0) {
    return 1.0;
  }
  return std::min(std::min(base_ndv, next_rows), std::max(1.0, expected));
}

double EffectiveBuildDomain(const Plan& build, const Cols& bcols,
                            double brows) {
  double bd = JoinKeyDomainEstimate(build, bcols);
  if (bd >= 1.0 && build && build->AccessRowCount() > 0) {
    const double base_rows = ToD(build->AccessRowCount());
    // Apply Yao/Cardenas scaling only when `GetStats()` still reflects the
    // unscaled base relation (`Rows() == AccessRowCount()`) to avoid
    // double-scaling already-filtered stats.
    if (brows < base_rows &&
        build->GetStats().LiveRows() == build->AccessRowCount()) {
      bd = ScaleNdvForFilterD(bd, base_rows, brows);
    }
    return std::min(bd, brows);
  }
  return brows;
}

bool DynamicFilterIsProfitable(const Plan& build, const Cols& bcols,
                               double brows, const Plan& probe,
                               const Cols& pcols, double prows, const RC& ctx,
                               double* delta_out) {
  const auto probe_kind = FilterProbeKind(probe);
  const bool grouped_probe = probe_kind == FilterProbe::kGrouped;
  const double eff_prows =
      grouped_probe ? std::max(prows, ToD(probe->AccessRowCount())) : prows;
  if (!(brows >= 1.0) || !(eff_prows > brows) || !std::isfinite(brows) ||
      !std::isfinite(eff_prows) ||
      ShouldUseHybridHashJoinForPlan(
          brows, build ? build->GetSchema() : Schema{}, ctx)) {
    return false;
  }
  // A nearly complete build domain rarely removes foreign keys. Avoid
  // filtering early across aggregation or paying for every UNION ALL scan.
  if (probe_kind != FilterProbe::kOther && build &&
      build->AccessRowCount() > 0 &&
      ToD(build->EmitRowCount()) >= 0.9 * ToD(build->AccessRowCount())) {
    return false;
  }
  double surv =
      DynamicFilterSurvivalRate(build, bcols, brows, probe, pcols, prows);
  if (grouped_probe && !pcols.empty()) {
    Plan cur_plan = probe;
    std::vector<std::optional<CN>> traced(pcols.begin(), pcols.end());
    bool trace_ok = true;
    while (cur_plan != nullptr && trace_ok &&
           cur_plan->NodeKind() != PlanKind::kAggregation) {
      if (cur_plan->NodeKind() == PlanKind::kRelationRename) {
        const auto* rn = static_cast<const RelationRenamePlan*>(cur_plan.get());
        const Schema& cur_sc = cur_plan->GetSchema();
        cur_plan = rn->GetSource();
        const Schema& src_sc = cur_plan->GetSchema();
        for (auto& tc : traced) {
          if (!tc.has_value()) {
            trace_ok = false;
            break;
          }
          const int off = cur_sc.Offset(*tc);
          if (off >= 0 && static_cast<size_t>(off) < src_sc.ColumnCount()) {
            tc = src_sc.GetColumn(off).Name();
          } else {
            trace_ok = false;
            break;
          }
        }
      } else if (cur_plan->NodeKind() == PlanKind::kProjection) {
        const auto* pr = static_cast<const ProjectionPlan*>(cur_plan.get());
        const Schema& cur_sc = cur_plan->GetSchema();
        cur_plan = pr->GetSource();
        for (auto& tc : traced) {
          if (!tc.has_value()) {
            trace_ok = false;
            break;
          }
          const int off = cur_sc.Offset(*tc);
          if (off >= 0 && static_cast<size_t>(off) < pr->Columns().size() &&
              pr->Columns()[off].expression &&
              pr->Columns()[off].expression->Type() == TT::kColumnValue) {
            tc = pr->Columns()[off].expression->AsColumnValue().GetColumnName();
          } else {
            trace_ok = false;
            break;
          }
        }
      } else if (cur_plan->NodeKind() == PlanKind::kSelection) {
        cur_plan = static_cast<const SelectionPlan*>(cur_plan.get())->Src();
      } else if (cur_plan->NodeKind() == PlanKind::kDerivedInput) {
        const auto& domains =
            static_cast<const DerivedInputPlan*>(cur_plan.get())
                ->GroupDomains();
        if (domains.has_value()) {
          const Schema& cur_sc = cur_plan->GetSchema();
          std::vector<int> seen_offs;
          double child_dom = 1.0;
          bool all_ok = true;
          for (const auto& tc : traced) {
            const int off = tc.has_value() ? cur_sc.Offset(*tc) : -1;
            if (off < 0 || static_cast<size_t>(off) >= domains->size()) {
              all_ok = false;
              break;
            }
            if (rg::find(seen_offs, off) != seen_offs.end()) {
              continue;
            }
            seen_offs.push_back(off);
            const double d = (*domains)[off];
            if (!(d >= 1.0) || !std::isfinite(d)) {
              all_ok = false;
              break;
            }
            child_dom *= d;
          }
          if (all_ok && !seen_offs.empty() && child_dom >= 1.0) {
            const double eb = EffectiveBuildDomain(build, bcols, brows);
            surv = std::clamp(eb / child_dom, 0.0, 1.0);
          }
        }
        cur_plan = nullptr;
      } else {
        cur_plan = nullptr;
      }
    }
    if (cur_plan != nullptr && trace_ok) {
      const auto* agg = static_cast<const AggregationPlan*>(cur_plan.get());
      if (agg->Child() && !agg->GroupKeys().empty()) {
        // Accept any probe key subset `pcols ⊆ agg->GroupKeys()`.
        Cols matched_gcols;
        bool all_in_group_keys = true;
        for (const auto& tc : traced) {
          if (!tc.has_value()) {
            all_in_group_keys = false;
            break;
          }
          const CN* matched = nullptr;
          for (const NamedExpression& gk : agg->GroupKeys()) {
            if (!gk.expression || gk.expression->Type() != TT::kColumnValue) {
              continue;
            }
            const CN& gcn = gk.expression->AsColumnValue().GetColumnName();
            const bool name_match =
                (!gk.name.empty() && IdentifierEquals(gk.name, tc->name)) ||
                IdentifierEquals(gcn.name, tc->name);
            if (name_match &&
                (tc->schema.empty() || gcn.schema.empty() ||
                 IdentifierEquals(gcn.schema, tc->schema) ||
                 (!gk.name.empty() && IdentifierEquals(gk.name, tc->name)))) {
              matched = &gcn;
              break;
            }
          }
          if (matched == nullptr) {
            all_in_group_keys = false;
            break;
          }
          if (rg::find(matched_gcols, *matched) == matched_gcols.end()) {
            matched_gcols.push_back(*matched);
          }
        }
        if (all_in_group_keys && !matched_gcols.empty()) {
          double child_dom = JoinKeyDomainEstimate(agg->Child(), matched_gcols);
          const double eb = EffectiveBuildDomain(build, bcols, brows);
          if (child_dom >= 1.0) {
            surv = std::clamp(eb / child_dom, 0.0, 1.0);
          }
        }
      }
    }
  }
  const double prunable = eff_prows * (1.0 - std::clamp(surv, 0.0, 1.0));
  const double max_surv = (grouped_probe && eff_prows >= 1024.0) ? 0.75 : 0.5;
  if (surv > max_surv || prunable <= 0.0) {
    return false;
  }
  *delta_out = (brows * kDynamicFilterBuildRowCost) +
               (eff_prows * kDynamicFilterProbeMembershipCost) -
               (prunable * kDynamicFilterPrunedRowSaving);
  return *delta_out < 0.0;
}

bool CanAcceptDynamicFilterProbe(const Memo& memo, const BP& probe) {
  if (!probe.plan ||
      (probe.group != c::kInvalidGroup && probe.group < memo.GroupCount() &&
       memo.Get(probe.group).sample_barrier)) {
    return false;
  }
  if (FilterProbeKind(probe.plan) != FilterProbe::kOther) {
    return true;
  }
  const PlanBase* cur = probe.plan.get();
  while (cur != nullptr) {
    switch (cur->NodeKind()) {
      case PlanKind::kRelationRename: {
        const auto* rn = static_cast<const RelationRenamePlan*>(cur);
        if (rn->IsSharedCte()) {
          return false;
        }
        cur = rn->GetSource().get();
        break;
      }
      case PlanKind::kProjection:
        cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
        break;
      case PlanKind::kSelection:
        cur = static_cast<const SelectionPlan*>(cur)->Src().get();
        break;
      case PlanKind::kFullScan:
      case PlanKind::kIndexScan:
      case PlanKind::kIndexOnlyScan:
        return true;
      case PlanKind::kProduct: {
        const auto* prod = static_cast<const ProductPlan*>(cur);
        return prod->Kind() == JK::kInner ||
               (prod->Kind() == JK::kSemi && !prod->BuildLeft());
      }
      default:
        return false;
    }
  }
  return false;
}

bool CollectDirectBaseScanFiltersImpl(const Memo& memo, GroupId gid,
                                      bool allow_filter,
                                      std::unordered_set<GroupId>* visited,
                                      Exprs* filters_out) {
  if (gid >= memo.GroupCount() || !visited->insert(gid).second) {
    return false;
  }
  const auto& grp = memo.Get(gid);
  if (grp.sample_barrier) {
    return false;
  }
  if (filters_out != nullptr && grp.filter &&
      ContainsVolatileCall(grp.filter)) {
    return false;
  }
  for (const auto& e : grp.expressions) {
    if (e.operation == LO::kScan) {
      if (filters_out != nullptr && grp.filter) {
        filters_out->push_back(grp.filter);
      }
      return true;
    }
  }
  if (allow_filter) {
    for (const auto& e : grp.expressions) {
      if (e.operation != LO::kSelection || e.children.size() != 1 ||
          !e.predicate || !*e.predicate) {
        continue;
      }
      if (filters_out != nullptr && ContainsVolatileCall(*e.predicate)) {
        continue;
      }
      const size_t saved = filters_out != nullptr ? filters_out->size() : 0;
      if (CollectDirectBaseScanFiltersImpl(memo, e.children[0], true, visited,
                                           filters_out)) {
        if (filters_out != nullptr) {
          if (grp.filter) {
            filters_out->push_back(grp.filter);
          }
          filters_out->push_back(*e.predicate);
        }
        return true;
      }
      if (filters_out != nullptr) {
        filters_out->resize(saved);
      }
    }
  }
  return false;
}

bool IsDirectBaseScanGroup(const Memo& memo, GroupId gid, bool allow_filter,
                           Exprs* filters_out = nullptr) {
  std::unordered_set<GroupId> visited;
  return CollectDirectBaseScanFiltersImpl(memo, gid, allow_filter, &visited,
                                          filters_out);
}

std::string FindTableRelation(const RC& ctx, const Table* tbl) {
  for (const auto& [rel, t] : ctx.tables) {
    if (t.get() == tbl) {
      return rel;
    }
  }
  return {};
}

struct LookupRangeCand {
  CN left_col, right_phys;
  BO op = BO::kEquals;
  Expr conj;
};

std::vector<LookupRangeCand> FindLookupRanges(const Exprs& conjs,
                                              const Schema& lsc,
                                              const Schema& rsc, const CN& rkey,
                                              const CN& rkey_phys) {
  std::vector<LookupRangeCand> found;
  bool have_lo = false, have_hi = false;
  for (const Expr& conj : conjs) {
    CN lc, rc;
    BO op = BO::kEquals;
    if (!ExtractSpanningBin(conj, lsc, rsc, &lc, &rc, &op, true) ||
        !IsBandCmp(op) || rc != rkey) {
      continue;
    }
    const BO rop = FlipComparison(op);
    bool& slot = IsLowerLookupRange(rop) ? have_lo : have_hi;
    if (!slot) {
      slot = true;
      found.push_back({std::move(lc), rkey_phys, rop, conj});
      if (have_lo && have_hi) {
        break;
      }
    }
  }
  return found;
}

struct EquiSplit {
  ColPairs pairs;
  Cols lcols, rcols;
  Bools null_safe;
  Exprs equi, residuals;
};

EquiSplit SplitEquiJoin(const Expr& pred, const Schema& lsc, const Schema& rsc,
                        bool allow_ns, bool check_coll,
                        const Plan& lplan = nullptr,
                        const Plan& rplan = nullptr,
                        bool allow_cross_transitive = true) {
  EquiSplit out;
  const Exprs all = SplitConjuncts(pred);
  StrSet seen;
  const size_t ln = lsc.ColumnCount();
  const size_t rn = rsc.ColumnCount();
  bool dsu_ready = false;
  bool has_non_ns = false;
  EquiDsu ldsu;
  EquiDsu rdsu;
  EquiDsu cross_dsu;
  auto init_dsu = [&]() {
    dsu_ready = true;
    if (lplan && lplan->GetSchema().ColumnCount() == ln) {
      ldsu = CollectPlanEquiClasses(lplan);
    }
    if (rplan && rplan->GetSchema().ColumnCount() == rn) {
      rdsu = CollectPlanEquiClasses(rplan);
    }
    // Cross-side transitivity is valid only when ON is 2-valued (TRUE vs
    // NOT TRUE); for 3VL joins (kNullAwareAnti / null-aware kMark),
    // `a=c AND a=d AND b=c AND b=d` differs between FALSE and UNKNOWN when
    // `a IS NULL, b=1, c=1, d=2`.
    if (allow_cross_transitive && ln <= kMaxEquiDsuCols &&
        rn <= kMaxEquiDsuCols) {
      cross_dsu = EquiDsu(ln + rn);
      for (size_t i = 0; i < ldsu.parent.size(); ++i) {
        const size_t r = ldsu.Find(i);
        if (r != i) {
          cross_dsu.Unite(r, i);
        }
      }
      for (size_t i = 0; i < rdsu.parent.size(); ++i) {
        const size_t r = rdsu.Find(i);
        if (r != i) {
          cross_dsu.Unite(ln + r, ln + i);
        }
      }
      for (size_t j = 0; j < out.lcols.size(); ++j) {
        if (out.null_safe[j]) {
          continue;
        }
        const int jlo = lsc.Offset(out.lcols[j]);
        const int jro = rsc.Offset(out.rcols[j]);
        if (SameEquivJoinColumnsOnPlans(lplan, lsc, jlo, rplan, rsc, jro)) {
          cross_dsu.Unite(ToSz(jlo), ln + ToSz(jro));
        }
      }
    }
  };
  for (const Expr& conj : all) {
    CN lc, rc;
    BO op = BO::kEquals;
    if (!ExtractSpanningBin(conj, lsc, rsc, &lc, &rc, &op, false)) {
      continue;
    }
    const bool ns = op == BO::kIsNotDistinctFrom;
    if ((op != BO::kEquals && !(allow_ns && ns)) ||
        !SamePhysicalJoinType(lsc, lc, rsc, rc) ||
        (check_coll && !MergeJoinCollationCompatible(lsc, lc, rsc, rc))) {
      continue;
    }
    bool dup = false;
    const int lo = !ns ? lsc.Offset(lc) : -1;
    const int ro = !ns ? rsc.Offset(rc) : -1;
    bool same_ec_col = false;
    if (!ns && has_non_ns && lo >= 0 && ro >= 0) {
      for (size_t j = 0; j < out.lcols.size(); ++j) {
        if (out.null_safe[j]) {
          continue;
        }
        if (lo == lsc.Offset(out.lcols[j]) && ro == rsc.Offset(out.rcols[j])) {
          dup = true;
          break;
        }
      }
      if (!dup) {
        same_ec_col =
            SameEquivJoinColumnsOnPlans(lplan, lsc, lo, rplan, rsc, ro);
      }
      if (!dup && same_ec_col) {
        if (!dsu_ready) {
          init_dsu();
        }
        if (!cross_dsu.parent.empty()) {
          dup = cross_dsu.Same(ToSz(lo), ln + ToSz(ro));
        } else {
          for (size_t j = 0; j < out.lcols.size(); ++j) {
            if (out.null_safe[j]) {
              continue;
            }
            const int jlo = lsc.Offset(out.lcols[j]);
            const int jro = rsc.Offset(out.rcols[j]);
            if (jlo < 0 || jro < 0) {
              continue;
            }
            const bool l_same = lo == jlo || ldsu.Same(ToSz(lo), ToSz(jlo));
            const bool r_same = ro == jro || rdsu.Same(ToSz(ro), ToSz(jro));
            if (l_same && r_same &&
                SameEquivJoinColumnsOnPlans(lplan, lsc, jlo, rplan, rsc, jro)) {
              dup = true;
              break;
            }
          }
        }
      }
    }
    seen.insert(conj->ToString());
    if (dup) {
      continue;
    }
    if (!ns) {
      has_non_ns = true;
      if (dsu_ready && same_ec_col && !cross_dsu.parent.empty()) {
        cross_dsu.Unite(ToSz(lo), ln + ToSz(ro));
      }
    }
    out.lcols.push_back(lc);
    out.rcols.push_back(rc);
    out.pairs.emplace_back(std::move(lc), std::move(rc));
    out.null_safe.push_back(ns);
    out.equi.push_back(conj);
  }
  if (pred) {
    for (const Expr& conj : all) {
      if (!seen.contains(conj->ToString())) {
        out.residuals.push_back(conj);
      }
    }
  }
  return out;
}

std::pair<std::string, const TS*> ResolveRightScanStats(const RC& ctx,
                                                        const Table* rtbl,
                                                        const c::Group& group) {
  // Both index join alternatives bypass the right plan. An opaque derived
  // relation can expose the same ScanSource as another alias while still
  // owning filters or projections that are absent from the outer memo.
  if (!rtbl || group.relations.size() != 1) return {{}, nullptr};
  const auto& rel = group.relations.front();
  auto table = ctx.tables.find(rel);
  auto stats = ctx.statistics.find(rel);
  if (table == ctx.tables.end() || table->second.get() != rtbl ||
      stats == ctx.statistics.end())
    return {{}, nullptr};
  return {rel, stats->second.get()};
}

bool FlipParachuteCostOp(BO op, BO* out) noexcept {
  switch (op) {
    case BO::kEquals:
    case BO::kNotEquals:
      *out = op;
      return true;
    case BO::kLessThan:
      *out = BO::kGreaterThan;
      return true;
    case BO::kLessThanEquals:
      *out = BO::kGreaterThanEquals;
      return true;
    case BO::kGreaterThan:
      *out = BO::kLessThan;
      return true;
    case BO::kGreaterThanEquals:
      *out = BO::kLessThanEquals;
      return true;
    default:
      return false;
  }
}

bool HasEnforcedParachuteFkEdge(const Table& child_table, slot_t child_fk_col,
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
    if (child_schema.Offset(CN("", fk.child_columns[0])) ==
            static_cast<int>(child_fk_col) &&
        parent_schema.Offset(CN("", fk.parent_columns[0])) ==
            static_cast<int>(parent_pk_col)) {
      return true;
    }
  }
  return false;
}

bool ExtractParachuteCostPred(const Expr& expr, const Plan& parent_plan,
                              const Table& parent_table, slot_t* attr_col_out,
                              ParachutePredicate* pred_out) {
  if (!expr) {
    return false;
  }
  const Schema& tbl_schema = parent_table.GetSchema();
  auto resolve_col = [&](const Expr& node, slot_t* tcol_out) -> bool {
    if (!node || !IsCol(node)) {
      return false;
    }
    const Table* tbl = nullptr;
    int slot = TraceColumnToBaseSlot(parent_plan, AsCol(node), &tbl);
    if (slot < 0 || tbl != &parent_table) {
      // Memo group filters may use physical or unqualified column names.
      slot = tbl_schema.Offset(AsCol(node));
      if (slot < 0 && !AsCol(node).schema.empty()) {
        slot = tbl_schema.Offset(CN("", AsCol(node).name));
      }
    }
    if (slot < 0 || ToSz(slot) >= tbl_schema.ColumnCount()) {
      return false;
    }
    *tcol_out = ToSlot(slot);
    return true;
  };
  if (expr->Type() == TT::kUnaryExp) {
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
        .op = BO::kEquals,
        .value = 0,
        .is_unsigned = col.IsUnsigned(),
    };
    return true;
  }
  if (expr->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& bin = expr->AsBinaryExpression();
  BO dummy = BO::kEquals;
  if (!FlipParachuteCostOp(bin.Op(), &dummy)) {
    return false;
  }
  slot_t tcol = 0;
  const Value* lit = nullptr;
  BO op = bin.Op();
  if (resolve_col(bin.Left(), &tcol) && bin.Right() &&
      bin.Right()->Type() == TT::kConstantValue) {
    lit = &bin.Right()->AsConstantValue().GetValue();
  } else if (resolve_col(bin.Right(), &tcol) && bin.Left() &&
             bin.Left()->Type() == TT::kConstantValue &&
             FlipParachuteCostOp(bin.Op(), &op)) {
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

// Estimates the fraction of child TLCS blocks surviving Parachute FK block
// pruning from predicates on the parent side. Mirrors
// `AttachParachuteDirection` in `executor/pipeline_lowering.cpp` and fails
// closed to 1.0 whenever Parachute metadata is absent, stale, or inapplicable.
double EstimateParachuteSurvivalOneDir(const Memo& memo, const BP& child_side,
                                       const Cols& child_cols,
                                       const BP& parent_side,
                                       const Cols& parent_cols,
                                       const Bools& key_null_safe,
                                       GroupId parent_fallback_grp) {
  if (!child_side.plan || !parent_side.plan || child_cols.empty() ||
      parent_cols.empty()) {
    return 1.0;
  }
  const size_t nkeys = std::min(child_cols.size(), parent_cols.size());
  const Table* child_tbl = nullptr;
  const PlanBase* child_leaf = nullptr;
  const Table* parent_tbl = nullptr;
  const PlanBase* parent_leaf = nullptr;
  std::vector<std::pair<slot_t, slot_t>> fk_pairs;
  for (size_t ki = 0; ki < nkeys; ++ki) {
    if (ki < key_null_safe.size() && key_null_safe[ki]) {
      continue;
    }
    const Table* ctbl = nullptr;
    const PlanBase* cleaf = nullptr;
    const int cslot =
        TraceColumnToBaseSlot(child_side.plan, child_cols[ki], &ctbl, &cleaf);
    const Table* ptbl = nullptr;
    const PlanBase* pleaf = nullptr;
    const int pslot =
        TraceColumnToBaseSlot(parent_side.plan, parent_cols[ki], &ptbl, &pleaf);
    if (cslot < 0 || pslot < 0 || ctbl == nullptr || ptbl == nullptr ||
        cleaf == nullptr || pleaf == nullptr ||
        cleaf->NodeKind() != PlanKind::kFullScan ||
        pleaf->NodeKind() != PlanKind::kFullScan || ptbl->FirstPageId() == 0) {
      continue;
    }
    if (!HasEnforcedParachuteFkEdge(*ctbl, ToSlot(cslot), *ptbl,
                                    ToSlot(pslot))) {
      continue;
    }
    if (child_tbl == nullptr) {
      child_tbl = ctbl;
      child_leaf = cleaf;
      parent_tbl = ptbl;
      parent_leaf = pleaf;
    } else if (ctbl != child_tbl || ptbl != parent_tbl) {
      continue;
    }
    fk_pairs.emplace_back(ToSlot(cslot), ToSlot(pslot));
  }
  if (fk_pairs.empty() || child_tbl == nullptr || parent_tbl == nullptr ||
      child_leaf == nullptr || parent_leaf == nullptr) {
    return 1.0;
  }
  const auto tlcs = child_tbl->GetBackingTlcsStore();
  if (!tlcs || tlcs->BlockCount() == 0 ||
      !tlcs->HasAuxSection(TlcsFile::kAuxTagParachute)) {
    return 1.0;
  }
  const auto idx_or = tlcs->GetOrDecodeParachute();
  if (!idx_or.HasValue() || !idx_or.Value() ||
      idx_or.Value()->entries.empty()) {
    return 1.0;
  }
  const ParachuteIndex& parachute = *idx_or.Value();

  // Gather candidate parent predicates from SelectionPlans above parent_leaf,
  // FullScanPlan peek compares, and the parent memo group's filter.
  std::vector<std::pair<slot_t, ParachutePredicate>> parent_preds;
  for (const PlanBase* cur = parent_side.plan.get(); cur != nullptr;) {
    if (cur->NodeKind() == PlanKind::kSelection) {
      const auto* sel = static_cast<const SelectionPlan*>(cur);
      if (sel->Predicate()) {
        for (const Expr& conj : SplitConjuncts(sel->Predicate())) {
          slot_t attr_col = 0;
          ParachutePredicate pred;
          if (ExtractParachuteCostPred(conj, parent_side.plan, *parent_tbl,
                                       &attr_col, &pred)) {
            parent_preds.emplace_back(attr_col, pred);
          }
        }
      }
      cur = sel->Src().get();
    } else if (cur->NodeKind() == PlanKind::kRelationRename) {
      const auto* rn = static_cast<const RelationRenamePlan*>(cur);
      if (rn->IsSharedCte()) {
        return 1.0;
      }
      cur = rn->GetSource().get();
    } else if (cur->NodeKind() == PlanKind::kProjection) {
      cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
    } else if (cur->NodeKind() == PlanKind::kFullScan) {
      const auto* fscan = static_cast<const FullScanPlan*>(cur);
      const Schema& psc = parent_tbl->GetSchema();
      for (const IntegerPeekCompare& peek : fscan->PeekCompares()) {
        BO dummy = BO::kEquals;
        if (peek.column >= psc.ColumnCount() ||
            !FlipParachuteCostOp(peek.op, &dummy)) {
          continue;
        }
        const Column& acol = psc.GetColumn(peek.column);
        if (!IsParachuteSupportedType(acol.Type()) || acol.IsUnsigned() ||
            acol.IsBool()) {
          continue;
        }
        parent_preds.emplace_back(
            peek.column, ParachutePredicate{.kind = ParachutePredKind::kCompare,
                                            .op = peek.op,
                                            .value = peek.constant,
                                            .is_unsigned = false});
      }
      break;
    } else {
      break;
    }
  }
  const GroupId eff_parent_grp = (parent_side.group != c::kInvalidGroup &&
                                  parent_side.group < memo.GroupCount())
                                     ? parent_side.group
                                     : parent_fallback_grp;
  if (eff_parent_grp != c::kInvalidGroup &&
      eff_parent_grp < memo.GroupCount()) {
    const auto& pgrp = memo.Get(eff_parent_grp);
    if (pgrp.filter) {
      for (const Expr& conj : SplitConjuncts(pgrp.filter)) {
        slot_t attr_col = 0;
        ParachutePredicate pred;
        if (ExtractParachuteCostPred(conj, parent_side.plan, *parent_tbl,
                                     &attr_col, &pred)) {
          parent_preds.emplace_back(attr_col, pred);
        }
      }
    }
  }
  if (parent_preds.empty()) {
    return 1.0;
  }

  const uint64_t parent_gen = parent_tbl->LayoutGeneration();
  std::vector<std::pair<const ParachuteEntry*, ParachuteCompiledFilter>>
      compiled;
  for (const auto& [child_fk_col, parent_pk_col] : fk_pairs) {
    for (const auto& [attr_col, pred] : parent_preds) {
      if (attr_col == parent_pk_col) {
        continue;
      }
      const ParachuteEntry* entry = parachute.FindEntry(
          child_fk_col, parent_tbl->FirstPageId(), parent_pk_col, attr_col);
      if (entry == nullptr || entry->parent_layout_generation == 0 ||
          (parent_gen != 0 && entry->parent_layout_generation != parent_gen)) {
        continue;
      }
      const ParachutePredicate single[1] = {pred};
      ParachuteCompiledFilter cf =
          ParachuteCompiledFilter::Compile(*entry, single);
      compiled.emplace_back(entry, std::move(cf));
    }
  }
  if (compiled.empty()) {
    return 1.0;
  }
  const uint32_t blks = tlcs->BlockCount();
  const uint32_t step = blks <= 64 ? 1 : (blks + 63) / 64;
  uint32_t sampled = 0;
  uint32_t matched = 0;
  for (uint32_t b = 0; b < blks; b += step, ++sampled) {
    bool keep = true;
    for (const auto& [entry, cf] : compiled) {
      if (!cf.MayMatchBlock(*entry, b)) {
        keep = false;
        break;
      }
    }
    if (keep) {
      ++matched;
    }
  }
  if (sampled == 0 || matched >= sampled) {
    return 1.0;
  }
  return std::clamp(ToD(matched) / ToD(sampled), 0.05, 1.0);
}

// Counts inner/right-built-semi join hops below a probe subtree that can
// receive transitive RPT / Yannakakis+ semi-join Bloom transfers. Fails closed
// (returns 0) on sample barriers, shared CTEs, outer/anti/full joins, or
// blocking operators that break RPT transfer chains.
size_t CountRptEligibleProbeJoins(const Plan& probe, size_t depth = 0) {
  if (!probe || depth > 16) {
    return 0;
  }
  switch (probe->NodeKind()) {
    case PlanKind::kRelationRename: {
      const auto* rn = static_cast<const RelationRenamePlan*>(probe.get());
      return rn->IsSharedCte()
                 ? 0
                 : CountRptEligibleProbeJoins(rn->GetSource(), depth + 1);
    }
    case PlanKind::kProjection:
      return CountRptEligibleProbeJoins(
          static_cast<const ProjectionPlan*>(probe.get())->GetSource(),
          depth + 1);
    case PlanKind::kSelection:
      return CountRptEligibleProbeJoins(
          static_cast<const SelectionPlan*>(probe.get())->Src(), depth + 1);
    case PlanKind::kProduct: {
      const auto* prod = static_cast<const ProductPlan*>(probe.get());
      if (prod->PrefersBatchNestedLoop() || prod->LeftKeys().empty() ||
          rg::any_of(prod->KeyNullSafe(), std::identity{})) {
        return 0;
      }
      if (prod->Kind() == JK::kInner) {
        return 1 + CountRptEligibleProbeJoins(prod->Left(), depth + 1) +
               CountRptEligibleProbeJoins(prod->Right(), depth + 1);
      }
      if (prod->Kind() == JK::kSemi && !prod->BuildLeft()) {
        return 1 + CountRptEligibleProbeJoins(prod->Left(), depth + 1);
      }
      return 0;
    }
    default:
      return 0;
  }
}

// Estimates the calibrated multi-hop semi-join transfer credit from
// `plan/rpt_transfer_pass.cpp` (RPT / Yannakakis+) when a selective in-memory
// build side joins into a multi-join probe subtree (>= 3 relations). Avoids
// double-counting with single-hop DynamicFilter.
double EstimateRptTransferCredit(const Memo& memo, const BP& build_bp,
                                 const Cols& bcols, double b_r,
                                 const BP& probe_bp, const Cols& pcols,
                                 double q_r, double cur_cost, double hj_dfac,
                                 bool df_active) {
  if (platform::EnvTruthy("TINYLAMB_DISABLE_RPT") || !build_bp.plan ||
      !probe_bp.plan || bcols.empty() || pcols.empty() || !(b_r >= 1.0) ||
      !(q_r >= 1.0) || !(cur_cost > 0.0) || !std::isfinite(cur_cost)) {
    return 0.0;
  }
  if (probe_bp.group != c::kInvalidGroup &&
      probe_bp.group < memo.GroupCount() &&
      memo.Get(probe_bp.group).sample_barrier) {
    return 0.0;
  }
  const size_t nkeys = std::min(bcols.size(), pcols.size());
  const Schema& bsc = build_bp.plan->GetSchema();
  const Schema& psc = probe_bp.plan->GetSchema();
  for (size_t i = 0; i < nkeys; ++i) {
    const Column* b = FindCol(bsc, bcols[i]);
    const Column* p = FindCol(psc, pcols[i]);
    if (b == nullptr || p == nullptr || !IsTransferableKeyType(*b) ||
        !IsTransferableKeyType(*p) || b->Type() != p->Type() ||
        b->IsUnsigned() != p->IsUnsigned()) {
      return 0.0;
    }
    const Collation bc_coll = CollationOf(b->GetCollation());
    const Collation pc_coll = CollationOf(p->GetCollation());
    const bool b_ci = bc_coll == Collation::kCaseInsensitive;
    const bool p_ci = pc_coll == Collation::kCaseInsensitive;
    if (b_ci != p_ci || !(bc_coll == Collation::kNone ||
                          pc_coll == Collation::kNone || bc_coll == pc_coll)) {
      return 0.0;
    }
  }
  const size_t probe_hops = CountRptEligibleProbeJoins(probe_bp.plan);
  if (probe_hops == 0) {
    return 0.0;
  }
  const double deep_rows = std::max(q_r, ToD(probe_bp.plan->AccessRowCount()));
  if (!(deep_rows > b_r)) {
    return 0.0;
  }
  const double probe_dom = JoinKeyDomainEstimate(probe_bp.plan, pcols);
  const double build_dom = EffectiveBuildDomain(build_bp.plan, bcols, b_r);
  if (!(probe_dom >= 1.0) || !std::isfinite(probe_dom) ||
      !std::isfinite(build_dom)) {
    return 0.0;
  }
  const double surv = std::clamp(build_dom / probe_dom, 0.0, 1.0);
  if (surv >= 0.75) {
    return 0.0;
  }
  const double transfer_overhead = (b_r * 0.15) + (q_r * 0.08);
  const double hop_scale = std::min(2.0, 0.5 + (0.35 * ToD(probe_hops)));
  const double gross_saving =
      df_active ? (deep_rows * (1.0 - surv) * 0.25 * hop_scale)
                : (deep_rows * (1.0 - surv) * 0.35 * hop_scale);
  const double net_saving = (gross_saving - transfer_overhead) * hj_dfac;
  if (!(net_saving > 0.0) || !std::isfinite(net_saving)) {
    return 0.0;
  }
  return std::min(cur_cost * 0.25, net_saving);
}

double EstimateMultiRelDepthUncertainty(std::span<const std::string> rels,
                                        const RC* ctx,
                                        bool fallback_unmeasured = false) {
  if (rels.size() < 2) {
    return 0.0;
  }
  bool any_unmeasured = false;
  bool any_found = false;
  double max_staleness = 0.0;
  if (ctx != nullptr) {
    for (const std::string& rel : rels) {
      const auto sit = ctx->statistics.find(rel);
      if (sit == ctx->statistics.end() || sit->second == nullptr) {
        continue;
      }
      any_found = true;
      const TS& st = *sit->second;
      if (!st.IsMeasured()) {
        any_unmeasured = true;
      } else if (st.ModificationCount() > 0) {
        max_staleness =
            std::max(max_staleness, ToD(st.ModificationCount()) /
                                        std::max(1.0, ToD(st.Rows())));
      }
    }
  }
  if (!any_found && fallback_unmeasured) {
    any_unmeasured = true;
  }
  // Multi-table groups without an applicable LpBound (outer joins, non-equi,
  // above aggregates, stale layout, or unprimed cache) retain a bounded,
  // logarithmic depth/staleness floor (0.20 at depth 1, capped at 0.60 for
  // fresh stats).
  const double join_depth = ToD(rels.size() - 1);
  double u = std::clamp(0.20 * std::log2(1.0 + join_depth), 0.0, 0.60);
  if (any_unmeasured) {
    u = std::max(u, 0.5) + std::clamp(0.15 * std::log2(join_depth), 0.0, 0.35);
  }
  if (max_staleness > 0.25) {
    u += std::clamp(0.25 * std::log2(1.0 + max_staleness), 0.0, 0.5);
  }
  return u;
}

double EstimateSideUncertainty(const Memo* memo, GroupId gid, const BP& side,
                               const RC* ctx,
                               std::optional<double>* lp_ub_out = nullptr) {
  if (lp_ub_out != nullptr) {
    lp_ub_out->reset();
  }
  if (memo == nullptr || ctx == nullptr || side.plan == nullptr ||
      side.plan->NodeKind() == PlanKind::kEmpty) {
    return 0.0;
  }
  const GroupId eff_gid =
      gid < memo->GroupCount()
          ? memo->FindGroup(gid)
          : (side.group < memo->GroupCount() ? memo->FindGroup(side.group)
                                             : c::kInvalidGroup);
  if (eff_gid >= memo->GroupCount()) {
    return 0.0;
  }
  const auto& mg = memo->Get(eff_gid);
  if (mg.relations.empty()) {
    return 0.0;
  }
  if (mg.relations.size() == 1) {
    if (!mg.filter) {
      return 0.0;
    }
    const auto sit = ctx->statistics.find(mg.relations[0]);
    if (sit != ctx->statistics.end() && sit->second != nullptr) {
      return EstimateSingleTableFilterUncertainty(*sit->second);
    }
    return 0.0;
  }
  if (ctx->ce_cache != nullptr && mg.tag.empty()) {
    if (const auto lp_ub = EvalCachedLpBoundSubset(ctx->ce_cache, mg.rel_bits);
        lp_ub.has_value() && std::isfinite(*lp_ub) && *lp_ub >= 0.0) {
      if (lp_ub_out != nullptr) {
        *lp_ub_out = *lp_ub;
      }
      const double est = std::max(1.0, side.estimated_rows);
      const double ratio = *lp_ub / est;
      if (ratio <= 4.0) {
        return 0.0;
      }
      return std::clamp(0.35 * std::log2(ratio / 4.0), 0.0, 2.0);
    }
  }
  double u = EstimateMultiRelDepthUncertainty(mg.relations, ctx);
  double cefb_scale = 1.0;
  if (ctx->cardinality_oracle &&
      ctx->cardinality_oracle(mg.relations).has_value()) {
    cefb_scale = 0.25;
  } else if (ctx->ce_feedback != nullptr && !mg.sample_barrier &&
             (ctx->ce_feedback->Size() > 0 ||
              ctx->ce_feedback->TemplateSize() > 0)) {
    std::vector<feedback::RelationInstance> instances;
    instances.reserve(mg.relations.size());
    bool all_tables = true;
    for (const std::string& rel : mg.relations) {
      const auto tit = ctx->tables.find(rel);
      if (tit == ctx->tables.end() || tit->second == nullptr) {
        all_tables = false;
        break;
      }
      instances.push_back(feedback::RelationInstance{
          .alias = rel,
          .physical_table = std::string(tit->second->GetSchema().Name()),
          .layout_generation =
              ctx->transaction != nullptr
                  ? ctx->transaction->TableLayoutEpoch(*tit->second)
                  : tit->second->LayoutGeneration(),
      });
    }
    if (all_tables) {
      auto probe_cefb = [&](LO op, const Exprs& preds) {
        Exprs conjs;
        for (const Expr& p : preds) {
          if (!p) {
            continue;
          }
          for (const Expr& conj : SplitConjuncts(p)) {
            if (conj) {
              conjs.push_back(conj);
            }
          }
        }
        if (cefb_scale > 0.25 && ctx->ce_feedback->Size() > 0) {
          if (const auto key = feedback::BuildCanonicalFeedbackKey(
                  static_cast<uint8_t>(op), instances, conjs);
              key.has_value()) {
            if (const auto obs = ctx->ce_feedback->Lookup(*key);
                obs.has_value() && std::isfinite(obs->observed_rows) &&
                obs->observed_rows >= 0.0) {
              cefb_scale = 0.25;
              return;
            }
          }
        }
        if (cefb_scale > 0.50 && ctx->ce_feedback->TemplateSize() > 0) {
          if (const auto tkey = feedback::BuildTemplateFeedbackKey(
                  static_cast<uint8_t>(op), instances, conjs);
              tkey.has_value()) {
            if (const auto mult =
                    ctx->ce_feedback->LookupTemplateMultiplier(*tkey);
                mult.has_value() && std::isfinite(*mult) && *mult > 0.0) {
              cefb_scale = 0.50;
            }
          }
        }
      };
      const bool base_card = mg.HasBaseCardinality();
      for (const LE& e : mg.expressions) {
        if (cefb_scale <= 0.25) {
          break;
        }
        if (e.operation == LO::kJoin && base_card && e.join_type == 0) {
          probe_cefb(LO::kJoin, memo->ConjunctsWithin(mg.rel_bits));
        } else if (e.operation == LO::kSelection && mg.tag != "having" &&
                   mg.tag != "qualify") {
          probe_cefb(LO::kSelection,
                     e.predicate.has_value() ? Exprs{*e.predicate} : Exprs{});
        } else if (e.operation == LO::kOuterJoin ||
                   e.operation == LO::kSemiJoin ||
                   e.operation == LO::kAntiJoin) {
          probe_cefb(e.operation,
                     e.predicate.has_value() ? Exprs{*e.predicate} : Exprs{});
        }
      }
    }
  }
  u *= cefb_scale;
  return std::clamp(u, 0.0, 1.5);
}

// Keep both endpoints from the same probe row. Marginal histograms alone
// cannot tell whether they are ordered, inverted, or strongly correlated.
std::optional<double> SampledIntervalSelectivity(const TS& left, size_t lo,
                                                 bool lo_inclusive, size_t hi,
                                                 bool hi_inclusive,
                                                 const ColumnStats& right) {
  const auto& sample = left.RowSampleDataPtr();
  if (!sample || sample->Empty() || sample->IsColumnElided(lo) ||
      sample->IsColumnElided(hi)) {
    return std::nullopt;
  }
  const double population = ToD(right.NonNullCount()) + ToD(right.NullCount());
  if (population == 0.0) {
    return std::nullopt;
  }
  double matches = 0.0;
  for (size_t i = 0; i < sample->rows.size(); ++i) {
    const Row& row = sample->rows[i];
    if (row.Count() != left.Columns() ||
        sample->IsCellTruncated(i, lo, left.Columns()) ||
        sample->IsCellTruncated(i, hi, left.Columns())) {
      return std::nullopt;
    }
    // NULL endpoints still count in the denominator. EstimateRange returns
    // zero for inverted intervals, excluded equal endpoints and NaNs.
    if (!row[lo].IsNull() && !row[hi].IsNull()) {
      matches +=
          right.EstimateRange(row[lo], lo_inclusive, row[hi], hi_inclusive);
    }
  }
  return std::clamp(matches / (ToD(sample->rows.size()) * population), 0.0,
                    1.0);
}

void AddIndexJoinAlts(const Memo& memo, GroupId rgrp, const Expr& pred,
                      const BP& left, const BP& right, const Plan& lchild,
                      const EquiSplit& eq, const Exprs& lpushed,
                      const Exprs& rpushed, double equi_est,
                      std::optional<size_t> equi_rows, const RC& ctx, Alts* out,
                      JK kind = JK::kInner, GroupId lgrp = c::kInvalidGroup) {
  if (kind != JK::kInner && kind != JK::kLeftOuter && kind != JK::kSemi &&
      kind != JK::kAnti) {
    return;
  }
  const Table* rtbl = right.plan->ScanSource();
  auto [rrel, rst] = ResolveRightScanStats(ctx, rtbl, memo.Get(rgrp));
  if (rst == nullptr) {
    return;
  }
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  const Schema& phys = rtbl->GetSchema();
  const auto to_phys = [&](const CN& col) {
    return (col.schema == rrel && rrel != phys.Name())
               ? CN(phys.Name(), col.name)
               : col;
  };
  std::vector<Column> renamed;
  renamed.reserve(phys.ColumnCount());
  for (size_t i = 0; i < phys.ColumnCount(); ++i) {
    Column col = phys.GetColumn(i);
    col.Name() = CN(rrel, col.Name().name);
    renamed.push_back(std::move(col));
  }
  const Schema decl_out = plan_detail::BuildJoinOutputSchema(
      lsc, Schema("", std::move(renamed)), kind);
  Cols rphys;
  for (const CN& col : eq.rcols) {
    rphys.push_back(to_phys(col));
  }
  const Exprs all_conj = pred ? SplitConjuncts(pred) : Exprs{};
  const StrSet pushed = ExprTextSet(lpushed);
  // IndexJoin bypasses the right child; retain right-pushed filters plus all
  // group filters and unpushed kSelection predicates along the path to kScan.
  Exprs inner_filters;
  if (!IsDirectBaseScanGroup(memo, rgrp, true, &inner_filters)) {
    return;
  }
  Exprs pool = all_conj;
  StrSet pooled = ExprTextSet(all_conj);
  DedupAppend(&pool, &pooled, rpushed);
  for (const Expr& inf : inner_filters) {
    if (!inf) {
      continue;
    }
    if (rg::any_of(inf->TouchedColumns(), [&](const CN& col) {
          return col.schema.empty() && lsc.Offset(col) >= 0;
        })) {
      return;
    }
    DedupAppend(&pool, &pooled, SplitConjuncts(inf));
  }
  const double l_rows = left.estimated_rows;
  for (size_t i = 0; i < rtbl->IndexCount(); ++i) {
    const Index& idx = rtbl->GetIndex(i);
    auto probe = DeriveLookupSeek(idx, phys, rphys, eq.lcols);
    if (!probe) {
      continue;
    }
    const size_t plen = probe->right_columns.size();
    if (!rg::all_of(std::views::iota(size_t{0}, plen), [&](size_t k) {
          const Column* rc = FindCol(phys, probe->right_columns[k]);
          const Column* lc = FindCol(lsc, probe->left_columns[k]);
          // An und:ci probe value matches keys all over a byte-ordered index.
          return !rc || !lc ||
                 (IsCi(*rc) ? lc->GetCollation() != kBinByte
                            : !DeclaresCiText(*rc) &&
                                  !ColumnMayHoldCiText(left.plan.get(),
                                                       probe->left_columns[k]));
        })) {
      continue;
    }
    StrSet enforced;
    for (const CN& kc : probe->right_columns) {
      const auto it = rg::find_if(
          eq.pairs, [&](const ColPair& p) { return to_phys(p.second) == kc; });
      if (it != eq.pairs.end()) {
        enforced.insert(eq.equi[ToSz(it - eq.pairs.begin())]->ToString());
      }
    }
    std::vector<LookupRangeCand> lranges;
    slot_t rslot = 0;
    if (plen < idx.sc_.key_.size() && idx.sc_.key_[plen] < phys.ColumnCount()) {
      rslot = idx.sc_.key_[plen];
      const CN& kp = phys.GetColumn(rslot).Name();
      lranges = FindLookupRanges(all_conj, lsc, rsc, CN(rrel, kp.name), kp);
    }
    const bool pt = lranges.empty() && plen == idx.sc_.key_.size();
    std::optional<JoinCardEstimate> non_inner_jce;
    if (kind != JK::kInner) {
      non_inner_jce = EstimateJoinOutput(kind, left, right, eq.pairs, nullptr,
                                         nullptr, &ctx, &memo);
    }
    auto irows =
        non_inner_jce.has_value()
            ? std::optional<size_t>(non_inner_jce->out_rows)
            : ((pt && idx.IsUnique() && equi_rows)
                   ? std::optional(std::min(*equi_rows, RowEstimate(l_rows)))
                   : equi_rows);
    auto join = make_shared<ProductPlan>(lchild, eq.lcols, *rtbl, idx, rphys,
                                         *rst, decl_out, irows, kind);
    size_t adopted_count = 0;
    Cols adopted_range_left_cols;
    std::vector<LookupRangeCand> adopted_ranges;
    for (const auto& r : lranges) {
      if (join->SetLookupRange(plen, r.left_col, r.right_phys, r.op)) {
        ++adopted_count;
        adopted_range_left_cols.push_back(r.left_col);
        adopted_ranges.push_back(r);
        enforced.insert(r.conj->ToString());
      }
    }
    Exprs lres;
    for (const Expr& conj : pool) {
      const std::string txt = conj->ToString();
      if (!enforced.contains(txt) && !pushed.contains(txt)) {
        lres.push_back(conj);
      }
    }
    if (kind != JK::kInner) {
      if (rg::any_of(lres, ExpressionContainsQuery)) {
        continue;
      }
      if (!lres.empty()) {
        bool collides = false;
        for (size_t ci = 0; ci < phys.ColumnCount(); ++ci) {
          if (lsc.Offset(phys.GetColumn(ci).Name()) >= 0) {
            collides = true;
            break;
          }
        }
        if (collides) {
          continue;
        }
        Exprs rewritten_lres;
        rewritten_lres.reserve(lres.size());
        for (const Expr& conj : lres) {
          rewritten_lres.push_back(RewriteQualifiers(conj, rrel, phys.Name()));
        }
        join->SetJoinNotes({}, CombineConjuncts(rewritten_lres));
      }
      non_inner_jce =
          EstimateJoinOutput(kind, left, right, eq.pairs, CombineOrNull(lres),
                             nullptr, &ctx, &memo);
      join->ApplyJoinCardinality(
          non_inner_jce->out_rows, non_inner_jce->unmatched_left,
          non_inner_jce->unmatched_right, non_inner_jce->left_unique,
          non_inner_jce->right_unique);
    }
    Plan lp = (kind != JK::kInner || lres.empty())
                  ? Plan(std::move(join))
                  : WrapSel(std::move(join), CombineConjuncts(lres));
    const GroupId eff_lgrp =
        lgrp < memo.GroupCount()
            ? memo.FindGroup(lgrp)
            : (left.group < memo.GroupCount() ? memo.FindGroup(left.group)
                                              : c::kInvalidGroup);
    std::vector<Collation> probe_colls;
    probe_colls.reserve(plen);
    for (size_t k = 0; k < plen; ++k) {
      const Column* rc = FindCol(phys, probe->right_columns[k]);
      const bool ci = idx.sc_.KeyCollation(k) == Collation::kCaseInsensitive ||
                      (rc != nullptr && IsCi(*rc));
      probe_colls.push_back(ci ? Collation::kCaseInsensitive
                               : Collation::kNone);
    }
    const double pfac =
        DeliversProbeOrder(&memo, eff_lgrp, left.plan, probe->left_columns,
                           &probe_colls, &ctx)
            ? kOrderedLookupProbeFactor
            : 1.0;
    const std::vector<size_t> pslots(
        idx.sc_.key_.begin(),
        idx.sc_.key_.begin() + static_cast<ptrdiff_t>(plen));
    const bool has_stats = rst->Rows() > 0;
    const double doms = std::max(1.0, rst->EstimateDistinctRows(pslots));
    const double base_per =
        ((pt && idx.StoresSingleValue()) ||
         ((kind == JK::kSemi || kind == JK::kAnti) && lres.empty()))
            ? 1.0
            : (has_stats ? std::max(1.0, ToD(rst->Rows()) / doms) : 16.0);
    const double heap_fetch = CalibratedHeapFetchCost(ctx, rtbl->GetSchema());
    const double bloat = IndexBloatFactor(*rst, idx);
    const double leaf_probe_scale = IndexLeafProbeScale(*rst, idx);
    const double multi_row_cf_pen =
        base_per > 1.0 ? (1.0 + ((IndexClusteringPenalty(*rst, idx) - 1.0) *
                                 std::min(1.0, (base_per - 1.0) / base_per)))
                       : 1.0;
    constexpr double kIndexProbeCost = 1.5;
    double probe_cpu =
        12.0 + (l_rows * pfac * kIndexProbeCost * bloat * leaf_probe_scale);
    const double base_crows =
        std::max(equi_est, std::max(1.0, l_rows) * base_per);
    const double unadopted_fetch = base_crows * heap_fetch * multi_row_cf_pen;
    const double unadopted_cost = probe_cpu + unadopted_fetch;
    double fetch_cost = unadopted_fetch;
    double cost = unadopted_cost;
    double range_sel = 1.0;
    if (adopted_count > 0) {
      const TS& lst = left.plan->GetStats();
      const bool l_ok = plan_detail::HasUsableMeasuredColumns(lst);
      const bool r_ok = has_stats && rst->IsMeasured() &&
                        ToSz(rslot) < rst->Columns() &&
                        ToSz(rslot) < phys.ColumnCount() &&
                        !rst->Column(ToSz(rslot)).Unmeasured();
      struct LeftColBand {
        int loff{-1};
        bool has_lo{false};
        bool lo_inc{false};
        bool has_hi{false};
        bool hi_inc{false};
        size_t count{0};
      };
      std::vector<LeftColBand> bands;
      for (const LookupRangeCand& r : adopted_ranges) {
        const int loff = lsc.Offset(r.left_col);
        // `r.op` is `R <op> L`, so `R < L` <=> `L - R > 0` (lower bound on
        // L - R in `EstimateAffineBandSelectivity`).
        const bool is_lo = r.op == BO::kLessThan || r.op == BO::kLessThanEquals;
        const bool inc =
            r.op == BO::kLessThanEquals || r.op == BO::kGreaterThanEquals;
        auto it = rg::find_if(bands, [&](const LeftColBand& b) noexcept {
          return b.loff == loff && loff >= 0;
        });
        if (it == bands.end()) {
          bands.push_back(LeftColBand{.loff = loff});
          it = bands.end() - 1;
        }
        if (is_lo) {
          it->has_lo = true;
          it->lo_inc = inc;
        } else {
          it->has_hi = true;
          it->hi_inc = inc;
        }
        ++it->count;
      }
      const auto eval_band_sel =
          [&](const LeftColBand& b) -> std::optional<double> {
        if (!r_ok || !l_ok || b.loff < 0 || ToSz(b.loff) >= lst.Columns() ||
            ToSz(b.loff) >= lsc.ColumnCount() ||
            lst.Column(ToSz(b.loff)).Unmeasured()) {
          return std::nullopt;
        }
        const Column& lcol = lsc.GetColumn(ToSz(b.loff));
        const Column& rcol = phys.GetColumn(ToSz(rslot));
        if (lcol.Type() != rcol.Type() ||
            lcol.IsUnsigned() != rcol.IsUnsigned()) {
          return std::nullopt;
        }
        const bool discrete = lcol.Type() == VT::kInt64 ||
                              lcol.Type() == VT::kDate ||
                              lcol.Type() == VT::kTime;
        return EstimateAffineBandSelectivity(lst.Column(ToSz(b.loff)),
                                             rst->Column(ToSz(rslot)), discrete,
                                             b.has_lo, /*d_lo=*/0.0L, b.lo_inc,
                                             b.has_hi, /*d_hi=*/0.0L, b.hi_inc);
      };
      bool handled_interval_pair = false;
      if (bands.size() == 2 && bands[0].loff >= 0 && bands[1].loff >= 0 &&
          bands[0].loff != bands[1].loff && l_ok) {
        // `has_hi && !has_lo` is `R >= L_lo` / `R > L_lo` (lower bound on R);
        // `has_lo && !has_hi` is `R <= L_hi` / `R < L_hi` (upper bound on R).
        const LeftColBand* lo_b = nullptr;
        const LeftColBand* hi_b = nullptr;
        for (const LeftColBand& b : bands) {
          if (b.has_hi && !b.has_lo) {
            lo_b = &b;
          } else if (b.has_lo && !b.has_hi) {
            hi_b = &b;
          }
        }
        if (lo_b != nullptr && hi_b != nullptr &&
            ToSz(lo_b->loff) < lst.Columns() &&
            ToSz(hi_b->loff) < lst.Columns()) {
          const ColumnStats& lcs_lo = lst.Column(ToSz(lo_b->loff));
          const ColumnStats& lcs_hi = lst.Column(ToSz(hi_b->loff));
          const bool r_lo_inc = lo_b->hi_inc;
          const bool r_hi_inc = hi_b->lo_inc;
          const auto col_bounds = [](const ColumnStats& cs)
              -> std::optional<std::pair<Value, Value>> {
            if (cs.Unmeasured() || cs.NonNullCount() == 0 ||
                cs.HasTruncatedValues()) {
              return std::nullopt;
            }
            if (const auto& mm = cs.MinMax(); mm.has_value() &&
                                              !mm->min_value.IsNull() &&
                                              !mm->max_value.IsNull()) {
              return std::pair{mm->min_value, mm->max_value};
            }
            if (!cs.LowestValues().empty() && !cs.HighestValues().empty()) {
              const Value& lo_v = cs.LowestValues().front().value;
              const Value& hi_v = cs.HighestValues().back().value;
              if (!lo_v.IsNull() && !hi_v.IsNull()) {
                return std::pair{lo_v, hi_v};
              }
            }
            return std::nullopt;
          };
          bool disjoint = false;
          if (const auto b_lo = col_bounds(lcs_lo), b_hi = col_bounds(lcs_hi);
              b_lo.has_value() && b_hi.has_value() &&
              b_lo->first.type == b_hi->second.type &&
              b_lo->first.type != VT::kDouble &&
              b_lo->first.IsUnsigned() == b_hi->second.IsUnsigned()) {
            const int cmp = CompareForOrderBy(b_lo->first, b_hi->second);
            if (cmp > 0 || (cmp == 0 && (!r_lo_inc || !r_hi_inc))) {
              disjoint = true;
            } else if (!r_lo_inc && !r_hi_inc &&
                       (b_lo->first.type == VT::kInt64 ||
                        b_lo->first.type == VT::kDate ||
                        b_lo->first.type == VT::kTime)) {
              const int64_t a = b_lo->first.value.int_value;
              const int64_t b = b_hi->second.value.int_value;
              if (b_lo->first.IsUnsigned()) {
                disjoint =
                    static_cast<uint64_t>(a) <
                        std::numeric_limits<uint64_t>::max() &&
                    static_cast<uint64_t>(a) + 1U == static_cast<uint64_t>(b);
              } else {
                disjoint =
                    a < std::numeric_limits<int64_t>::max() && a + 1 == b;
              }
            }
          }
          if (disjoint) {
            range_sel = 0.0;
            handled_interval_pair = true;
          } else if (const auto sampled =
                         r_ok ? SampledIntervalSelectivity(
                                    lst, ToSz(lo_b->loff), r_lo_inc,
                                    ToSz(hi_b->loff), r_hi_inc,
                                    rst->Column(ToSz(rslot)))
                              : std::nullopt) {
            range_sel = *sampled;
            handled_interval_pair = true;
          } else {
            const std::optional<double> sel_lo = eval_band_sel(*lo_b);
            const std::optional<double> sel_hi = eval_band_sel(*hi_b);
            if (sel_lo.has_value() && sel_hi.has_value()) {
              handled_interval_pair = true;
              const auto nn_frac = [](const ColumnStats& cs) noexcept {
                const double nn = ToD(cs.NonNullCount());
                const double tot = nn + ToD(cs.NullCount());
                return tot > 0.0 ? std::clamp(nn / tot, 0.0, 1.0) : 0.0;
              };
              const double nn_r = nn_frac(rst->Column(ToSz(rslot)));
              const double nn_lo = nn_frac(lcs_lo);
              const double nn_hi = nn_frac(lcs_hi);
              if (*sel_lo <= 0.0 || *sel_hi <= 0.0 || !(nn_r > 0.0) ||
                  !(nn_lo > 0.0) || !(nn_hi > 0.0)) {
                range_sel = 0.0;
              } else {
                // Condition on non-null inputs. Without a paired sample,
                // q_lo + q_hi - 1 is only a lower bound: inverted intervals
                // may cancel valid ones. Fall back to independence rather
                // than concluding that the intersection is empty.
                const double q_lo =
                    std::clamp(*sel_lo / (nn_lo * nn_r), 0.0, 1.0);
                const double q_hi =
                    std::clamp(*sel_hi / (nn_hi * nn_r), 0.0, 1.0);
                const double overlap = q_lo + q_hi - 1.0;
                range_sel =
                    std::clamp(nn_r * nn_lo * nn_hi *
                                   (overlap > 0.0 ? overlap : q_lo * q_hi),
                               0.0, std::min(*sel_lo, *sel_hi));
              }
            }
          }
        }
      }
      if (!handled_interval_pair) {
        for (const LeftColBand& b : bands) {
          const std::optional<double> sel = eval_band_sel(b);
          const double fallback =
              std::pow(1.0 / 3.0, static_cast<double>(b.count));
          range_sel *= std::clamp(sel.value_or(fallback), 0.0, 1.0);
        }
      }
      const double per = std::max(1.0, base_per * range_sel);
      const double crows =
          std::max(equi_est * range_sel, std::max(1.0, l_rows) * per);
      const double adopted_fetch =
          crows * heap_fetch * IndexClusteringPenalty(*rst, idx, rslot);
      // Adopting a trailing lookup range narrows the scanned slice and must
      // never make the same index costlier than leaving it as a residual.
      if (probe_cpu + adopted_fetch < unadopted_cost) {
        fetch_cost = adopted_fetch;
        cost = probe_cpu + adopted_fetch;
      }
    }
    const double orows = ToD(lp->EmitRowCount());
    // Diamond Hardened Joins (DHJ; `executor/pipeline_lowering.cpp`): when an
    // inner LookupJoin sits directly over a right-built in-memory inner
    // HashJoin and every lookup/equi/range key originates from the inner
    // HashJoin's probe (left) side, execution probes the index once per inner
    // probe row before expanding against the inner build side.
    if (kind == JK::kInner && lres.empty() && left.plan != nullptr &&
        left.plan->NodeKind() == PlanKind::kProduct) {
      const auto* inner_hj = static_cast<const ProductPlan*>(left.plan.get());
      if (inner_hj->RightIndex() == nullptr && !inner_hj->BuildLeft() &&
          inner_hj->Kind() == JK::kInner &&
          !rg::any_of(inner_hj->KeyNullSafe(), std::identity{}) &&
          !inner_hj->ResidualNote() && !inner_hj->PrefersSemiReduction() &&
          !inner_hj->PrefersBatchNestedLoop() &&
          inner_hj->GetHashJoinMode() != HashJoinMode::kHybrid &&
          inner_hj->Left() != nullptr) {
        const Schema& inner_probe_sc = inner_hj->Left()->GetSchema();
        const auto in_probe = [&](const CN& c) {
          return inner_probe_sc.Offset(c) >= 0;
        };
        const double inner_probe_rows = ToD(inner_hj->Left()->EmitRowCount());
        if (inner_probe_rows >= 1.0 && inner_probe_rows < l_rows &&
            std::isfinite(l_rows) &&
            rg::all_of(probe->left_columns, in_probe) &&
            rg::all_of(eq.lcols, in_probe) &&
            rg::all_of(adopted_range_left_cols, in_probe)) {
          const double fanout_ratio = inner_probe_rows / l_rows;
          const double dhj_probe_cpu =
              12.0 +
              (inner_probe_rows * pfac * kIndexProbeCost * bloat *
               leaf_probe_scale) +
              (std::max(0.0, orows) * 0.05);
          const double dhj_equi_est = equi_est * fanout_ratio;
          double dhj_fetch =
              std::max(dhj_equi_est, inner_probe_rows * base_per) * heap_fetch *
              multi_row_cf_pen;
          if (adopted_count > 0) {
            const double per = std::max(1.0, base_per * range_sel);
            const double crows =
                std::max(dhj_equi_est * range_sel, inner_probe_rows * per);
            const double adopted_dhj_fetch =
                crows * heap_fetch * IndexClusteringPenalty(*rst, idx, rslot);
            if (adopted_dhj_fetch < dhj_fetch) {
              dhj_fetch = adopted_dhj_fetch;
            }
          }
          if (dhj_probe_cpu + dhj_fetch < cost) {
            probe_cpu = dhj_probe_cpu;
            fetch_cost = dhj_fetch;
            cost = probe_cpu + fetch_cost;
          }
        }
      }
    }
    if (!ctx.cardinality_override.has_value() && l_rows > 0.0) {
      const double u_left =
          EstimateSideUncertainty(&memo, eff_lgrp, left, &ctx);
      if (u_left > 0.0) {
        const double robust_mult = 1.0 + (0.45 * u_left);
        probe_cpu *= robust_mult;
        fetch_cost *= robust_mult;
        cost = probe_cpu + fetch_cost;
      }
    }
    Alt alt = MkAlt(std::move(lp), cost, orows, left.cost);
    alt.cost_breakdown = {
        .total = cost, .cpu = probe_cpu, .rand_io = fetch_cost};
    out->push_back(std::move(alt));
  }
}

// A zero estimate can mean missing statistics. Do not price a Cartesian or
// nested-loop product as free against a keyed join in the same group. Keep
// the floor local to work costing so the output estimate and structural
// emptiness proofs are unchanged.
double CrossWorkRows(const BP& side) noexcept {
  return side.estimated_rows == 0 && side.plan->NodeKind() != PlanKind::kEmpty
             ? 1.0
             : side.estimated_rows;
}

Expr SafePrefixBeforeThrowingConjunct(const Expr& pred, const Schema& joined_sc,
                                      Exprs* suffix_residuals = nullptr) {
  if (!pred) {
    return {};
  }
  const Exprs all_conjs = SplitConjuncts(pred);
  Exprs safe_prefix;
  bool hit_throwing = false;
  for (const Expr& conj : all_conjs) {
    if (!hit_throwing && conj && SummarizeEffects(conj, &joined_sc).may_throw) {
      hit_throwing = true;
    }
    if (hit_throwing) {
      if (suffix_residuals != nullptr) {
        suffix_residuals->push_back(conj);
      }
    } else {
      safe_prefix.push_back(conj);
    }
  }
  return CombineOrNull(safe_prefix);
}

EquiSplit SplitNonInnerEquiJoin(const Expr& pred, const Schema& lsc,
                                const Schema& rsc, bool include_null_safe,
                                bool require_compatible, const Plan& lp,
                                const Plan& rp,
                                bool allow_cross_transitive = true) {
  EquiSplit eq;
  if (!pred) {
    return eq;
  }
  Exprs suffix_residuals;
  const Expr safe_prefix =
      SafePrefixBeforeThrowingConjunct(pred, lsc + rsc, &suffix_residuals);
  if (safe_prefix) {
    eq = SplitEquiJoin(safe_prefix, lsc, rsc, include_null_safe,
                       require_compatible, lp, rp, allow_cross_transitive);
  }
  eq.residuals.insert(eq.residuals.end(), suffix_residuals.begin(),
                      suffix_residuals.end());
  return eq;
}

// The projection of a derived table emits plain `k` where a decorrelated EXISTS
// still compares `d.k`, which hides the join key. Gives the build side of a
// semi, anti or mark join, whose columns nobody reads above it, the missing
// qualifier.
BP QualifyExistenceInput(const OptExpr& cond, const BP& left, const BP& right) {
  if (!cond || !*cond || !left.plan || !right.plan ||
      ExpressionContainsQuery(*cond)) {
    return right;
  }
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  std::string qualifier;
  for (const CN& col : (*cond)->TouchedColumns()) {
    if (lsc.Offset(col) >= 0) {
      continue;
    }
    size_t plain = 0;
    for (size_t i = 0; i < rsc.ColumnCount(); ++i) {
      const CN& name = rsc.GetColumn(i).Name();
      if (!name.schema.empty()) {
        return right;
      }
      plain += IdentifierEquals(name.name, col.name) ? 1 : 0;
    }
    if (col.schema.empty() || plain != 1 ||
        (!qualifier.empty() && !IdentifierEquals(qualifier, col.schema))) {
      return right;
    }
    qualifier = col.schema;
  }
  if (qualifier.empty()) {
    return right;
  }
  BP out = right;
  out.plan = make_shared<RelationRenamePlan>(right.plan, qualifier, "");
  return out;
}

bool SchemaHasUniqueCols(const Schema& sc) {
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    if (sc.Offset(sc.GetColumn(i).Name()) != static_cast<int>(i)) {
      return false;
    }
  }
  return true;
}

bool CanStripJoinedSchema(const Schema& lsc, const Schema& rsc, JK kind,
                          const CN& mark_column) {
  if (kind == JK::kSemi || kind == JK::kAnti || kind == JK::kNullAwareAnti) {
    return SchemaHasUniqueCols(lsc);
  }
  if (kind == JK::kMark) {
    return SchemaHasUniqueCols(lsc) && lsc.Offset(mark_column) < 0;
  }
  return SchemaHasUniqueCols(lsc + rsc);
}

bool ExprTouchesUnsigned(const Expr& e, const Schema& sc, int depth = 0) {
  if (!e || depth > 16) return true;
  switch (e->Type()) {
    case TT::kColumnValue: {
      const Column* c = FindCol(sc, AsCol(e));
      return c == nullptr || c->IsUnsigned();
    }
    case TT::kConstantValue:
      return e->AsConstantValue().GetValue().IsUnsigned();
    case TT::kUnaryExp:
      return ExprTouchesUnsigned(e->AsUnaryExpression().Child(), sc, depth + 1);
    case TT::kBinaryExp:
      return ExprTouchesUnsigned(e->AsBinaryExpression().Left(), sc,
                                 depth + 1) ||
             ExprTouchesUnsigned(e->AsBinaryExpression().Right(), sc,
                                 depth + 1);
    case TT::kFunctionCallExp:
      return rg::any_of(
          e->AsFunctionCallExpression().Args(),
          [&](const Expr& a) { return ExprTouchesUnsigned(a, sc, depth + 1); });
    case TT::kCastExp: {
      const std::string& t = e->AsCastExpression().TargetTypeName();
      if (IdentifierEquals(t, "UINT64") || IdentifierEquals(t, "UINT32") ||
          IdentifierEquals(t, "BOOL") || IdentifierEquals(t, "BOOLEAN") ||
          IdentifierEquals(t, "BIGNUMERIC")) {
        return true;
      }
      return ExprTouchesUnsigned(e->AsCastExpression().Child(), sc, depth + 1);
    }
    default:
      return true;
  }
}

VT StaticLiftValueType(const Expr& e, const Schema& sc, bool* is_unsigned_out,
                       int depth = 0) {
  if (!e || depth > 16) return VT::kNull;
  if (IsCol(e)) {
    const Column* c = FindCol(sc, AsCol(e));
    if (c == nullptr) return VT::kNull;
    if (is_unsigned_out != nullptr) *is_unsigned_out = c->IsUnsigned();
    return c->Type();
  }
  if (e->Type() == TT::kConstantValue) {
    const Value& v = e->AsConstantValue().GetValue();
    if (v.IsNull()) return VT::kNull;
    if (is_unsigned_out != nullptr) *is_unsigned_out = v.IsUnsigned();
    return v.type;
  }
  if (e->Type() == TT::kFunctionCallExp) {
    const auto& fn = e->AsFunctionCallExpression();
    if (IdentifierEquals(fn.FuncName(), "collate") && !fn.Args().empty()) {
      return StaticLiftValueType(fn.Args()[0], sc, is_unsigned_out, depth + 1);
    }
    if (fn.FuncId() == ScalarFunctionId::kInternalStructJson) {
      return VT::kNull;
    }
  }
  if (e->Type() == TT::kCastExp) {
    const std::string& t = e->AsCastExpression().TargetTypeName();
    if (IdentifierEquals(t, "BOOL") || IdentifierEquals(t, "BOOLEAN") ||
        IdentifierEquals(t, "BIGNUMERIC") || IdentifierEquals(t, "UINT64")) {
      return VT::kNull;
    }
  }
  if (is_unsigned_out != nullptr) *is_unsigned_out = false;
  if (ExprTouchesUnsigned(e, sc)) return VT::kNull;
  try {
    switch (e->ResultType(sc).GetType()) {
      case TT::kInteger:
      case TT::kBigInt:
        return VT::kInt64;
      case TT::kDouble:
        return VT::kDouble;
      case TT::kNumeric:
        return VT::kNumeric;
      case TT::kDate:
        return VT::kDate;
      case TT::kTime:
        return VT::kTime;
      case TT::kTimestamp:
        return VT::kTimestamp;
      case TT::kDatetime:
        return VT::kDatetime;
      case TT::kVarChar:
        return VT::kVarChar;
      case TT::kBytes:
        return VT::kBytes;
      default:
        return VT::kNull;
    }
  } catch (const std::exception&) {
    return VT::kNull;
  }
}

Expr TryRewriteToSafeKeyExpr(const Expr& e, const Schema& sc,
                             bool allow_safe_arith, bool* used_safe,
                             int depth = 0) {
  if (!e || depth > 16) return nullptr;
  const EffectSummary eff = SummarizeEffects(e, &sc);
  if (eff.SafeToPushDown()) {
    *used_safe = false;
    return e;
  }
  if (!allow_safe_arith) return nullptr;
  switch (e->Type()) {
    case TT::kColumnValue: {
      const Column* c = FindCol(sc, AsCol(e));
      if (c == nullptr || c->IsUnsigned() ||
          (c->Type() != VT::kInt64 && c->Type() != VT::kDouble)) {
        return nullptr;
      }
      *used_safe = false;
      return e;
    }
    case TT::kConstantValue: {
      const Value& v = e->AsConstantValue().GetValue();
      if (v.IsNull() || v.IsUnsigned() ||
          (v.type != VT::kInt64 && v.type != VT::kDouble)) {
        return nullptr;
      }
      *used_safe = false;
      return e;
    }
    case TT::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      if (u.Op() != UnaryOperation::kMinus) return nullptr;
      bool cu = false;
      const VT ct = StaticLiftValueType(u.Child(), sc, &cu);
      if (cu || (ct != VT::kInt64 && ct != VT::kDouble)) return nullptr;
      bool child_safe = false;
      Expr sc_child =
          TryRewriteToSafeKeyExpr(u.Child(), sc, true, &child_safe, depth + 1);
      if (!sc_child) return nullptr;
      *used_safe = true;
      return std::make_shared<FunctionCallExpression>(
          "safe_negate", Exprs{std::move(sc_child)});
    }
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      const char* fn_name = nullptr;
      if (b.Op() == BO::kAdd) {
        fn_name = "safe_add";
      } else if (b.Op() == BO::kSubtract) {
        fn_name = "safe_subtract";
      } else if (b.Op() == BO::kMultiply) {
        fn_name = "safe_multiply";
      } else {
        return nullptr;
      }
      bool lu = false, ru = false;
      const VT lt = StaticLiftValueType(b.Left(), sc, &lu);
      const VT rt = StaticLiftValueType(b.Right(), sc, &ru);
      if (lu || ru || lt != rt || (lt != VT::kInt64 && lt != VT::kDouble)) {
        return nullptr;
      }
      bool ls = false, rs = false;
      Expr sl = TryRewriteToSafeKeyExpr(b.Left(), sc, true, &ls, depth + 1);
      Expr sr = TryRewriteToSafeKeyExpr(b.Right(), sc, true, &rs, depth + 1);
      if (!sl || !sr) return nullptr;
      *used_safe = true;
      return std::make_shared<FunctionCallExpression>(
          fn_name, Exprs{std::move(sl), std::move(sr)});
    }
    default:
      return nullptr;
  }
}

CN MakeUniqueEjkName(std::string_view prefix, const Schema& lsc,
                     const Schema& rsc, const NEs& extra_left,
                     const NEs& extra_right, size_t* counter) {
  while (true) {
    const std::string cand = std::string(prefix) + std::to_string((*counter)++);
    const CN cn("", cand);
    const bool in_extra =
        rg::any_of(extra_left, [&](const NE& ne) { return ne.name == cand; }) ||
        rg::any_of(extra_right, [&](const NE& ne) { return ne.name == cand; });
    if (lsc.Offset(cn) < 0 && rsc.Offset(cn) < 0 && !in_extra) {
      return cn;
    }
  }
}

Plan WrapExtraProj(const Plan& child, const NEs& extras) {
  if (extras.empty()) return child;
  const Schema& sc = child->GetSchema();
  NEs items;
  items.reserve(sc.ColumnCount() + extras.size());
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    items.emplace_back("", ColumnValueExp(sc.GetColumn(i).Name()));
  }
  for (const NE& ne : extras) {
    items.push_back(ne);
  }
  return make_shared<ProjectionPlan>(child, std::move(items));
}

Plan StripEjkOutput(Plan p, const Schema& lsc, const Schema& rsc, JK kind,
                    const CN& mark_column) {
  const bool left_only = kind == JK::kSemi || kind == JK::kAnti ||
                         kind == JK::kNullAwareAnti || kind == JK::kMark;
  NEs items;
  items.reserve(lsc.ColumnCount() + (left_only ? 1 : rsc.ColumnCount()));
  for (size_t i = 0; i < lsc.ColumnCount(); ++i) {
    items.emplace_back("", ColumnValueExp(lsc.GetColumn(i).Name()));
  }
  if (!left_only) {
    for (size_t i = 0; i < rsc.ColumnCount(); ++i) {
      items.emplace_back("", ColumnValueExp(rsc.GetColumn(i).Name()));
    }
  } else if (kind == JK::kMark) {
    items.emplace_back("", ColumnValueExp(mark_column));
  }
  return make_shared<ProjectionPlan>(std::move(p), std::move(items));
}

void LiftExpressionEquiKeys(JK kind, bool mark_null_aware, const CN& mark_col,
                            const Schema& lsc, const Schema& rsc, EquiSplit* eq,
                            NEs* extra_left, NEs* extra_right,
                            std::vector<JoinSafeKeyGuard>* safe_guards) {
  if (eq == nullptr || eq->residuals.empty()) return;
  const bool left_only = kind == JK::kSemi || kind == JK::kAnti ||
                         kind == JK::kNullAwareAnti || kind == JK::kMark;
  const bool can_strip_out = CanStripJoinedSchema(lsc, rsc, kind, mark_col);
  const bool l_unique_cols = SchemaHasUniqueCols(lsc);
  const bool r_unique_cols = SchemaHasUniqueCols(rsc);
  const Schema joined_sc = lsc + rsc;
  const bool allow_safe_for_kind =
      kind != JK::kNullAwareAnti && !(kind == JK::kMark && mark_null_aware);
  size_t name_counter = 0;
  Exprs kept_residuals;
  kept_residuals.reserve(eq->residuals.size());
  bool saw_prior_throwing = false;
  bool saw_prior_residual = false;
  for (const Expr& conj : eq->residuals) {
    bool lifted_this = false;
    if (conj && IsBin(conj) && !(kind != JK::kInner && saw_prior_throwing)) {
      const auto& bin = conj->AsBinaryExpression();
      const BO op = bin.Op();
      if ((op == BO::kEquals || op == BO::kIsNotDistinctFrom) &&
          !ExpressionContainsQuery(bin.Left()) &&
          !ExpressionContainsQuery(bin.Right()) &&
          !ContainsVolatileCall(bin.Left()) &&
          !ContainsVolatileCall(bin.Right())) {
        const auto lt = bin.Left()->TouchedColumns();
        const auto rt = bin.Right()->TouchedColumns();
        auto side_only = [](const auto& cols, const Schema& in_sc,
                            const Schema& out_sc) {
          return !cols.empty() && rg::all_of(cols, [&](const CN& c) {
            return in_sc.Offset(c) >= 0 && out_sc.Offset(c) < 0;
          });
        };
        const bool fwd = side_only(lt, lsc, rsc) && side_only(rt, rsc, lsc);
        const bool rev =
            !fwd && side_only(lt, rsc, lsc) && side_only(rt, lsc, rsc);
        if (fwd || rev) {
          const Expr& lexpr = fwd ? bin.Left() : bin.Right();
          const Expr& rexpr = fwd ? bin.Right() : bin.Left();
          const bool need_l = !IsCol(lexpr);
          const bool need_r = !IsCol(rexpr);
          const bool need_strip = need_l || (need_r && !left_only);
          if ((need_l || need_r) && (!need_l || l_unique_cols) &&
              (!need_r || r_unique_cols) && (!need_strip || can_strip_out)) {
            bool lu = false, ru = false;
            const VT lvt = StaticLiftValueType(lexpr, lsc, &lu);
            const VT rvt = StaticLiftValueType(rexpr, rsc, &ru);
            if (lvt != VT::kNull && rvt != VT::kNull) {
              Column lc("__ejk_l", lvt);
              Column rc("__ejk_r", rvt);
              if (lu) lc.SetUnsigned(true);
              if (ru) rc.SetUnsigned(true);
              if (const Collation c = CollationOfExpression(lexpr, lsc);
                  c != Collation::kNone) {
                lc.SetCollation(static_cast<uint8_t>(c));
              }
              if (const Collation c = CollationOfExpression(rexpr, rsc);
                  c != Collation::kNone) {
                rc.SetCollation(static_cast<uint8_t>(c));
              }
              if (SamePhysicalJoinColumn(
                      lc, rc, 0, false,
                      /*require_equal_top_collation=*/false)) {
                const bool allow_safe =
                    allow_safe_for_kind && op == BO::kEquals;
                bool l_rewrote = false, r_rewrote = false;
                const Expr l_safe =
                    need_l ? TryRewriteToSafeKeyExpr(lexpr, lsc, allow_safe,
                                                     &l_rewrote)
                           : lexpr;
                const Expr r_safe =
                    need_r ? TryRewriteToSafeKeyExpr(rexpr, rsc, allow_safe,
                                                     &r_rewrote)
                           : rexpr;
                const bool safe_types_match =
                    l_safe && r_safe &&
                    (!l_rewrote ||
                     StaticLiftValueType(l_safe, lsc, nullptr) == lvt) &&
                    (!r_rewrote ||
                     StaticLiftValueType(r_safe, rsc, nullptr) == rvt);
                if (safe_types_match) {
                  const CN lkey = need_l ? MakeUniqueEjkName(
                                               "__ejk_l", lsc, rsc, *extra_left,
                                               *extra_right, &name_counter)
                                         : AsCol(lexpr);
                  const CN rkey = need_r ? MakeUniqueEjkName(
                                               "__ejk_r", lsc, rsc, *extra_left,
                                               *extra_right, &name_counter)
                                         : AsCol(rexpr);
                  if (need_l) extra_left->emplace_back(lkey.name, l_safe);
                  if (need_r) extra_right->emplace_back(rkey.name, r_safe);
                  const size_t key_idx = eq->lcols.size();
                  eq->lcols.push_back(lkey);
                  eq->rcols.push_back(rkey);
                  eq->pairs.emplace_back(lkey, rkey);
                  eq->null_safe.push_back(op == BO::kIsNotDistinctFrom);
                  eq->equi.push_back(conj);
                  if (l_rewrote) {
                    const auto src_set = lexpr->TouchedColumns();
                    safe_guards->push_back(JoinSafeKeyGuard{
                        .on_left = true,
                        .key_index = key_idx,
                        .safe_col = lkey,
                        .src_cols = Cols(src_set.begin(), src_set.end()),
                        .orig_side_expr = lexpr,
                        .check_residual_first = saw_prior_residual,
                    });
                  }
                  if (r_rewrote) {
                    const auto src_set = rexpr->TouchedColumns();
                    safe_guards->push_back(JoinSafeKeyGuard{
                        .on_left = false,
                        .key_index = key_idx,
                        .safe_col = rkey,
                        .src_cols = Cols(src_set.begin(), src_set.end()),
                        .orig_side_expr = rexpr,
                        .check_residual_first = saw_prior_residual,
                    });
                  }
                  lifted_this = true;
                  if (l_rewrote || r_rewrote) {
                    // Preserve R-JOIN-02: never lift past a throwing conjunct
                    // on non-INNER joins (already lifted this one safely).
                    saw_prior_throwing = true;
                  }
                }
              }
            }
          }
        }
      }
    }
    if (!lifted_this) {
      kept_residuals.push_back(conj);
      saw_prior_residual = true;
      if (conj && SummarizeEffects(conj, &joined_sc).may_throw) {
        saw_prior_throwing = true;
      }
    }
  }
  eq->residuals = std::move(kept_residuals);
}

Alts JoinAlternatives(const Memo& memo, GroupId rgrp, const OptExpr& cond,
                      const BP& left, const BP& right, const RC& ctx, bool hash,
                      bool index, bool cross, JK kind = JK::kInner,
                      bool allow_outer_res = false, const CN& mark_column = {},
                      bool mark_null_aware = false,
                      GroupId lgrp = c::kInvalidGroup) {
  const Expr pred = cond.value_or(nullptr);
  const double lr = left.estimated_rows, rr = right.estimated_rows;
  const auto make_cross_alt = [&]() {
    const JoinCardEstimate cje =
        EstimateJoinOutput(kind, left, right, {}, pred, nullptr, &ctx, &memo);
    auto pp = (kind == JK::kInner)
                  ? make_shared<ProductPlan>(left.plan, right.plan)
                  : make_shared<ProductPlan>(left.plan, Cols{}, right.plan,
                                             Cols{}, HashJoinMode::kInMemory,
                                             kind, std::nullopt);
    if (kind == JK::kMark) {
      pp->SetMarkMetadata(mark_column, mark_null_aware);
    }
    ProductPlan* raw_pp = pp.get();
    const bool wrap_cross_sel =
        pred && kind == JK::kInner && !ContainsVolatileCall(pred);
    if (!wrap_cross_sel && (kind != JK::kInner || pred)) {
      raw_pp->ApplyJoinCardinality(cje.out_rows, cje.unmatched_left,
                                   cje.unmatched_right, false, false);
    }
    Plan p =
        wrap_cross_sel ? WrapSel(std::move(pp), pred) : Plan(std::move(pp));
    if (wrap_cross_sel) {
      if (const auto* sel = dynamic_cast<const SelectionPlan*>(p.get());
          sel != nullptr && !ExpressionContainsQuery(sel->Predicate())) {
        raw_pp->SetJoinNotes({}, sel->Predicate());
      }
    } else if (pred) {
      raw_pp->SetJoinNotes({}, pred);
    }
    const double rows = ToD(cje.out_rows);
    const double pairs = CrossWorkRows(left) * CrossWorkRows(right);
    const double u_quad =
        ctx.cardinality_override.has_value()
            ? 0.0
            : std::min(2.5,
                       EstimateSideUncertainty(&memo, lgrp, left, &ctx) +
                           EstimateSideUncertainty(&memo, rgrp, right, &ctx));
    const double ccost = (pairs * (1.0 + (0.60 * u_quad))) + lr + rr;
    Alt calt = MkAlt(std::move(p), ccost, rows);
    calt.cost_breakdown = {.total = ccost, .cpu = ccost};
    return calt;
  };
  if (cross && !hash && !index && kind == JK::kInner) {
    return Alts{make_cross_alt()};
  }
  bool index_eligible = false;
  if (index) {
    const Table* rtbl = right.plan ? right.plan->ScanSource() : nullptr;
    index_eligible = rtbl != nullptr && rtbl->IndexCount() > 0 &&
                     IsDirectBaseScanGroup(memo, rgrp, true);
    if (!hash && !cross && !index_eligible) {
      return {};
    }
  }
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  // Non-INNER ON contract (R-JOIN-02): do not extract equi-keys past an
  // earlier conjunct that may throw, so hash/merge/lookup joins never skip
  // an error that OocLazyCrossJoinSource raises on the same row pair.
  const bool allow_cross_transitive =
      kind != JK::kNullAwareAnti && !(kind == JK::kMark && mark_null_aware);
  EquiSplit eq =
      (kind != JK::kInner && pred)
          ? SplitNonInnerEquiJoin(pred, lsc, rsc, true, false, left.plan,
                                  right.plan, allow_cross_transitive)
          : SplitEquiJoin(pred, lsc, rsc, true, false, left.plan, right.plan,
                          allow_cross_transitive);
  const EquiSplit orig_eq = eq;
  NEs extra_left, extra_right;
  std::vector<JoinSafeKeyGuard> safe_guards;
  if (hash && pred && !eq.residuals.empty()) {
    LiftExpressionEquiKeys(kind, mark_null_aware, mark_column, lsc, rsc, &eq,
                           &extra_left, &extra_right, &safe_guards);
  }
  const bool lifted_keys = !extra_left.empty() || !extra_right.empty();
  const bool outputs_left_only = kind == JK::kSemi || kind == JK::kAnti ||
                                 kind == JK::kNullAwareAnti ||
                                 kind == JK::kMark;
  const bool need_strip_ejk =
      !extra_left.empty() || (!extra_right.empty() && !outputs_left_only);
  // Three-valued kMark hash join (OocHashJoinSink::ValidateMarkSingleSpec)
  // requires either all hash keys null-safe (correlation bucket keys, with
  // the IN comparison evaluated as a residual to track per-group UNKNOWN) or a
  // single plain key with no residual. Demote plain `=` keys into residuals
  // when mixed with `IS NOT DISTINCT FROM` correlation keys so correlated
  // 3VL `IN` lowers to O(N+M) hash join instead of O(N*M) cross join.
  if (hash && kind == JK::kMark && mark_null_aware && !eq.null_safe.empty() &&
      rg::any_of(eq.null_safe, [](bool b) { return b; }) &&
      rg::any_of(eq.null_safe, [](bool b) { return !b; })) {
    EquiSplit filtered;
    filtered.residuals = std::move(eq.residuals);
    for (size_t i = 0; i < eq.equi.size(); ++i) {
      if (i < eq.null_safe.size() && eq.null_safe[i]) {
        filtered.pairs.push_back(eq.pairs[i]);
        filtered.lcols.push_back(std::move(eq.lcols[i]));
        filtered.rcols.push_back(std::move(eq.rcols[i]));
        filtered.null_safe.push_back(true);
        filtered.equi.push_back(std::move(eq.equi[i]));
      } else {
        filtered.residuals.push_back(std::move(eq.equi[i]));
      }
    }
    eq = std::move(filtered);
  }
  const bool any_ns = rg::any_of(eq.null_safe, [](bool b) { return b; });
  const bool all_ns = !eq.null_safe.empty() &&
                      rg::all_of(eq.null_safe, [](bool b) { return b; });
  if (!cross && (eq.equi.empty() || (!hash && any_ns))) {
    return {};
  }
  Exprs jres, lpushed, rpushed;
  Plan lchild = left.plan, rchild = right.plan;
  const auto is_redundant_equi_not_null = [&](const Expr& conj) {
    if (!conj || conj->Type() != TT::kUnaryExp) {
      return false;
    }
    const auto& u = conj->AsUnaryExpression();
    if (u.Op() != UnaryOperation::kIsNotNull || !u.Child() ||
        u.Child()->Type() != TT::kColumnValue) {
      return false;
    }
    const CN& col = u.Child()->AsColumnValue().GetColumnName();
    const int loff = lsc.Offset(col);
    const int roff = rsc.Offset(col);
    for (size_t i = 0; i < eq.lcols.size() && i < eq.rcols.size(); ++i) {
      if (i < eq.null_safe.size() && eq.null_safe[i]) {
        continue;
      }
      if (loff >= 0 && lsc.Offset(eq.lcols[i]) == loff) {
        return true;
      }
      if (roff >= 0 && rsc.Offset(eq.rcols[i]) == roff) {
        return true;
      }
    }
    return false;
  };
  if (kind == JK::kInner || kind == JK::kLeftOuter || kind == JK::kRightOuter) {
    const bool non_inner_may_throw =
        kind != JK::kInner && rg::any_of(eq.residuals, [](const Expr& conj) {
          return conj && !ExpressionCannotThrowForPlanner(conj);
        });
    for (const Expr& conj : eq.residuals) {
      if (!non_inner_may_throw && is_redundant_equi_not_null(conj)) {
        continue;
      }
      const auto touched = conj->TouchedColumns();
      bool lo = !touched.empty() && SummarizeEffects(conj).SafeToPushDown();
      bool ro = lo;
      for (const CN& col : touched) {
        if (!lo && !ro) {
          break;
        }
        const bool il = lsc.Offset(col) >= 0, ir = rsc.Offset(col) >= 0;
        lo = lo && il && !ir;
        ro = ro && ir && !il;
      }
      if (lo && (kind == JK::kInner || kind == JK::kRightOuter)) {
        lpushed.push_back(conj);
      } else if (ro && (kind == JK::kInner || kind == JK::kLeftOuter)) {
        rpushed.push_back(conj);
      } else {
        jres.push_back(conj);
      }
    }
    lchild =
        lpushed.empty() ? lchild : WrapSel(lchild, CombineConjuncts(lpushed));
    rchild =
        rpushed.empty() ? rchild : WrapSel(rchild, CombineConjuncts(rpushed));
  } else if (kind == JK::kSemi || kind == JK::kAnti || kind == JK::kSingle ||
             (kind == JK::kMark && !mark_null_aware)) {
    // For semi/anti/single and 2-valued mark joins, UNKNOWN and FALSE on the
    // ON predicate behave identically, so `IS NOT NULL` on a non-null-safe
    // equi-key is redundant whenever no residual conjunct can throw. Do NOT
    // strip on kNullAwareAnti, kFullOuter, or 3-valued kMark where UNKNOWN vs
    // FALSE changes semantics.
    const bool may_throw = rg::any_of(eq.residuals, [](const Expr& conj) {
      return conj && !ExpressionCannotThrowForPlanner(conj);
    });
    for (const Expr& conj : eq.residuals) {
      if (!may_throw && is_redundant_equi_not_null(conj)) {
        continue;
      }
      jres.push_back(conj);
    }
  } else {
    jres = eq.residuals;
  }
  const Expr residual = CombineOrNull(jres);
  const bool is_outer = kind == JK::kLeftOuter || kind == JK::kRightOuter ||
                        kind == JK::kFullOuter;
  const bool allows_res = is_outer || kind == JK::kSemi || kind == JK::kAnti ||
                          kind == JK::kNullAwareAnti || kind == JK::kMark ||
                          kind == JK::kSingle;
  if (kind != JK::kInner && residual &&
      (!allow_outer_res || !allows_res || ExpressionContainsQuery(residual))) {
    return {};
  }
  // Mirror OocHashJoinSink::ValidateMarkSingleSpec for kNullAwareAnti (R4 /
  // R-JOIN-16): hash NAA requires exactly one non-null-safe key and no
  // residual; otherwise fall back to cross/BNL.
  if (hash && kind == JK::kNullAwareAnti &&
      (eq.equi.size() != 1 || any_ns || residual)) {
    return {};
  }
  const auto keep_card_conj = [&](const Expr& conj) {
    return !is_redundant_equi_not_null(conj) &&
           !IsRedundantEquiJoinConj(left.plan, lsc, conj) &&
           !IsRedundantEquiJoinConj(right.plan, rsc, conj);
  };
  Exprs card_res;
  card_res.reserve(eq.residuals.size());
  for (const Expr& conj : eq.residuals) {
    if (keep_card_conj(conj)) {
      card_res.push_back(conj);
    }
  }
  const Plan lchild_unlifted = lchild;
  if (lifted_keys) {
    lchild = WrapExtraProj(lchild, extra_left);
    rchild = WrapExtraProj(rchild, extra_right);
  }
  BP left_est = left;
  BP right_est = right;
  if (lifted_keys) {
    left_est.plan = WrapExtraProj(left.plan, extra_left);
    right_est.plan = WrapExtraProj(right.plan, extra_right);
  }
  const bool need_equi_jce = !eq.equi.empty();
  const JoinCardEstimate jce =
      need_equi_jce ? EstimateJoinOutput(kind, left_est, right_est, eq.pairs,
                                         CombineOrNull(card_res), &eq.null_safe,
                                         &ctx, &memo)
                    : JoinCardEstimate{};
  const bool wrap_inner_res =
      residual && kind == JK::kInner && !ContainsVolatileCall(residual);
  // When WrapSel wraps `residual` above an inner ProductPlan, pass the
  // pre-residual (equi + pushed single-side) estimate into ProductPlan so
  // SelectionPlan::stats_ does not double-count `residual`.
  double pre_wrap_est = jce.inner_full;
  if (need_equi_jce && wrap_inner_res) {
    Exprs pushed_res;
    pushed_res.reserve(lpushed.size() + rpushed.size());
    for (const Expr& conj : lpushed) {
      if (keep_card_conj(conj)) {
        pushed_res.push_back(conj);
      }
    }
    for (const Expr& conj : rpushed) {
      if (keep_card_conj(conj)) {
        pushed_res.push_back(conj);
      }
    }
    const double pfac =
        EstimateResidualSelectivity(left, right, CombineOrNull(pushed_res));
    pre_wrap_est = pfac == 0.0 ? 0.0 : jce.inner_equi_only * pfac;
  }
  // ProductPlan interprets equi_rows as matching pairs (not output rows) for
  // non-inner joins (e.g. kAnti computes left - matched), so only substitute
  // an output-row cardinality_override into equi_est for kInner.
  const double equi_est =
      (kind == JK::kInner && ctx.cardinality_override.has_value())
          ? (residual == nullptr
                 ? *ctx.cardinality_override
                 : std::max(pre_wrap_est, *ctx.cardinality_override))
          : pre_wrap_est;
  const std::optional<size_t> equi_rows = RowEstimate(equi_est);

  Alts out;
  const bool mark_hash_valid = kind != JK::kMark || !mark_null_aware ||
                               all_ns ||
                               (eq.lcols.size() == 1 && residual == nullptr);
  if (cross &&
      !(hash && mark_hash_valid && (kind == JK::kMark || kind == JK::kSingle) &&
        !eq.equi.empty())) {
    out.push_back(make_cross_alt());
  }
  if (eq.equi.empty() || !mark_hash_valid) {
    return out;
  }
  if (hash) {
    const Schema& lsc_hj = lchild->GetSchema();
    const Schema& rsc_hj = rchild->GetSchema();
    const bool df_key_ok =
        safe_guards.empty() &&
        rg::any_of(std::views::iota(size_t{0}, eq.lcols.size()), [&](size_t i) {
          const Column* b = FindCol(lsc_hj, eq.lcols[i]);
          const Column* p = FindCol(rsc_hj, eq.rcols[i]);
          return b && p && !b->IsUnsigned() && !p->IsUnsigned() &&
                 b->Type() == p->Type() &&
                 (b->Type() == VT::kInt64 || b->Type() == VT::kDate ||
                  b->Type() == VT::kVarChar);
        });
    auto pp =
        make_shared<ProductPlan>(lchild, eq.lcols, rchild, eq.rcols,
                                 HashJoinMode::kInMemory, kind, equi_rows);
    if (!safe_guards.empty()) {
      pp->SetSafeKeyGuards(safe_guards);
    }
    if (kind == JK::kMark) {
      pp->SetMarkMetadata(mark_column, mark_null_aware);
    }
    if (std::isfinite(lr) && std::isfinite(rr) &&
        (lr > 0.0 || lchild->GetStats().IsMeasured()) &&
        (rr > 0.0 || rchild->GetStats().IsMeasured())) {
      pp->SetBuildSideRowHints(RowEstimate(lr), RowEstimate(rr));
    }
    const bool bl = pp->BuildLeft();
    const double br = bl ? lr : rr, pr = bl ? rr : lr;
    const Schema& bsc = bl ? lchild->GetSchema() : rchild->GetSchema();
    const Schema& psc = bl ? rchild->GetSchema() : lchild->GetSchema();
    const double build_row_bytes = ToD(HashJoinRowBytesForMemory(ctx, bsc));
    const double probe_row_bytes = ToD(HashJoinRowBytesForMemory(ctx, psc));
    const double build_work = br * cost_model::kDefaultWeights.hash_build_row *
                              cost_model::WidthScale(build_row_bytes);
    const double probe_work = pr * cost_model::kDefaultWeights.hash_probe_row *
                              cost_model::WidthScale(probe_row_bytes);
    const double est =
        (kind == JK::kInner && ctx.cardinality_override.has_value())
            ? *ctx.cardinality_override
            : ToD(jce.out_rows);
    const size_t hj_dop = EffectivePlannerDop(ctx, br + pr, br + pr >= 1024.0);
    const double hj_dfac =
        hj_dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(hj_dop, 0.88));
    const double lift_cost = lifted_keys ? (((ToD(extra_left.size()) * lr) +
                                             (ToD(extra_right.size()) * rr)) *
                                            0.25 * hj_dfac)
                                         : 0.0;
    double cost =
        cost_model::EstimateHashJoinCost(cost_model::HashJoinCostInput{
                                             .build_rows = br,
                                             .probe_rows = pr,
                                             .build_row_bytes = build_row_bytes,
                                             .probe_row_bytes = probe_row_bytes,
                                             .emit_rows = est,
                                             .mem_budget_bytes = 0.0,
                                             .dop = hj_dop,
                                         })
            .total +
        lift_cost;
    const auto orientation_tie_breaker = [&](bool builds_left) {
      if (kind != JK::kInner) {
        return 0.0;
      }
      const double b_bytes =
          (builds_left ? lr : rr) *
          (builds_left == bl ? build_row_bytes : probe_row_bytes);
      const double p_bytes =
          (builds_left ? rr : lr) *
          (builds_left == bl ? probe_row_bytes : build_row_bytes);
      return (b_bytes > p_bytes ? (b_bytes - p_bytes) / 128.0 : 0.0) * hj_dfac;
    };
    const double base_tie_breaker = orientation_tie_breaker(bl);
    if (kind == JK::kInner) {
      cost +=
          base_tie_breaker + ((bl && !pp->HasExplicitBuildSide()) ? 1e-6 : 0.0);
    }
    c::MemoryBudget budget;
    const bool pref_h = ShouldUseHybridHashJoinForPlan(br, bsc, ctx, &budget);
    double hspill = 0.0;
    double hover = 0.0;
    if (pref_h) {
      // Price both build-side spill and the proportional probe-side spill
      // using serialized row widths (kMinHashJoinRowBytes floor) against the
      // exact effective memory limit returned by
      // ShouldUseHybridHashJoinForPlan.
      hspill = EstimateHashJoinSpillCost(br, bsc, pr, psc, ctx, budget);
      hover = hspill + (br * cost_model::kHybridHashJoinOverheadPerBuildRow);
    }
    pp->SetJoinNotes(eq.null_safe, residual);
    if (kind == JK::kInner) {
      if (jce.left_unique || jce.right_unique) {
        pp->ApplyJoinCardinality(*equi_rows, std::nullopt, std::nullopt,
                                 jce.left_unique, jce.right_unique);
      }
    } else {
      pp->ApplyJoinCardinality(jce.out_rows, jce.unmatched_left,
                               jce.unmatched_right, jce.left_unique,
                               jce.right_unique);
    }
    const bool df_can_build_left =
        kind == JK::kInner || kind == JK::kLeftOuter ||
        ((kind == JK::kSemi || (kind == JK::kMark && !mark_null_aware)) &&
         pp->CanBuildLeftForExistence());
    const bool df_can_build_right =
        kind == JK::kInner || kind == JK::kSemi || kind == JK::kRightOuter;
    // A dynamic filter needs an in-memory build (DynamicFilterIsProfitable
    // rejects hybrid builds), so it may flip a spilling build to the other,
    // fitting side; the HashJoinMode follows the final build side.
    bool df_flipped = false;
    double df_flip_spill = 0.0;
    if ((df_can_build_left || df_can_build_right) && !any_ns && df_key_ok) {
      const bool l_hyb =
          bl ? pref_h
             : ShouldUseHybridHashJoinForPlan(lr, lchild->GetSchema(), ctx);
      const bool r_hyb =
          bl ? ShouldUseHybridHashJoinForPlan(rr, rchild->GetSchema(), ctx)
             : pref_h;
      struct DfCandidate {
        bool build_l{false};
        bool flipped{false};
        double cost{0.0};
        double flip_spill{0.0};
        double delta{0.0};
      };
      const auto eval_df = [&](bool build_l, const Plan& bp, const Cols& bc,
                               double b_r, const Plan& qp, const Cols& qc,
                               double q_r) -> std::optional<DfCandidate> {
        double delta = 0.0;
        if (!DynamicFilterIsProfitable(bp, bc, b_r, qp, qc, q_r, ctx, &delta)) {
          return std::nullopt;
        }
        DfCandidate cand;
        cand.build_l = build_l;
        cand.delta = delta;
        double flip_delta = 0.0;
        if (build_l != bl) {
          // Recompute build-side memory & spill penalty when DF flips build.
          // Note: `hover` is only added later when mode == kHybrid, so do not
          // subtract `old_spill` here (df_flipped forces mode == kInMemory).
          c::MemoryBudget new_b;
          (void)ShouldUseHybridHashJoinForPlan(b_r, bp->GetSchema(), ctx,
                                               &new_b);
          const double new_spill = EstimateHashJoinSpillCost(
              b_r, bp->GetSchema(), q_r, qp->GetSchema(), ctx, new_b);
          flip_delta = ((b_r - br) * 0.5 * hj_dfac) + new_spill +
                       (orientation_tie_breaker(build_l) - base_tie_breaker);
          cand.flip_spill = new_spill;
          cand.flipped = true;
        }
        const double df_build_work =
            build_l == bl ? build_work
                          : (b_r * cost_model::kDefaultWeights.hash_build_row *
                             cost_model::WidthScale(probe_row_bytes));
        const double df_floor = std::min(
            cost, (df_build_work + (q_r * kDynamicFilterProbeMembershipCost)) *
                      hj_dfac);
        cand.cost = std::max(df_floor, cost + (delta * hj_dfac) + flip_delta);
        return cand;
      };
      std::optional<DfCandidate> best_df;
      if (df_can_build_left && !l_hyb &&
          CanAcceptDynamicFilterProbe(memo, right)) {
        best_df = eval_df(true, left_est.plan, eq.lcols, lr, right_est.plan,
                          eq.rcols, rr);
      }
      if (df_can_build_right && !r_hyb &&
          CanAcceptDynamicFilterProbe(memo, left)) {
        auto right_df = eval_df(false, right_est.plan, eq.rcols, rr,
                                left_est.plan, eq.lcols, lr);
        if (right_df.has_value() &&
            (!best_df.has_value() || right_df->cost < best_df->cost)) {
          best_df = std::move(right_df);
        }
      }
      if (best_df.has_value() && best_df->cost <= cost) {
        if (best_df->build_l && (kind == JK::kSemi || kind == JK::kMark)) {
          // ForcesRightBuild runs before dynamic_filter_ in BuildLeft(), so
          // kSemi/kMark left-build DF must also request PreferBuildLeft().
          pp->PreferBuildLeft();
        }
        pp->PreferDynamicFilter(best_df->build_l);
        cost = best_df->cost;
        df_flip_spill = best_df->flip_spill;
        df_flipped = best_df->flipped;
      }
    }
    const HashJoinMode mode = (pref_h && !df_flipped) ? HashJoinMode::kHybrid
                                                      : HashJoinMode::kInMemory;
    pp->SetHashJoinMode(mode);
    if (mode == HashJoinMode::kHybrid) {
      cost += hover;
    }
    // Check left-build (RightSemi/RightAnti) eligibility BEFORE enabling
    // PreferSemiReduction() on `pp`, since CanBuildLeftForExistence()
    // rejects plans that already carry semi_reduction_.
    const bool offer_left_build = !any_ns && lr * 4.0 < rr && rr >= 256.0 &&
                                  pp->CanBuildLeftForExistence();
    const auto apply_build_uncertainty =
        [&](bool builds_left, bool is_in_memory, double b_rb, double b_work,
            double mem_budget_bytes, double* target_cost) {
          if (!is_in_memory || ctx.cardinality_override.has_value()) {
            return;
          }
          const double final_br = builds_left ? lr : rr;
          const double final_pr = builds_left ? rr : lr;
          if (!(final_br < final_pr * 0.25)) {
            return;
          }
          const GroupId bgrp = builds_left ? lgrp : rgrp;
          const BP& bbp = builds_left ? left : right;
          std::optional<double> b_lp_ub;
          const double u_build =
              EstimateSideUncertainty(&memo, bgrp, bbp, &ctx, &b_lp_ub);
          if (!(u_build > 0.0)) {
            return;
          }
          const double worst_rows = b_lp_ub.value_or(
              std::max(1.0, final_br) * std::pow(2.0, 2.0 * u_build));
          const double mem_lim =
              mem_budget_bytes > 0.0
                  ? mem_budget_bytes
                  : ToD(c::EffectiveOperatorMemoryBudgetBytes(
                        ctx, c::DefaultPlannerOperatorMemoryBudgetBytes(
                                 ctx.concurrent_blocking_ops)));
          if (std::isfinite(worst_rows) && worst_rows * b_rb > mem_lim) {
            *target_cost += (b_work * 0.25 * u_build) * hj_dfac;
          }
        };
    const auto apply_join_parachute = [&](bool builds_left, bool df_enabled,
                                          double l_work, double r_work,
                                          double spill_floor,
                                          double* target_cost) {
      if ((kind != JK::kInner && kind != JK::kSemi) || any_ns ||
          !safe_guards.empty() || eq.lcols.empty()) {
        return;
      }
      auto apply_dir = [&](bool child_is_left, double surv) {
        if (!(surv < 1.0) || !(*target_cost > spill_floor)) {
          return;
        }
        const bool child_is_probe = (child_is_left != builds_left);
        const bool df_on_child = df_enabled && child_is_probe;
        const double child_rows = child_is_left ? lr : rr;
        const double child_work = child_is_left ? l_work : r_work;
        const double credit =
            df_on_child
                ? ((1.0 - surv) *
                   ((child_rows * kDynamicFilterProbeMembershipCost * 0.8) +
                    (child_work * 0.15)) *
                   hj_dfac)
                : ((1.0 - surv) * (child_work * 0.65) * hj_dfac);
        if (credit > 0.0 && std::isfinite(credit)) {
          const double min_cost =
              spill_floor + std::max(0.0, (*target_cost - spill_floor) * 0.15);
          *target_cost = std::max(min_cost, *target_cost - credit);
        }
      };
      apply_dir(true, EstimateParachuteSurvivalOneDir(memo, left_est, eq.lcols,
                                                      right_est, eq.rcols,
                                                      eq.null_safe, rgrp));
      if (kind == JK::kInner) {
        apply_dir(false, EstimateParachuteSurvivalOneDir(
                             memo, right_est, eq.rcols, left_est, eq.lcols,
                             eq.null_safe, lgrp));
      }
    };
    const auto apply_join_rpt = [&](bool builds_left, bool is_in_memory,
                                    bool df_enabled, double spill_floor,
                                    double* target_cost) {
      if ((kind != JK::kInner && kind != JK::kSemi) || any_ns ||
          !safe_guards.empty() || !is_in_memory || eq.lcols.empty()) {
        return;
      }
      const BP& rpt_build = builds_left ? left_est : right_est;
      const BP& rpt_probe = builds_left ? right_est : left_est;
      const Cols& rpt_bcols = builds_left ? eq.lcols : eq.rcols;
      const Cols& rpt_pcols = builds_left ? eq.rcols : eq.lcols;
      const double rpt_brows = builds_left ? lr : rr;
      const double rpt_prows = builds_left ? rr : lr;
      const double rpt_credit = EstimateRptTransferCredit(
          memo, rpt_build, rpt_bcols, rpt_brows, rpt_probe, rpt_pcols,
          rpt_prows, *target_cost, hj_dfac, df_enabled);
      if (rpt_credit > 0.0 && std::isfinite(rpt_credit)) {
        const double min_cost =
            spill_floor + std::max(0.0, (*target_cost - spill_floor) * 0.20);
        *target_cost = std::max(min_cost, *target_cost - rpt_credit);
      }
    };
    const bool pp_builds_left = df_flipped ? !bl : bl;
    const double pp_b_rb =
        (pp_builds_left == bl) ? build_row_bytes : probe_row_bytes;
    const double pp_final_br = pp_builds_left ? lr : rr;
    const double pp_risk_bwork =
        (pp_builds_left == bl)
            ? build_work
            : (pp_final_br * cost_model::kDefaultWeights.hash_build_row *
               cost_model::WidthScale(pp_b_rb));
    apply_build_uncertainty(pp_builds_left, mode == HashJoinMode::kInMemory,
                            pp_b_rb, pp_risk_bwork, budget.max_memory_bytes,
                            &cost);
    // Parachute TLCS FK block pruning (`table/parachute.hpp`,
    // `AttachJoinParachuteFilters`): discount child work when parent-side
    // filters skip child TLCS blocks, avoiding double-counting with DF.
    apply_join_parachute(
        pp_builds_left, pp->PrefersDynamicFilter(),
        bl ? build_work : probe_work, bl ? probe_work : build_work,
        (mode == HashJoinMode::kHybrid) ? hover : df_flip_spill, &cost);
    // RPT / Yannakakis+ transitive semi-join Bloom transfers across multi-join
    // probe subtrees (`plan/rpt_transfer_pass.cpp`).
    apply_join_rpt(pp_builds_left, mode == HashJoinMode::kInMemory,
                   pp->PrefersDynamicFilter(), df_flip_spill, &cost);
    if ((kind == JK::kSemi || kind == JK::kAnti ||
         kind == JK::kNullAwareAnti) &&
        !any_ns && safe_guards.empty() && !pp_builds_left &&
        SemiReductionProfitable(left_est.plan, eq.lcols, right_est.plan,
                                eq.rcols)) {
      const double kept = SemiReductionKeptRows(
          lr, rr, JoinKeyDomainEstimate(left_est.plan, eq.lcols),
          JoinKeyDomainEstimate(right_est.plan, eq.rcols));
      pp->PreferSemiReduction();
      const double sr_row_bytes =
          df_flipped ? probe_row_bytes : build_row_bytes;
      const double per_build_row = cost_model::kDefaultWeights.hash_build_row *
                                   cost_model::WidthScale(sr_row_bytes);
      const double sr_floor =
          std::min(cost, ((lr * 0.25) + (kept * per_build_row)) * hj_dfac);
      cost = std::max(sr_floor, cost + (((lr * 0.25) + (rr * 0.25) -
                                         ((rr - kept) * per_build_row)) *
                                        hj_dfac));
    }
    // `ooc_hash_join_sink.cpp` safely detaches stale RF bindings on L1a flip,
    // so DF inner equi-joins without residuals may flip build/probe sides.
    // `HighProgram::BindBlockingStages` honors this plan flag directly.
    const bool allow_build_side_flip =
        kind == JK::kInner && !eq.lcols.empty() && !any_ns &&
        safe_guards.empty() &&
        (pp->PrefersDynamicFilter() ? !residual
                                    : (!residual || wrap_inner_res)) &&
        !pp->HasPinnedBuildSide() && !pp->PrefersSemiReduction() &&
        !pp->PrefersBatchNestedLoop();
    pp->SetAllowBuildSideFlip(allow_build_side_flip);
    ProductPlan* raw_pp = pp.get();
    Plan p =
        wrap_inner_res ? WrapSel(std::move(pp), residual) : Plan(std::move(pp));
    if (wrap_inner_res) {
      if (const auto* sel = dynamic_cast<const SelectionPlan*>(p.get());
          sel != nullptr && !ExpressionContainsQuery(sel->Predicate())) {
        raw_pp->SetJoinNotes(eq.null_safe, sel->Predicate());
      } else {
        raw_pp->SetJoinNotes(eq.null_safe, Expr{});
      }
    }
    if (need_strip_ejk) {
      p = StripEjkOutput(std::move(p), lsc, rsc, kind, mark_column);
    }
    if (JoinCardinalityDebug()) {
      std::ostringstream ld, rd;
      lchild->Dump(ld, 0);
      rchild->Dump(rd, 0);
      LOG(INFO) << "join-alt kind=" << static_cast<int>(kind)
                << " mode=" << static_cast<int>(mode) << " l_rows=" << lr
                << " r_rows=" << rr << " local_cost=" << cost << " est=" << est
                << " left=[" << ld.str() << "] right=[" << rd.str() << "]";
    }
    const bool final_bl = pp_builds_left;
    double final_build_local = build_work * hj_dfac;
    if (df_flipped) {
      const double fbr = final_bl ? lr : rr;
      final_build_local = fbr * cost_model::kDefaultWeights.hash_build_row *
                          cost_model::WidthScale(probe_row_bytes) * hj_dfac;
    } else if (mode == HashJoinMode::kHybrid) {
      final_build_local += hover;
    }
    c::PlanAlternative hj_alt = MkAlt(std::move(p), cost, est);
    if (std::isfinite(cost) && cost >= 0.0) {
      const double fbr = final_bl ? lr : rr;
      const double fpr = final_bl ? rr : lr;
      const double fb_rb = (final_bl == bl) ? build_row_bytes : probe_row_bytes;
      const double fp_rb = (final_bl == bl) ? probe_row_bytes : build_row_bytes;
      const double raw_spill =
          mode == HashJoinMode::kHybrid ? hspill : df_flip_spill;
      const double final_spill =
          std::isfinite(raw_spill) ? std::clamp(raw_spill, 0.0, cost) : 0.0;
      const double final_rem = std::max(0.0, cost - final_spill);
      const double width_bw =
          ((fbr * cost_model::kDefaultWeights.hash_build_row *
            (cost_model::WidthScale(fb_rb) - 1.0)) +
           (fpr * cost_model::kDefaultWeights.hash_probe_row *
            (cost_model::WidthScale(fp_rb) - 1.0))) *
          hj_dfac;
      const double final_mem_bw =
          std::isfinite(width_bw) ? std::clamp(width_bw, 0.0, final_rem) : 0.0;
      hj_alt.cost_breakdown = {.total = cost,
                               .cpu = final_rem - final_mem_bw,
                               .mem_bw = final_mem_bw,
                               .spill_io = final_spill};
      const double total = left.cost + right.cost + cost;
      if (std::isfinite(total) && total >= 0.0) {
        const BP& build_bp = final_bl ? left : right;
        const BP& probe_bp = final_bl ? right : left;
        const double build_local = std::clamp(final_build_local, 0.0, cost);
        const double probe_local = std::max(0.0, cost - build_local);
        const bool must_consume_probe =
            final_bl && (kind == JK::kAnti || kind == JK::kMark);
        hj_alt.startup_cost =
            must_consume_probe
                ? total
                : std::clamp(cost_model::CombineBlocking(
                                 {.startup = build_bp.startup_cost,
                                  .total = build_bp.cost},
                                 {.startup = build_local, .total = build_local},
                                 {.startup = probe_bp.startup_cost,
                                  .total = probe_bp.cost},
                                 {.startup = 0.0, .total = probe_local})
                                 .startup,
                             0.0, total);
        hj_alt.has_startup_cost = true;
      }
    }
    out.push_back(std::move(hj_alt));
    if (offer_left_build) {
      c::MemoryBudget lbudget;
      const bool l_hyb = ShouldUseHybridHashJoinForPlan(lr, lchild->GetSchema(),
                                                        ctx, &lbudget);
      auto rpp = make_shared<ProductPlan>(
          lchild, eq.lcols, rchild, eq.rcols,
          l_hyb ? HashJoinMode::kHybrid : HashJoinMode::kInMemory, kind,
          equi_rows);
      if (!safe_guards.empty()) {
        rpp->SetSafeKeyGuards(safe_guards);
      }
      if (kind == JK::kMark) {
        rpp->SetMarkMetadata(mark_column, mark_null_aware);
      }
      rpp->PreferBuildLeft();
      rpp->SetJoinNotes(eq.null_safe, residual);
      rpp->ApplyJoinCardinality(jce.out_rows, jce.unmatched_left,
                                jce.unmatched_right, jce.left_unique,
                                jce.right_unique);
      const double l_rb = bl ? build_row_bytes : probe_row_bytes;
      const double r_rb = bl ? probe_row_bytes : build_row_bytes;
      const double lb_work = lr * cost_model::kDefaultWeights.hash_build_row *
                             cost_model::WidthScale(l_rb);
      const double lp_work = rr * cost_model::kDefaultWeights.hash_probe_row *
                             cost_model::WidthScale(r_rb);
      const cost_model::PlanCost l_hj =
          cost_model::EstimateHashJoinCost(cost_model::HashJoinCostInput{
              .build_rows = lr,
              .probe_rows = rr,
              .build_row_bytes = l_rb,
              .probe_row_bytes = r_rb,
              .mem_budget_bytes = l_hyb ? lbudget.max_memory_bytes : 0.0,
              .dop = hj_dop,
              .io_spill_cost_multiplier = lbudget.io_spill_cost_multiplier,
          });
      const double l_hspill = l_hj.spill_io;
      const double lspill =
          l_hyb ? (l_hspill +
                   (lr * cost_model::kHybridHashJoinOverheadPerBuildRow))
                : 0.0;
      double lcost = l_hj.total + lift_cost;
      if ((kind == JK::kSemi || (kind == JK::kMark && !mark_null_aware)) &&
          !l_hyb && df_key_ok && CanAcceptDynamicFilterProbe(memo, right)) {
        double df_delta = 0.0;
        if (DynamicFilterIsProfitable(left_est.plan, eq.lcols, lr,
                                      right_est.plan, eq.rcols, rr, ctx,
                                      &df_delta)) {
          rpp->PreferDynamicFilter(true);
          const double df_floor = std::min(
              lcost,
              (lb_work + (rr * kDynamicFilterProbeMembershipCost)) * hj_dfac);
          lcost = std::max(df_floor, lcost + (df_delta * hj_dfac));
        }
      }
      apply_build_uncertainty(/*builds_left=*/true, !l_hyb, l_rb, lb_work,
                              lbudget.max_memory_bytes, &lcost);
      apply_join_parachute(/*builds_left=*/true, rpp->PrefersDynamicFilter(),
                           lb_work, lp_work, lspill, &lcost);
      apply_join_rpt(/*builds_left=*/true, !l_hyb, rpp->PrefersDynamicFilter(),
                     /*spill_floor=*/0.0, &lcost);
      Plan lb_plan = Plan(std::move(rpp));
      if (need_strip_ejk) {
        lb_plan =
            StripEjkOutput(std::move(lb_plan), lsc, rsc, kind, mark_column);
      }
      c::PlanAlternative lb_alt = MkAlt(std::move(lb_plan), lcost, est);
      if (std::isfinite(lcost) && lcost >= 0.0) {
        const double lb_spill =
            std::isfinite(l_hspill) ? std::clamp(l_hspill, 0.0, lcost) : 0.0;
        const double lb_rem = std::max(0.0, lcost - lb_spill);
        const double lb_width_bw =
            ((lr * cost_model::kDefaultWeights.hash_build_row *
              (cost_model::WidthScale(l_rb) - 1.0)) +
             (rr * cost_model::kDefaultWeights.hash_probe_row *
              (cost_model::WidthScale(r_rb) - 1.0))) *
            hj_dfac;
        const double lb_mem_bw = std::isfinite(lb_width_bw)
                                     ? std::clamp(lb_width_bw, 0.0, lb_rem)
                                     : 0.0;
        lb_alt.cost_breakdown = {.total = lcost,
                                 .cpu = lb_rem - lb_mem_bw,
                                 .mem_bw = lb_mem_bw,
                                 .spill_io = lb_spill};
        const double ltotal = left.cost + right.cost + lcost;
        if (std::isfinite(ltotal) && ltotal >= 0.0) {
          const double l_build_local =
              std::clamp((lb_work * hj_dfac) + lspill, 0.0, lcost);
          const double l_probe_local = std::max(0.0, lcost - l_build_local);
          // RightAnti and left-built kMark must consume the entire probe side
          // before emitting any build row.
          lb_alt.startup_cost =
              (kind == JK::kAnti || kind == JK::kMark)
                  ? ltotal
                  : std::clamp(
                        cost_model::CombineBlocking(
                            {.startup = left.startup_cost, .total = left.cost},
                            {.startup = l_build_local, .total = l_build_local},
                            {.startup = right.startup_cost,
                             .total = right.cost},
                            {.startup = 0.0, .total = l_probe_local})
                            .startup,
                        0.0, ltotal);
          lb_alt.has_startup_cost = true;
        }
      }
      out.push_back(std::move(lb_alt));
    }
  }
  const bool orig_any_ns =
      rg::any_of(orig_eq.null_safe, [](bool b) { return b; });
  if (index_eligible && !orig_any_ns && !orig_eq.equi.empty()) {
    AddIndexJoinAlts(memo, rgrp, pred, left, right, lchild_unlifted, orig_eq,
                     lpushed, rpushed, equi_est, equi_rows, ctx, &out, kind,
                     lgrp);
  }
  return out;
}

Alts LateMaterializationAlternative(const Memo& memo, GroupId rgrp,
                                    const OptExpr& cond, const BP& left,
                                    const BP& right, const PP& req,
                                    const RC& ctx) {
  const Table* rtbl = right.plan ? right.plan->ScanSource() : nullptr;
  if (!cond || !*cond || req.require_row_position || !left.plan ||
      rtbl == nullptr || !IsDirectBaseScanGroup(memo, rgrp, false)) {
    return {};
  }
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  const Schema& phys = rtbl->GetSchema();
  const Expr& inf = memo.Get(rgrp).filter;
  Expr eff = *cond;
  if (inf) {
    if (!SummarizeEffects(inf).SafeToPushDown() ||
        rg::any_of(inf->TouchedColumns(), [&](const CN& col) {
          return rsc.Offset(col) < 0 || lsc.Offset(col) >= 0;
        })) {
      return {};
    }
    Exprs comb = SplitConjuncts(*cond);
    StrSet seen = ExprTextSet(comb);
    DedupAppend(&comb, &seen, SplitConjuncts(inf));
    eff = CombineConjuncts(comb);
  }
  const auto has_arr = [](const Schema& sc) {
    return rg::any_of(
        std::views::iota(size_t{0}, sc.ColumnCount()),
        [&](size_t i) { return sc.GetColumn(i).Type() == VT::kArray; });
  };
  if (has_arr(lsc) || has_arr(rsc) || has_arr(phys)) {
    return {};
  }
  ColPairs eqs;
  Cols lcols, prcols;
  Exprs cond_residuals;
  for (const Expr& conj : SplitConjuncts(*cond)) {
    if (IsBin(conj) &&
        conj->AsBinaryExpression().Op() == BO::kIsNotDistinctFrom) {
      return {};
    }
    CN lc, rc;
    BO op = BO::kEquals;
    if (!ExtractSpanningBin(conj, lsc, rsc, &lc, &rc, &op, false) ||
        op != BO::kEquals) {
      cond_residuals.push_back(conj);
      continue;
    }
    if (!SamePhysicalJoinType(lsc, lc, rsc, rc)) {
      return {};
    }
    const int poff = phys.Offset(CN("", rc.name));
    prcols.push_back(poff < 0 ? CN("", rc.name)
                              : phys.GetColumn(ToSz(poff)).Name());
    lcols.push_back(lc);
    eqs.emplace_back(std::move(lc), std::move(rc));
  }
  if (eqs.empty() || !SummarizeEffects(*cond).SafeToPushDown() ||
      rg::any_of((*cond)->TouchedColumns(), [&](const CN& col) {
        return lsc.Offset(col) < 0 && rsc.Offset(col) < 0;
      })) {
    return {};
  }
  auto [rrel, rst] = ResolveRightScanStats(ctx, rtbl, memo.Get(rgrp));
  if (rst == nullptr) {
    return {};
  }
  const double lr = left.estimated_rows;
  const double rr = inf ? std::max(right.estimated_rows, ToD(rst->LiveRows()))
                        : right.estimated_rows;
  // Gate on physical table width so projection pushdown narrowing `rsc` to
  // {key, payload} on a wide table does not disable late materialization.
  if (rr > 0.0 && lr < rr * 4.0 && phys.ColumnCount() < 6) {
    return {};
  }
  std::vector<slot_t> rproj;
  for (size_t i = 0; i < rsc.ColumnCount(); ++i) {
    const int off = phys.Offset(CN("", rsc.GetColumn(i).Name().name));
    if (off < 0) {
      return {};
    }
    rproj.push_back(ToSlot(off));
  }
  Alts alts;
  const Schema decl = lsc + rsc;
  const auto is_latemat_key_col = [](const Column* col) {
    if (col == nullptr || col->IsUnsigned()) {
      return false;
    }
    const VT t = col->Type();
    return t == VT::kInt64 || t == VT::kDate || t == VT::kTime ||
           t == VT::kTimestamp || t == VT::kDatetime;
  };
  for (size_t i = 0; i < rtbl->IndexCount(); ++i) {
    const Index& idx = rtbl->GetIndex(i);
    if (idx.RetainsDeletedEntries() || idx.sc_.HasCaseInsensitiveKey()) {
      continue;
    }
    const auto probe = DeriveLookupSeek(idx, phys, prcols, lcols);
    if (!probe || probe->right_columns.empty() ||
        rsc.ColumnCount() <= probe->right_columns.size() ||
        !rg::all_of(std::views::iota(size_t{0}, probe->right_columns.size()),
                    [&](size_t k) {
                      return is_latemat_key_col(
                                 FindCol(phys, probe->right_columns[k])) &&
                             is_latemat_key_col(
                                 FindCol(lsc, probe->left_columns[k]));
                    })) {
      continue;
    }
    // Pass only non-equi conjuncts of *cond (not eqs or the right group's
    // already-accounted filter `inf`) to avoid double-counting selectivity.
    double est = ctx.cardinality_override.value_or(JoinCardinality(
        left, right, eqs, CombineOrNull(cond_residuals), nullptr, &ctx, &memo));
    const bool uniq = idx.StoresSingleValue() &&
                      probe->right_columns.size() == idx.sc_.key_.size();
    const bool has_stats = rst->Rows() > 0;
    if (!uniq && !has_stats) {
      continue;
    }
    const size_t plen = probe->right_columns.size();
    const std::vector<size_t> pslots(
        idx.sc_.key_.begin(),
        idx.sc_.key_.begin() + static_cast<ptrdiff_t>(plen));
    const double doms = std::max(1.0, rst->EstimateDistinctRows(pslots));
    const double per = uniq ? 1.0 : std::max(1.0, ToD(rst->Rows()) / doms);
    ColPairs probe_eqs;
    probe_eqs.reserve(plen);
    for (size_t k = 0; k < eqs.size(); ++k) {
      if (rg::find(probe->right_columns, prcols[k]) !=
          probe->right_columns.end()) {
        probe_eqs.push_back(eqs[k]);
      }
    }
    const double probe_scale =
        (inf && right.estimated_rows > 0.0)
            ? std::max(1.0, ToD(rst->LiveRows()) / right.estimated_rows)
            : 1.0;
    double cands = std::max(
        est,
        JoinCardinality(left, right, probe_eqs, nullptr, nullptr, &ctx, &memo) *
            probe_scale);
    if (inf && right.estimated_rows <= 0.0 && rst->LiveRows() > 0 && lr > 0.0) {
      // An unmeasured or 0-row filtered right side still forces the index
      // probe to inspect matching base-table entries before applying `inf`.
      cands = std::max(cands, lr * per);
    }
    Plan late = make_shared<LateMaterializationJoinPlan>(
        left.plan, probe->left_columns, *rtbl, idx, probe->right_columns, *rst,
        eff, decl, rproj, uniq, RowEstimate(est));
    // Match AddIndexJoinAlts when the index probe fans out over non-unique
    // keys or bypasses an inner filter.
    const bool selective_point_probe =
        (uniq || per <= 2.0) && !inf && cands <= std::max(est * 1.5, lr);
    // LateMaterializationJoin re-reads surviving rows via Table::Read (heap
    // RowPage, or TlcsFile on columnar-stub tables), never LSTableStore.
    const bool columnar_right = rtbl->GetBackingTlcsStore() != nullptr;
    const double payload_ratio =
        columnar_right
            ? std::clamp(
                  ToD(rsc.ColumnCount() - probe->right_columns.size()) /
                      std::max(1.0, ToD(rtbl->GetSchema().ColumnCount())),
                  0.1, 1.0)
            : 1.0;
    const double heap_fetch = CalibratedHeapFetchCost(ctx, rtbl->GetSchema());
    const double bloat = IndexBloatFactor(*rst, idx);
    const double leaf_probe_scale = IndexLeafProbeScale(*rst, idx);
    const double reread_cost = est * payload_ratio * heap_fetch;
    // When !selective_point_probe, cands * CalibratedHeapFetchCost already
    // prices a full heap fetch for every candidate row; only the index-only
    // selective_point_probe branch needs reread_cost for surviving payloads.
    const double cpu_cost =
        (selective_point_probe ? ((lr * 0.5) + (cands * 0.5)) : (12.0 + lr)) *
        bloat * leaf_probe_scale;
    const double rand_io_cost =
        selective_point_probe ? reread_cost : (cands * heap_fetch);
    const double cost = cpu_cost + rand_io_cost;
    Alt alt = MkAlt(std::move(late), cost, est, left.cost);
    alt.cost_breakdown = {
        .total = cost, .cpu = cpu_cost, .rand_io = rand_io_cost};
    alts.push_back(std::move(alt));
  }
  return alts;
}

bool IsSignedIntOrDateIeExpr(const Expr& e, const Schema& sc,
                             const Schema& other_sc) {
  if (!e || ContainsVolatileCall(e) || ContainsParameterSlot(e)) {
    return false;
  }
  std::vector<Expr> stack{e};
  bool saw_col = false;
  while (!stack.empty()) {
    const Expr cur = std::move(stack.back());
    stack.pop_back();
    if (!cur) {
      return false;
    }
    switch (cur->Type()) {
      case TypeTag::kColumnValue: {
        const CN& name = AsCol(cur);
        const int off = sc.Offset(name);
        if (off < 0 || other_sc.Offset(name) >= 0) {
          return false;
        }
        const Column& col = sc.GetColumn(static_cast<size_t>(off));
        if (col.IsUnsigned() ||
            (col.Type() != VT::kInt64 && col.Type() != VT::kDate)) {
          return false;
        }
        saw_col = true;
        break;
      }
      case TypeTag::kConstantValue: {
        const Value& v = cur->AsConstantValue().GetValue();
        if (!v.IsNull() &&
            (v.IsUnsigned() || (v.type != VT::kInt64 && v.type != VT::kDate))) {
          return false;
        }
        break;
      }
      case TypeTag::kBinaryExp: {
        const auto& bin = cur->AsBinaryExpression();
        if (bin.Op() != BO::kAdd && bin.Op() != BO::kSubtract &&
            bin.Op() != BO::kMultiply) {
          return false;
        }
        stack.push_back(bin.Left());
        stack.push_back(bin.Right());
        break;
      }
      default:
        return false;
    }
  }
  if (!saw_col) {
    return false;
  }
  const TypeTag rt = e->ResultType(sc).GetType();
  return rt == TypeTag::kBigInt || rt == TypeTag::kDate;
}

Alts TryIeJoinAlternative(const OptExpr& cond, const Exprs& conjs,
                          const BP& left, const BP& right, JK kind,
                          const RC& ctx, const Memo* memo) {
  // Non-INNER ordered AST evaluates extra residuals on bypass pairs and before
  // later FALSE key conjuncts, so restrict extra residuals to INNER joins.
  if (conjs.size() < 2 || (kind != JK::kInner && conjs.size() > 2)) {
    return {};
  }
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  struct IeCand {
    Expr lexpr;
    Expr rexpr;
    BO op;
    bool bare_cols{false};
  };
  std::vector<IeCand> cands;
  for (const Expr& c : conjs) {
    if (!IsBin(c)) {
      continue;
    }
    const auto& bin = c->AsBinaryExpression();
    if (!IsBandCmp(bin.Op())) {
      continue;
    }
    const Expr& a = bin.Left();
    const Expr& b = bin.Right();
    bool fwd = IsSignedIntOrDateIeExpr(a, lsc, rsc) &&
               IsSignedIntOrDateIeExpr(b, rsc, lsc);
    bool rev = !fwd && IsSignedIntOrDateIeExpr(b, lsc, rsc) &&
               IsSignedIntOrDateIeExpr(a, rsc, lsc);
    if (!fwd && !rev) {
      continue;
    }
    Expr le = fwd ? a : b;
    Expr re = fwd ? b : a;
    if (le->ResultType(lsc).GetType() != re->ResultType(rsc).GetType()) {
      continue;
    }
    const BO op = rev ? FlipComparison(bin.Op()) : bin.Op();
    cands.push_back(IeCand{.lexpr = le,
                           .rexpr = re,
                           .op = op,
                           .bare_cols = IsCol(le) && IsCol(re)});
  }
  if (cands.size() < 2) {
    return {};
  }
  // Prefer a bare-column pair as primary (op1) so HighJoin::left_keys /
  // right_keys remain single bare columns and op1 evaluation cannot throw.
  int i1 = -1;
  for (size_t i = 0; i < cands.size(); ++i) {
    if (cands[i].bare_cols) {
      i1 = static_cast<int>(i);
      break;
    }
  }
  if (i1 < 0) {
    return {};
  }
  int i2 = -1;
  for (size_t i = 0; i < cands.size(); ++i) {
    if (static_cast<int>(i) == i1) {
      continue;
    }
    if (cands[i].bare_cols || i2 < 0) {
      i2 = static_cast<int>(i);
      if (cands[i].bare_cols) {
        break;
      }
    }
  }
  const IeCand& p1 = cands[static_cast<size_t>(i1)];
  const IeCand& p2 = cands[static_cast<size_t>(i2)];
  const CN lc1 = AsCol(p1.lexpr);
  const CN rc1 = AsCol(p1.rexpr);
  const double nl = std::max(0.0, left.estimated_rows);
  const double nr = std::max(0.0, right.estimated_rows);
  const double l_sort =
      nl > 1.0 ? nl * std::log2(nl) * cost_model::kDefaultWeights.sort_compare
               : 0.0;
  const double r_sort =
      nr > 1.0 ? nr * std::log2(nr) * cost_model::kDefaultWeights.sort_compare
               : 0.0;
  const double probe =
      nl * std::max(1.0, nr > 1.0 ? std::log2(nr) : 1.0) * 0.05;
  const size_t out = ctx.cardinality_override.has_value()
                         ? RowEstimate(*ctx.cardinality_override)
                         : (ctx.group_rows.has_value()
                                ? RowEstimate(*ctx.group_rows)
                                : EstimateJoinOutput(kind, left, right, {},
                                                     *cond, nullptr, &ctx, memo)
                                      .out_rows);
  // Charge sort startup, O(L log R + out) probe/output, and multi-block
  // spill/replay cost when the right side exceeds the IEJoin memory budget.
  // IEJoin currently executes single-threaded (dop=1).
  double spill_cost = 0.0;
  c::MemoryBudget ie_budget;
  if (ShouldUseHybridHashJoinForPlan(nr, right.plan->GetSchema(), ctx,
                                     &ie_budget)) {
    const double r_rb =
        ToD(HashJoinRowBytesForMemory(ctx, right.plan->GetSchema()));
    const double l_rb =
        ToD(HashJoinRowBytesForMemory(ctx, left.plan->GetSchema()));
    const double mem = ie_budget.max_memory_bytes;
    if (mem > 0.0 && std::isfinite(r_rb) && r_rb > 0.0 && nr * r_rb > mem &&
        std::isfinite(ie_budget.io_spill_cost_multiplier) &&
        ie_budget.io_spill_cost_multiplier > 0.0) {
      const double blocks = std::max(1.0, std::ceil((nr * r_rb) / mem));
      const double mult = cost_model::kDefaultWeights.spill_byte_factor *
                          (ie_budget.io_spill_cost_multiplier / 3.5);
      const double raw_spill =
          ((nr * r_rb) + ((blocks - 1.0) * nl * l_rb)) * mult;
      if (std::isfinite(raw_spill) && raw_spill > 0.0) {
        spill_cost = raw_spill;
      }
    }
  }
  const double cost = nl + nr + l_sort + r_sort + probe + ToD(out) + spill_cost;
  Alt alt = MkAlt(make_shared<BandJoinPlan>(left.plan, Cols{lc1}, right.plan,
                                            Cols{rc1}, kind, p1.op, p2.lexpr,
                                            p2.rexpr, p2.op, *cond, out),
                  cost, ToD(out));
  alt.startup_cost = left.cost + l_sort + right.cost + r_sort;
  alt.has_startup_cost = true;
  alt.cost_breakdown = {.total = cost,
                        .cpu = std::max(0.0, cost - spill_cost),
                        .spill_io = spill_cost};
  return {std::move(alt)};
}

Alts BandJoinAlternative(const OptExpr& cond, const BP& left, const BP& right,
                         JK kind, const RC& ctx, const Memo* memo = nullptr,
                         GroupId lgrp = c::kInvalidGroup,
                         GroupId rgrp = c::kInvalidGroup) {
  if (!cond || !*cond) {
    return {};
  }
  const Exprs conjs = SplitConjuncts(*cond);
  if (conjs.size() >= 2) {
    return TryIeJoinAlternative(cond, conjs, left, right, kind, ctx, memo);
  }
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  CN lc, rc;
  BO cmp = BO::kEquals;
  if (conjs.size() != 1 ||
      !ExtractSpanningBin(conjs.front(), lsc, rsc, &lc, &rc, &cmp, true,
                          true) ||
      !IsBandCmp(cmp)) {
    return {};
  }
  const Column* lcol = FindCol(lsc, lc);
  const Column* rcol = FindCol(rsc, rc);
  if (!IsSignedIntOrDate(lcol) || !IsSignedIntOrDate(rcol) ||
      lcol->Type() != rcol->Type()) {
    return {};
  }
  Plan lp = left.plan, rp = right.plan;
  double cost = left.estimated_rows + right.estimated_rows;
  cost_model::PlanCost sort_bd{};
  const GroupId eff_lgrp =
      (memo != nullptr && lgrp < memo->GroupCount())
          ? memo->FindGroup(lgrp)
          : ((memo != nullptr && left.group < memo->GroupCount())
                 ? memo->FindGroup(left.group)
                 : c::kInvalidGroup);
  const GroupId eff_rgrp =
      (memo != nullptr && rgrp < memo->GroupCount())
          ? memo->FindGroup(rgrp)
          : ((memo != nullptr && right.group < memo->GroupCount())
                 ? memo->FindGroup(right.group)
                 : c::kInvalidGroup);
  const double before_l = cost;
  const bool lo = EnsureOrderedInput(
      &lp, left.estimated_rows, {ColumnValueExp(lc)}, nullptr, ctx, &cost, 0.0,
      nullptr, nullptr, &sort_bd, memo, eff_lgrp);
  const double l_sort_cost = cost - before_l;
  const double before_r = cost;
  const bool ro = EnsureOrderedInput(
      &rp, right.estimated_rows, {ColumnValueExp(rc)}, nullptr, ctx, &cost, 0.0,
      nullptr, nullptr, &sort_bd, memo, eff_rgrp);
  const double r_sort_cost = cost - before_r;
  const size_t out = ctx.cardinality_override.has_value()
                         ? RowEstimate(*ctx.cardinality_override)
                         : (ctx.group_rows.has_value()
                                ? RowEstimate(*ctx.group_rows)
                                : EstimateJoinOutput(kind, left, right, {},
                                                     *cond, nullptr, &ctx, memo)
                                      .out_rows);
  const double scale = (lo && ro) ? 0.8 : 1.0;
  cost = (cost + ToD(out)) * scale;
  Alt alt =
      MkAlt(make_shared<BandJoinPlan>(std::move(lp), Cols{lc}, std::move(rp),
                                      Cols{rc}, kind, cmp, *cond, out),
            cost, ToD(out));
  alt.startup_cost = (lo ? left.startup_cost : (left.cost + l_sort_cost)) +
                     (ro ? right.startup_cost : (right.cost + r_sort_cost));
  alt.has_startup_cost = true;
  const double bd_spill = std::clamp(sort_bd.spill_io, 0.0, cost);
  const double bd_mem =
      std::clamp(sort_bd.mem_bw * scale, 0.0, std::max(0.0, cost - bd_spill));
  alt.cost_breakdown = {.total = cost,
                        .cpu = std::max(0.0, cost - bd_spill - bd_mem),
                        .mem_bw = bd_mem,
                        .spill_io = bd_spill};
  return {std::move(alt)};
}

Alts MergeJoinAlternative(const OptExpr& cond, const BP& left, const BP& right,
                          const RC& ctx, JK kind = JK::kInner,
                          const Memo* memo = nullptr, const PP* req = nullptr,
                          GroupId lgrp = c::kInvalidGroup,
                          GroupId rgrp = c::kInvalidGroup) {
  const Expr pred = cond.value_or(nullptr);
  const bool allow_cross_transitive = kind != JK::kNullAwareAnti;
  EquiSplit eq =
      (kind != JK::kInner && pred)
          ? SplitNonInnerEquiJoin(pred, left.plan->GetSchema(),
                                  right.plan->GetSchema(), true, true,
                                  left.plan, right.plan, allow_cross_transitive)
          : SplitEquiJoin(pred, left.plan->GetSchema(), right.plan->GetSchema(),
                          true, true, left.plan, right.plan);
  if (eq.equi.empty()) {
    return {};
  }
  Expr mres;
  if (kind != JK::kInner && !eq.residuals.empty()) {
    if (rg::any_of(eq.residuals, ExpressionContainsQuery)) {
      return {};
    }
    mres = CombineConjuncts(eq.residuals);
    eq.residuals.clear();
  }
  const Exprs ord_l = ToColumnExprs(eq.lcols), ord_r = ToColumnExprs(eq.rcols);
  std::vector<Collation> colls;
  colls.reserve(eq.lcols.size());
  for (size_t i = 0; i < eq.lcols.size(); ++i) {
    colls.push_back(ResolveCollation(
        CollationOfExpression(ord_l[i], left.plan->GetSchema()),
        CollationOfExpression(ord_r[i], right.plan->GetSchema())));
  }
  const size_t k = eq.lcols.size();
  std::vector<Bools> dirs;
  auto push_unique_dir = [&](Bools dir) {
    if (rg::find(dirs, dir) == dirs.end()) {
      dirs.push_back(std::move(dir));
    }
  };
  push_unique_dir(Bools(k, true));
  const bool preserves_left =
      !IsRightOuterJoinKind(kind) && !IsFullOuterJoinKind(kind);
  const GroupId eff_lgrp =
      (memo != nullptr && lgrp < memo->GroupCount())
          ? memo->FindGroup(lgrp)
          : ((memo != nullptr && left.group < memo->GroupCount())
                 ? memo->FindGroup(left.group)
                 : c::kInvalidGroup);
  const GroupId eff_rgrp =
      (memo != nullptr && rgrp < memo->GroupCount())
          ? memo->FindGroup(rgrp)
          : ((memo != nullptr && right.group < memo->GroupCount())
                 ? memo->FindGroup(right.group)
                 : c::kInvalidGroup);
  if (preserves_left && req != nullptr && !req->ordering.empty()) {
    const Schema& lsc = left.plan->GetSchema();
    const size_t n = std::min(req->ordering.size(), k);
    bool match = true;
    for (size_t i = 0; i < n; ++i) {
      const int req_off = lsc.Offset(req->ordering[i]);
      const int key_off = lsc.Offset(eq.lcols[i]);
      if (req_off >= 0 && req_off == key_off) {
        continue;
      }
      // Also allow descending direction proposal when req->ordering[i] is
      // equivalent to eq.lcols[i] in left's equivalence classes (or matches
      // eq.rcols[i] on inner joins where left key == right key).
      bool ec_match = false;
      if (kind == JK::kInner &&
          right.plan->GetSchema().Offset(req->ordering[i]) >= 0 &&
          right.plan->GetSchema().Offset(req->ordering[i]) ==
              right.plan->GetSchema().Offset(eq.rcols[i])) {
        ec_match = true;
      } else if (memo != nullptr && eff_lgrp < memo->GroupCount()) {
        const c::Group& lg = memo->Get(eff_lgrp);
        const auto req_id =
            c::ResolveOrderColumnId(*memo, lg, req->ordering[i], lsc.Name());
        const auto key_id =
            c::ResolveOrderColumnId(*memo, lg, eq.lcols[i], lsc.Name());
        if (req_id.has_value() && key_id.has_value()) {
          const Collation want_c = c::CanonicalOrderCollation(colls[i]);
          for (const auto& tec :
               lg.logical_properties.typed_equivalence_classes) {
            const Collation tc = c::CanonicalOrderCollation(
                static_cast<Collation>(tec.collation));
            if (want_c == Collation::kBinary && tc != Collation::kBinary) {
              continue;
            }
            if (rg::find(tec.column_ids, *req_id) != tec.column_ids.end() &&
                rg::find(tec.column_ids, *key_id) != tec.column_ids.end()) {
              ec_match = true;
              break;
            }
          }
        }
      }
      if (!ec_match) {
        match = false;
        break;
      }
    }
    if (match) {
      Bools req_dir(k, true);
      bool any_desc = false;
      for (size_t i = 0; i < n; ++i) {
        const bool a =
            i < req->sort_ascending.size() ? req->sort_ascending[i] : true;
        req_dir[i] = a;
        any_desc = any_desc || !a;
      }
      if (any_desc) {
        push_unique_dir(std::move(req_dir));
      }
    }
  }
  {
    const Bools all_desc(k, false);
    const std::vector<std::optional<bool>> nf_desc(k, false);
    const bool l_desc =
        OrderSatisfiedWithDfsa(memo, eff_lgrp, left.plan, ord_l, all_desc,
                               nf_desc, &colls, nullptr, &ctx);
    const bool r_desc =
        OrderSatisfiedWithDfsa(memo, eff_rgrp, right.plan, ord_r, all_desc,
                               nf_desc, &colls, nullptr, &ctx);
    if (l_desc || r_desc) {
      push_unique_dir(all_desc);
    }
  }
  constexpr double kUnknownSortRowsFloor = 1000.0;
  const double l_cost_rows =
      (std::isnan(left.estimated_rows) || left.estimated_rows < 0.0)
          ? kUnknownSortRowsFloor
          : left.estimated_rows;
  const double r_cost_rows =
      (std::isnan(right.estimated_rows) || right.estimated_rows < 0.0)
          ? kUnknownSortRowsFloor
          : right.estimated_rows;
  const double l_wscale =
      RowWidthScale(ctx, left.plan->GetSchema(), kSortEstimatedRowBytes);
  const double r_wscale =
      RowWidthScale(ctx, right.plan->GetSchema(), kSortEstimatedRowBytes);
  const Expr card_res = kind == JK::kInner ? CombineOrNull(eq.residuals) : mres;
  const JoinCardEstimate jce = EstimateJoinOutput(
      kind, left, right, eq.pairs, card_res, nullptr, &ctx, memo);
  const bool wrap_inner_res = kind == JK::kInner && !eq.residuals.empty();
  const Expr inner_res_expr =
      wrap_inner_res ? CombineConjuncts(eq.residuals) : Expr{};
  const size_t plan_match =
      RowEstimate(wrap_inner_res ? jce.inner_equi_only : jce.inner_full);
  const double out =
      (kind == JK::kInner && ctx.cardinality_override.has_value())
          ? *ctx.cardinality_override
          : ToD(jce.out_rows);
  Alts alts;
  alts.reserve(dirs.size());
  for (const Bools& dir : dirs) {
    std::vector<std::optional<bool>> nf_dir;
    nf_dir.reserve(k);
    for (bool a : dir) {
      // Match CompareJoinKeys: ASC NULLS FIRST, DESC NULLS LAST.
      nf_dir.push_back(a);
    }
    Plan lp = left.plan, rp = right.plan;
    double cost = (l_cost_rows * l_wscale) + (r_cost_rows * r_wscale);
    cost_model::PlanCost sort_bd{};
    const double before_l = cost;
    const bool lo = EnsureOrderedInput(&lp, left.estimated_rows, ord_l, &colls,
                                       ctx, &cost, kUnknownSortRowsFloor, &dir,
                                       &nf_dir, &sort_bd, memo, eff_lgrp);
    const double l_sort_cost = cost - before_l;
    const double before_r = cost;
    const bool ro = EnsureOrderedInput(&rp, right.estimated_rows, ord_r, &colls,
                                       ctx, &cost, kUnknownSortRowsFloor, &dir,
                                       &nf_dir, &sort_bd, memo, eff_rgrp);
    const double r_sort_cost = cost - before_r;
    const double scale =
        (lo && ro &&
         std::max(left.estimated_rows, right.estimated_rows) >= 1024.0)
            ? 0.8
            : 1.0;
    cost *= scale;
    Plan m = make_shared<MergeJoinPlan>(
        std::move(lp), eq.lcols, std::move(rp), eq.rcols, kind, mres,
        plan_match, jce.left_matched, jce.right_matched, jce.left_unique,
        jce.right_unique, eq.null_safe, dir);
    if (wrap_inner_res) {
      m = WrapSel(std::move(m), inner_res_expr);
    }
    if (std::isfinite(out) && out > l_cost_rows + r_cost_rows) {
      cost += (out - (l_cost_rows + r_cost_rows)) *
              cost_model::kDefaultWeights.seq_row_scan;
    }
    if (!ctx.cardinality_override.has_value() && (!lo || !ro) &&
        memo != nullptr) {
      const auto add_sort_unc = [&](GroupId sg, const BP& side, double s_rows,
                                    double s_cost) {
        if (!(s_cost > 0.0) || !std::isfinite(s_cost)) {
          return;
        }
        const SortMemoryPolicy sm = MakeSortMem(side.plan->GetSchema(), ctx);
        const size_t cap = SortRowCapacity(sm);
        if (cap == std::numeric_limits<size_t>::max() || s_rows > ToD(cap)) {
          return;
        }
        std::optional<double> lp_ub;
        const double u = EstimateSideUncertainty(memo, sg, side, &ctx, &lp_ub);
        if (!(u > 0.0)) {
          return;
        }
        const double worst_rows =
            lp_ub.value_or(std::max(1.0, s_rows) * std::pow(2.0, 2.0 * u));
        if (std::isfinite(worst_rows) && worst_rows > ToD(cap)) {
          const double pen = 0.15 * u * s_cost;
          if (std::isfinite(pen) && pen > 0.0) {
            cost += pen;
          }
        }
      };
      if (!lo) {
        add_sort_unc(eff_lgrp, left, l_cost_rows, l_sort_cost);
      }
      if (!ro) {
        add_sort_unc(eff_rgrp, right, r_cost_rows, r_sort_cost);
      }
    }
    Alt alt = MkAlt(std::move(m), cost, out);
    // Any inline Sort inserted by EnsureOrderedInput blocks until its entire
    // input is consumed and sorted before the first merged row can be emitted.
    alt.startup_cost = (lo ? left.startup_cost : (left.cost + l_sort_cost)) +
                       (ro ? right.startup_cost : (right.cost + r_sort_cost));
    alt.has_startup_cost = true;
    const double bd_spill =
        std::isfinite(cost) ? std::clamp(sort_bd.spill_io, 0.0, cost) : 0.0;
    const double merge_bw =
        ((l_cost_rows * (l_wscale - 1.0)) + (r_cost_rows * (r_wscale - 1.0)) +
         sort_bd.mem_bw) *
        scale;
    const double bd_mem =
        std::isfinite(cost) && std::isfinite(merge_bw)
            ? std::clamp(merge_bw, 0.0, std::max(0.0, cost - bd_spill))
            : 0.0;
    alt.cost_breakdown = {.total = cost,
                          .cpu = std::max(0.0, cost - bd_spill - bd_mem),
                          .mem_bw = bd_mem,
                          .spill_io = bd_spill};
    alts.push_back(std::move(alt));
  }
  return alts;
}

Alts BatchNestedLoopFor(const OptExpr& cond, const BP& left, const BP& right,
                        std::optional<JK> kind, bool wrap_sel,
                        const RC* ctx = nullptr, const Memo* memo = nullptr,
                        bool allow_equi = false) {
  if (!cond || !*cond) {
    return {};
  }
  const Expr& pred = *cond;
  const bool is_outer =
      kind && (*kind == JK::kLeftOuter || *kind == JK::kRightOuter ||
               *kind == JK::kFullOuter);
  const bool is_null_aware_anti = kind && *kind == JK::kNullAwareAnti;
  // Non-inner hash and merge join rules reject residuals containing subqueries
  // (ExpressionContainsQuery), so let nested loop serve equi+subquery
  // predicates for them.
  // Mirror JoinAlternatives' kNullAwareAnti hash preconditions (R4): when a
  // NAA predicate cannot use hash join (more than one equi key, null-safe
  // key, or any residual), bypass the equi gate so BNL provides a plan.
  bool naa_hash_ineligible = false;
  if (is_null_aware_anti) {
    const EquiSplit naa_eq = SplitNonInnerEquiJoin(
        pred, left.plan->GetSchema(), right.plan->GetSchema(), true, false,
        left.plan, right.plan, /*allow_cross_transitive=*/false);
    const bool any_ns = rg::any_of(naa_eq.null_safe, [](bool b) { return b; });
    naa_hash_ineligible =
        naa_eq.equi.size() != 1 || any_ns || !naa_eq.residuals.empty();
  }
  const bool skip_equi_gate =
      allow_equi || naa_hash_ineligible ||
      (kind && *kind != JK::kInner && ExpressionContainsQuery(pred));
  const Expr equi_check_pred =
      (!skip_equi_gate && kind && *kind != JK::kInner)
          ? SafePrefixBeforeThrowingConjunct(
                pred, left.plan->GetSchema() + right.plan->GetSchema())
          : pred;
  // kNullAwareAnti with constant FALSE/NULL depends on whether RHS is empty
  // (empty RHS preserves LHS rows; non-empty RHS rejects all LHS rows on NULL),
  // so keep the lazy 3VL nested-loop fallback when hash_join cannot run.
  if ((!wrap_sel && !is_outer && !is_null_aware_anti && IsConst(pred) &&
       (AsConst(pred).IsNull() || !AsConst(pred).Truthy())) ||
      (!skip_equi_gate && equi_check_pred &&
       HasCompatEquiPair(equi_check_pred, left.plan, right.plan))) {
    return {};
  }
  const double lr = left.estimated_rows, rr = right.estimated_rows;
  const JK eff_kind = kind.value_or(JK::kInner);
  const JoinCardEstimate jce =
      EstimateJoinOutput(eff_kind, left, right, {}, pred, nullptr, ctx, memo);
  auto pp =
      !kind ? make_shared<ProductPlan>(left.plan, right.plan)
            : ((IsSemiJoinKind(*kind) || IsAntiJoinKind(*kind) ||
                IsNullAwareAntiJoinKind(*kind))
                   ? make_shared<ProductPlan>(left.plan, Cols{}, right.plan,
                                              Cols{}, HashJoinMode::kInMemory,
                                              *kind)
                   : make_shared<ProductPlan>(left.plan, right.plan, *kind,
                                              RowEstimate(jce.inner_full)));
  ProductPlan* raw_pp = pp.get();
  const bool wrap_bnl_sel = wrap_sel && !ContainsVolatileCall(pred);
  if (!wrap_bnl_sel) {
    raw_pp->ApplyJoinCardinality(jce.out_rows, jce.unmatched_left,
                                 jce.unmatched_right, false, false);
  }
  raw_pp->PreferBatchNestedLoop();
  Plan p = wrap_bnl_sel ? WrapSel(std::move(pp), pred) : Plan(std::move(pp));
  if (wrap_bnl_sel) {
    if (const auto* sel = dynamic_cast<const SelectionPlan*>(p.get());
        sel != nullptr && !ExpressionContainsQuery(sel->Predicate())) {
      raw_pp->SetJoinNotes({}, sel->Predicate());
    }
  } else {
    raw_pp->SetJoinNotes({}, pred);
  }
  const double pairs = CrossWorkRows(left) * CrossWorkRows(right);
  const double u_quad =
      (ctx == nullptr || ctx->cardinality_override.has_value())
          ? 0.0
          : std::min(2.5, EstimateSideUncertainty(memo, left.group, left, ctx) +
                              EstimateSideUncertainty(memo, right.group, right,
                                                      ctx));
  const double bnl_cost = (pairs * (1.0 + (0.60 * u_quad)) * 0.8) + lr + rr;
  Alt alt = MkAlt(std::move(p), bnl_cost, ToD(jce.out_rows));
  alt.cost_breakdown = {.total = bnl_cost, .cpu = bnl_cost};
  return {std::move(alt)};
}

struct SortShapeInput {
  Plan child;
  std::vector<SortKey> keys;
  double rows{0.0};
  bool elided{false};
};

bool SatisfiesSortKeysCollation(const Plan& child,
                                const std::vector<SortKey>& keys,
                                size_t count) {
  const size_t n = std::min(count, keys.size());
  Exprs exprs;
  std::vector<Collation> colls;
  exprs.reserve(n);
  colls.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    exprs.push_back(keys[i].expression);
    colls.push_back(keys[i].collation);
  }
  return SatisfiesExprsCollation(child, exprs, &colls);
}

std::optional<SortShapeInput> PrepareSortShape(const Memo& memo,
                                               GroupId child_gid, const LE& le,
                                               const PP& /*req*/, const BPs& ch,
                                               const RC* ctx = nullptr) {
  if (ch.size() != 1 || le.target_list.size() != le.sort_ascending.size()) {
    return std::nullopt;
  }
  SortShapeInput in{.child = ch[0].plan,
                    .keys = {},
                    .rows = ch[0].estimated_rows,
                    .elided = false};
  const Schema& sc = in.child->GetSchema();
  Exprs exprs;
  std::vector<Collation> colls;
  exprs.reserve(le.target_list.size());
  colls.reserve(le.target_list.size());
  for (size_t i = 0; i < le.target_list.size(); ++i) {
    const Expr& e = le.target_list[i].expression;
    const Collation kc = CollationOfExpression(e, sc);
    exprs.push_back(e);
    colls.push_back(kc);
    in.keys.push_back(
        {e, le.sort_ascending[i],
         i < le.sort_nulls_first.size() ? le.sort_nulls_first[i] : std::nullopt,
         kc});
  }
  in.elided = OrderSatisfiedWithDfsa(&memo, child_gid, in.child, exprs,
                                     le.sort_ascending, le.sort_nulls_first,
                                     &colls, nullptr, ctx);
  return in;
}

bool TryBuildIncrementalSort(const Memo& memo, GroupId child_gid,
                             const Plan& child,
                             const std::vector<SortKey>& keys, Plan* out,
                             double* groups, const RC* ctx = nullptr) {
  const Schema& sc = child->GetSchema();
  const auto emit_prefix = [&](size_t cnt, const Exprs& pe, bool dfsa_proven) {
    const auto mid = keys.begin() + static_cast<std::ptrdiff_t>(cnt);
    *groups = std::max(1.0, EstimateDistinctRows(child, pe));
    *out = make_shared<IncrementalSortPlan>(
        child, std::vector<SortKey>(keys.begin(), mid),
        std::vector<SortKey>(mid, keys.end()), dfsa_proven);
    return true;
  };
  size_t exact_best = 0;
  for (size_t cnt = keys.size() - 1; cnt > 0; --cnt) {
    Exprs pe;
    Bools dirs;
    OptBools nf;
    pe.reserve(cnt);
    dirs.reserve(cnt);
    nf.reserve(cnt);
    for (size_t i = 0; i < cnt; ++i) {
      pe.push_back(keys[i].expression);
      dirs.push_back(keys[i].ascending);
      nf.push_back(keys[i].nulls_first);
    }
    if (lowering_admission::CanLowerIncrementalSortPrefix(sc, pe) &&
        SatisfiesSortKeysCollation(child, keys, cnt) &&
        child->IsOrderedBy(pe, dirs, nf)) {
      exact_best = cnt;
      break;
    }
  }
  size_t dfsa_best = 0;
  if (child_gid < memo.GroupCount()) {
    const GroupId canon_gid = memo.FindGroup(child_gid);
    const c::Group& grp = memo.Get(canon_gid);
    if (HasOrderDfsaFacts(grp.logical_properties)) {
      std::vector<c::OrderAtom> req_atoms;
      req_atoms.reserve(keys.size() - 1);
      for (size_t i = 0; i + 1 < keys.size(); ++i) {
        const ExpressionBase* u =
            keys[i].collation != Collation::kNone
                ? plan_detail::UnwrapCollateKey(keys[i].expression)
                : keys[i].expression.get();
        if (!u || u->Type() != TT::kColumnValue) {
          break;
        }
        const CN& col_name = u->AsColumnValue().GetColumnName();
        const auto cid =
            c::ResolveOrderColumnId(memo, grp, col_name, sc.Name());
        if (!cid.has_value() || !c::SearchEngine::PlanPreservesColumnIdentity(
                                    memo, grp, *child, col_name, *cid)) {
          break;
        }
        req_atoms.push_back(
            c::OrderAtom{*cid, keys[i].ascending,
                         keys[i].nulls_first.value_or(keys[i].ascending),
                         c::CanonicalOrderCollation(keys[i].collation)});
      }
      if (!req_atoms.empty()) {
        std::vector<c::OrderAtom> prov_atoms;
        (void)c::ExtractProvidedOrderAtoms(memo, grp, *child, &prov_atoms);
        dfsa_best = WithSharedOrderDfsa(
            ctx, memo, canon_gid, grp, sc,
            [&](c::OrderDfsa& dfsa,
                c::OrderDfsa::GroupContext& gctx) -> size_t {
              const uint32_t prov_state = dfsa.Intern(prov_atoms);
              const uint32_t req_state = dfsa.Intern(req_atoms);
              if (prov_state == c::OrderDfsa::kOverflowState ||
                  req_state == c::OrderDfsa::kOverflowState) {
                return 0;
              }
              const size_t max_pfx =
                  dfsa.LongestPrefix(gctx, prov_state, req_state);
              for (size_t cnt = max_pfx; cnt > exact_best; --cnt) {
                const uint32_t pfx_state = dfsa.PrefixOf(req_state, cnt);
                // Skip pure-constant prefixes (satisfied even by an unordered
                // child), which collapse IncrementalSort into a single giant
                // group.
                if (dfsa.Satisfies(gctx, c::OrderDfsa::kAnyOrder, pfx_state)) {
                  continue;
                }
                Exprs pe;
                pe.reserve(cnt);
                for (size_t i = 0; i < cnt; ++i) {
                  pe.push_back(keys[i].expression);
                }
                if (lowering_admission::CanLowerIncrementalSortPrefix(sc, pe)) {
                  return cnt;
                }
              }
              return 0;
            });
      }
    }
  }
  const size_t chosen = std::max(exact_best, dfsa_best);
  if (chosen == 0) {
    return false;
  }
  Exprs pe;
  pe.reserve(chosen);
  for (size_t i = 0; i < chosen; ++i) {
    pe.push_back(keys[i].expression);
  }
  return emit_prefix(chosen, pe, dfsa_best > exact_best);
}

// Keep a tiny positive startup cost so an un-elided sort barrier never ties
// an already-ordered child or bounded TopN (local_cost == 0) when estimated
// rows are 0.
constexpr double kSortStartupCost = 1e-3;

Alts ImplementSort(const Memo& memo, GroupId child_gid, const LE& le,
                   const BPs& ch, const PP& req, const RC& ctx) {
  const auto prep = PrepareSortShape(memo, child_gid, le, req, ch, &ctx);
  if (!prep) {
    return {};
  }
  if (prep->elided) {
    return One(prep->child, 0, prep->rows);
  }
  Alts out;
  Plan inc;
  double groups = 1.0;
  if (prep->keys.size() >= 2 &&
      TryBuildIncrementalSort(memo, child_gid, prep->child, prep->keys, &inc,
                              &groups, &ctx)) {
    const double g = std::max(1.0, groups);
    const Schema& isc = prep->child->GetSchema();
    const SortMemoryPolicy im = MakeSortMem(isc, ctx);
    const cost_model::PlanCost inc_bd = EstimateIncrementalSortPlanCost(
        prep->rows, g, isc, ctx,
        MakeMemBudget(im.memory_budget_bytes, im.estimated_row_bytes));
    const double local = inc_bd.total;
    Alt inc_alt = MkAlt(std::move(inc), local, prep->rows);
    // IncrementalSort emits after consuming and sorting the first prefix group
    // rather than blocking on the entire input.
    const double ch_startup = ch[0].startup_cost;
    const double ch_run = std::max(0.0, ch[0].cost - ch_startup);
    inc_alt.startup_cost = ch_startup + (ch_run / g) + inc_bd.startup;
    inc_alt.has_startup_cost = true;
    inc_alt.cost_breakdown = inc_bd;
    out.push_back(std::move(inc_alt));
  }
  const SortMemoryPolicy m = MakeSortMem(prep->child->GetSchema(), ctx);
  const cost_model::PlanCost sc =
      SortPlanCost(prep->rows, prep->child->GetSchema(), ctx, m);
  const double cost = std::max(kSortStartupCost, sc.total);
  Alt alt = MkAlt(MakeSortPlan(prep->child, prep->keys, prep->rows, m), cost,
                  prep->rows);
  alt.cost_breakdown = sc;
  if (cost > sc.total && std::isfinite(sc.total)) {
    alt.cost_breakdown.cpu += cost - sc.total;
  }
  alt.cost_breakdown.startup = cost;
  alt.cost_breakdown.total = cost;
  out.push_back(std::move(alt));
  return out;
}

// Matches `OocGroupAggSink::CompactState::CompactAdmissibleChildType`
// (`executor/detail/pipeline/ooc_group_agg_sink.cpp`).
bool CompactAdmissibleChildType(AggregationType at, VT ct) noexcept {
  const bool is_min_max =
      at == AggregationType::kMin || at == AggregationType::kMax;
  return ct == VT::kNull || ct == VT::kInt64 || ct == VT::kDouble ||
         ct == VT::kNumeric ||
         (is_min_max && (ct == VT::kDate || ct == VT::kTime));
}

std::string_view TrimAsciiWs(std::string_view sv) noexcept {
  auto is_ws = [](char ch) noexcept {
    return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' || ch == '\f' ||
           ch == '\v';
  };
  while (!sv.empty() && is_ws(sv.front())) {
    sv.remove_prefix(1);
  }
  while (!sv.empty() && is_ws(sv.back())) {
    sv.remove_suffix(1);
  }
  return sv;
}

bool IsBigNumericSqlTypeName(std::string_view type_name) noexcept {
  std::string_view base = TrimAsciiWs(type_name);
  if (const size_t open = base.find('('); open != std::string_view::npos) {
    base = TrimAsciiWs(base.substr(0, open));
  }
  return IdentifierEquals(base, "BIGNUMERIC") ||
         IdentifierEquals(base, "BIGDECIMAL");
}

bool IsBoolSqlTypeName(std::string_view type_name) noexcept {
  const std::string_view base = TrimAsciiWs(type_name);
  return IdentifierEquals(base, "BOOL") || IdentifierEquals(base, "BOOLEAN");
}

bool IsBigNumericColumn(const Column& col) noexcept {
  return col.Type() == VT::kNumeric &&
         (col.GetDeclaredNumericKind() == DeclaredNumericKind::kBigNumeric ||
          (col.HasNumericScale() &&
           col.NumericScale() > Numeric128::kMaxNumericScale));
}

bool ExprProducesBigNumeric(const Expr& e,
                            const Schema& sc,  // NOLINT(misc-no-recursion)
                            size_t depth = 0) {
  if (!e || depth > 32) {
    return true;
  }
  if (e->Type() == TT::kColumnValue) {
    const Column* col = FindCol(sc, AsCol(e));
    return col == nullptr || IsBigNumericColumn(*col);
  }
  if (e->Type() == TT::kConstantValue) {
    const Value& v = e->AsConstantValue().GetValue();
    return !v.IsNull() && v.type == VT::kNumeric &&
           v.value.numeric_value.Scale() > Numeric128::kMaxNumericScale;
  }
  if (e->Type() == TT::kCastExp) {
    return IsBigNumericSqlTypeName(e->AsCastExpression().TargetTypeName());
  }
  if (e->Type() == TT::kFunctionCallExp) {
    const auto& fn = e->AsFunctionCallExpression();
    if (IdentifierEquals(fn.FuncName(), "bignumeric") ||
        IdentifierEquals(fn.FuncName(), "bigdecimal") ||
        IdentifierEquals(fn.FuncName(), "parse_bignumeric")) {
      return true;
    }
    if (IdentifierEquals(fn.FuncName(), "collate") && !fn.Args().empty()) {
      return ExprProducesBigNumeric(fn.Args()[0], sc, depth + 1);
    }
  }
  const Exprs kids = ExpressionChildren(e);
  if (kids.empty()) {
    return ContainsParameterSlot(e);
  }
  for (const Expr& ch : kids) {
    if (!ch) {
      continue;
    }
    try {
      const TT ct = ch->ResultType(sc).GetType();
      if (ct == TT::kNumeric && ExprProducesBigNumeric(ch, sc, depth + 1)) {
        return true;
      }
    } catch (const std::exception&) {
      return true;
    }
  }
  return false;
}

// Fail-closed static resolution of an aggregate child expression's ValueType.
// Returns `std::nullopt` whenever unresolved, BOOL, VECTOR, or BIGNUMERIC so
// compact-state discounts are never granted speculatively.
std::optional<VT> TryResolveAggChildValueType(
    const Expr& e, const Schema& sc,  // NOLINT(misc-no-recursion)
    size_t depth = 0) {
  if (!e || depth > 32) {
    return std::nullopt;
  }
  if (e->Type() == TT::kColumnValue) {
    const Column* col = FindCol(sc, AsCol(e));
    if (col == nullptr || col->IsVector() || col->IsBool() ||
        IsBigNumericColumn(*col)) {
      return std::nullopt;
    }
    return col->Type();
  }
  if (e->Type() == TT::kConstantValue) {
    const Value& v = e->AsConstantValue().GetValue();
    if (v.IsNull()) {
      return VT::kNull;
    }
    if (v.IsVector() ||
        (v.type == VT::kNumeric &&
         v.value.numeric_value.Scale() > Numeric128::kMaxNumericScale)) {
      return std::nullopt;
    }
    return v.type;
  }
  if (e->Type() == TT::kCastExp) {
    const std::string& tgt = e->AsCastExpression().TargetTypeName();
    if (IsBigNumericSqlTypeName(tgt) || IsBoolSqlTypeName(tgt)) {
      return std::nullopt;
    }
  }
  if (e->Type() == TT::kFunctionCallExp) {
    const auto& fn = e->AsFunctionCallExpression();
    if (IdentifierEquals(fn.FuncName(), "collate") && !fn.Args().empty()) {
      return TryResolveAggChildValueType(fn.Args()[0], sc, depth + 1);
    }
  }
  try {
    switch (e->ResultType(sc).GetType()) {
      case TT::kInteger:
      case TT::kBigInt:
        return VT::kInt64;
      case TT::kDouble:
        return VT::kDouble;
      case TT::kNumeric:
        return ExprProducesBigNumeric(e, sc, depth)
                   ? std::nullopt
                   : std::optional<VT>(VT::kNumeric);
      case TT::kDate:
        return VT::kDate;
      case TT::kTime:
        return VT::kTime;
      case TT::kVarChar:
        return VT::kVarChar;
      case TT::kBytes:
        return VT::kBytes;
      case TT::kTimestamp:
        return VT::kTimestamp;
      case TT::kDatetime:
        return VT::kDatetime;
      case TT::kInterval:
        return VT::kInterval;
      case TT::kArray:
        return VT::kArray;
      default:
        return std::nullopt;
    }
  } catch (const std::exception&) {
    return std::nullopt;
  }
}

bool IsCompactAggregateExpr(const AggregateExpression& ag, size_t num_gkeys,
                            const Schema& csc) {
  const PartialAggMode pm = ag.GetPartialMode();
  const AggregationType at = ag.GetType();
  const bool is_compact_kind =
      at == AggregationType::kCount || at == AggregationType::kSum ||
      at == AggregationType::kAvg || at == AggregationType::kMin ||
      at == AggregationType::kMax;
  if (num_gkeys > 16 || !is_compact_kind || ag.Distinct() ||
      ag.HasWhereFilter() || ag.NeedsGroupContext() || ag.HasInnerGroupBy() ||
      IsBigNumericSqlTypeName(ag.ArrayElementSqlType())) {
    return false;
  }
  const bool simple_raw =
      pm == PartialAggMode::kNone ||
      (pm == PartialAggMode::kPartial &&
       (at == AggregationType::kSum || at == AggregationType::kAvg));
  const bool partial_in =
      (at == AggregationType::kSum || at == AggregationType::kAvg) &&
      (pm == PartialAggMode::kCombine || pm == PartialAggMode::kFinal);
  if (!simple_raw && !partial_in) {
    return false;
  }
  if (partial_in) {
    return ColOff(ag.Child(), csc) >= 0;
  }
  if (ag.Child() && (ExpressionContainsQuery(ag.Child()) ||
                     ContainsVolatileCall(ag.Child()))) {
    return false;
  }
  if (at != AggregationType::kCount) {
    const std::optional<VT> ct = TryResolveAggChildValueType(ag.Child(), csc);
    if (!ct.has_value() || !CompactAdmissibleChildType(at, *ct)) {
      return false;
    }
  }
  return true;
}

struct L12Upstream {
  const ProductPlan* join{nullptr};
  const AggregationPlan* agg{nullptr};

  [[nodiscard]] bool Valid() const noexcept {
    return join != nullptr || agg != nullptr;
  }
};

L12Upstream FindL12CoPartitionedUpstream(const Plan& input,
                                         const Exprs& down_keys,
                                         const Schema& down_in_schema,
                                         bool allow_join = true,
                                         bool allow_agg = true,
                                         bool require_exact_agg_keys = false);

double EstimateL12WorkingSetBytes(const L12Upstream& up, const RC& ctx,
                                  double state_rows, size_t row_bytes);

struct HashAggJoinFusionInfo {
  bool all_build_cols{false};
  bool group_join_fuse{false};
  bool group_join_fuse_shape{false};
  bool surrogate_dim{false};
  bool multi_or_var{false};
  double build_rows{0.0};
};

HashAggJoinFusionInfo ClassifyHashAggJoinFusion(
    const Plan& in, const Exprs& gkeys, const Schema& csc, const Memo* memo,
    GroupId join_gid, double rows, bool require_in_memory_mode = true);

// Matches `BuildDistinctGroupAggKeys` (`ooc_sort_distinct_sink.cpp`): R17
// delegates plain unordered `OocDistinctSink` (<= 16 unique-named scalar
// non-vector uncollated columns) onto `OocGroupAggSink`'s `CompactState`.
bool IsDistinctR17CompactEligible(const Schema& sc) {
  const size_t ncols = sc.ColumnCount();
  if (ncols == 0 || ncols > 16) {
    return false;
  }
  for (size_t c = 0; c < ncols; ++c) {
    const Column& col = sc.GetColumn(c);
    if (col.Name().name.empty() || col.GetCollation() != 0 || col.IsVector()) {
      return false;
    }
    const VT vt = col.Type();
    if (vt != VT::kInt64 && vt != VT::kDate && vt != VT::kTime &&
        vt != VT::kDouble && vt != VT::kVarChar && vt != VT::kBytes &&
        vt != VT::kTimestamp && vt != VT::kDatetime && vt != VT::kInterval &&
        vt != VT::kNumeric && vt != VT::kNull) {
      return false;
    }
    if (sc.Offset(col.Name()) != static_cast<int>(c)) {
      return false;
    }
  }
  return true;
}

size_t ComputeDistinctR17RowBytes(const Schema& sc, const RC& ctx,
                                  size_t base_row_bytes) {
  return std::max<size_t>(16,
                          std::min(c::EffectiveEstimatedRowBytes(ctx, sc, 16),
                                   (base_row_bytes * 3) / 4));
}

bool IsL16SortKeyTypeEligible(const Column& col) noexcept {
  const VT vt = col.Type();
  if (vt == VT::kInt64) {
    return !col.IsUnsigned();
  }
  return vt == VT::kVarChar || vt == VT::kDate || vt == VT::kTime ||
         vt == VT::kDouble || vt == VT::kNull;
}

// Matches L16 direct `GroupAgg/Distinct -> TopN` wiring
// (`executor/pipeline_lowering.cpp` + `CanFeedDirectTopN` in
// `ooc_group_agg_sink.cpp`), including mutual exclusion with L12 partition
// chains (`!in_chain`).
bool IsTopNChildL16DirectEligible(const Plan& child,
                                  const std::vector<SortKey>& skeys,
                                  double in_rows, const RC& ctx) {
  const PlanBase* unwrapped = child.get();
  while (unwrapped != nullptr &&
         unwrapped->NodeKind() == PlanKind::kRelationRename) {
    const auto* rn = static_cast<const RelationRenamePlan*>(unwrapped);
    unwrapped = (!rn->IsSharedCte() && rn->RelationName().empty() &&
                 rn->PhysicalName().empty())
                    ? rn->GetSource().get()
                    : nullptr;
  }
  if (unwrapped == nullptr || !std::isfinite(in_rows) || in_rows < 0.0) {
    return false;
  }
  const Schema& sc = unwrapped->GetSchema();
  const size_t ncols = sc.ColumnCount();
  if (ncols == 0) {
    return false;
  }
  const auto is_agg_join_fused = [](const AggregationPlan& plan_agg) -> bool {
    if (!plan_agg.Child() || plan_agg.GroupKeys().empty()) {
      return false;
    }
    Exprs a_keys;
    a_keys.reserve(plan_agg.GroupKeys().size());
    for (const NE& gk : plan_agg.GroupKeys()) {
      a_keys.push_back(gk.expression);
    }
    const HashAggJoinFusionInfo fi = ClassifyHashAggJoinFusion(
        plan_agg.Child(), a_keys, plan_agg.Child()->GetSchema(), nullptr,
        c::kInvalidGroup, ToD(plan_agg.Child()->EmitRowCount()),
        /*require_in_memory_mode=*/true);
    return fi.group_join_fuse || fi.surrogate_dim;
  };
  if (unwrapped->NodeKind() == PlanKind::kAggregation) {
    const auto* agg = static_cast<const AggregationPlan*>(unwrapped);
    if (agg->Strategy() != AggregationStrategy::kHash ||
        agg->GroupKeys().empty() || agg->GroupKeys().size() > 16 ||
        agg->Having() != nullptr || !agg->Child()) {
      return false;
    }
    const size_t ng = agg->GroupKeys().size();
    const auto& aggs = agg->Aggregates();
    if (ncols != ng + aggs.size()) {
      return false;
    }
    const Schema& in_sc = agg->Child()->GetSchema();
    for (const NE& ne : aggs) {
      if (!ne.expression || ne.expression->Type() != TT::kAggregateExp ||
          !IsCompactAggregateExpr(ne.expression->AsAggregateExpression(), ng,
                                  in_sc)) {
        return false;
      }
    }
    const size_t agg_budget = agg->Memory().memory_budget_bytes > 0
                                  ? agg->Memory().memory_budget_bytes
                                  : c::EffectiveOperatorMemoryBudgetBytes(
                                        ctx, DefaultOpMemBudget(ctx));
    const size_t agg_rb =
        std::max<size_t>(1, agg->Memory().estimated_row_bytes);
    if (agg_budget > 0 && in_rows * ToD(agg_rb) > ToD(agg_budget)) {
      return false;
    }
    for (const SortKey& k : skeys) {
      if (k.collation != Collation::kNone) {
        return false;
      }
      const int off = ColOff(k.expression, sc);
      if (off < 0 || ToSz(off) >= ncols) {
        return false;
      }
      const size_t slot = ToSz(off);
      const Column& col = sc.GetColumn(slot);
      if (col.GetCollation() != 0 || col.IsVector()) {
        return false;
      }
      if (slot < ng) {
        if (!IsL16SortKeyTypeEligible(col)) {
          return false;
        }
      } else {
        const auto& ag = aggs[slot - ng].expression->AsAggregateExpression();
        const PartialAggMode pm = ag.GetPartialMode();
        if (pm == PartialAggMode::kPartial || pm == PartialAggMode::kCombine) {
          return false;
        }
        const VT vt = col.Type();
        if (vt != VT::kInt64 && vt != VT::kDate && vt != VT::kTime &&
            vt != VT::kDouble && vt != VT::kNumeric && vt != VT::kNull) {
          return false;
        }
      }
    }
    Exprs gkeys;
    gkeys.reserve(ng);
    for (const NE& gk : agg->GroupKeys()) {
      gkeys.push_back(gk.expression);
    }
    const L12Upstream up = FindL12CoPartitionedUpstream(
        agg->Child(), gkeys, in_sc, /*allow_join=*/true, /*allow_agg=*/true,
        /*require_exact_agg_keys=*/true);
    if (up.agg != nullptr) {
      const bool up_fused = is_agg_join_fused(*up.agg);
      const double est_ws =
          EstimateL12WorkingSetBytes(up, ctx, in_rows, agg_rb);
      const bool l12_constrained =
          agg_budget > 0 && std::isfinite(est_ws) && est_ws > ToD(agg_budget);
      if (!up_fused && l12_constrained) {
        return false;
      }
    }
    if (up.join != nullptr) {
      const bool fused = is_agg_join_fused(*agg);
      const double est_ws =
          EstimateL12WorkingSetBytes(up, ctx, in_rows, agg_rb);
      const bool l12_constrained =
          agg_budget > 0 && std::isfinite(est_ws) && est_ws > ToD(agg_budget);
      if (!fused && l12_constrained) {
        return false;
      }
    }
    return true;
  }
  if (unwrapped->NodeKind() == PlanKind::kDistinct) {
    const auto* dist = static_cast<const DistinctPlan*>(unwrapped);
    if (!dist->DistinctOn().empty() || !dist->Child() ||
        !IsDistinctR17CompactEligible(sc)) {
      return false;
    }
    const AggregateMemoryPolicy dm = MakeAggMem(sc, ctx);
    const size_t compact_rb =
        ComputeDistinctR17RowBytes(sc, ctx, dm.estimated_row_bytes);
    if (dm.memory_budget_bytes > 0 &&
        in_rows * ToD(compact_rb) > ToD(dm.memory_budget_bytes)) {
      return false;
    }
    for (const SortKey& k : skeys) {
      if (k.collation != Collation::kNone) {
        return false;
      }
      const int off = ColOff(k.expression, sc);
      if (off < 0 || ToSz(off) >= ncols) {
        return false;
      }
      const Column& col = sc.GetColumn(ToSz(off));
      if (col.GetCollation() != 0 || col.IsVector() ||
          !IsL16SortKeyTypeEligible(col)) {
        return false;
      }
    }
    Exprs all_cols;
    all_cols.reserve(ncols);
    for (size_t c = 0; c < ncols; ++c) {
      all_cols.push_back(ColumnValueExp(sc.GetColumn(c).Name()));
    }
    const L12Upstream up = FindL12CoPartitionedUpstream(
        dist->Child(), all_cols, dist->Child()->GetSchema(),
        /*allow_join=*/true, /*allow_agg=*/true,
        /*require_exact_agg_keys=*/true);
    if (up.agg != nullptr || up.join != nullptr) {
      const bool up_fused = up.agg != nullptr && is_agg_join_fused(*up.agg);
      const double est_ws =
          EstimateL12WorkingSetBytes(up, ctx, in_rows, compact_rb);
      const bool l12_constrained = dm.memory_budget_bytes > 0 &&
                                   std::isfinite(est_ws) &&
                                   est_ws > ToD(dm.memory_budget_bytes);
      if (!up_fused && l12_constrained) {
        return false;
      }
    }
    return true;
  }
  return false;
}

Alts MakeTopNAlt(Plan child, const std::vector<SortKey>& skeys, const LE& le,
                 double in_rows, const RC& ctx, std::optional<double> cc = {}) {
  std::vector<TopNKey> keys;
  keys.reserve(skeys.size());
  for (const SortKey& k : skeys) {
    keys.push_back({k.expression, k.ascending, k.nulls_first, k.collation});
  }
  const double cap =
      std::min(in_rows, ToD(le.limit_count.value_or(0)) + ToD(le.limit_offset));
  const Schema& sc = child->GetSchema();
  const SortMemoryPolicy m = MakeSortMem(sc, ctx);
  cost_model::PlanCost bd{};
  if (le.with_ties) {
    // WITH TIES sorts the full input in ooc_sort_distinct_sink; price it
    // accordingly (including spill cost) instead of bounded heap capacity.
    bd = SortPlanCost(in_rows, sc, ctx, m);
  } else {
    const double wscale = RowWidthScale(ctx, sc, kSortEstimatedRowBytes);
    const size_t dop = EffectivePlannerDop(ctx, in_rows, in_rows >= 1024.0);
    const double dfac =
        dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(dop, 0.75));
    double cpu = in_rows * std::log2(std::max(2.0, cap)) *
                 cost_model::kDefaultWeights.sort_compare * wscale * dfac;
    double mem_bw = ((in_rows * 0.25) + cap) *
                    cost_model::kDefaultWeights.seq_row_scan * wscale * dfac;
    // SharedTopKFence (`executor/pipeline_lowering.cpp`): direct FullScanPlan
    // with all-column sort keys and a signed INT64/DATE/TIME leading key with
    // binary collation filters rows at scan time using an atomic fence,
    // reducing heap updates to O(K * (1 + ln(N / K))) and enabling TLCS
    // ZoneMap block skipping when K << N. Require > 1 vector batch (1,024 rows)
    // because the fence only tightens after the first batch enters OocSortSink.
    bool used_shared_topk_fence = false;
    if (cap > 0.0 && in_rows > 1024.0 && cap < in_rows * 0.25 &&
        !skeys.empty() &&
        !platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN")) {
      const PlanBase* unwrapped = child.get();
      while (unwrapped != nullptr &&
             unwrapped->NodeKind() == PlanKind::kRelationRename) {
        const auto* rn = static_cast<const RelationRenamePlan*>(unwrapped);
        unwrapped = (!rn->IsSharedCte() && rn->RelationName().empty() &&
                     rn->PhysicalName().empty())
                        ? rn->GetSource().get()
                        : nullptr;
      }
      if (unwrapped != nullptr &&
          unwrapped->NodeKind() == PlanKind::kFullScan) {
        const auto* fscan = static_cast<const FullScanPlan*>(unwrapped);
        const bool fence_scan_eligible =
            fscan->ScanSource() != nullptr && !fscan->LockRows() &&
            !fscan->EmitRowPosition() &&
            fscan->MaxRows() == std::numeric_limits<size_t>::max() &&
            !fscan->ReportsClusteredOrder() && fscan->PeekCompares().empty() &&
            !fscan->SearchIndex().has_value();
        bool all_direct = fence_scan_eligible;
        int lead_off = -1;
        for (size_t i = 0; all_direct && i < skeys.size(); ++i) {
          const int off = ColOff(skeys[i].expression, sc);
          if (off < 0) {
            all_direct = false;
            break;
          }
          if (i == 0) {
            lead_off = off;
          }
        }
        if (all_direct && lead_off >= 0) {
          const Column& lead_col = sc.GetColumn(ToSz(lead_off));
          const VT lt = lead_col.Type();
          if (!lead_col.IsUnsigned() &&
              skeys[0].collation == Collation::kNone &&
              (lt == VT::kInt64 || lt == VT::kDate || lt == VT::kTime)) {
            const double pass_rows = std::min(
                in_rows, cap * (1.0 + std::log(std::max(1.0, in_rows / cap))));
            const double reject_rows = std::max(0.0, in_rows - pass_rows);
            double zm_skip = 1.0;
            if (const Table* tbl = fscan->ScanSource(); tbl != nullptr) {
              if (const auto tlcs = tbl->GetBackingTlcsStore();
                  tlcs != nullptr && tlcs->BlockCount() > 1) {
                double clustering = 0.0;
                const TS& fst = fscan->GetStats();
                if (fst.IsMeasured() && ToSz(lead_off) < fst.Columns()) {
                  clustering = std::clamp(
                      fst.Column(ToSz(lead_off)).ClusteringStrength(), 0.0,
                      1.0);
                }
                zm_skip = std::clamp(1.0 - ((0.15 + (0.45 * clustering)) *
                                            (1.0 - (cap / in_rows))),
                                     0.35, 1.0);
              }
            }
            const double fenced_cpu =
                ((pass_rows * std::log2(std::max(2.0, cap))) +
                 (reject_rows * 0.15 * zm_skip)) *
                cost_model::kDefaultWeights.sort_compare * wscale * dfac;
            const double fenced_mem_bw =
                ((in_rows * 0.25 * zm_skip) + cap) *
                cost_model::kDefaultWeights.seq_row_scan * wscale * dfac;
            if (fenced_cpu + fenced_mem_bw < cpu + mem_bw) {
              cpu = fenced_cpu;
              mem_bw = fenced_mem_bw;
              used_shared_topk_fence = true;
            }
          }
        }
      }
    }
    if (!used_shared_topk_fence && le.limit_count.has_value() &&
        *le.limit_count > 0 && le.limit_offset <= kNoLimit - *le.limit_count &&
        (*le.limit_count + le.limit_offset) <= 16384 && !skeys.empty() &&
        IsTopNChildL16DirectEligible(child, skeys, in_rows, ctx)) {
      // L16: `OocGroupAggSink::FinishTopKToChunks` (also used by R17
      // `OocDistinctSink`) emits only the top `limit + offset` rows directly
      // into `OocSortSink`, skipping full output-chunk materialization and
      // reducing stage-handoff overhead. Mutually exclusive with L12 chains.
      const double fused_cpu = cpu * 0.85;
      const double fused_mem_bw = ((in_rows * 0.05) + cap) *
                                  cost_model::kDefaultWeights.seq_row_scan *
                                  wscale * dfac;
      if (fused_cpu + fused_mem_bw < cpu + mem_bw) {
        cpu = fused_cpu;
        mem_bw = fused_mem_bw;
      }
    }
    const double spill_io = SpillStreamCost(cap, m);
    const double total = cpu + mem_bw + spill_io;
    bd = {.startup = total,
          .total = total,
          .cpu = cpu,
          .mem_bw = mem_bw,
          .spill_io = spill_io};
  }
  Exprs key_exprs;
  key_exprs.reserve(skeys.size());
  for (const SortKey& k : skeys) {
    key_exprs.push_back(k.expression);
  }
  const double out_rows =
      le.with_ties && le.limit_count.has_value() && *le.limit_count != 0
          ? ToD(TopNPlan::EstimateOutputRows(
                RowEstimate(in_rows), &child->GetStats(), &child->GetSchema(),
                key_exprs, le.limit_count, le.limit_offset, true))
          : LimitOutputRows(in_rows, le.limit_count, le.limit_offset);
  Alt alt = MkAlt(make_shared<TopNPlan>(std::move(child), std::move(keys),
                                        le.limit_count, le.limit_offset,
                                        le.with_ties, le.prior_limit_offset),
                  bd.total, out_rows, cc);
  alt.cost_breakdown = bd;
  return {std::move(alt)};
}

bool ChildDeliversGroupKeyOrder(const Memo& memo, GroupId child_gid,
                                const BP& child, const Exprs& keys,
                                bool* proven_by_dfsa = nullptr,
                                const RC* ctx = nullptr) {
  if (proven_by_dfsa != nullptr) {
    *proven_by_dfsa = false;
  }
  if (!child.plan || keys.empty()) {
    return false;
  }
  const std::vector<Collation> colls =
      CollationsOfExprs(keys, child.plan->GetSchema());
  return OrderSatisfiedWithDfsa(
      &memo, child_gid, child.plan, keys, Bools(keys.size(), true),
      OptBools(keys.size(), true), &colls, proven_by_dfsa, ctx);
}

// Matches `PipelineRunner::AutoWirePartitionChains` (Pass 1 HashJoin and Pass 2
// GroupAgg, `pipeline_ir.cpp`) and `HighProgram::BindPartitionChains`
// (exact-key GroupAgg -> Window, `high_program.cpp`). Walks backward through
// zero or more single-use `kRelationRename` (non-shared-CTE), `kSelection`
// (allowed for Pass 1 join only), or pure non-volatile column-ref
// `kProjection` nodes. Fails closed whenever ineligible.
L12Upstream FindL12CoPartitionedUpstream(const Plan& input,
                                         const Exprs& down_keys,
                                         const Schema& down_in_schema,
                                         bool allow_join, bool allow_agg,
                                         bool require_exact_agg_keys) {
  if (!input || down_keys.empty() || (!allow_join && !allow_agg)) {
    return {};
  }
  struct KeySlotMeta {
    slot_t slot{0};
    VT type{VT::kNull};
    bool is_unsigned{false};
    Collation collation{Collation::kNone};
  };
  std::vector<KeySlotMeta> mapped;
  mapped.reserve(down_keys.size());
  for (const Expr& k : down_keys) {
    if (!k || k->Type() != TT::kColumnValue || ContainsParameterSlot(k)) {
      return {};
    }
    const int off = down_in_schema.Offset(AsCol(k));
    if (off < 0 || ToSz(off) >= down_in_schema.ColumnCount()) {
      return {};
    }
    const Column& col = down_in_schema.GetColumn(ToSz(off));
    const Collation ccoll = CollationOf(col.GetCollation());
    const Collation ecoll = CollationOfExpression(k, down_in_schema);
    if (ecoll != ccoll) {
      return {};
    }
    mapped.push_back(KeySlotMeta{.slot = ToSlot(off),
                                 .type = col.Type(),
                                 .is_unsigned = col.IsUnsigned(),
                                 .collation = ccoll});
  }
  bool saw_selection = false;
  const PlanBase* cur = input.get();
  for (size_t depth = 0; cur != nullptr && depth < 16; ++depth) {
    const PlanKind pk = cur->NodeKind();
    if (pk == PlanKind::kRelationRename) {
      const auto* rr = static_cast<const RelationRenamePlan*>(cur);
      if (rr->IsSharedCte() || !rr->GetSource() ||
          rr->GetSource()->GetSchema().ColumnCount() !=
              rr->GetSchema().ColumnCount()) {
        return {};
      }
      cur = rr->GetSource().get();
      continue;
    }
    if (pk == PlanKind::kSelection) {
      const auto* sel = static_cast<const SelectionPlan*>(cur);
      if (!sel->Src() ||
          (sel->Predicate() && ExpressionContainsQuery(sel->Predicate()))) {
        return {};
      }
      saw_selection = true;
      cur = sel->Src().get();
      continue;
    }
    if (pk == PlanKind::kProjection) {
      const auto* pr = static_cast<const ProjectionPlan*>(cur);
      if (!pr->GetSource()) {
        return {};
      }
      const auto& pcols = pr->Columns();
      if (rg::any_of(pcols, [](const NE& ne) {
            return ne.expression && (ContainsVolatileCall(ne.expression) ||
                                     ExpressionContainsQuery(ne.expression));
          })) {
        return {};
      }
      const Schema& child_sc = pr->GetSource()->GetSchema();
      for (KeySlotMeta& m : mapped) {
        if (m.slot >= pcols.size() || !pcols[m.slot].expression ||
            pcols[m.slot].expression->Type() != TT::kColumnValue ||
            ContainsParameterSlot(pcols[m.slot].expression)) {
          return {};
        }
        const int soff = child_sc.Offset(AsCol(pcols[m.slot].expression));
        if (soff < 0 || ToSz(soff) >= child_sc.ColumnCount()) {
          return {};
        }
        const Column& sc = child_sc.GetColumn(ToSz(soff));
        if (sc.Type() != m.type || sc.IsUnsigned() != m.is_unsigned ||
            CollationOf(sc.GetCollation()) != m.collation) {
          return {};
        }
        m.slot = ToSlot(soff);
      }
      cur = pr->GetSource().get();
      continue;
    }
    break;
  }
  if (cur == nullptr) {
    return {};
  }
  if (allow_join && cur->NodeKind() == PlanKind::kProduct) {
    const auto* pp = static_cast<const ProductPlan*>(cur);
    const JK jk = pp->Kind();
    if ((jk != JK::kInner && jk != JK::kLeftOuter && jk != JK::kSemi &&
         jk != JK::kAnti) ||
        pp->RightIndex() != nullptr || pp->PrefersBatchNestedLoop() ||
        pp->PrefersSemiReduction() || pp->LeftKeys().empty() ||
        pp->LeftKeys().size() != pp->RightKeys().size() ||
        rg::any_of(pp->KeyNullSafe(), std::identity{}) ||
        pp->Left() == nullptr || pp->Right() == nullptr ||
        pp->Left().get() == pp->Right().get()) {
      return {};
    }
    auto is_shared_cte = [](const Plan& p) {
      return p->NodeKind() == PlanKind::kRelationRename &&
             static_cast<const RelationRenamePlan*>(p.get())->IsSharedCte();
    };
    if (is_shared_cte(pp->Left()) || is_shared_cte(pp->Right())) {
      return {};
    }
    const Schema& lsc = pp->Left()->GetSchema();
    const Schema& rsc = pp->Right()->GetSchema();
    const size_t left_cols = lsc.ColumnCount();
    for (size_t j = 0; j < pp->LeftKeys().size(); ++j) {
      const int lk = lsc.Offset(pp->LeftKeys()[j]);
      const int rk = rsc.Offset(pp->RightKeys()[j]);
      if (lk < 0 || rk < 0 || ToSz(lk) >= left_cols ||
          ToSz(rk) >= rsc.ColumnCount()) {
        return {};
      }
      const Column& lc = lsc.GetColumn(ToSz(lk));
      const Column& rc = rsc.GetColumn(ToSz(rk));
      const Collation lc_coll = CollationOf(lc.GetCollation());
      if (lc.Type() != rc.Type() || lc.IsUnsigned() != rc.IsUnsigned() ||
          lc_coll != CollationOf(rc.GetCollation())) {
        return {};
      }
      const bool covered = rg::any_of(mapped, [&](const KeySlotMeta& dk) {
        const bool slot_ok =
            dk.slot == ToSz(lk) ||
            (jk == JK::kInner && dk.slot == left_cols + ToSz(rk));
        return slot_ok && dk.type == lc.Type() &&
               dk.is_unsigned == lc.IsUnsigned() && dk.collation == lc_coll;
      });
      if (!covered) {
        return {};
      }
    }
    return L12Upstream{.join = pp};
  }
  if (allow_agg && !saw_selection &&
      cur->NodeKind() == PlanKind::kAggregation) {
    const auto* agg = static_cast<const AggregationPlan*>(cur);
    if (agg->Strategy() != AggregationStrategy::kHash ||
        agg->GroupKeys().empty() || !agg->Child()) {
      return {};
    }
    const Schema& asc = agg->GetSchema();
    const Schema& in_sc = agg->Child()->GetSchema();
    const size_t ng = agg->GroupKeys().size();
    const auto& aggs = agg->Aggregates();
    if (ng > asc.ColumnCount() || aggs.size() > asc.ColumnCount() - ng ||
        ng + aggs.size() != asc.ColumnCount()) {
      return {};
    }
    // Compound aggregates (`!reduce->finalizers.empty()`, e.g. `SUM(v) + 1`)
    // lower to a raw sink plus post-sink `ProjectOp` and (when
    // `Having() != nullptr`) a post-sink `FilterOp` rejected by
    // `IsAllowedChainStageOp`. Fail closed on compound aggregates (with or
    // without `Having()`).
    if (rg::any_of(aggs, [](const NE& ne) {
          return !ne.expression || ne.expression->Type() != TT::kAggregateExp;
        })) {
      return {};
    }
    // Singleton reductions (`in_rows <= 1`) lower to `OocSingletonReduceSink`
    // plus a trailing `FilterOp` when `Having() != nullptr`.
    if (agg->Having() != nullptr && agg->Child()->EmitRowCount() <= 1) {
      return {};
    }
    if (require_exact_agg_keys && mapped.size() != ng) {
      return {};
    }
    for (size_t j = 0; j < ng; ++j) {
      const Expr& gk = agg->GroupKeys()[j].expression;
      if (!gk || gk->Type() != TT::kColumnValue || ContainsParameterSlot(gk)) {
        return {};
      }
      const int ig = in_sc.Offset(AsCol(gk));
      if (ig < 0 || ToSz(ig) >= in_sc.ColumnCount()) {
        return {};
      }
      const Column& ic = in_sc.GetColumn(ToSz(ig));
      const Column& ac = asc.GetColumn(j);
      if (ic.Type() != ac.Type() || ic.IsUnsigned() != ac.IsUnsigned()) {
        return {};
      }
      Collation ac_coll = CollationOf(ac.GetCollation());
      if (CollationOf(ic.GetCollation()) == Collation::kCaseInsensitive ||
          CollationOfExpression(gk, in_sc) == Collation::kCaseInsensitive) {
        ac_coll = Collation::kCaseInsensitive;
      }
      const auto matches_key = [&](const KeySlotMeta& dk) {
        return dk.slot == ToSlot(j) && dk.type == ac.Type() &&
               dk.is_unsigned == ac.IsUnsigned() && dk.collation == ac_coll;
      };
      if (require_exact_agg_keys) {
        if (!matches_key(mapped[j])) {
          return {};
        }
      } else if (!rg::any_of(mapped, matches_key)) {
        return {};
      }
    }
    return L12Upstream{.agg = agg};
  }
  return {};
}

size_t EstimateL12RowBytes(const Schema& sc, const TableStatistics& st,
                           const RC& ctx, size_t floor_bytes = 64) {
  if (st.IsMeasured() && st.Columns() >= sc.ColumnCount()) {
    return plan_detail::EstimatePlanRowBytes(sc, &st, floor_bytes);
  }
  return c::EffectiveEstimatedRowBytes(ctx, sc, floor_bytes);
}

double EstimateL12WorkingSetBytes(const L12Upstream& up, const RC& ctx,
                                  double state_rows, size_t row_bytes) {
  const double down_ws =
      std::max(0.0, state_rows) * ToD(std::max<size_t>(1, row_bytes));
  if (up.join != nullptr) {
    const ProductPlan& pp = *up.join;
    const Plan& build_plan = pp.BuildLeft() ? pp.Left() : pp.Right();
    const Plan& probe_plan = pp.BuildLeft() ? pp.Right() : pp.Left();
    const double build_rows = ToD(build_plan->EmitRowCount());
    const double probe_rows = ToD(probe_plan->EmitRowCount());
    const double build_rb = ToD(EstimateL12RowBytes(
        build_plan->GetSchema(), build_plan->GetStats(), ctx, 64));
    return (build_rows * build_rb) + std::max(down_ws, probe_rows * 32.0);
  }
  if (up.agg != nullptr) {
    const AggregationPlan& agg = *up.agg;
    const double up_rows = std::max(0.0, ToD(agg.EmitRowCount()));
    const size_t up_rb = std::max<size_t>(
        agg.Memory().estimated_row_bytes,
        EstimateL12RowBytes(agg.GetSchema(), agg.GetStats(), ctx, 64));
    return (up_rows * ToD(up_rb)) + down_ws;
  }
  return 0.0;
}

void ApplyL12CoPartitionDiscount(const L12Upstream& up, const RC& ctx,
                                 double state_rows, size_t budget_bytes,
                                 size_t row_bytes, double* cpu, double* spill) {
  if (!up.Valid()) {
    return;
  }
  const double est_ws =
      EstimateL12WorkingSetBytes(up, ctx, state_rows, row_bytes);
  // Match `PipelineRunner::AutoWirePartitionChains`: activate only when the
  // operator/chain working set exceeds its memory budget (or spills), never
  // merely because a join node carries `HashJoinMode::kHybrid` under an ample
  // budget.
  const bool constrained =
      (*spill > 0.0) ||
      (budget_bytes > 0 && std::isfinite(est_ws) && est_ws > ToD(budget_bytes));
  if (!constrained) {
    return;
  }
  size_t parts = 16;
  if (budget_bytes > 0 && std::isfinite(est_ws)) {
    const double target = std::max(1.0, ToD(budget_bytes) * 0.5);
    const double need_d = std::ceil(est_ws / target);
    const size_t need =
        (std::isfinite(need_d) && need_d > 0.0 && need_d < 1024.0)
            ? static_cast<size_t>(need_d)
            : size_t{64};
    parts = 4;
    while (parts < 64 && parts < need) {
      parts <<= 1U;
    }
    parts = std::clamp<size_t>(parts, 4, 64);
  }
  if (*spill > 0.0 && budget_bytes > 0 && std::isfinite(state_rows) &&
      state_rows > 0.0) {
    const double per_part = std::max(1.0, state_rows / ToD(parts));
    const double chained_spill =
        ToD(parts) *
        SpillStreamCost(per_part, MakeMemBudget(budget_bytes, row_bytes));
    if (std::isfinite(chained_spill)) {
      *spill = std::min(*spill, chained_spill);
    }
  }
  *cpu *= 0.92;
}

std::string SqlTypeNameForNullCast(VT t) {
  switch (t) {
    case VT::kInt64:
      return "INT64";
    case VT::kDouble:
      return "FLOAT64";
    case VT::kVarChar:
      return "STRING";
    case VT::kDate:
      return "DATE";
    case VT::kTimestamp:
      return "TIMESTAMP";
    case VT::kDatetime:
      return "DATETIME";
    case VT::kTime:
      return "TIME";
    case VT::kInterval:
      return "INTERVAL";
    default:
      return "";
  }
}

struct AntiJoinRightInfo {
  StrSet relations;
  std::unordered_map<std::string, std::string> relation_tables;
  std::vector<std::pair<std::string, Schema>> relation_schemas;
};

void CollectAntiSubgraph(const Memo& memo, GroupId gid, AntiJoinRightInfo* out,
                         std::unordered_set<GroupId>* vis) {
  if (!vis->insert(gid).second || gid >= memo.GroupCount()) {
    return;
  }
  const auto& grp = memo.Get(gid);
  const std::string rel =
      grp.relations.size() == 1 ? grp.relations.front() : "";
  for (const auto& e : grp.expressions) {
    if (!rel.empty() && e.operation == LO::kScan && !e.table.empty()) {
      out->relation_tables.emplace(rel, e.table);
    }
    if (e.output_schema.ColumnCount() > 0) {
      out->relation_schemas.emplace_back(rel, e.output_schema);
    }
    for (const GroupId ch : e.children) {
      CollectAntiSubgraph(memo, ch, out, vis);
    }
  }
}

void CollectAntiRelations(const Memo& memo, GroupId gid, AntiJoinRightInfo* out,
                          std::unordered_set<GroupId>* vis) {
  if (!vis->insert(gid).second || gid >= memo.GroupCount()) {
    return;
  }
  for (const auto& e : memo.Get(gid).expressions) {
    if (e.operation == LO::kAntiJoin && e.children.size() == 2) {
      for (const std::string& rel : memo.Get(e.children[1]).relations) {
        out->relations.insert(rel);
      }
      std::unordered_set<GroupId> rv;
      CollectAntiSubgraph(memo, e.children[1], out, &rv);
    } else if (e.operation == LO::kSelection && e.children.size() == 1) {
      CollectAntiRelations(memo, e.children[0], out, vis);
    }
  }
}

bool HasUnresolvedCol(const Expr& e, const Schema& sc, bool ignore_star) {
  return e && rg::any_of(e->TouchedColumns(), [&](const CN& col) {
           return (!ignore_star || col.name != "*") && sc.Offset(col) < 0;
         });
}

std::optional<VT> ResolveAntiColType(const CN& col,
                                     const AntiJoinRightInfo& info,
                                     const Memo& memo, const RC& ctx) {
  std::optional<VT> res;
  const auto try_sc = [&](const Schema& sc, bool bare) {
    const int off =
        res ? -1 : (bare ? ResolveResidualCol(sc, col) : sc.Offset(col));
    if (off >= 0) {
      res = sc.GetColumn(ToSz(off)).Type();
    }
  };
  const auto& mscs = memo.GetTableSchemas();
  const auto try_name = [&](const std::string& name) {
    if (const auto it = mscs.find(name); !res && it != mscs.end()) {
      try_sc(it->second, true);
    }
    if (const auto it = ctx.tables.find(name);
        !res && it != ctx.tables.end() && it->second) {
      try_sc(it->second->GetSchema(), true);
    }
  };
  for (const auto& [rel, sc] : info.relation_schemas) {
    if (!res && (rel == col.schema || rel.empty())) {
      try_sc(sc, !rel.empty());
    }
  }
  try_name(col.schema);
  if (!res && ctx.query != nullptr) {
    const QueryData& q = *ctx.query;
    if (const auto it = q.aliases_.find(col.schema); it != q.aliases_.end()) {
      try_name(it->second);
    }
    if (const auto it = q.lifted_ctes_.recursive.find(col.schema);
        it != q.lifted_ctes_.recursive.end()) {
      try_sc(it->second.output_schema, true);
    }
    if (const auto it = q.derived_plans_.find(col.schema);
        it != q.derived_plans_.end() && it->second) {
      try_sc(it->second->GetSchema(), true);
    }
  }
  if (const auto it = info.relation_tables.find(col.schema);
      !res && it != info.relation_tables.end()) {
    try_name(it->second);
  }
  return res;
}

// Lean proof: lean/TinylambOpt/Optimizer/OuterJoinToAntiJoin.lean
// (outer_to_anti_join_aggressive)
Expr FoldAntiColsToNull(const Expr& e, const Schema& csc,
                        const AntiJoinRightInfo& info, const Memo& memo,
                        const RC& ctx, bool* ok) {
  if (!e || !*ok) {
    return e;
  }
  if (e->Type() == TT::kColumnValue) {
    const CN& col = AsCol(e);
    if (col.name == "*" || csc.Offset(col) >= 0) {
      return e;
    }
    if (col.schema.empty() || !info.relations.contains(col.schema)) {
      *ok = csc.Offset(CN("", col.name)) >= 0;
      return e;
    }
    const auto t = ResolveAntiColType(col, info, memo, ctx);
    if (!t) {
      *ok = false;
      return e;
    }
    const std::string tn = SqlTypeNameForNullCast(*t);
    return tn.empty()
               ? ConstantValueExp(Value())
               : make_shared<CastExpression>(ConstantValueExp(Value()), tn);
  }
  if (e->Type() == TT::kAggregateExp) {
    const auto& agg = e->AsAggregateExpression();
    if (!agg.Child() || agg.NeedsGroupContext() || agg.HasWhereFilter() ||
        !agg.InnerGroupBy().empty()) {
      *ok = !HasUnresolvedCol(e, csc, true);
      return e;
    }
    Expr ch = FoldAntiColsToNull(agg.Child(), csc, info, memo, ctx, ok);
    if (!*ok || ch.get() == agg.Child().get()) {
      return e;
    }
    auto cp = make_shared<AggregateExpression>(agg.GetType(), std::move(ch),
                                               agg.Distinct());
    cp->SetNullHandling(agg.GetNullHandling());
    cp->SetArrayElementSqlType(agg.ArrayElementSqlType());
    cp->SetPartialMode(agg.GetPartialMode());
    return cp;
  }
  if (e->Type() == TT::kWindowFunctionExp || e->Type() == TT::kQueryExp) {
    *ok = !HasUnresolvedCol(e, csc, true);
    return e;
  }
  const Exprs children = ExpressionChildren(e);
  bool changed = false;
  Exprs out;
  out.reserve(children.size());
  for (const Expr& ch : children) {
    Expr f = FoldAntiColsToNull(ch, csc, info, memo, ctx, ok);
    if (!*ok) {
      return e;
    }
    changed = changed || f.get() != ch.get();
    out.push_back(std::move(f));
  }
  return changed ? WithExpressionChildren(e, std::move(out)) : e;
}

bool TryFoldAntiTargets(const Memo& memo, const LE& le, const Schema& csc,
                        const RC& ctx, bool req_anti, Exprs* keys,
                        NEs* targets) {
  AntiJoinRightInfo info;
  std::unordered_set<GroupId> vis;
  if (!le.children.empty()) {
    CollectAntiRelations(memo, le.children[0], &info, &vis);
  }
  if (info.relations.empty()) {
    return !req_anti;
  }
  bool ok = true;
  if (keys != nullptr && !rg::all_of(*keys, [&](Expr& k) {
        k = FoldAntiColsToNull(k, csc, info, memo, ctx, &ok);
        return ok;
      })) {
    return false;
  }
  for (NE& t : *targets) {
    if (t.name.empty() && IsCol(t.expression)) {
      const CN& col = AsCol(t.expression);
      if (csc.Offset(col) < 0 &&
          (req_anti || info.relations.contains(col.schema))) {
        t.name = col.ToString();
      }
    }
    t.expression = FoldAntiColsToNull(t.expression, csc, info, memo, ctx, &ok);
    if (!ok) {
      return false;
    }
  }
  return true;
}

Plan TryNarrowScanForProjection(const Plan& root, const NEs& targets) {
  std::vector<const PlanBase*> wrappers;
  const FullScanPlan* scan = nullptr;
  for (Plan cur = root; cur != nullptr;) {
    if (const auto* p = dynamic_cast<const ProjectionPlan*>(cur.get())) {
      wrappers.push_back(p);
      cur = p->GetSource();
    } else if (const auto* s = dynamic_cast<const SelectionPlan*>(cur.get())) {
      wrappers.push_back(s);
      cur = s->Src();
    } else {
      scan = dynamic_cast<const FullScanPlan*>(cur.get());
      break;
    }
  }
  if (scan == nullptr || !scan->CanNarrowForProjection() ||
      !ScanProjectionEnabled()) {
    return root;
  }
  const Schema& sc = scan->GetSchema();
  std::set<slot_t> needed;
  for (const PlanBase* w : wrappers) {
    if (w->NodeKind() == PlanKind::kProjection) {
      const auto* p = static_cast<const ProjectionPlan*>(w);
      for (const auto& n : p->Columns()) {
        if (ExpressionContainsQuery(n.expression)) {
          return root;
        }
        AddTouchedSlots(n.expression, sc, &needed);
      }
    } else {
      const auto* f = static_cast<const SelectionPlan*>(w);
      if (ExpressionContainsQuery(f->Predicate())) {
        return root;
      }
      AddTouchedSlots(f->Predicate(), sc, &needed);
    }
  }
  for (const auto& t : targets) {
    if (ExpressionContainsQuery(t.expression)) {
      return root;
    }
    AddTouchedSlots(t.expression, sc, &needed);
  }
  for (const auto& pk : scan->PeekCompares()) {
    if (pk.column < sc.ColumnCount()) {
      needed.insert(pk.column);
    }
  }
  if (needed.empty() || needed.size() >= sc.ColumnCount()) {
    return root;
  }
  Plan p = make_shared<FullScanPlan>(
      *scan, std::vector<slot_t>(needed.begin(), needed.end()));
  for (const PlanBase* w : std::ranges::reverse_view(wrappers)) {
    if (w->NodeKind() == PlanKind::kProjection) {
      const auto* pr = static_cast<const ProjectionPlan*>(w);
      p = make_shared<ProjectionPlan>(std::move(p), pr->Columns());
    } else {
      const auto* f = static_cast<const SelectionPlan*>(w);
      p = WrapSel(std::move(p), f->Predicate());
    }
  }
  return p;
}

Plan MaybeCountStarHeapScan(Plan in, const NEs& aggs, const RC& ctx) {
  if (!rg::all_of(aggs, [](const NE& it) {
        if (!it.expression || it.expression->Type() != TT::kAggregateExp) {
          return false;
        }
        const auto& a = it.expression->AsAggregateExpression();
        return a.GetType() == AggregationType::kCount && !a.Distinct() &&
               !a.HasWhereFilter() && !a.NeedsGroupContext() &&
               (!a.Child() ||
                (IsCol(a.Child()) && AsCol(a.Child()).name == "*"));
      })) {
    return in;
  }
  const auto* pr = dynamic_cast<const ProjectionPlan*>(in.get());
  const bool unwrap =
      pr != nullptr && rg::all_of(pr->Columns(), [&](const NE& it) {
        return ColOff(it.expression, pr->GetSource()->GetSchema()) >= 0;
      });
  const Plan sp = unwrap ? pr->GetSource() : in;
  const auto* cov = dynamic_cast<const IndexOnlyScanPlan*>(sp.get());
  if (cov == nullptr || !cov->BeginKey().empty() || !cov->EndKey().empty() ||
      !IsConstTrue(cov->ScanPredicate())) {
    return in;
  }
  const std::string rel = FindTableRelation(ctx, cov->ScanSource());
  const auto si = rel.empty() ? ctx.statistics.end() : ctx.statistics.find(rel);
  if (si == ctx.statistics.end() || !si->second) {
    return in;
  }
  const Table& tbl = *ctx.tables.at(rel);
  const Schema& sc = tbl.GetSchema();
  if (sc.ColumnCount() == 0 || si->second->Columns() < sc.ColumnCount()) {
    return in;
  }
  const size_t n = sc.ColumnCount();
  size_t i = 0;
  while (i < n && sc.GetColumn(i).Type() != VT::kInt64) {
    ++i;
  }
  return make_shared<FullScanPlan>(
      FullScanPlan(tbl, *si->second),
      std::vector<slot_t>{i < n ? ToSlot(i) : slot_t{0}});
}

struct RuleArgs {
  GroupId g;
  const Memo& m;
  const LE& le;
  const BPs& ch;
  const PP& req;
  const RC& ctx;
};

// A FALSE selection may skip its input only if the input cannot raise. Stage 1b
// folds every larger subtree it proves safe, so only plain scans are left.
bool FalseSelectionMaySkipInput(const RuleArgs& a) {
  if (a.ch[0].plan->NodeKind() == PlanKind::kEmpty) {
    return true;
  }
  if (a.le.children.size() != 1 || a.le.children[0] >= a.m.GroupCount()) {
    return false;
  }
  const c::Group& in = a.m.Get(a.m.FindGroup(a.le.children[0]));
  return !in.expressions.empty() &&
         rg::all_of(in.expressions,
                    [](const LE& e) {
                      return e.operation == LO::kScan ||
                             e.operation == LO::kDummyScan;
                    }) &&
         (!in.filter ||
          cascades::rule_detail::SafePlannerExpression(a.m, in.filter));
}

Alts ImplSelection(const RuleArgs& a) {
  if (!a.le.predicate) {
    return {};
  }
  const BP& ch = a.ch[0];
  const Expr& pred = *a.le.predicate;
  if (IsConstFalseOrNull(pred) && FalseSelectionMaySkipInput(a)) {
    return One(make_shared<EmptyPlan>(ch.plan), 0, 0);
  }
  if (ChildAlreadyEnforcesPredicate(ch.plan, pred)) {
    return One(ch.plan, 0, ch.estimated_rows);
  }
  Plan s = WrapSel(ch.plan, pred);
  if (s.get() == ch.plan.get()) {
    return One(ch.plan, 0, ch.estimated_rows);
  }
  const double out = a.ctx.cardinality_override.value_or(
      a.ctx.group_rows.value_or(ToD(s->EmitRowCount())));
  const double per_row = std::max(cost_model::kDefaultWeights.expr_eval_unit,
                                  EstimateExprEvalCost(pred));
  const double cost = ch.estimated_rows * per_row;
  Alt alt = MkAlt(std::move(s), cost, out);
  alt.cost_breakdown = {.total = cost, .cpu = cost};
  return {std::move(alt)};
}
Alts ImplProjection(const RuleArgs& a) {
  const BP& ch = a.ch[0];
  const Schema& csc = ch.plan->GetSchema();
  bool fold = false;
  for (const auto& t : a.le.target_list) {
    if (!t.expression) {
      return {};
    }
    fold = fold || HasUnresolvedCol(t.expression, csc, false);
  }
  NEs targets = a.le.target_list;
  if (fold &&
      !TryFoldAntiTargets(a.m, a.le, csc, a.ctx, true, nullptr, &targets)) {
    return {};
  }
  Plan in = TryNarrowScanForProjection(ch.plan, targets);
  const PlanBase* in_raw = in.get();
  Plan out = RemoveIdentityProjection(std::move(in), targets);
  if (out.get() == in_raw && in_raw != ch.plan.get() &&
      out->NodeKind() == PlanKind::kFullScan) {
    // The projection folded completely into a narrowed FullScanPlan leaf;
    // carry the replaced scan's cost as local_cost (child_cost_override = 0)
    // so EXPLAIN reports cost=C/C rather than cost=0/C while keeping total and
    // startup cost unchanged.
    Alt alt = MkAlt(std::move(out), ch.cost, ch.estimated_rows, 0.0);
    alt.startup_cost = ch.startup_cost;
    alt.has_startup_cost = true;
    alt.cost_breakdown = ch.cost_breakdown;
    return {std::move(alt)};
  }
  double cost = 0.0;
  if (out.get() != in_raw) {
    double expr_sum = 0.0;
    for (const auto& t : targets) {
      expr_sum += EstimateExprEvalCost(t.expression);
    }
    cost = ch.estimated_rows *
           std::max(cost_model::kDefaultWeights.expr_eval_unit, expr_sum);
  }
  Alt alt = MkAlt(std::move(out), cost, ch.estimated_rows);
  alt.cost_breakdown = {.total = cost, .cpu = cost};
  return {std::move(alt)};
}
HashAggJoinFusionInfo ClassifyHashAggJoinFusion(
    const Plan& in, const Exprs& gkeys, const Schema& csc, const Memo* memo,
    GroupId join_gid, double rows, bool require_in_memory_mode) {
  HashAggJoinFusionInfo info;
  if (!in || gkeys.empty()) {
    return info;
  }
  const PlanBase* unwrapped = in.get();
  while (unwrapped != nullptr &&
         unwrapped->NodeKind() == PlanKind::kRelationRename) {
    const auto* rn = static_cast<const RelationRenamePlan*>(unwrapped);
    unwrapped = rn->IsSharedCte() ? nullptr : rn->GetSource().get();
  }
  if (unwrapped == nullptr || unwrapped->NodeKind() != PlanKind::kProduct) {
    return info;
  }
  const auto* pp = static_cast<const ProductPlan*>(unwrapped);
  const JK jk = pp->Kind();
  const bool join_kind_ok = jk == JK::kInner || jk == JK::kLeftOuter ||
                            jk == JK::kRightOuter || jk == JK::kFullOuter;
  if (!join_kind_ok || pp->RightIndex() != nullptr || pp->LeftKeys().empty() ||
      pp->PrefersBatchNestedLoop() ||
      (require_in_memory_mode &&
       (pp->PrefersSemiReduction() ||
        pp->GetHashJoinMode() == HashJoinMode::kHybrid)) ||
      pp->Left() == nullptr || pp->Right() == nullptr) {
    return info;
  }
  const bool bl = pp->BuildLeft();
  const Plan& build_plan = bl ? pp->Left() : pp->Right();
  const Plan& probe_plan = bl ? pp->Right() : pp->Left();
  const Schema& bsc = build_plan->GetSchema();
  const Schema& psc = probe_plan->GetSchema();
  bool has_var_width = false;
  std::vector<slot_t> gkey_bslots;
  gkey_bslots.reserve(gkeys.size());
  for (const Expr& k : gkeys) {
    if (!IsCol(k)) {
      return info;
    }
    const int boff = bsc.Offset(AsCol(k));
    if (boff < 0) {
      return info;
    }
    const Column& cdef = bsc.GetColumn(ToSz(boff));
    const VT vt = cdef.Type();
    if (vt == VT::kArray || vt == VT::kStruct) {
      return info;
    }
    if (CollationOfExpression(k, csc) != CollationOf(cdef.GetCollation())) {
      return info;
    }
    if (vt == VT::kVarChar || vt == VT::kBytes) {
      has_var_width = true;
    }
    gkey_bslots.push_back(ToSlot(boff));
  }
  info.all_build_cols = true;
  info.multi_or_var = gkeys.size() > 1 || has_var_width;
  info.build_rows = ToD(build_plan->EmitRowCount());
  const Cols& bkeys = bl ? pp->LeftKeys() : pp->RightKeys();
  const Cols& pkeys = bl ? pp->RightKeys() : pp->LeftKeys();
  bool fuse_shape = !pp->PrefersSemiReduction() && !pp->ResidualNote() &&
                    !rg::any_of(pp->KeyNullSafe(), std::identity{}) &&
                    !bkeys.empty() && bkeys.size() == pkeys.size() &&
                    gkeys.size() == bkeys.size();
  if (fuse_shape) {
    std::vector<uint8_t> matched(bkeys.size(), 0);
    for (size_t gi = 0; gi < gkey_bslots.size(); ++gi) {
      const slot_t bslot = gkey_bslots[gi];
      size_t ki = 0;
      for (; ki < bkeys.size(); ++ki) {
        if (bsc.Offset(bkeys[ki]) == static_cast<int>(bslot)) {
          break;
        }
      }
      if (ki == bkeys.size() || matched[ki] != 0) {
        fuse_shape = false;
        break;
      }
      const int poff = psc.Offset(pkeys[ki]);
      if (poff < 0 || CollationOf(psc.GetColumn(ToSz(poff)).GetCollation()) !=
                          CollationOf(bsc.GetColumn(bslot).GetCollation())) {
        fuse_shape = false;
        break;
      }
      matched[ki] = 1;
    }
  }
  info.group_join_fuse_shape = fuse_shape;
  if (fuse_shape) {
    GroupId build_gid = c::kInvalidGroup;
    if (memo != nullptr && join_gid < memo->GroupCount()) {
      for (const LE& je : memo->Get(join_gid).expressions) {
        if ((je.operation == LO::kJoin || je.operation == LO::kOuterJoin) &&
            je.children.size() == 2) {
          const GroupId cand_gid = memo->FindGroup(je.children[bl ? 0 : 1]);
          if (cand_gid < memo->GroupCount() &&
              memo->Get(cand_gid).logical_properties.IsUniqueOn([&] {
                StrSet ks;
                for (const CN& bk : bkeys) {
                  ks.insert(bk.ToString());
                  if (const int off = bsc.Offset(bk); off >= 0) {
                    ks.insert(bsc.GetColumn(ToSz(off)).Name().ToString());
                  }
                }
                return ks;
              }())) {
            build_gid = cand_gid;
            break;
          }
        }
      }
    }
    const BP build_bp{.plan = build_plan, .group = build_gid};
    info.group_join_fuse = IsSideUniqueOnKeys(build_bp, bkeys, nullptr, memo);
  }
  if (!info.group_join_fuse && !pp->PrefersSemiReduction() &&
      info.build_rows >= 1.0 && info.build_rows < rows) {
    info.surrogate_dim = true;
  }
  return info;
}

constexpr double kAggL1CacheBytes = 32.0 * 1024.0;
constexpr double kAggL2CacheBytes = 128.0 * 1024.0;
constexpr double kEagerPreAggStageOverhead = 32.0;
// Mirrors `OocHashJoinSpec::SurrogateDimSpec` defaults (`ooc_sinks.hpp`) and
// `MaybeBuildSurrogateDimTable`'s per-entry `key_to_id` map overhead
// (`ooc_hash_join_sink.cpp`) without adding an upward `plan -> executor` edge.
constexpr double kSurrogateDimMaxDistinct = 65536.0;
constexpr size_t kSurrogateDimL2BudgetBytes = size_t{256} << 10;
constexpr double kSurrogateDimMinEntryBytes = 64.0;

// Estimates per-group hash-table entry width (bytes) from deduplicated
// grouping keys and aggregate accumulator states rather than the full child
// input schema, so unused wide columns in `csc` do not inflate cache-miss or
// wave-materialization costs.
double EstimateAggEntryBytes(const Exprs& gkeys, const NEs& targets,
                             const Schema& csc, const RC& ctx) {
  std::vector<Column> cols;
  cols.reserve(gkeys.size() + targets.size());
  SlotSet seen_key_slots;
  size_t synth_idx = 0;
  for (const Expr& k : gkeys) {
    if (IsCol(k)) {
      if (const int off = csc.Offset(AsCol(k)); off >= 0) {
        if (seen_key_slots.insert(ToSlot(off)).second) {
          cols.push_back(csc.GetColumn(ToSz(off)));
        }
        continue;
      }
    }
    cols.emplace_back("$gk_" + std::to_string(synth_idx++), VT::kInt64);
  }
  const auto add_agg = [&](auto&& self, const Expr& e) -> void {
    if (!e) {
      return;
    }
    if (e->Type() == TT::kAggregateExp) {
      const auto& ag = e->AsAggregateExpression();
      const AggregationType at = ag.GetType();
      if (ag.GetPartialMode() != PartialAggMode::kNone ||
          at == AggregationType::kSum || at == AggregationType::kAvg) {
        cols.emplace_back("$agg_" + std::to_string(synth_idx++), VT::kNumeric);
      } else if (at == AggregationType::kCount) {
        cols.emplace_back("$agg_" + std::to_string(synth_idx++), VT::kInt64);
      } else if (at == AggregationType::kArrayAgg) {
        cols.emplace_back("$agg_" + std::to_string(synth_idx++), VT::kArray);
      } else if (at == AggregationType::kStringAgg) {
        cols.emplace_back("$agg_" + std::to_string(synth_idx++), VT::kVarChar);
      } else if (ag.Child() && IsCol(ag.Child())) {
        if (const int off = csc.Offset(AsCol(ag.Child())); off >= 0) {
          cols.push_back(csc.GetColumn(ToSz(off)));
          return;
        }
        cols.emplace_back("$agg_" + std::to_string(synth_idx++), VT::kNumeric);
      } else {
        cols.emplace_back("$agg_" + std::to_string(synth_idx++), VT::kNumeric);
      }
      return;
    }
    for (const Expr& ch : ExpressionChildren(e)) {
      self(self, ch);
    }
  };
  for (const NE& t : targets) {
    if (t.expression && HasAgg(t.expression)) {
      add_agg(add_agg, t.expression);
    }
  }
  const Schema entry_sc(csc.Name(), std::move(cols));
  return std::max<double>(ToD(kAggregateEstimatedRowBytes),
                          ToD(c::EffectiveEstimatedRowBytes(
                              ctx, entry_sc, kAggregateEstimatedRowBytes)));
}

bool AllScalarGroupKeyCols(const Exprs& gkeys, const Schema& csc) {
  if (gkeys.empty() || gkeys.size() > 16) {
    return false;
  }
  for (const Expr& k : gkeys) {
    if (!IsCol(k)) {
      return false;
    }
    const int off = csc.Offset(AsCol(k));
    if (off < 0) {
      return false;
    }
    const VT vt = csc.GetColumn(ToSz(off)).Type();
    if (vt == VT::kArray || vt == VT::kStruct) {
      return false;
    }
  }
  return true;
}

// Counts consecutive in-memory inner equi-join hops along the probe spine that
// `OocGroupAggSink::TryConsumeStarProbeLeaf` can fuse into one stage.
size_t CountStarJoinHops(const Plan& plan) {
  constexpr size_t kMaxHops = 8;  // JitInt64Kernels::kMaxFusedStarSteps.
  size_t hops = 0;
  const PlanBase* cur = plan.get();
  while (cur != nullptr && hops < kMaxHops) {
    if (cur->NodeKind() == PlanKind::kRelationRename) {
      const auto* rn = static_cast<const RelationRenamePlan*>(cur);
      if (rn->IsSharedCte()) {
        break;
      }
      cur = rn->GetSource().get();
      continue;
    }
    if (cur->NodeKind() != PlanKind::kProduct) {
      break;
    }
    const auto* pp = static_cast<const ProductPlan*>(cur);
    if (pp->Kind() != JK::kInner || pp->RightIndex() != nullptr ||
        pp->LeftKeys().empty() || pp->PrefersBatchNestedLoop() ||
        pp->PrefersSemiReduction() ||
        pp->GetHashJoinMode() == HashJoinMode::kHybrid ||
        pp->ResidualNote() != nullptr ||
        rg::any_of(pp->KeyNullSafe(), std::identity{}) ||
        pp->Left() == nullptr || pp->Right() == nullptr) {
      break;
    }
    const bool bl = pp->BuildLeft();
    const Plan& build = bl ? pp->Left() : pp->Right();
    const Plan& probe = bl ? pp->Right() : pp->Left();
    const double brows = ToD(build->EmitRowCount());
    const double prows = ToD(probe->EmitRowCount());
    if (!(brows >= 1.0) || !(brows < prows)) {
      break;
    }
    ++hops;
    cur = probe.get();
  }
  return hops;
}

// Estimates the cross-stage materialization (`L1bWaveBoundaryMaterialize` in
// `executor/high_ir.cpp` when no active dynamic filter feeds the pre-aggregate)
// and L1d->L2 working-set expansion imposed when `EagerAggOverJoin` pushes a
// partial aggregate below a join on `(group_keys ∪ join_keys)`.
double EstimateEagerFinalAggOverhead(const Plan& in, double final_groups,
                                     double group_bytes, const RC& ctx) {
  const PlanBase* cur = in.get();
  while (cur != nullptr) {
    if (cur->NodeKind() == PlanKind::kRelationRename) {
      const auto* rn = static_cast<const RelationRenamePlan*>(cur);
      if (rn->IsSharedCte()) {
        return 0.0;
      }
      cur = rn->GetSource().get();
    } else if (cur->NodeKind() == PlanKind::kProjection) {
      cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
    } else {
      break;
    }
  }
  if (cur == nullptr || cur->NodeKind() != PlanKind::kProduct) {
    return 0.0;
  }
  const auto* pp = static_cast<const ProductPlan*>(cur);
  if ((pp->Kind() != JK::kInner && pp->Kind() != JK::kLeftOuter) ||
      pp->Left() == nullptr || pp->Right() == nullptr) {
    return 0.0;
  }
  const bool effective_df = pp->PrefersDynamicFilter();
  const bool build_left = pp->BuildLeft();
  const double fin_bytes = std::max(1.0, final_groups) * group_bytes;
  const double fin_l1 =
      std::max(0.0, std::log2(std::max(1.0, fin_bytes / kAggL1CacheBytes)));
  std::array<const AggregationPlan*, 2> side_aggs{nullptr, nullptr};
  for (int side = 0; side < 2; ++side) {
    const PlanBase* sp = side == 0 ? pp->Left().get() : pp->Right().get();
    for (size_t depth = 0; sp != nullptr && depth < 16; ++depth) {
      if (sp->NodeKind() == PlanKind::kRelationRename) {
        const auto* rn = static_cast<const RelationRenamePlan*>(sp);
        sp = rn->IsSharedCte() ? nullptr : rn->GetSource().get();
      } else if (sp->NodeKind() == PlanKind::kProjection) {
        sp = static_cast<const ProjectionPlan*>(sp)->GetSource().get();
      } else if (sp->NodeKind() == PlanKind::kSelection) {
        sp = static_cast<const SelectionPlan*>(sp)->Src().get();
      } else {
        break;
      }
    }
    if (sp != nullptr && sp->NodeKind() == PlanKind::kAggregation) {
      side_aggs[ToSz(side)] = static_cast<const AggregationPlan*>(sp);
    }
  }
  // Matches `executor/high_ir.cpp`: L1a handles sealed-vs-sealed flipping
  // without an extra L1b wave materialization when both sides are compact
  // breakers and no dynamic filter is active.
  const bool skip_l1b_for_l1a = pp->AllowBuildSideFlip() && !effective_df &&
                                side_aggs[0] != nullptr &&
                                side_aggs[1] != nullptr;
  double overhead = 0.0;
  for (int side = 0; side < 2; ++side) {
    const AggregationPlan* ap = side_aggs[ToSz(side)];
    if (ap == nullptr || ap->Child() == nullptr) {
      continue;
    }
    const double pre_in = ToD(ap->Child()->EmitRowCount());
    const double pre_groups =
        pre_in > 0.0 ? std::min(pre_in, ToD(ap->EmitRowCount())) : 0.0;
    if (!(pre_groups > 0.0) || !std::isfinite(pre_groups) ||
        !std::isfinite(pre_in)) {
      continue;
    }
    Exprs pre_gkeys;
    pre_gkeys.reserve(ap->GroupKeys().size());
    for (const NE& gk : ap->GroupKeys()) {
      pre_gkeys.push_back(gk.expression);
    }
    const double pre_rb = EstimateAggEntryBytes(pre_gkeys, ap->Aggregates(),
                                                ap->Child()->GetSchema(), ctx);
    const size_t pre_dop = EffectivePlannerDop(ctx, pre_in, pre_in >= 1024.0);
    const double pre_dfac =
        pre_dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(pre_dop, 0.85));
    const bool is_left = (side == 0);
    const bool receives_df = effective_df &&
                             (pp->DynamicFilterBuildsLeft() != is_left) &&
                             (build_left != is_left);
    if (!skip_l1b_for_l1a && !receives_df) {
      const double wscale = cost_model::WidthScale(pre_rb);
      overhead += pre_groups * 2.0 * cost_model::kDefaultWeights.seq_row_scan *
                  wscale * pre_dfac;
    }
    const double pre_l1 = std::max(
        0.0,
        std::log2(std::max(1.0, (pre_groups * pre_rb) / kAggL1CacheBytes)));
    const double extra_l1 = std::clamp(pre_l1 - fin_l1, 0.0, 2.0);
    if (extra_l1 > 0.0) {
      overhead += pre_in * (0.15 * extra_l1) * pre_dfac;
    }
  }
  return (std::isfinite(overhead) && overhead > 0.0) ? overhead : 0.0;
}

// Mirrors `FusedMapPlan::kMaxFusedStarGroups` and `plan.has_numeric` bailout
// in `OocGroupAggSink::TryConsumeStarProbeLeaf` (`ooc_group_agg_sink.cpp`)
// without adding an upward `plan -> executor` edge.
constexpr double kMaxFusedStarGroups = 256.0;

bool SupportsFusedStarGroupAgg(const Exprs& gkeys, const NEs& targets,
                               const Schema& csc) {
  for (const Expr& k : gkeys) {
    if (!IsCol(k)) {
      return false;
    }
    const int off = csc.Offset(AsCol(k));
    if (off < 0 || csc.GetColumn(ToSz(off)).Type() == VT::kNumeric) {
      return false;
    }
  }
  size_t visited = 0;
  constexpr size_t kMaxVisitedNodes = 256;
  std::vector<Expr> stack;
  for (const NE& t : targets) {
    if (!t.expression || !HasAgg(t.expression)) {
      continue;
    }
    stack.clear();
    stack.push_back(t.expression);
    while (!stack.empty()) {
      if (++visited > kMaxVisitedNodes) {
        return false;
      }
      const Expr cur = std::move(stack.back());
      stack.pop_back();
      if (!cur) {
        continue;
      }
      if (cur->Type() == TT::kAggregateExp) {
        const auto& ag = cur->AsAggregateExpression();
        const bool is_count_star =
            ag.GetType() == AggregationType::kCount &&
            (!ag.Child() ||
             (IsCol(ag.Child()) && AsCol(ag.Child()).name == "*"));
        if (is_count_star || !ag.Child()) {
          continue;
        }
        const std::optional<VT> vt =
            TryResolveAggChildValueType(ag.Child(), csc);
        if (!vt.has_value() || *vt == VT::kNumeric) {
          return false;
        }
        stack.push_back(ag.Child());
        continue;
      }
      if (cur->Type() == TT::kColumnValue) {
        const int off = csc.Offset(AsCol(cur));
        if (off < 0 || csc.GetColumn(ToSz(off)).Type() == VT::kNumeric) {
          return false;
        }
        continue;
      }
      if (cur->Type() == TT::kConstantValue &&
          AsConst(cur).type == VT::kNumeric) {
        return false;
      }
      for (const Expr& ch : ExpressionChildren(cur)) {
        if (ch) {
          stack.push_back(ch);
        }
      }
    }
  }
  return true;
}

Alts ImplAggregation(const RuleArgs& a) {
  if (a.req.require_row_position) {
    return {};
  }
  const BP& ch = a.ch[0];
  const Schema& csc = ch.plan->GetSchema();
  Exprs gkeys =
      a.le.grouping_sets.empty() ? a.le.partition_by : a.le.grouping_sets;
  NEs targets = a.le.target_list;
  const auto unres = [&](const Expr& e) {
    return HasUnresolvedCol(e, csc, true);
  };
  const bool fold =
      rg::any_of(gkeys, unres) ||
      rg::any_of(targets, [&](const NE& t) { return unres(t.expression); });
  if (fold &&
      !TryFoldAntiTargets(a.m, a.le, csc, a.ctx, false, &gkeys, &targets)) {
    return {};
  }
  const double rows = ch.estimated_rows;
  if (!rg::any_of(targets, [](const NE& t) { return HasAgg(t.expression); })) {
    if (gkeys.empty() || a.le.predicate ||
        rg::any_of(gkeys, [](const Expr& k) { return !k; }) ||
        rg::any_of(targets, [](const NE& t) { return !t.expression; })) {
      return {};
    }
    StrSet tset;
    for (const NE& t : targets) {
      tset.insert(t.expression->ToString());
    }
    if (ExprTextSet(gkeys) != tset) {
      return {};
    }
    const double d_out = EstimateDistinctRows(ch.plan, gkeys);
    const size_t d_dop = EffectivePlannerDop(a.ctx, rows, rows >= 1024.0);
    const double d_dfac =
        d_dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(d_dop, 0.85));
    const double d_cpu = rows * d_dfac;
    const double d_spill = SpillStreamCost(d_out, MakeAggMem(csc, a.ctx));
    const double d_cost = d_cpu + d_spill;
    Alt dalt = MkAlt(
        make_shared<DistinctPlan>(RemoveIdentityProjection(ch.plan, targets)),
        d_cost, d_out);
    dalt.cost_breakdown = {
        .startup = d_cost, .total = d_cost, .cpu = d_cpu, .spill_io = d_spill};
    return {std::move(dalt)};
  }
  const double orows =
      gkeys.empty() ? 1.0 : EstimateDistinctRows(ch.plan, gkeys);
  AggregatePayload pl;
  for (size_t i = 0; i < gkeys.size(); ++i) {
    const Expr& k = gkeys[i];
    pl.group_keys.emplace_back(
        IsCol(k) ? AsCol(k).name : "group_key_" + std::to_string(i), k);
  }
  pl.aggregates = targets;
  pl.having = (a.le.predicate && *a.le.predicate) ? *a.le.predicate : nullptr;
  pl.estimated_groups = orows;
  pl.memory = MakeAggMem(csc, a.ctx);
  double carg = 0.0;
  bool has_partial_mode = false;
  bool has_noncompact_partial_mode = false;
  bool has_noncompact_agg = (gkeys.size() > 16);
  bool has_distinct_agg = false;
  size_t partial_state_aggs = 0;
  size_t partial_consume_aggs = 0;
  double distinct_state_rows = 0.0;
  const auto check_compact_agg = [&](const AggregateExpression& ag) {
    if (!IsCompactAggregateExpr(ag, gkeys.size(), csc)) {
      has_noncompact_agg = true;
    }
  };
  const auto scan_expr_for_noncompact = [&](auto&& self,
                                            const Expr& e) -> void {
    if (!e || has_noncompact_agg) {
      return;
    }
    if (e->Type() == TT::kAggregateExp) {
      check_compact_agg(e->AsAggregateExpression());
      return;
    }
    for (const Expr& ch : ExpressionChildren(e)) {
      self(self, ch);
    }
  };
  for (const auto& t : targets) {
    scan_expr_for_noncompact(scan_expr_for_noncompact, t.expression);
    if (t.expression && t.expression->Type() == TT::kAggregateExp) {
      const auto& ag = t.expression->AsAggregateExpression();
      const bool is_nonnull_row_count =
          ag.GetType() == AggregationType::kCount && !ag.Distinct() &&
          (!ag.Child() ||
           (IsCol(ag.Child()) && AsCol(ag.Child()).name == "*") ||
           (IsConst(ag.Child()) && !AsConst(ag.Child()).IsNull()));
      carg += (ag.GetType() == AggregationType::kCount && !is_nonnull_row_count)
                  ? rows * 0.1
                  : 0.0;
      if (ag.Distinct()) {
        has_distinct_agg = true;
        if (ag.Child()) {
          Exprs gx = gkeys;
          gx.push_back(ag.Child());
          distinct_state_rows += EstimateDistinctRows(ch.plan, gx);
        }
      }
      if (ag.GetPartialMode() != PartialAggMode::kNone) {
        has_partial_mode = true;
        const PartialAggMode pm = ag.GetPartialMode();
        if (pm == PartialAggMode::kPartial || pm == PartialAggMode::kCombine) {
          ++partial_state_aggs;
        }
        if (pm == PartialAggMode::kCombine || pm == PartialAggMode::kFinal) {
          ++partial_consume_aggs;
        }
        const bool compact_partial_ok =
            IsCompactAggregateExpr(ag, gkeys.size(), csc) &&
            (pm != PartialAggMode::kPartial || ag.Child() != nullptr);
        if (!compact_partial_ok) {
          has_noncompact_partial_mode = true;
        }
      }
    }
  }
  Plan in = (gkeys.empty() && rows >= kParallelScanMinRows &&
             a.req.access_method == c::AccessMethod::kAny)
                ? MaybeCountStarHeapScan(ch.plan, pl.aggregates, a.ctx)
                : ch.plan;
  // Preserve `IndexOnlyScan::TryEnableKeyDeduplication()` (`distinct-keys`)
  // for global `COUNT(DISTINCT key)` directly over a 1-column non-unique
  // covering index scan without residual filter (O(NDV) index skip-scan).
  const auto* ios = dynamic_cast<const IndexOnlyScanPlan*>(in.get());
  const bool index_distinct_keys_eligible =
      gkeys.empty() && targets.size() == 1 && ios != nullptr &&
      ios->GetIndex().sc_.mode_ == IndexMode::kNonUnique &&
      ios->GetIndex().sc_.key_.size() == 1 &&
      ios->GetIndex().sc_.include_.empty() && csc.ColumnCount() == 1 &&
      (!ios->ScanPredicate() || IsConstTrue(ios->ScanPredicate())) &&
      targets[0].expression &&
      targets[0].expression->Type() == TT::kAggregateExp &&
      targets[0].expression->AsAggregateExpression().GetType() ==
          AggregationType::kCount &&
      targets[0].expression->AsAggregateExpression().Distinct() &&
      ColOff(targets[0].expression->AsAggregateExpression().Child(), csc) == 0;
  // Compact PartialAggMode (SUM/AVG kPartial/kCombine/kFinal over <= 16 keys)
  // executes natively on OocGroupAggSink's columnar CompactState + flat kBytes
  // writer + CompactLeafMerger spill path; only non-compact PartialAggMode
  // shapes (e.g. BIGNUMERIC, filtered, >16 keys) and DISTINCT aggregates fall
  // back to row-based AggregateAccumulator.
  const double row_unit = (has_noncompact_partial_mode ||
                           (has_distinct_agg && !index_distinct_keys_eligible))
                              ? 4.0
                              : 1.0;
  const double state_codec = ToD(partial_state_aggs) * orows *
                             (has_noncompact_partial_mode ? 0.5 : 0.05);
  const double partial_decode = has_noncompact_partial_mode
                                    ? 0.0
                                    : (ToD(partial_consume_aggs) * rows * 0.05);
  const size_t agg_dop = EffectivePlannerDop(a.ctx, rows, rows >= 1024.0);
  const double agg_dfac =
      agg_dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(agg_dop, 0.85));
  const GroupId agg_child_gid = ResolveChildGroup(a.m, ch, a.le, 0);
  const bool is_eager_pre_agg =
      a.g < a.m.GroupCount() &&
      a.m.Get(a.m.FindGroup(a.g)).tag.starts_with("eager_pre_agg:");
  const bool is_eager_final_agg = agg_child_gid < a.m.GroupCount() && [&] {
    const std::string& ctag = a.m.Get(a.m.FindGroup(agg_child_gid)).tag;
    return ctag.starts_with("eager_agg_join:") ||
           ctag.starts_with("eager_agg_left_join:") ||
           ctag.starts_with("eager_scale_proj:");
  }();
  const double bounded_groups =
      (!gkeys.empty() && std::isfinite(rows) && rows > 0.0 &&
       std::isfinite(orows) && orows > 0.0)
          ? std::min(rows, orows)
          : 0.0;
  const double group_bytes = EstimateAggEntryBytes(gkeys, targets, csc, a.ctx);
  const double table_bytes = bounded_groups * group_bytes;
  const bool measured_stats = ch.plan->GetStats().IsMeasured();
  double cache_miss_per_row = 0.0;
  double merge_cpu = 0.0;
  if (measured_stats && bounded_groups > 0.0 && std::isfinite(table_bytes)) {
    if (table_bytes > kAggL2CacheBytes) {
      cache_miss_per_row =
          0.18 * std::min(std::log2(table_bytes / kAggL2CacheBytes), 12.0);
    }
    if (agg_dop > 1) {
      const double per_worker_groups =
          std::min(bounded_groups, rows / ToD(agg_dop));
      const double merge_entries = per_worker_groups * ToD(agg_dop - 1);
      const double raw_merge =
          merge_entries * 0.5 * (1.0 + cache_miss_per_row) * agg_dfac;
      if (std::isfinite(raw_merge) && raw_merge > 0.0) {
        merge_cpu = raw_merge;
      }
    }
  }
  const double raw_mem_bw = rows * cache_miss_per_row * agg_dfac;
  const double agg_mem_bw =
      (std::isfinite(raw_mem_bw) && raw_mem_bw > 0.0) ? raw_mem_bw : 0.0;
  double agg_spill =
      SpillStreamCost(std::max(orows, distinct_state_rows), pl.memory);
  double agg_cpu =
      (((rows * row_unit) + state_codec + partial_decode) * agg_dfac) + carg;
  // GroupJoinFuse & SurrogateDim (`executor/pipeline_lowering.cpp`): when
  // HashAggregate sits directly over an in-memory HashJoin and every group key
  // resolves to a non-nested build-side column with matching collation, the
  // executor indexes groups by dense build_row_id (GroupJoinFuse, when group
  // keys equal unique build join keys) or a build-side compact uint32 surrogate
  // dictionary (SurrogateDim). Applies to HashAggregatePlan only; `merge_cpu`
  // is added afterward because `OocGroupAggSink::Combine()` releases surrogate
  // state and decodes fused star keys before merging worker tables.
  bool used_group_join_or_sd = false;
  if (!gkeys.empty() && !has_distinct_agg && !has_noncompact_agg &&
      !has_noncompact_partial_mode) {
    const HashAggJoinFusionInfo fi =
        ClassifyHashAggJoinFusion(in, gkeys, csc, &a.m, agg_child_gid, rows,
                                  /*require_in_memory_mode=*/true);
    bool try_star_fusion = false;
    if (fi.group_join_fuse) {
      used_group_join_or_sd = true;
      agg_cpu *= fi.multi_or_var ? 0.55 : 0.65;
      if (fi.build_rows <= ToD(AggregateGroupCapacity(pl.memory))) {
        agg_spill = 0.0;
      }
    } else if (fi.surrogate_dim) {
      // `TryWireSurrogateDim` still attaches `surrogate_dim_spec` (blocking
      // L12 partition chains in `pipeline_ir.cpp`), so keep
      // `used_group_join_or_sd = true`, while granting the discount only when
      // `MaybeBuildSurrogateDimTable` (`ooc_hash_join_sink.cpp`) can fit its
      // `max_distinct` (65,536) and `l2_budget_bytes` (256 KiB, capped at
      // `op_budget / 4`) limits.
      used_group_join_or_sd = true;
      const size_t sd_op_budget = EffectiveHashJoinMemoryBudgetBytes(a.ctx);
      const size_t sd_budget =
          sd_op_budget > 0
              ? std::min(kSurrogateDimL2BudgetBytes, sd_op_budget / 4)
              : kSurrogateDimL2BudgetBytes;
      const double sd_groups = std::min(bounded_groups, fi.build_rows);
      const double est_sd_bytes = (fi.build_rows * ToD(sizeof(uint32_t))) +
                                  (sd_groups * kSurrogateDimMinEntryBytes);
      const bool sd_fits =
          sd_budget > 0 && std::isfinite(fi.build_rows) &&
          std::isfinite(sd_groups) && sd_groups <= kSurrogateDimMaxDistinct &&
          std::isfinite(est_sd_bytes) && est_sd_bytes <= ToD(sd_budget);
      if (sd_fits) {
        const double sd_factor = fi.multi_or_var ? 0.68 : 0.80;
        const double dict_build = fi.build_rows * 0.35 * agg_dfac;
        const double cand_cpu = (agg_cpu * sd_factor) + dict_build;
        if (cand_cpu < agg_cpu) {
          agg_cpu = cand_cpu;
        }
      } else {
        try_star_fusion = true;
      }
    } else {
      try_star_fusion = true;
    }
    if (try_star_fusion && measured_stats && !is_eager_pre_agg &&
        !is_eager_final_agg && partial_state_aggs == 0 &&
        partial_consume_aggs == 0 && bounded_groups > 0.0 &&
        bounded_groups <= kMaxFusedStarGroups &&
        table_bytes <= kAggL2CacheBytes && AllScalarGroupKeyCols(gkeys, csc) &&
        SupportsFusedStarGroupAgg(gkeys, targets, csc)) {
      if (const size_t star_hops = CountStarJoinHops(in); star_hops >= 2) {
        used_group_join_or_sd = true;
        agg_cpu *= (star_hops == 2 ? 0.85 : 0.78);
      }
    }
  }
  agg_cpu += merge_cpu;
  if (!gkeys.empty() && !used_group_join_or_sd) {
    if (const L12Upstream l12_up = FindL12CoPartitionedUpstream(in, gkeys, csc);
        l12_up.Valid()) {
      ApplyL12CoPartitionDiscount(
          l12_up, a.ctx, std::max(orows, distinct_state_rows),
          pl.memory.memory_budget_bytes, pl.memory.estimated_row_bytes,
          &agg_cpu, &agg_spill);
    }
  }
  if (!gkeys.empty() && !a.ctx.cardinality_override.has_value() &&
      agg_spill == 0.0) {
    const size_t cap = AggregateGroupCapacity(pl.memory);
    if (cap != std::numeric_limits<size_t>::max()) {
      const GroupId cg_id =
          !a.le.children.empty() ? a.le.children[0] : a.ch[0].group;
      std::optional<double> c_lp;
      const double u_in =
          EstimateSideUncertainty(&a.m, cg_id, a.ch[0], &a.ctx, &c_lp);
      if (u_in > 0.0) {
        const double est_g =
            std::max(1.0, std::max(orows, distinct_state_rows));
        const double est_in = std::max(1.0, rows);
        const double scale = c_lp.has_value() ? std::max(1.0, *c_lp / est_in)
                                              : std::pow(2.0, 2.0 * u_in);
        const double worst_groups = est_g * scale;
        if (std::isfinite(worst_groups) && worst_groups > ToD(cap)) {
          const double pen = 0.20 * u_in * agg_cpu;
          if (std::isfinite(pen) && pen > 0.0) {
            agg_cpu += pen;
          }
        }
      }
    }
  }
  if (is_eager_pre_agg && bounded_groups > 0.0) {
    const double pre_cost =
        kEagerPreAggStageOverhead +
        (bounded_groups * cost_model::kDefaultWeights.hash_build_row *
         cost_model::WidthScale(group_bytes) * agg_dfac);
    if (std::isfinite(pre_cost) && pre_cost > 0.0) {
      agg_cpu += pre_cost;
    }
  }
  const double eager_final_cost =
      is_eager_final_agg
          ? EstimateEagerFinalAggOverhead(
                in, gkeys.empty() ? 1.0 : std::max(1.0, bounded_groups),
                group_bytes, a.ctx)
          : 0.0;
  agg_cpu += eager_final_cost;
  const double hcost = agg_cpu + agg_mem_bw + agg_spill;
  auto hash_plan = make_shared<HashAggregatePlan>(in, pl);
  const double emit_rows =
      pl.having != nullptr ? ToD(hash_plan->EmitRowCount()) : orows;
  Alt halt = MkAlt(std::move(hash_plan), hcost, emit_rows);
  halt.cost_breakdown = {.startup = hcost,
                         .total = hcost,
                         .cpu = agg_cpu,
                         .mem_bw = agg_mem_bw,
                         .spill_io = agg_spill};
  Alts alts{std::move(halt)};
  bool stream_dfsa_proven = false;
  if (gkeys.empty() ||
      (ChildDeliversGroupKeyOrder(a.m, agg_child_gid, ch, gkeys,
                                  &stream_dfsa_proven, &a.ctx) &&
       lowering_admission::CanLowerStreamAggTargets(targets, gkeys, csc))) {
    // Only grouped `StreamAggregatePlan` lowers to serial
    // `OocStreamGroupAggSource`; ungrouped global `StreamAggregatePlan` lowers
    // to parallel, spilling `OocGroupAggSink`, so keep scaling its CPU cost by
    // `agg_dfac` and charging `agg_spill`.
    const double stream_dfac = gkeys.empty() ? agg_dfac : 1.0;
    const double stream_spill = gkeys.empty() ? agg_spill : 0.0;
    const double scpu =
        (((rows * 0.8 * row_unit) + state_codec + partial_decode) *
         stream_dfac) +
        carg + eager_final_cost;
    const double scost = scpu + stream_spill;
    Alt salt =
        MkAlt(make_shared<StreamAggregatePlan>(in, pl, stream_dfsa_proven),
              scost, emit_rows);
    salt.cost_breakdown = {.startup = gkeys.empty() ? scost : 0.0,
                           .total = scost,
                           .cpu = scpu,
                           .spill_io = stream_spill};
    alts.push_back(std::move(salt));
  } else if (gkeys.size() >= 2 && gkeys.size() <= 4 &&
             rg::all_of(gkeys, [](const Expr& k) { return IsCol(k); }) &&
             lowering_admission::CanLowerStreamAggTargets(targets, gkeys,
                                                          csc)) {
    // GROUP BY key reordering: if the child delivers a permutation of the
    // grouping keys (e.g. composite index (st, d) for GROUP BY d, st), run
    // StreamAggregate in the child's key order and project back to the
    // original output column order.
    std::vector<size_t> perm(gkeys.size());
    for (size_t pi = 0; pi < perm.size(); ++pi) {
      perm[pi] = pi;
    }
    while (std::next_permutation(perm.begin(), perm.end())) {
      Exprs perm_keys;
      perm_keys.reserve(gkeys.size());
      for (size_t idx_k : perm) {
        perm_keys.push_back(gkeys[idx_k]);
      }
      bool perm_dfsa = false;
      if (ChildDeliversGroupKeyOrder(a.m, agg_child_gid, ch, perm_keys,
                                     &perm_dfsa, &a.ctx)) {
        AggregatePayload perm_pl = pl;
        perm_pl.group_keys.clear();
        perm_pl.group_keys.reserve(perm.size());
        for (size_t idx_k : perm) {
          perm_pl.group_keys.push_back(pl.group_keys[idx_k]);
        }
        auto splan =
            make_shared<StreamAggregatePlan>(in, std::move(perm_pl), perm_dfsa);
        const Schema& ssc = splan->GetSchema();
        // Restore original output schema column order.
        const Schema& orig_sc = alts.front().plan->GetSchema();
        NEs restore;
        restore.reserve(orig_sc.ColumnCount());
        bool map_ok = (ssc.ColumnCount() == orig_sc.ColumnCount());
        // Original key `perm[pi]` sits at stream slot `pi`; aggregates keep
        // their slot. A name reference must resolve to exactly that slot:
        // `Schema::Offset` returns the first match, so a shadowing column
        // (mixed qualifiers, an aggregate alias equal to a key name) would
        // otherwise silently duplicate one column and drop another.
        std::vector<size_t> inv_perm(perm.size(), perm.size());
        for (size_t pi = 0; pi < perm.size(); ++pi) {
          if (perm[pi] < perm.size()) {
            inv_perm[perm[pi]] = pi;
          }
        }
        for (size_t ci = 0; map_ok && ci < orig_sc.ColumnCount(); ++ci) {
          const CN& want = orig_sc.GetColumn(ci).Name();
          const size_t slot = ci < perm.size() ? inv_perm[ci] : ci;
          if (slot >= ssc.ColumnCount() ||
              ssc.Offset(want) != static_cast<int>(slot)) {
            map_ok = false;
            break;
          }
          restore.emplace_back("", ColumnValueExp(want));
        }
        // `OocStreamGroupAggSource` evaluates HAVING against the permuted
        // stream schema `ssc` before `restore` runs. Reject when any HAVING
        // column reference changes binding (or an outer column is captured),
        // and when a subquery in HAVING could rebind a bare reference across
        // a permuted key that shares its bare name with another output column.
        if (map_ok && pl.having != nullptr) {
          for (const CN& hc : pl.having->TouchedColumns()) {
            const int ooff = orig_sc.Offset(hc);
            if (ooff < 0) {
              if (ssc.Offset(hc) >= 0) {
                map_ok = false;
                break;
              }
              continue;
            }
            const size_t expected =
                ToSz(ooff) < perm.size() ? inv_perm[ToSz(ooff)] : ToSz(ooff);
            if (expected >= ssc.ColumnCount() ||
                ssc.Offset(hc) != static_cast<int>(expected)) {
              map_ok = false;
              break;
            }
          }
          if (map_ok && ExpressionContainsQuery(pl.having)) {
            for (size_t ci = 0; map_ok && ci < perm.size(); ++ci) {
              if (perm[ci] == ci) {
                continue;
              }
              const CN& moved = orig_sc.GetColumn(ci).Name();
              for (size_t oi = 0; oi < orig_sc.ColumnCount(); ++oi) {
                if (oi != ci &&
                    IdentifierEquals(orig_sc.GetColumn(oi).Name().name,
                                     moved.name)) {
                  map_ok = false;
                  break;
                }
              }
            }
          }
        }
        if (map_ok) {
          double proj_cost = 0.0;
          for (const auto& t : restore) {
            proj_cost += EstimateExprEvalCost(t.expression);
          }
          proj_cost =
              emit_rows *
              std::max(cost_model::kDefaultWeights.expr_eval_unit, proj_cost);
          Plan wrapped =
              make_shared<ProjectionPlan>(std::move(splan), std::move(restore));
          // Grouped `StreamAggregatePlan` lowers to serial
          // `OocStreamGroupAggSource`, so keep its CPU cost unscaled (1.0, not
          // parallel `agg_dfac`) and add the outer reordering ProjectionPlan.
          const double scost =
              ((rows * 0.8 * row_unit) + state_codec + partial_decode) + carg +
              proj_cost + eager_final_cost;
          Alt salt = MkAlt(std::move(wrapped), scost, emit_rows);
          salt.cost_breakdown = {.startup = 0.0, .total = scost, .cpu = scost};
          alts.push_back(std::move(salt));
        }
        break;
      }
    }
  }
  // Exact one-entry MIN/MAX index endpoint probe(s) inside Cascades (absorbs
  // legacy OptimizeMinMaxIndex side exit). Applies to global MIN(c)/MAX(c)
  // (1..4 independent probes combined via 1x1 ProductPlan for #multimin)
  // over a single-table scan with a matching leading-key or constant-prefix
  // composite index (#cmin) on a NOT NULL signed scalar/temporal/interval col.
  if (gkeys.empty() && !targets.empty() && targets.size() <= 4 &&
      pl.having == nullptr && a.le.children.size() == 1 &&
      rg::all_of(targets, [](const NE& t) {
        if (!t.expression || t.expression->Type() != TT::kAggregateExp) {
          return false;
        }
        const auto& ag = t.expression->AsAggregateExpression();
        return (ag.GetType() == AggregationType::kMin ||
                ag.GetType() == AggregationType::kMax) &&
               !ag.Distinct() && !ag.NeedsGroupContext() &&
               !ag.HasWhereFilter() && !ag.HasInnerGroupBy() &&
               !ag.IgnoreNulls() &&
               ag.GetPartialMode() == PartialAggMode::kNone && ag.Child() &&
               IsCol(ag.Child());
      })) {
    const auto pure_no_rename_cols = [](const NEs& cols) {
      return !cols.empty() && rg::all_of(cols, [](const NE& item) {
        return item.expression && IsCol(item.expression) &&
               (item.name.empty() ||
                IdentifierEquals(item.name, AsCol(item.expression).name));
      });
    };
    GroupId scan_gid = a.m.FindGroup(a.le.children[0]);
    const auto& cg0 = a.m.Get(scan_gid);
    if (cg0.relations.size() == 1 && !cg0.sample_barrier &&
        (!cg0.filter || IsConstTrue(cg0.filter))) {
      for (const LE& ce : cg0.expressions) {
        if (ce.operation == LO::kProjection && ce.children.size() == 1 &&
            pure_no_rename_cols(ce.target_list)) {
          scan_gid = a.m.FindGroup(ce.children[0]);
          break;
        }
      }
    }
    const auto& cg = a.m.Get(scan_gid);
    const bool group_has_plain_scan =
        cg.relations.size() == 1 && !cg.sample_barrier &&
        rg::any_of(cg.expressions, [](const LE& ce) {
          return ce.operation == LO::kScan && !ce.predicate && !ce.demand_guard;
        });
    const bool group_unfiltered_scan =
        group_has_plain_scan && (!cg.filter || IsConstTrue(cg.filter));
    const auto unwrap_rename = [](const PlanBase* p) -> const PlanBase* {
      if (p != nullptr && p->NodeKind() == PlanKind::kRelationRename) {
        const auto* rr = static_cast<const RelationRenamePlan*>(p);
        return rr->IsSharedCte() ? nullptr : rr->GetSource().get();
      }
      return p;
    };
    const PlanBase* raw_in = unwrap_rename(ch.plan.get());
    if (raw_in != nullptr && raw_in->NodeKind() == PlanKind::kProjection) {
      const auto* pr = static_cast<const ProjectionPlan*>(raw_in);
      raw_in = pure_no_rename_cols(pr->Columns())
                   ? unwrap_rename(pr->GetSource().get())
                   : nullptr;
    }
    if (raw_in != nullptr && raw_in->NodeKind() == PlanKind::kSelection &&
        cg.filter && !IsConstTrue(cg.filter)) {
      const auto sp_kids = raw_in->PlanChildren();
      raw_in = sp_kids.size() == 1 ? unwrap_rename(sp_kids[0]) : nullptr;
    }
    bool scan_unfiltered = false;
    bool scan_is_plain_table_scan = false;
    if (raw_in != nullptr) {
      if (raw_in->NodeKind() == PlanKind::kFullScan) {
        const auto* fsp = static_cast<const FullScanPlan*>(raw_in);
        scan_is_plain_table_scan = (fsp->MaxRows() == kNoLimit);
        scan_unfiltered = scan_is_plain_table_scan &&
                          fsp->PeekCompares().empty() &&
                          !fsp->SearchIndex().has_value();
      } else if (raw_in->NodeKind() == PlanKind::kIndexScan) {
        const auto* isp = static_cast<const IndexScanPlan*>(raw_in);
        scan_is_plain_table_scan = true;
        scan_unfiltered =
            isp->BeginKey().empty() && isp->EndKey().empty() &&
            isp->PointRanges().empty() && isp->SkipPrefixCols() == 0 &&
            (!isp->ScanPredicate() || IsConstTrue(isp->ScanPredicate()));
      } else if (raw_in->NodeKind() == PlanKind::kIndexOnlyScan) {
        const auto* iosp = static_cast<const IndexOnlyScanPlan*>(raw_in);
        scan_is_plain_table_scan = true;
        scan_unfiltered =
            iosp->BeginKey().empty() && iosp->EndKey().empty() &&
            iosp->PointRanges().empty() &&
            (!iosp->ScanPredicate() || IsConstTrue(iosp->ScanPredicate()));
      }
    }
    if (group_has_plain_scan && scan_is_plain_table_scan) {
      const std::string& rel = cg.relations.front();
      const auto ti = a.ctx.tables.find(rel);
      const auto si = a.ctx.statistics.find(rel);
      if (ti != a.ctx.tables.end() && ti->second != nullptr &&
          si != a.ctx.statistics.end() && si->second != nullptr &&
          raw_in->ScanSource() == ti->second.get()) {
        const Table& tbl = *ti->second;
        std::unordered_map<slot_t, Value> prefix_eq;
        bool prefix_filter_exact = false;
        if (!group_unfiltered_scan && cg.filter && !IsConstTrue(cg.filter)) {
          prefix_filter_exact = true;
          for (const Expr& conj : SplitConjuncts(cg.filter)) {
            if (!conj || conj->Type() != TT::kBinaryExp ||
                conj->AsBinaryExpression().Op() != BO::kEquals) {
              prefix_filter_exact = false;
              break;
            }
            const auto& b = conj->AsBinaryExpression();
            const Expr* ce = nullptr;
            const Expr* ve = nullptr;
            if (IsCol(b.Left()) && IsConst(b.Right()) &&
                !ContainsParameterSlot(b.Right())) {
              ce = &b.Left();
              ve = &b.Right();
            } else if (IsConst(b.Left()) && IsCol(b.Right()) &&
                       !ContainsParameterSlot(b.Left())) {
              ce = &b.Right();
              ve = &b.Left();
            } else {
              prefix_filter_exact = false;
              break;
            }
            const int pslot = tbl.GetSchema().Offset(CN("", AsCol(*ce).name));
            if (pslot < 0) {
              prefix_filter_exact = false;
              break;
            }
            const Column& pc = tbl.GetSchema().GetColumn(ToSz(pslot));
            const Value& pv = (*ve)->AsConstantValue().GetValue();
            if (pv.IsNull() || pv.type != pc.Type() ||
                pv.IsUnsigned() != pc.IsUnsigned() || pc.IsBool() ||
                pv.IsJson() || pv.Collation() != 0 ||
                CollationOfExpression(*ce, tbl.GetSchema()) !=
                    Collation::kNone ||
                pc.Type() == VT::kDouble) {
              prefix_filter_exact = false;
              break;
            }
            auto [it, inserted] = prefix_eq.emplace(ToSlot(pslot), pv);
            if (!inserted && !(it->second == pv)) {
              prefix_filter_exact = false;
              break;
            }
          }
        }
        auto build_single_mm = [&](const NE& target) -> Plan {
          const auto& mm_agg = target.expression->AsAggregateExpression();
          const bool is_min = mm_agg.GetType() == AggregationType::kMin;
          const bool is_max = mm_agg.GetType() == AggregationType::kMax;
          if (ColOff(mm_agg.Child(), csc) < 0) {
            return nullptr;
          }
          const int slot =
              tbl.GetSchema().Offset(CN("", AsCol(mm_agg.Child()).name));
          const Column* tc =
              slot >= 0 ? &tbl.GetSchema().GetColumn(ToSz(slot)) : nullptr;
          if (tc == nullptr || !tc->IsNotNull() || tc->IsUnsigned() ||
              !(tc->Type() == VT::kDate || tc->Type() == VT::kInt64 ||
                tc->Type() == VT::kTimestamp || tc->Type() == VT::kDatetime ||
                tc->Type() == VT::kTime || tc->Type() == VT::kInterval)) {
            return nullptr;
          }
          for (size_t i = 0; i < tbl.IndexCount(); ++i) {
            const Index& idx = tbl.GetIndex(i);
            if (idx.RetainsDeletedEntries() ||
                idx.sc_.HasCaseInsensitiveKey() || idx.sc_.key_.empty()) {
              continue;
            }
            Vals beg_key;
            Vals end_key;
            bool matched = false;
            if (group_unfiltered_scan && scan_unfiltered &&
                idx.sc_.key_.front() == ToSlot(slot)) {
              matched = true;
            } else if (prefix_filter_exact && !prefix_eq.empty() &&
                       idx.sc_.key_.size() > prefix_eq.size() &&
                       idx.sc_.key_[prefix_eq.size()] == ToSlot(slot)) {
              bool all_prefix_pinned = true;
              beg_key.reserve(prefix_eq.size());
              for (size_t pk = 0; pk < prefix_eq.size(); ++pk) {
                auto pit = prefix_eq.find(idx.sc_.key_[pk]);
                if (pit == prefix_eq.end()) {
                  all_prefix_pinned = false;
                  break;
                }
                beg_key.push_back(pit->second);
              }
              if (all_prefix_pinned) {
                end_key = beg_key;
                matched = true;
              }
            }
            if (matched) {
              Plan scan = make_shared<IndexOnlyScanPlan>(
                  tbl, idx, *si->second, std::move(beg_key), std::move(end_key),
                  is_min, ConstantValueExp(Value(true)), Cols{tc->Name()});
              const int val_off =
                  ColOff(ColumnValueExp(tc->Name()), scan->GetSchema());
              if (val_off < 0) {
                continue;
              }
              NE mm_out(target.name,
                        AggregateExpressionExp(mm_agg.GetType(),
                                               ColumnValueExp(tc->Name()),
                                               /*distinct=*/false));
              auto mm_plan = make_shared<MinMaxIndexPlan>(
                  std::move(scan), std::move(mm_out), ToSz(val_off), is_max);
              if (ch.plan->DependsOnSnapshotProof()) {
                mm_plan->MarkDependsOnSnapshotProof();
              }
              return mm_plan;
            }
          }
          return nullptr;
        };
        std::vector<Plan> mm_plans;
        mm_plans.reserve(targets.size());
        bool all_mm = true;
        for (const NE& target : targets) {
          Plan mp = build_single_mm(target);
          if (!mp) {
            all_mm = false;
            break;
          }
          mm_plans.push_back(std::move(mp));
        }
        if (all_mm && !mm_plans.empty()) {
          Plan combined = std::move(mm_plans[0]);
          for (size_t mi = 1; mi < mm_plans.size(); ++mi) {
            combined = make_shared<ProductPlan>(std::move(combined),
                                                std::move(mm_plans[mi]));
          }
          const double mm_cost =
              ToD(targets.size()) *
              (0.25 + (0.1 * std::log2(std::max(2.0, rows))));
          Alt malt = MkAlt(std::move(combined), mm_cost, 1.0, 0.0);
          malt.cost_breakdown = {
              .startup = mm_cost, .total = mm_cost, .rand_io = mm_cost};
          alts.push_back(std::move(malt));
        }
      }
    }
  }
  // Cost-based two-phase DISTINCT aggregate:
  //   Agg(G, [COUNT/SUM/AVG/MIN/MAX(DISTINCT x)])
  //   -> Agg(G, [COUNT/SUM/AVG/MIN/MAX(x)]) over HashDistinct(Project(G, x)).
  // Preserves SQL NULL semantics (NULL x survives Stage 1 as one group tuple
  // so COUNT(x)=0 and SUM/AVG(x)=NULL on all-NULL groups, and empty input
  // produces 1 global row when G is empty) while enabling parallel OOC
  // HashDistinct + columnar/JIT Stage 2 aggregation.
  if (has_distinct_agg && !index_distinct_keys_eligible && !has_partial_mode &&
      !targets.empty()) {
    bool tp_ok = true;
    bool has_non_count = false;
    std::optional<CN> distinct_col;
    for (const NE& t : targets) {
      if (!t.expression || t.expression->Type() != TT::kAggregateExp) {
        tp_ok = false;
        break;
      }
      const auto& ag = t.expression->AsAggregateExpression();
      const AggregationType at = ag.GetType();
      const bool kind_ok =
          (at == AggregationType::kCount && ag.Distinct()) ||
          ((at == AggregationType::kSum || at == AggregationType::kAvg) &&
           ag.Distinct()) ||
          at == AggregationType::kMin || at == AggregationType::kMax;
      if (!kind_ok || ag.NeedsGroupContext() || ag.HasWhereFilter() ||
          ag.HasInnerGroupBy() ||
          ag.GetPartialMode() != PartialAggMode::kNone ||
          ag.GetNullHandling() != NullHandling::kDefault || !ag.Child() ||
          !IsCol(ag.Child())) {
        tp_ok = false;
        break;
      }
      if (at != AggregationType::kCount) {
        has_non_count = true;
      }
      const CN& xc = AsCol(ag.Child());
      if (!distinct_col.has_value()) {
        distinct_col = xc;
      } else if (!IdentifierEquals(distinct_col->schema, xc.schema) ||
                 !IdentifierEquals(distinct_col->name, xc.name)) {
        tp_ok = false;
        break;
      }
    }
    if (tp_ok && distinct_col.has_value()) {
      const int x_off = ColOff(ColumnValueExp(*distinct_col), csc);
      if (x_off < 0 || !std::cmp_less(x_off, csc.ColumnCount())) {
        tp_ok = false;
      } else {
        const Column& xcol = csc.GetColumn(static_cast<size_t>(x_off));
        const Collation xcoll =
            CollationOfExpression(ColumnValueExp(*distinct_col), csc);
        if ((xcoll != Collation::kNone && xcoll != Collation::kBinary) ||
            (has_non_count && xcol.Type() == ValueType::kDouble)) {
          tp_ok = false;
        }
      }
    }
    if (tp_ok && distinct_col.has_value()) {
      for (const Expr& k : gkeys) {
        if (k == nullptr || HasExplicitCollation(k.get()) ||
            ContainsVolatileCall(k) || (pl.having != nullptr && !IsCol(k))) {
          tp_ok = false;
          break;
        }
        const Collation kcoll =
            ResolveCollation(CollationOfExpression(k, csc),
                             ImplicitSchemaCollation(k.get(), csc));
        if (kcoll != Collation::kNone && kcoll != Collation::kBinary) {
          tp_ok = false;
          break;
        }
      }
    }
    if (tp_ok && distinct_col.has_value()) {
      NEs proj_items;
      proj_items.reserve(gkeys.size() + 1);
      AggregatePayload pl2 = pl;
      pl2.group_keys.clear();
      pl2.group_keys.reserve(gkeys.size());
      std::vector<CN> emitted_cols;
      emitted_cols.reserve(gkeys.size() + 1);
      const auto same_col = [](const CN& a_col, const CN& b_col) {
        return IdentifierEquals(a_col.schema, b_col.schema) &&
               IdentifierEquals(a_col.name, b_col.name);
      };
      std::vector<size_t> gk_slots;
      gk_slots.reserve(gkeys.size());
      for (size_t i = 0; i < gkeys.size(); ++i) {
        const Expr& k = gkeys[i];
        if (IsCol(k)) {
          const CN& gc = AsCol(k);
          size_t slot = proj_items.size();
          for (size_t j = 0; j < emitted_cols.size(); ++j) {
            if (same_col(emitted_cols[j], gc)) {
              slot = j;
              break;
            }
          }
          if (slot == proj_items.size()) {
            proj_items.emplace_back("", ColumnValueExp(gc));
            emitted_cols.push_back(gc);
          }
          gk_slots.push_back(slot);
          pl2.group_keys.emplace_back(gc.name, ColumnValueExp(gc));
        } else {
          const std::string kname = "group_key_" + std::to_string(i);
          gk_slots.push_back(proj_items.size());
          proj_items.emplace_back(kname, k);
          emitted_cols.emplace_back("", kname);
          pl2.group_keys.emplace_back(kname, ColumnValueExp(CN("", kname)));
        }
      }
      const CN& xc = *distinct_col;
      size_t x_slot = proj_items.size();
      for (size_t j = 0; j < emitted_cols.size(); ++j) {
        if (same_col(emitted_cols[j], xc)) {
          x_slot = j;
          break;
        }
      }
      const bool x_already_in_proj = x_slot < proj_items.size();
      if (!x_already_in_proj) {
        proj_items.emplace_back("", ColumnValueExp(xc));
      }
      Plan s1_proj = RemoveIdentityProjection(in, proj_items);
      const Schema& s1_sc = s1_proj->GetSchema();
      bool schema_ok = s1_sc.ColumnCount() == proj_items.size() &&
                       s1_sc.Offset(xc) == static_cast<int>(x_slot);
      for (size_t i = 0; schema_ok && i < pl2.group_keys.size(); ++i) {
        const NE& gk = pl2.group_keys[i];
        if (!IsCol(gk.expression) || s1_sc.Offset(AsCol(gk.expression)) !=
                                         static_cast<int>(gk_slots[i])) {
          schema_ok = false;
        }
      }
      if (schema_ok) {
        Plan s1_dist = make_shared<DistinctPlan>(std::move(s1_proj));
        pl2.aggregates.clear();
        pl2.aggregates.reserve(targets.size());
        size_t s2_count_aggs = 0;
        for (const NE& t : targets) {
          const auto& ag = t.expression->AsAggregateExpression();
          if (ag.GetType() == AggregationType::kCount) {
            ++s2_count_aggs;
          }
          pl2.aggregates.emplace_back(
              t.name, AggregateExpressionExp(ag.GetType(), ColumnValueExp(xc),
                                             /*distinct=*/false));
        }
        pl2.memory = MakeAggMem(s1_dist->GetSchema(), a.ctx);
        Exprs gx_keys = gkeys;
        if (!x_already_in_proj) {
          gx_keys.push_back(ColumnValueExp(xc));
        }
        const double raw_d = EstimateDistinctRows(ch.plan, gx_keys);
        const double d_rows =
            (std::isfinite(rows) && rows > 0.0 && std::isfinite(raw_d))
                ? std::clamp(raw_d, std::min(1.0, rows), rows)
                : 0.0;
        const auto s1_mem = MakeAggMem(s1_dist->GetSchema(), a.ctx);
        const double s1_spill = SpillStreamCost(d_rows, s1_mem);
        // Charge a fixed stage-startup cost for inserting a second blocking OOC
        // HashDistinct pipeline stage so tiny inputs stay single-phase.
        constexpr double kTwoPhaseDistinctStageOverhead = 32.0;
        const double s1_cpu =
            kTwoPhaseDistinctStageOverhead + (rows * agg_dfac);
        const size_t s2_dop =
            EffectivePlannerDop(a.ctx, d_rows, d_rows >= 1024.0);
        const double s2_dfac =
            s2_dop <= 1 ? 1.0
                        : (1.0 / cost_model::ParallelSpeedup(s2_dop, 0.85));
        const double s2_carg = ToD(s2_count_aggs) * d_rows * 0.1;
        if (gkeys.empty()) {
          const double s2_cpu = (d_rows * 0.8 * s2_dfac) + s2_carg;
          const double tp_cpu = s1_cpu + s2_cpu;
          const double tp_cost = tp_cpu + s1_spill;
          Alt tp_alt =
              MkAlt(make_shared<StreamAggregatePlan>(std::move(s1_dist), pl2),
                    tp_cost, emit_rows);
          tp_alt.cost_breakdown = {.startup = s1_cpu + s1_spill,
                                   .total = tp_cost,
                                   .cpu = tp_cpu,
                                   .spill_io = s1_spill};
          alts.push_back(std::move(tp_alt));
        } else {
          const double s2_spill = SpillStreamCost(orows, pl2.memory);
          const double s2_cpu = (d_rows * s2_dfac) + s2_carg;
          const double tp_cpu = s1_cpu + s2_cpu;
          const double tp_spill = s1_spill + s2_spill;
          const double tp_cost = tp_cpu + tp_spill;
          Alt tp_alt =
              MkAlt(make_shared<HashAggregatePlan>(std::move(s1_dist), pl2),
                    tp_cost, emit_rows);
          tp_alt.cost_breakdown = {.startup = tp_cost,
                                   .total = tp_cost,
                                   .cpu = tp_cpu,
                                   .spill_io = tp_spill};
          alts.push_back(std::move(tp_alt));
        }
      }
    }
  }
  return alts;
}
// Discounts a streaming child's run cost via PlanCost::ScoreForLimit when a
// LimitPlan stops pulling after `read_rows` of `ch.estimated_rows`. Blocking
// children (startup == total) and already-capped scans stay undiscounted;
// measured clustered orders are excluded so they never win an early-stop
// discount over an index scan.
std::optional<double> LimitChildCostOverride(const BP& ch, double read_rows) {
  if (!std::isfinite(ch.cost) || !std::isfinite(ch.startup_cost) ||
      !std::isfinite(ch.estimated_rows) || !std::isfinite(read_rows) ||
      ch.estimated_rows <= 0.0 || read_rows >= ch.estimated_rows ||
      (ch.plan && ch.plan->OrderIsMeasured())) {
    return std::nullopt;
  }
  const double frac = std::clamp(read_rows / ch.estimated_rows, 0.0, 1.0);
  return cost_model::PlanCost{.startup = ch.startup_cost, .total = ch.cost}
      .ScoreForLimit(frac);
}

Alts ImplTopN(const RuleArgs& a) {
  const GroupId child_gid = !a.ch.empty()
                                ? ResolveChildGroup(a.m, a.ch[0], a.le, 0)
                                : c::kInvalidGroup;
  const auto prep =
      (a.le.limit_count.has_value() && *a.le.limit_count != 0)
          ? PrepareSortShape(a.m, child_gid, a.le, a.req, a.ch, &a.ctx)
          : std::nullopt;
  if (!prep) {
    return {};
  }
  const double out =
      LimitOutputRows(prep->rows, a.le.limit_count, a.le.limit_offset);
  const auto mk_lim = [&](Plan p, double cost,
                          std::optional<double> cc = std::nullopt,
                          cost_model::PlanCost bd = {}) {
    Alt alt = MkAlt(
        make_shared<LimitPlan>(std::move(p), a.le.limit_count,
                               a.le.limit_offset, a.le.prior_limit_offset),
        cost, out, cc);
    if (bd.total == 0.0 && cost > 0.0) {
      bd = {.total = cost, .cpu = cost};
    }
    alt.cost_breakdown = bd;
    return Alts{std::move(alt)};
  };
  if (!a.le.with_ties && prep->elided) {
    const double read =
        LimitReadRows(prep->rows, a.le.limit_count, a.le.limit_offset);
    return mk_lim(prep->child, 0.0, LimitChildCostOverride(a.ch[0], read));
  }
  Plan sorted;
  double groups = 1.0;
  if (!a.le.with_ties && prep->keys.size() >= 2 &&
      TryBuildIncrementalSort(a.m, child_gid, prep->child, prep->keys, &sorted,
                              &groups, &a.ctx)) {
    const double g = std::max(1.0, groups);
    const double gr = std::max(1.0, prep->rows / g);
    const double read = std::min(
        prep->rows, ToD(*a.le.limit_count) + ToD(a.le.limit_offset) + gr);
    const Schema& isc = prep->child->GetSchema();
    const SortMemoryPolicy im = MakeSortMem(isc, a.ctx);
    const double wscale = RowWidthScale(a.ctx, isc, kSortEstimatedRowBytes);
    const double inc_cpu = read * std::log2(std::max(2.0, gr)) *
                           cost_model::kDefaultWeights.sort_compare * wscale;
    const double inc_mem = read * cost_model::kDefaultWeights.seq_row_scan *
                           wscale * (0.5 + (0.5 / g));
    const double groups_read = std::max(1.0, read / gr);
    const double inc_spill = groups_read * SpillStreamCost(gr, im);
    const double inc_total = inc_cpu + inc_mem + inc_spill;
    const std::optional<double> cc_override =
        LimitChildCostOverride(a.ch[0], read);
    const double child_eff = cc_override.value_or(a.ch[0].cost);
    const double ch_startup = std::min(a.ch[0].startup_cost, child_eff);
    const double ch_run = std::max(0.0, a.ch[0].cost - a.ch[0].startup_cost);
    const double first_group_sort = inc_total / groups_read;
    const double inc_startup =
        std::clamp(ch_startup + (ch_run / g) + first_group_sort, 0.0,
                   child_eff + inc_total);
    Alt alt = MkAlt(
        make_shared<LimitPlan>(std::move(sorted), a.le.limit_count,
                               a.le.limit_offset, a.le.prior_limit_offset),
        inc_total, out, cc_override);
    alt.startup_cost = inc_startup;
    alt.has_startup_cost = true;
    alt.cost_breakdown = cost_model::PlanCost{.startup = first_group_sort,
                                              .total = inc_total,
                                              .cpu = inc_cpu,
                                              .mem_bw = inc_mem,
                                              .spill_io = inc_spill};
    return Alts{std::move(alt)};
  }
  return MakeTopNAlt(prep->child, prep->keys, a.le, prep->rows, a.ctx);
}
Alts ImplSkipScanDistinct(const RuleArgs& a) {
  const auto* proj = dynamic_cast<const ProjectionPlan*>(a.ch[0].plan.get());
  const Plan sp = proj != nullptr ? proj->GetSource() : a.ch[0].plan;
  const auto* ios = dynamic_cast<const IndexOnlyScanPlan*>(sp.get());
  if (a.req.require_row_position || ios == nullptr) {
    return {};
  }
  const Index& idx = ios->GetIndex();
  const Schema& sc = ios->GetSchema();
  if (idx.RetainsDeletedEntries() || idx.sc_.HasCaseInsensitiveKey() ||
      idx.sc_.key_.size() != 1 || !ios->BeginKey().empty() ||
      !ios->EndKey().empty() || sc.ColumnCount() != 1 ||
      (ios->ScanPredicate() && !IsConstTrue(ios->ScanPredicate())) ||
      (proj != nullptr && (proj->Columns().size() != 1 ||
                           ColOff(proj->Columns()[0].expression, sc) != 0))) {
    return {};
  }
  const CN dcol = sc.GetColumn(0).Name();
  const Table* tbl = ios->ScanSource();
  const int off = tbl->GetSchema().Offset(dcol);
  if (off < 0 || idx.sc_.key_.front() != ToSlot(off)) {
    return {};
  }
  const std::string name = (proj != nullptr && !proj->Columns()[0].name.empty())
                               ? proj->Columns()[0].name
                               : dcol.name;
  NEs items{NE(name, ColumnValueExp(dcol))};
  const TS& ist = ios->GetStats();
  const double total_rows =
      (!ist.IsMeasured() && ist.Rows() == 0)
          ? ToD(plan_detail::EstimateUnmeasuredTableRows(*tbl))
          : ToD(ist.LiveRows());
  double rows = ist.EstimateDistinctRows({0});
  rows = (!std::isfinite(rows) || rows < 0.0) ? 0.0 : rows;
  rows = ist.Rows() == 0 ? total_rows : std::min(rows, total_rows);
  const TS* bloat_st = &ist;
  if (bloat_st->Indexes() == nullptr) {
    if (const auto it =
            a.ctx.statistics.find(std::string(tbl->GetSchema().Name()));
        it != a.ctx.statistics.end() && it->second != nullptr) {
      bloat_st = it->second.get();
    } else if (a.g < a.m.GroupCount()) {
      const auto& rels = a.m.Get(a.g).relations;
      if (rels.size() == 1) {
        if (const auto rit = a.ctx.statistics.find(rels.front());
            rit != a.ctx.statistics.end() && rit->second != nullptr) {
          bloat_st = rit->second.get();
        }
      }
    }
  }
  const double bloat = IndexBloatFactor(*bloat_st, idx);
  const double cost =
      rows <= 0.0
          ? 0.0
          : rows *
                (1.0 +
                 std::log2(std::max(2.0, total_rows / std::max(1.0, rows)))) *
                bloat;
  // SkipScanDistinct replaces the child IndexOnlyScan rather than reading its
  // full output, so override the child cost to 0.0.
  Alt alt =
      MkAlt(make_shared<SkipScanDistinctPlan>(
                *tbl, idx, ios->GetStats(), ios->IsAscending(),
                std::move(items), proj != nullptr ? proj->GetSchema() : sc),
            cost, rows, 0.0);
  alt.cost_breakdown = {.total = cost, .rand_io = cost};
  return {std::move(alt)};
}
Alts ImplSetOp(SetOperationKind op, const RuleArgs& a) {
  if (a.ch.size() < 2 || a.req.require_row_position) {
    return {};
  }
  std::vector<Plan> base_plans;
  base_plans.reserve(a.ch.size());
  for (const BP& ch : a.ch) {
    if (!ch.plan) {
      return {};
    }
    base_plans.push_back(ch.plan);
  }
  const auto is_or_union_branch = [&](size_t bi) {
    const GroupId cg = ResolveChildGroup(a.m, a.ch[bi], a.le, bi);
    return cg < a.m.GroupCount() &&
           a.m.Get(cg).tag.starts_with("or_union_branch:");
  };
  const bool all_or_union_branches =
      op == SetOperationKind::kUnionAll &&
      rg::all_of(std::views::iota(size_t{0}, a.ch.size()), is_or_union_branch);
  if (all_or_union_branches) {
    const Schema& ref_sc = base_plans.front()->GetSchema();
    const auto same_col_sig = [](const Column& lhs, const Column& rhs) {
      return IdentifierEquals(lhs.Name().name, rhs.Name().name) &&
             lhs.Type() == rhs.Type() && lhs.IsUnsigned() == rhs.IsUnsigned() &&
             lhs.GetCollation() == rhs.GetCollation();
    };
    bool already_aligned = true;
    for (size_t bi = 1; bi < base_plans.size() && already_aligned; ++bi) {
      const Schema& csc = base_plans[bi]->GetSchema();
      if (csc.ColumnCount() != ref_sc.ColumnCount()) {
        already_aligned = false;
        break;
      }
      for (size_t c = 0; c < ref_sc.ColumnCount(); ++c) {
        if (!same_col_sig(ref_sc.GetColumn(c), csc.GetColumn(c))) {
          already_aligned = false;
          break;
        }
      }
    }
    if (!already_aligned) {
      const auto find_unique_slot =
          [&](const Schema& csc, const Column& target,
              bool* ambiguous) -> std::optional<size_t> {
        std::optional<size_t> match;
        for (size_t s = 0; s < csc.ColumnCount(); ++s) {
          if (!IdentifierEquals(csc.GetColumn(s).Name().name,
                                target.Name().name)) {
            continue;
          }
          if (match.has_value()) {
            *ambiguous = true;
            return std::nullopt;
          }
          if (!same_col_sig(csc.GetColumn(s), target)) {
            return std::nullopt;
          }
          match = s;
        }
        return match;
      };
      std::vector<std::vector<size_t>> branch_slots(base_plans.size());
      for (size_t r = 0; r < ref_sc.ColumnCount(); ++r) {
        const Column& rc = ref_sc.GetColumn(r);
        bool ref_dup = false;
        for (size_t j = 0; j < ref_sc.ColumnCount(); ++j) {
          if (j != r && IdentifierEquals(ref_sc.GetColumn(j).Name().name,
                                         rc.Name().name)) {
            ref_dup = true;
            break;
          }
        }
        if (ref_dup) {
          return {};
        }
        std::vector<size_t> per_branch(base_plans.size(), 0);
        per_branch[0] = r;
        bool in_all = true;
        for (size_t bi = 1; bi < base_plans.size(); ++bi) {
          bool amb = false;
          const auto slot =
              find_unique_slot(base_plans[bi]->GetSchema(), rc, &amb);
          if (amb) {
            return {};
          }
          if (!slot.has_value()) {
            in_all = false;
            break;
          }
          per_branch[bi] = *slot;
        }
        if (in_all) {
          for (size_t bi = 0; bi < base_plans.size(); ++bi) {
            branch_slots[bi].push_back(per_branch[bi]);
          }
        }
      }
      if (branch_slots[0].empty()) {
        return {};
      }
      for (size_t bi = 0; bi < base_plans.size(); ++bi) {
        const Schema& csc = base_plans[bi]->GetSchema();
        const auto& slots = branch_slots[bi];
        bool identity = csc.ColumnCount() == slots.size();
        for (size_t k = 0; k < slots.size() && identity; ++k) {
          if (slots[k] != k) {
            identity = false;
          }
        }
        if (!identity) {
          NEs proj;
          proj.reserve(slots.size());
          for (size_t s : slots) {
            proj.emplace_back("", ColumnValueExp(csc.GetColumn(s).Name()));
          }
          base_plans[bi] = make_shared<ProjectionPlan>(
              std::move(base_plans[bi]), std::move(proj));
        }
      }
    }
  }
  const Schema& first_sc = base_plans.front()->GetSchema();
  if (first_sc.ColumnCount() == 0) {
    return {};
  }
  for (size_t bi = 1; bi < base_plans.size(); ++bi) {
    if (base_plans[bi]->GetSchema().ColumnCount() != first_sc.ColumnCount()) {
      return {};
    }
  }
  std::vector<SortKey> okeys;
  Exprs oexprs;
  Bools asc;
  if (op == SetOperationKind::kUnionAll && !a.req.ordering.empty()) {
    oexprs = ToColumnExprs(a.req.ordering);
    asc.assign(a.req.ordering.size(), true);
    if (a.req.sort_ascending.size() == asc.size()) {
      asc = a.req.sort_ascending;
    } else if (const auto* q = a.ctx.query;
               q != nullptr && q->order_ascending_.size() == asc.size() &&
               q->order_expressions_.size() == oexprs.size() &&
               rg::all_of(std::views::iota(size_t{0}, oexprs.size()),
                          [&](size_t i) {
                            return q->order_expressions_[i] &&
                                   q->order_expressions_[i]->ToString() ==
                                       oexprs[i]->ToString();
                          })) {
      asc = q->order_ascending_;
    }
    const auto& nf = a.req.sort_nulls_first;
    for (size_t i = 0; i < oexprs.size(); ++i) {
      const Collation key_coll =
          i < a.req.sort_collations.size()
              ? CollationFromName(a.req.sort_collations[i])
              : CollationFromName(a.req.collation);
      okeys.push_back(
          {oexprs[i], asc[i], i < nf.size() ? nf[i] : std::nullopt, key_coll});
    }
  }
  std::vector<int> key_slots;
  bool can_merge = !oexprs.empty();
  if (can_merge) {
    key_slots.reserve(a.req.ordering.size());
    for (const CN& cn : a.req.ordering) {
      const int off = first_sc.Offset(cn);
      if (off < 0) {
        can_merge = false;
        break;
      }
      key_slots.push_back(off);
    }
  }
  std::vector<Plan> plans;
  std::vector<Plan> raw_plans;
  double in_rows = 0;
  double merge_sort_cost = 0.0;
  cost_model::PlanCost merge_sort_bd{};
  double merge_startup = 0.0;
  double children_total = 0.0;
  bool any_child_sorted = false;
  for (size_t bi = 0; bi < a.ch.size(); ++bi) {
    const BP& ch = a.ch[bi];
    Plan p = base_plans[bi];
    raw_plans.push_back(p);
    if (can_merge) {
      const Schema& csc = p->GetSchema();
      Exprs cexprs = oexprs;
      Exprs qexprs = oexprs;
      bool has_qexprs = true;
      std::vector<SortKey> ckeys = okeys;
      for (size_t i = 0; i < key_slots.size(); ++i) {
        const int slot = key_slots[i];
        if (static_cast<size_t>(slot) >= csc.ColumnCount()) {
          can_merge = false;
          break;
        }
        const CN& ccol = csc.GetColumn(static_cast<size_t>(slot)).Name();
        const bool ccol_matches_slot = csc.Offset(ccol) == slot;
        if (ccol_matches_slot) {
          qexprs[i] = ColumnValueExp(ccol);
        } else {
          has_qexprs = false;
        }
        if (csc.Offset(a.req.ordering[i]) != slot) {
          if (!ccol_matches_slot) {
            can_merge = false;
            break;
          }
          cexprs[i] = qexprs[i];
          ckeys[i].expression = cexprs[i];
        }
      }
      // Match either the requested (possibly unqualified) key or the branch
      // schema's exact slot column name (e.g. TopN pushed by
      // topn_push_through_union_all carries qualified branch column names).
      std::vector<Collation> ccolls;
      if (can_merge) {
        ccolls.reserve(ckeys.size());
        for (const SortKey& k : ckeys) {
          ccolls.push_back(k.collation);
        }
      }
      const GroupId cg = ResolveChildGroup(a.m, ch, a.le, bi);
      const bool child_ordered =
          can_merge &&
          (OrderSatisfiedWithDfsa(&a.m, cg, p, cexprs, asc,
                                  a.req.sort_nulls_first, &ccolls, nullptr,
                                  &a.ctx) ||
           (has_qexprs && OrderSatisfiedWithDfsa(&a.m, cg, p, qexprs, asc,
                                                 a.req.sort_nulls_first,
                                                 &ccolls, nullptr, &a.ctx)));
      if (can_merge && !child_ordered) {
        const SortMemoryPolicy sm = MakeSortMem(p->GetSchema(), a.ctx);
        const cost_model::PlanCost bsc =
            SortPlanCost(ch.estimated_rows, p->GetSchema(), a.ctx, sm);
        const double bsort = std::max(kSortStartupCost, bsc.total);
        p = MakeSortPlan(std::move(p), std::move(ckeys), ch.estimated_rows, sm);
        merge_sort_cost += bsort;
        merge_sort_bd += bsc;
        if (bsort > bsc.total && std::isfinite(bsc.total)) {
          merge_sort_bd.cpu += bsort - bsc.total;
        }
        merge_startup += ch.cost + bsort;
        any_child_sorted = true;
      } else if (can_merge) {
        merge_startup += ch.startup_cost;
      }
    }
    children_total += ch.cost;
    plans.push_back(std::move(p));
    in_rows += ch.estimated_rows;
  }
  using SO = SetOperationKind;
  std::vector<SetOperationPlan::BranchCardInput> card_inputs;
  card_inputs.reserve(a.ch.size());
  for (size_t bi = 0; bi < a.ch.size(); ++bi) {
    const BP& ch = a.ch[bi];
    const Plan& bp = base_plans[bi];
    card_inputs.push_back(SetOperationPlan::BranchCardInput{
        .rows = RowEstimate(ch.estimated_rows),
        .stats = bp ? &bp->GetStats() : nullptr,
        .schema = bp ? &bp->GetSchema() : nullptr});
  }
  // Matches `SetCountSlots` and `CanDelegateSetOpToGroupAgg` in
  // `executor/detail/pipeline/ooc_setop_incsort_sink.cpp`.
  auto set_count_slots = [](SO kind, size_t sources) noexcept -> size_t {
    if (kind == SO::kUnion) {
      return std::min(sources, size_t{1});
    }
    if (kind == SO::kExcept) {
      return std::min(sources, size_t{2});
    }
    return sources;
  };
  auto can_delegate_to_group_agg = [&]() -> bool {
    if (op == SO::kUnionAll || base_plans.empty()) {
      return false;
    }
    const size_t width = first_sc.ColumnCount();
    const size_t slots = set_count_slots(op, base_plans.size());
    if (width == 0 || slots == 0 || slots > 32U) {
      return false;
    }
    for (size_t c = 0; c < width; ++c) {
      const Column& fc = first_sc.GetColumn(c);
      const VT vt = fc.Type();
      if (fc.GetCollation() != 0 || fc.IsVector()) {
        return false;
      }
      if (vt != VT::kInt64 && vt != VT::kDate && vt != VT::kTime &&
          vt != VT::kDouble && vt != VT::kVarChar && vt != VT::kBytes &&
          vt != VT::kTimestamp && vt != VT::kDatetime && vt != VT::kInterval &&
          vt != VT::kNumeric) {
        return false;
      }
      for (size_t bi = 1; bi < base_plans.size(); ++bi) {
        const Column& cc = base_plans[bi]->GetSchema().GetColumn(c);
        if (cc.Type() != vt || cc.GetCollation() != 0 || cc.IsVector() ||
            cc.IsUnsigned() != fc.IsUnsigned() || cc.IsBool() != fc.IsBool()) {
          return false;
        }
        if (vt == VT::kNumeric) {
          if (cc.NumericPrecision() != fc.NumericPrecision() ||
              cc.NumericScale() != fc.NumericScale()) {
            return false;
          }
          if (cc.GetDeclaredNumericKind() != fc.GetDeclaredNumericKind() &&
              (fc.NumericPrecision() != 0 || fc.HasNumericScale())) {
            return false;
          }
        }
      }
    }
    return true;
  };
  double op_cpu = in_rows;
  double op_spill = 0.0;
  std::optional<double> union_distinct_rows;
  if (op != SO::kUnionAll) {
    c::MemoryBudget hmem =
        c::EffectiveMemoryBudget(a.ctx, first_sc,
                                 c::DefaultPlannerOperatorMemoryBudgetBytes(
                                     a.ctx.concurrent_blocking_ops),
                                 64);
    if (can_delegate_to_group_agg()) {
      union_distinct_rows =
          ToD(SetOperationPlan::EstimateOutputRows(SO::kUnion, card_inputs));
      // `OocSetOpCoordinator` inserts all branches' tuples into a single
      // `OocGroupAggSink` (`Init(ctx, 1)`), so resident groups scale with the
      // union of distinct keys across all branches rather than output rows.
      const double unique_rows = std::clamp(*union_distinct_rows, 0.0, in_rows);
      const size_t agg_slots =
          op == SO::kUnion ? 0U : set_count_slots(op, base_plans.size());
      if (first_sc.ColumnCount() <= 16U) {
        const size_t base_rb =
            static_cast<size_t>(std::max(1.0, std::floor(hmem.row_size_bytes)));
        hmem.row_size_bytes =
            ToD(ComputeDistinctR17RowBytes(first_sc, a.ctx, base_rb) +
                (agg_slots * sizeof(int64_t)));
        op_cpu = in_rows * (agg_slots == 0U ? 0.85 : 0.90);
      }
      op_spill = SpillStreamCost(unique_rows, hmem);
    } else {
      op_spill = SpillStreamCost(in_rows, hmem);
    }
  }
  const double op_cost = op_cpu + op_spill;
  const double out_rows =
      op == SO::kUnionAll
          ? in_rows
          : (op == SO::kUnion && union_distinct_rows.has_value()
                 ? *union_distinct_rows
                 : ToD(SetOperationPlan::EstimateOutputRows(op, card_inputs)));
  const auto make_unsorted_alt = [&](std::vector<Plan> ps) {
    Alt alt = MkAlt(make_shared<SetOperationPlan>(std::move(ps), op), op_cost,
                    out_rows);
    alt.startup_cost = op == SO::kUnionAll ? a.ch.front().startup_cost
                                           : (children_total + op_cost);
    alt.has_startup_cost = true;
    alt.cost_breakdown = {.startup = op == SO::kUnionAll ? 0.0 : op_cost,
                          .total = op_cost,
                          .cpu = op_cpu,
                          .spill_io = op_spill};
    return alt;
  };
  Alts alts;
  if (!oexprs.empty() && !can_merge) {
    alts.push_back(make_unsorted_alt(std::move(raw_plans)));
    return alts;
  }
  {
    const bool is_merge_append = op == SO::kUnionAll && !okeys.empty();
    const double total_local = op_cost + merge_sort_cost;
    Alt alt = MkAlt(
        make_shared<SetOperationPlan>(std::move(plans), op, std::move(okeys)),
        total_local, out_rows);
    alt.startup_cost =
        op != SO::kUnionAll
            ? (children_total + op_cost)
            : (is_merge_append ? merge_startup : a.ch.front().startup_cost);
    alt.has_startup_cost = true;
    alt.cost_breakdown = {
        .startup = op != SO::kUnionAll ? op_cost : merge_sort_cost,
        .total = total_local,
        .cpu = op_cpu + merge_sort_bd.cpu,
        .mem_bw = merge_sort_bd.mem_bw,
        .spill_io = op_spill + merge_sort_bd.spill_io};
    alts.push_back(std::move(alt));
  }
  if (any_child_sorted) {
    // Also offer unsorted UNION ALL so Cascades can compare MergeAppend vs
    // downstream Sort/TopN.
    alts.push_back(make_unsorted_alt(std::move(raw_plans)));
  } else if (op != SO::kUnionAll && first_sc.ColumnCount() > 0) {
    const size_t width = first_sc.ColumnCount();
    const auto same_set_domain = [](const Column& src, const Column& dst) {
      return src.Type() != VT::kNull && src.Projected({}) == dst.Projected({});
    };
    bool domains_ok = true;
    for (size_t c = 0; c < width && domains_ok; ++c) {
      const Column& fc = first_sc.GetColumn(c);
      if (first_sc.Offset(fc.Name()) != static_cast<int>(c)) {
        domains_ok = false;
        break;
      }
      for (size_t bi = 1; bi < base_plans.size(); ++bi) {
        const Schema& csc = base_plans[bi]->GetSchema();
        if (csc.ColumnCount() != width ||
            !same_set_domain(csc.GetColumn(c), fc)) {
          domains_ok = false;
          break;
        }
      }
    }
    if (domains_ok) {
      struct CandOrder {
        std::vector<size_t> slots;
        Bools asc;
        std::vector<std::optional<bool>> nf;
      };
      std::vector<CandOrder> cands;
      auto push_unique_cand = [&](CandOrder co) {
        for (const auto& existing : cands) {
          if (existing.slots == co.slots && existing.asc == co.asc &&
              existing.nf == co.nf) {
            return;
          }
        }
        cands.push_back(std::move(co));
      };
      if (a.req.ordering.size() == width) {
        CandOrder req_co;
        req_co.slots.reserve(width);
        req_co.asc.reserve(width);
        req_co.nf.reserve(width);
        std::vector<bool> seen(width, false);
        bool perm_ok = true;
        for (size_t i = 0; i < width; ++i) {
          const int off = first_sc.Offset(a.req.ordering[i]);
          if (off < 0 || static_cast<size_t>(off) >= width || seen[off]) {
            perm_ok = false;
            break;
          }
          seen[off] = true;
          const bool asc_i =
              i < a.req.sort_ascending.size() ? a.req.sort_ascending[i] : true;
          const std::optional<bool> nf_i = i < a.req.sort_nulls_first.size()
                                               ? a.req.sort_nulls_first[i]
                                               : std::optional<bool>(asc_i);
          const Collation want_coll =
              i < a.req.sort_collations.size()
                  ? CollationFromName(a.req.sort_collations[i])
                  : CollationFromName(a.req.collation);
          const Collation col_coll =
              static_cast<Collation>(first_sc.GetColumn(off).GetCollation());
          if ((want_coll == Collation::kCaseInsensitive) !=
              (col_coll == Collation::kCaseInsensitive)) {
            perm_ok = false;
            break;
          }
          req_co.slots.push_back(static_cast<size_t>(off));
          req_co.asc.push_back(asc_i);
          req_co.nf.push_back(nf_i);
        }
        if (perm_ok) {
          push_unique_cand(std::move(req_co));
        }
      }
      for (bool dir : {true, false}) {
        CandOrder nat;
        nat.slots.reserve(width);
        for (size_t c = 0; c < width; ++c) {
          nat.slots.push_back(c);
        }
        nat.asc.assign(width, dir);
        nat.nf.assign(width, dir);
        push_unique_cand(std::move(nat));
      }
      for (const CandOrder& co : cands) {
        std::vector<SortKey> mkeys;
        mkeys.reserve(width);
        for (size_t i = 0; i < width; ++i) {
          const Column& col = first_sc.GetColumn(co.slots[i]);
          mkeys.push_back({ColumnValueExp(col.Name()), co.asc[i], co.nf[i],
                           static_cast<Collation>(col.GetCollation())});
        }
        bool all_preordered = true;
        double merge_st = 0.0;
        for (size_t bi = 0; bi < a.ch.size(); ++bi) {
          const BP& ch = a.ch[bi];
          const Plan& bp = base_plans[bi];
          const Schema& csc = bp->GetSchema();
          Exprs cexprs;
          std::vector<Collation> ccolls;
          cexprs.reserve(width);
          ccolls.reserve(width);
          for (size_t i = 0; i < width; ++i) {
            const Column& col = csc.GetColumn(co.slots[i]);
            if (csc.Offset(col.Name()) != static_cast<int>(co.slots[i])) {
              all_preordered = false;
              break;
            }
            cexprs.push_back(ColumnValueExp(col.Name()));
            ccolls.push_back(static_cast<Collation>(col.GetCollation()));
          }
          const GroupId cg = ResolveChildGroup(a.m, ch, a.le, bi);
          if (!all_preordered ||
              !OrderSatisfiedWithDfsa(&a.m, cg, bp, cexprs, co.asc, co.nf,
                                      &ccolls, nullptr, &a.ctx)) {
            all_preordered = false;
            break;
          }
          merge_st = std::max(merge_st, ch.startup_cost);
        }
        if (all_preordered) {
          Alt malt = MkAlt(
              make_shared<SetOperationPlan>(raw_plans, op, std::move(mkeys)),
              in_rows, out_rows);
          malt.startup_cost = merge_st;
          malt.has_startup_cost = true;
          malt.cost_breakdown = {.total = in_rows, .cpu = in_rows};
          alts.push_back(std::move(malt));
          break;
        }
      }
    }
  }
  return alts;
}
Alts ImplLimit(const RuleArgs& a) {
  const BP& ch = a.ch[0];
  const LE& le = a.le;
  const auto sort = std::dynamic_pointer_cast<SortPlan>(ch.plan);
  if (le.limit_count.has_value() && *le.limit_count != 0 && sort) {
    return MakeTopNAlt(sort->Child(), sort->Keys(), le, ch.estimated_rows,
                       a.ctx, ch.children_cost);
  }
  if (le.with_ties && le.limit_count.has_value() && *le.limit_count != 0) {
    return {};
  }
  if (const auto* q = a.ctx.query;
      q != nullptr && !q->order_expressions_.empty() && !sort) {
    const std::vector<Collation> colls =
        CollationsOfExprs(q->order_expressions_, ch.plan->GetSchema());
    const GroupId cg = ResolveChildGroup(a.m, ch, le, 0);
    if (!OrderSatisfiedWithDfsa(&a.m, cg, ch.plan, q->order_expressions_,
                                q->order_ascending_, q->order_nulls_first_,
                                &colls, nullptr, &a.ctx)) {
      return One(ch.plan, 0, ch.estimated_rows);
    }
  }
  const double read =
      LimitReadRows(ch.estimated_rows, le.limit_count, le.limit_offset);
  const double lim_cost = read * cost_model::kDefaultWeights.limit_pass_through;
  Alt alt =
      MkAlt(make_shared<LimitPlan>(ch.plan, le.limit_count, le.limit_offset,
                                   le.prior_limit_offset),
            lim_cost,
            LimitOutputRows(ch.estimated_rows, le.limit_count, le.limit_offset),
            LimitChildCostOverride(ch, read));
  alt.cost_breakdown = {.total = lim_cost, .cpu = lim_cost};
  return {std::move(alt)};
}

Alts ImplValues(const RuleArgs& a) {
  if (!a.ch.empty()) {
    return {};
  }
  const LE& le = a.le;
  const double n = ToD(le.ValuesRows().size());
  Plan p = le.shared_values
               ? make_shared<ValuesPlan>(le.output_schema, le.shared_values)
               : make_shared<ValuesPlan>(le.output_schema, le.values);
  Alt alt = MkAlt(std::move(p), n, n);
  alt.cost_breakdown = {.total = n, .cpu = n};
  return {std::move(alt)};
}
Alts ImplApply(const RuleArgs& a) {
  if (a.ch.size() != 1 && a.ch.size() != 2) {
    return {};
  }
  const LE& le = a.le;
  if (a.ch.size() == 2 && le.relational_statement == nullptr &&
      le.table.empty()) {
    return {};
  }
  const auto k = static_cast<JK>(le.join_type);
  Expr pred = le.predicate.value_or(nullptr);
  Plan p = a.ch.size() == 1
               ? make_shared<ApplyPlan>(a.ch[0].plan, le.relational_statement,
                                        le.table, std::move(pred), k,
                                        le.output_schema)
               : make_shared<ApplyPlan>(a.ch[0].plan, a.ch[1].plan,
                                        le.relational_statement, le.table,
                                        std::move(pred), k, le.output_schema);
  const double r = a.ch[0].estimated_rows;
  const double inner_total =
      a.ch.size() == 2 ? std::max(1.0, a.ch[1].cost) : 2.0;
  const std::optional<size_t> inner_rows =
      a.ch.size() == 2
          ? std::optional<size_t>(RowEstimate(a.ch[1].estimated_rows))
          : std::nullopt;
  const bool inner_measured =
      a.ch.size() == 2 && a.ch[1].plan && a.ch[1].plan->GetStats().IsMeasured();
  const double out_rows = ToD(ApplyPlan::EstimateOutputRows(
      RowEstimate(r), k, inner_rows, inner_measured,
      le.relational_statement.get(),
      le.predicate.has_value() && *le.predicate != nullptr));
  const double cost = r * inner_total;
  Alt alt = MkAlt(std::move(p), cost, out_rows);
  alt.cost_breakdown = {.total = cost, .cpu = cost};
  return {std::move(alt)};
}
Alts ImplRecCte(const RuleArgs& a) {
  if (a.ch.size() > 2) {
    return {};
  }
  const LE& le = a.le;
  auto ds = le.depth_spec;
  if (!ds && le.depth_limit > 0) {
    ds = RecursiveDepthSpec{.column = "depth",
                            .lower = 0,
                            .upper = static_cast<int64_t>(le.depth_limit)};
  }
  const auto ds_for_card = ds;
  Plan p = a.ch.size() == 2
               ? make_shared<RecursiveCtePlan>(
                     a.ch[0].plan, a.ch[1].plan, le.cte_name,
                     le.relational_statement, std::move(ds), le.output_schema)
               : make_shared<RecursiveCtePlan>(
                     a.ch.empty() ? nullptr : a.ch[0].plan, le.cte_name,
                     le.relational_statement, std::move(ds), le.output_schema);
  const size_t anchor_rows =
      a.ch.empty() ? 1 : RowEstimate(a.ch[0].estimated_rows);
  const std::optional<size_t> rec_rows =
      (a.ch.size() == 2 && a.ch[1].plan &&
       a.ch[1].plan->GetStats().IsMeasured())
          ? std::optional<size_t>(RowEstimate(a.ch[1].estimated_rows))
          : std::nullopt;
  const double r = ToD(
      RecursiveCtePlan::EstimateOutputRows(anchor_rows, rec_rows, ds_for_card));
  const double local = a.ch.empty() ? 10.0 : a.ch[0].estimated_rows * 2.0;
  double ch_total = 0.0;
  for (const BP& kp : a.ch) {
    ch_total += kp.cost;
  }
  Alt alt = MkAlt(std::move(p), local, r);
  alt.startup_cost = ch_total + local;
  alt.has_startup_cost = true;
  alt.cost_breakdown = {.startup = local, .total = local, .cpu = local};
  return {std::move(alt)};
}
Alts ImplWindow(const RuleArgs& a) {
  if (a.req.require_row_position || a.le.target_list.empty() ||
      rg::any_of(a.le.target_list, [](const NE& it) {
        return !it.expression ||
               it.expression->Type() != TT::kWindowFunctionExp;
      })) {
    return {};
  }
  const double rows = a.ch[0].estimated_rows;
  const Schema& csc = a.ch[0].plan->GetSchema();
  const size_t budget_bytes =
      c::EffectiveOperatorMemoryBudgetBytes(a.ctx, DefaultOpMemBudget(a.ctx));
  const size_t row_bytes =
      c::EffectiveEstimatedRowBytes(a.ctx, csc, kWindowEstimatedRowBytes);
  const auto pol = WindowPolicyForRows(rows, budget_bytes, row_bytes);
  const double wscale = RowWidthScale(a.ctx, csc, kWindowEstimatedRowBytes);
  // Collect distinct (PARTITION BY, ORDER BY) sort specifications across all
  // window calls in this node; each distinct sort spec requires its own sort
  // pass during window evaluation unless already satisfied by child ordering.
  struct WindowSortSpec {
    Exprs part_exprs;
    std::vector<Collation> part_colls;
    bool has_order_by{false};
  };
  StrSet sort_specs;
  std::vector<WindowSortSpec> unique_specs;
  bool all_share_partition = true;
  std::string shared_part_sig;
  for (const NE& item : a.le.target_list) {
    const auto& wf = item.expression->AsWindowFunctionCallExpression();
    std::string psig;
    for (const Expr& pe : wf.partition_by) {
      psig += pe ? pe->ToString() : "";
      psig.push_back(':');
      psig += CollationName(CollationOfExpression(pe, csc));
      psig.push_back(',');
    }
    if (wf.partition_by.empty()) {
      all_share_partition = false;
    } else if (shared_part_sig.empty()) {
      shared_part_sig = psig;
    } else if (psig != shared_part_sig) {
      all_share_partition = false;
    }
    if (wf.partition_by.empty() && wf.order_by.empty()) {
      continue;
    }
    std::string sig = psig;
    sig.push_back('|');
    for (const auto& ob : wf.order_by) {
      sig += ob.expression ? ob.expression->ToString() : "";
      sig.push_back(ob.ascending ? '+' : '-');
      sig.push_back(ob.nulls_first.has_value() ? (*ob.nulls_first ? 'F' : 'L')
                                               : 'D');
      sig.push_back(':');
      sig += CollationName(CollationOfExpression(ob.expression, csc));
      sig.push_back(',');
    }
    if (!sort_specs.insert(std::move(sig)).second) {
      continue;
    }
    WindowSortSpec spec;
    const size_t np = wf.partition_by.size();
    spec.part_exprs.reserve(np);
    spec.part_colls.reserve(np);
    spec.has_order_by = !wf.order_by.empty();
    for (const Expr& pe : wf.partition_by) {
      const Collation kc = CollationOfExpression(pe, csc);
      spec.part_exprs.push_back(pe);
      spec.part_colls.push_back(kc);
    }
    unique_specs.push_back(std::move(spec));
  }
  const Plan& child_plan = a.ch[0].plan;
  double spill = pol.memory_budget_bytes > 0 ? SpillStreamCost(rows, pol) : 0.0;
  double cmp_cost = 0.0;
  double mem_bw = 0.0;
  bool partition_stream_mode = false;
  if (a.le.ranking_limit.has_value()) {
    // OocWindowSink::Init disables `partition_stream_mode_` when
    // `ranking_limit_` is set (`ooc_window_sink.cpp:8669`), so keep
    // `partition_stream_mode` false here. L12 co-partitioning
    // (`OocWindowSink::DescribePartitionChainParticipant`) still supports
    // `ranking_limit_` and is applied below for positive limits.
    if (*a.le.ranking_limit == 0) {
      cmp_cost = 0.0;
      mem_bw = 0.0;
    } else {
      double partitions = 1.0;
      const auto& p0 =
          a.le.target_list[0].expression->AsWindowFunctionCallExpression();
      if (!p0.partition_by.empty()) {
        const bool same_part = rg::all_of(a.le.target_list, [&](const NE&
                                                                    item) {
          const auto& p =
              item.expression->AsWindowFunctionCallExpression().partition_by;
          return rg::equal(
              p, p0.partition_by, {},
              [](const Expr& e) { return e ? e->ToString() : std::string(); },
              [](const Expr& e) { return e ? e->ToString() : std::string(); });
        });
        if (same_part) {
          partitions =
              std::max(1.0, std::min(rows, EstimateDistinctRows(
                                               a.ch[0].plan, p0.partition_by)));
        }
      }
      const double per_part = std::max(1.0, rows / partitions);
      const double heap_cap =
          std::max(2.0, std::min(per_part, ToD(*a.le.ranking_limit)));
      const double n_specs = std::max(1.0, ToD(sort_specs.size()));
      cmp_cost = n_specs * rows * std::log2(heap_cap) *
                 cost_model::kDefaultWeights.sort_compare * wscale;
      mem_bw = rows * cost_model::kDefaultWeights.seq_row_scan * wscale * 0.25;
    }
  } else if (sort_specs.empty()) {
    cmp_cost = rows * 0.5 * wscale;
    mem_bw = rows * 0.5 * wscale;
  } else {
    // Match `HighProgram::AnalyzeOrder` / `CoversPartition` and `ImportOrder`
    // plus `OocWindowSink::Init`: `partition_stream_mode_` requires a single
    // non-empty shared PARTITION BY covered as a leading permutation of the
    // child's raw `provided_order` (no OrderDfsa constant/EC/FD inference, and
    // no `shared_cte` barrier). `OocWindowSink` has no `input_fully_ordered`
    // sort-skip path, so ordered partitions still pay O(N log(N/P)) per spec.
    const auto raw_covers_partition = [&](const WindowSortSpec& spec) -> bool {
      const size_t np = spec.part_exprs.size();
      if (!child_plan || child_plan->NodeKind() == PlanKind::kEmpty ||
          np == 0 || np > lowering_admission::kMaxImportedOrderKeys) {
        return false;
      }
      for (const PlanBase* cur = child_plan.get(); cur != nullptr;) {
        const PlanKind pk = cur->NodeKind();
        if (pk == PlanKind::kRelationRename) {
          const auto* rr = static_cast<const RelationRenamePlan*>(cur);
          if (rr->IsSharedCte()) {
            return false;
          }
          cur = rr->GetSource().get();
        } else if (pk == PlanKind::kSelection) {
          cur = static_cast<const SelectionPlan*>(cur)->Src().get();
        } else if (pk == PlanKind::kLimit) {
          cur = static_cast<const LimitPlan*>(cur)->Src().get();
        } else {
          break;
        }
      }
      std::vector<size_t> slots;
      std::vector<Collation> want_colls;
      slots.reserve(np);
      want_colls.reserve(np);
      for (size_t i = 0; i < np; ++i) {
        const Expr& pe = spec.part_exprs[i];
        if (!pe || !IsCol(pe) || ContainsParameterSlot(pe)) {
          return false;
        }
        const int off = ResolveResidualCol(csc, AsCol(pe));
        if (off < 0 || ToSz(off) >= csc.ColumnCount()) {
          return false;
        }
        const size_t slot = ToSz(off);
        const Column& col = csc.GetColumn(slot);
        if (csc.Offset(col.Name()) != off ||
            rg::find(slots, slot) != slots.end()) {
          return false;
        }
        const bool ci =
            CollationOf(col.GetCollation()) == Collation::kCaseInsensitive ||
            (i < spec.part_colls.size() &&
             spec.part_colls[i] == Collation::kCaseInsensitive);
        slots.push_back(slot);
        want_colls.push_back(ci ? Collation::kCaseInsensitive
                                : Collation::kNone);
      }
      std::vector<uint8_t> used(np, 0);
      Exprs prefix;
      Bools asc;
      std::vector<Collation> pcolls;
      prefix.reserve(np);
      asc.reserve(np);
      pcolls.reserve(np);
      for (size_t step = 0; step < np; ++step) {
        bool matched = false;
        for (size_t j = 0; j < np; ++j) {
          if (used[j] != 0) {
            continue;
          }
          prefix.push_back(ColumnValueExp(csc.GetColumn(slots[j]).Name()));
          pcolls.push_back(want_colls[j]);
          asc.push_back(true);
          bool ok = child_plan->IsOrderedBy(prefix, asc);
          if (!ok) {
            asc.back() = false;
            ok = child_plan->IsOrderedBy(prefix, asc);
          }
          if (ok && SatisfiesExprsCollation(child_plan, prefix, &pcolls)) {
            used[j] = 1;
            matched = true;
            break;
          }
          prefix.pop_back();
          pcolls.pop_back();
          asc.pop_back();
        }
        if (!matched) {
          return false;
        }
      }
      return true;
    };
    partition_stream_mode = all_share_partition && !unique_specs.empty() &&
                            raw_covers_partition(unique_specs[0]);
    const double shared_parts =
        partition_stream_mode
            ? std::max(1.0,
                       std::min(std::max(1.0, rows),
                                EstimateDistinctRows(
                                    child_plan, unique_specs[0].part_exprs)))
            : 1.0;
    const double per_part = std::max(1.0, rows / shared_parts);
    mem_bw = rows * cost_model::kDefaultWeights.seq_row_scan * wscale * 0.5;
    for (const WindowSortSpec& spec : unique_specs) {
      if (partition_stream_mode) {
        if (!spec.has_order_by) {
          cmp_cost += rows * cost_model::kDefaultWeights.sort_compare * wscale;
        } else {
          cmp_cost += rows * std::log2(std::max(2.0, per_part)) *
                      cost_model::kDefaultWeights.sort_compare * wscale;
          mem_bw +=
              rows * cost_model::kDefaultWeights.seq_row_scan * wscale * 0.25;
        }
      } else {
        cmp_cost += SortCmpCost(rows) * wscale;
        mem_bw +=
            rows * cost_model::kDefaultWeights.seq_row_scan * wscale * 0.5;
      }
    }
    if (pol.memory_budget_bytes > 0 && partition_stream_mode) {
      // Matches OocWindowSink::partition_stream_mode_: evaluates one
      // contiguous partition at a time instead of buffering all rows at once.
      spill = std::min(spill, shared_parts * SpillStreamCost(per_part, pol));
    }
  }
  if (all_share_partition && !partition_stream_mode && !unique_specs.empty() &&
      (!a.le.ranking_limit.has_value() || *a.le.ranking_limit > 0)) {
    if (const L12Upstream l12_up = FindL12CoPartitionedUpstream(
            child_plan, unique_specs[0].part_exprs, csc,
            /*allow_join=*/false, /*allow_agg=*/true,
            /*require_exact_agg_keys=*/true);
        l12_up.Valid()) {
      ApplyL12CoPartitionDiscount(l12_up, a.ctx, rows, budget_bytes, row_bytes,
                                  &cmp_cost, &spill);
    }
  }
  const double total = cmp_cost + mem_bw + spill;
  const double out_rows =
      a.le.ranking_limit.has_value()
          ? ToD(WindowPlan::EstimateOutputRows(
                RowEstimate(rows), &a.ch[0].plan->GetStats(),
                &a.ch[0].plan->GetSchema(), a.le.target_list,
                a.le.ranking_limit))
          : rows;
  Alt alt = MkAlt(
      make_shared<WindowPlan>(a.ch[0].plan, a.le.target_list, pol,
                              a.le.ranking_limit, a.le.ranking_limit_slot),
      total, out_rows);
  alt.cost_breakdown = {.startup = total,
                        .total = total,
                        .cpu = cmp_cost,
                        .mem_bw = mem_bw,
                        .spill_io = spill};
  return {std::move(alt)};
}
Alts ImplDistinct(const RuleArgs& a) {
  const Schema& sc = a.ch[0].plan->GetSchema();
  Exprs cols;
  for (const auto& it : a.le.target_list) {
    cols.push_back(it.expression);
  }
  if (cols.empty()) {
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnValueExp(sc.GetColumn(i).Name()));
    }
  }
  const double rows = a.ch[0].estimated_rows;
  const double out = EstimateDistinctRows(a.ch[0].plan, cols);
  const size_t dop = EffectivePlannerDop(a.ctx, rows, rows >= 1024.0);
  const double dfac =
      dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(dop, 0.85));
  auto dm = MakeAggMem(sc, a.ctx);
  double cpu = rows * dfac;
  // R17 (`OocDistinctSink` -> `OocGroupAggSink` `CompactState`): flat columnar
  // hashing with smaller per-group memory footprint (GroupJoinFuse /
  // SurrogateDim are not wired onto `OocDistinctSink` in pipeline_lowering).
  // Keep CPU strictly above streaming `ImplSortDistinct` (`0.80 * rows`) so an
  // already-sorted or same-cardinality `DISTINCT ... ORDER BY` avoids an extra
  // hash-table build and pipeline breaker on single-threaded ties.
  if (IsDistinctR17CompactEligible(sc)) {
    dm.estimated_row_bytes =
        ComputeDistinctR17RowBytes(sc, a.ctx, dm.estimated_row_bytes);
    cpu *= 0.85;
  }
  double spill = SpillStreamCost(out, dm);
  if (!cols.empty()) {
    if (const L12Upstream l12_up =
            FindL12CoPartitionedUpstream(a.ch[0].plan, cols, sc);
        l12_up.Valid()) {
      ApplyL12CoPartitionDiscount(l12_up, a.ctx, out, dm.memory_budget_bytes,
                                  dm.estimated_row_bytes, &cpu, &spill);
    }
  }
  const double total = cpu + spill;
  Alt alt = MkAlt(make_shared<DistinctPlan>(a.ch[0].plan), total, out);
  alt.cost_breakdown = {
      .startup = total, .total = total, .cpu = cpu, .spill_io = spill};
  return {std::move(alt)};
}
Alts ImplSortDistinct(const RuleArgs& a) {
  const Schema& sc = a.ch[0].plan->GetSchema();
  Exprs ord;
  std::vector<SortKey> keys;
  std::vector<Collation> colls;
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    Expr e = ColumnValueExp(sc.GetColumn(i).Name());
    const Collation kc = CollationOfExpression(e, sc);
    keys.push_back({e, true, std::nullopt, kc});
    colls.push_back(kc);
    ord.push_back(std::move(e));
  }
  Plan in = a.ch[0].plan;
  const double rows = a.ch[0].estimated_rows;
  const double dedup_cpu = rows * 0.8;
  double cost = dedup_cpu;
  cost_model::PlanCost sort_bd{};
  double sort_cost = 0.0;
  bool inserted_sort = false;
  const GroupId cg = ResolveChildGroup(a.m, a.ch[0], a.le, 0);
  bool sd_dfsa_proven = false;
  bool need_sort =
      !OrderSatisfiedWithDfsa(&a.m, cg, in, ord, Bools(ord.size(), true), {},
                              &colls, &sd_dfsa_proven, &a.ctx);
  // DISTINCT key reordering (#distinctkeys): if the child is already ordered by
  // any permutation of all output columns (e.g. composite index (st, d) for
  // SELECT DISTINCT d, st), identical rows are still strictly adjacent.
  if (need_sort && ord.size() >= 2 && ord.size() <= 4) {
    std::vector<size_t> perm(ord.size());
    for (size_t pi = 0; pi < perm.size(); ++pi) {
      perm[pi] = pi;
    }
    while (std::next_permutation(perm.begin(), perm.end())) {
      Exprs perm_ord;
      std::vector<Collation> perm_colls;
      perm_ord.reserve(ord.size());
      perm_colls.reserve(colls.size());
      for (size_t idx_k : perm) {
        perm_ord.push_back(ord[idx_k]);
        perm_colls.push_back(colls[idx_k]);
      }
      bool perm_dfsa = false;
      if (OrderSatisfiedWithDfsa(&a.m, cg, in, perm_ord,
                                 Bools(perm_ord.size(), true), {}, &perm_colls,
                                 &perm_dfsa, &a.ctx)) {
        need_sort = false;
        sd_dfsa_proven = true;
        break;
      }
    }
  }
  if (!lowering_admission::CanLowerSortDistinct(sc, {}, !need_sort)) {
    return {};
  }
  if (need_sort) {
    // Sort-unique for ORDER BY (#distinctsort): when the parent requires an
    // ordering over a subset of sc's columns, sort by that ordering first
    // (preserving direction/nulls/collation) followed by remaining columns so
    // SortDistinctPlan directly satisfies the parent ORDER BY without a second
    // Sort operator.
    if (!a.req.ordering.empty()) {
      std::vector<SortKey> req_keys;
      std::vector<bool> used(sc.ColumnCount(), false);
      bool req_ok = true;
      for (size_t ri = 0; ri < a.req.ordering.size(); ++ri) {
        const int off = sc.Offset(a.req.ordering[ri]);
        if (off < 0 || ToSz(off) >= sc.ColumnCount() || used[ToSz(off)]) {
          req_ok = false;
          break;
        }
        const Expr e = ColumnValueExp(sc.GetColumn(ToSz(off)).Name());
        const Collation kc = CollationOfExpression(e, sc);
        const Collation rc = ri < a.req.sort_collations.size() &&
                                     !a.req.sort_collations[ri].empty()
                                 ? CollationOfSpec(a.req.sort_collations[ri])
                                       .value_or(Collation::kNone)
                                 : Collation::kNone;
        if (rc != Collation::kNone && rc != kc) {
          req_ok = false;
          break;
        }
        const bool asc =
            ri < a.req.sort_ascending.size() ? a.req.sort_ascending[ri] : true;
        const std::optional<bool> nf = ri < a.req.sort_nulls_first.size()
                                           ? a.req.sort_nulls_first[ri]
                                           : std::nullopt;
        req_keys.push_back({e, asc, nf, kc});
        used[ToSz(off)] = true;
      }
      if (req_ok && !req_keys.empty()) {
        for (size_t ci = 0; ci < sc.ColumnCount(); ++ci) {
          if (!used[ci]) {
            req_keys.push_back(keys[ci]);
          }
        }
        keys = std::move(req_keys);
      }
    }
    const auto m = MakeSortMem(sc, a.ctx);
    sort_bd = SortPlanCost(rows, sc, a.ctx, m);
    sort_cost = sort_bd.total;
    cost += sort_cost;
    in = MakeSortPlan(std::move(in), std::move(keys), rows, m);
    inserted_sort = true;
  }
  Alt alt = MkAlt(make_shared<SortDistinctPlan>(
                      std::move(in), !inserted_sort && sd_dfsa_proven),
                  cost, EstimateDistinctRows(a.ch[0].plan, ord));
  // Pre-sorted SortDistinct streams adjacent duplicates; inserting a SortPlan
  // blocks until the sort completes.
  alt.startup_cost =
      inserted_sort ? (a.ch[0].cost + sort_cost) : a.ch[0].startup_cost;
  alt.has_startup_cost = true;
  alt.cost_breakdown = {.startup = inserted_sort ? sort_cost : 0.0,
                        .total = cost,
                        .cpu = dedup_cpu + sort_bd.cpu,
                        .mem_bw = sort_bd.mem_bw,
                        .spill_io = sort_bd.spill_io};
  return {std::move(alt)};
}

size_t CountSharedCteUses(const Plan& root, const PlanBase* producer) {
  if (!root || producer == nullptr) {
    return 0;
  }
  size_t uses = 0;
  std::vector<const PlanBase*> stack{root.get()};
  std::unordered_set<const PlanBase*> seen_non_rename;
  while (!stack.empty()) {
    const PlanBase* cur = stack.back();
    stack.pop_back();
    if (cur == nullptr) {
      continue;
    }
    if (cur->NodeKind() == PlanKind::kRelationRename) {
      const auto* rn = static_cast<const RelationRenamePlan*>(cur);
      if (rn->IsSharedCte() && rn->GetSource().get() == producer) {
        ++uses;
        continue;
      }
    }
    if (!seen_non_rename.insert(cur).second) {
      continue;
    }
    for (const PlanBase* kid : cur->PlanChildren()) {
      stack.push_back(kid);
    }
  }
  return uses;
}

double EstimateSharedCteFilteredRows(const TS& stats, const Schema& sc,
                                     const Expr& gf, double base_emit,
                                     const RC* ctx) {
  if (IsConstFalseOrNull(gf) || !(base_emit > 0.0) ||
      !std::isfinite(base_emit)) {
    return 0.0;
  }
  if (stats.IsMeasured() && stats.Columns() >= sc.ColumnCount() &&
      stats.LiveRows() > 0) {
    const double raw_sel = Selectivity(stats, sc, gf, ctx);
    if (std::isfinite(raw_sel)) {
      const double sel = std::clamp(raw_sel, 0.0, 1.0);
      return sel > 0.0 ? std::min(base_emit, std::max(1.0, base_emit * sel))
                       : 0.0;
    }
  }
  return std::min(base_emit, std::max(1.0, base_emit * 0.25));
}

double EstimateSharedCteSpoolReadCost(const RC& ctx, const Schema& sc,
                                      const TS& stats, double rows,
                                      bool has_filter) {
  const double prows = (std::isfinite(rows) && rows > 0.0) ? rows : 0.0;
  const size_t rbytes =
      (stats.IsMeasured() && stats.Columns() >= sc.ColumnCount())
          ? plan_detail::EstimatePlanRowBytes(sc, &stats, 16)
          : c::EffectiveEstimatedRowBytes(ctx, sc, 16);
  const double wf =
      std::sqrt(std::max(1.0, static_cast<double>(rbytes) / 128.0));
  const double total = prows * 0.125 * wf + (has_filter ? prows * 0.01 : 0.0);
  return (std::isfinite(total) && total >= 0.0) ? total : 0.0;
}

Schema BuildAliasedCteSchema(const Schema& source, const std::string& alias) {
  std::vector<Column> columns;
  columns.reserve(source.ColumnCount());
  for (size_t i = 0; i < source.ColumnCount(); ++i) {
    Column col = source.GetColumn(i);
    col.Name() = ColumnName(alias, col.Name().name);
    columns.push_back(std::move(col));
  }
  return Schema("", std::move(columns));
}

Alts ImplCteProducer(const RuleArgs& a) {
  if (a.ch.size() != 1 || !a.ch[0].plan) {
    return {};
  }
  c::PlanAlternative alt;
  alt.plan = a.ch[0].plan;
  alt.local_cost = 0.0;
  alt.estimated_rows = a.ch[0].estimated_rows;
  alt.rule_name = "cte_producer";
  return {std::move(alt)};
}

Alts ImplCteConsumer(const RuleArgs& a) {
  const auto& grp = a.m.Get(a.g);
  const std::string alias =
      !a.le.table.empty()
          ? a.le.table
          : (grp.relations.size() == 1 ? grp.relations[0] : a.le.cte_name);
  if (a.ch.size() == 1) {
    if (!a.ch[0].plan) {
      return {};
    }
    auto rn = make_shared<RelationRenamePlan>(a.ch[0].plan, alias, "");
    rn->SetSharedCte(false);
    c::PlanAlternative alt;
    alt.plan = std::move(rn);
    alt.local_cost = 0.0;
    alt.estimated_rows = a.ch[0].estimated_rows;
    alt.rule_name = "cte_consumer_inline";
    return {std::move(alt)};
  }
  if (!a.ch.empty() || a.ctx.active_ctes == nullptr ||
      rg::binary_search(a.req.forced_inline_ctes, a.le.cte_id)) {
    return {};
  }
  const auto it = a.ctx.active_ctes->find(a.le.cte_id);
  if (it == a.ctx.active_ctes->end() || !it->second.producer_plan) {
    return {};
  }
  const c::ActiveCteState& st = it->second;
  auto rn = make_shared<RelationRenamePlan>(st.producer_plan, alias, "");
  rn->SetSharedCte(true);
  Plan dp = std::move(rn);
  double emit = st.producer_rows;
  double local = st.spool_read_cost;
  if (const Expr& gf = grp.filter;
      gf && !IsConstTrue(gf) && !relational_detail::ContainsQuery(gf)) {
    const TableStatistics stats = dp->GetStats();
    emit =
        EstimateSharedCteFilteredRows(stats, dp->GetSchema(), gf, emit, &a.ctx);
    dp = make_shared<SelectionPlan>(std::move(dp), gf, stats);
    local += std::max(0.0, st.producer_rows) * 0.01;
  }
  if (a.ctx.cardinality_override.has_value()) {
    emit = *a.ctx.cardinality_override;
  }
  if (!std::isfinite(local) || local < 0.0) {
    local = 0.0;
  }
  c::PlanAlternative alt;
  alt.plan = std::move(dp);
  alt.local_cost = local;
  alt.estimated_rows = emit;
  alt.rule_name = "cte_consumer_shared";
  alt.cost_breakdown = cost_model::PlanCost{
      .startup = 0.0,
      .total = local,
      .cpu = std::max(0.0, st.producer_rows) * 0.02,
      .mem_bw = std::max(0.0, local - std::max(0.0, st.producer_rows) * 0.02)};
  alt.startup_cost = 0.0;
  alt.has_startup_cost = true;
  return {std::move(alt)};
}

// Matches `PipelineRunner::WireMultiConsumerFanout` Pass 1 (Pattern A,
// `pipeline_ir.cpp`): every live reader of `producer` must be the direct
// `source` of an eligible blocking stage (excluding the root stage, streaming
// source wrappers such as `HashJoin` probe / `OocConcatSource` /
// `OocMergeAppendSource` / `OocStreamGroupAggSource` / `MergeJoin` /
// `IncrementalSort` / `SortDistinct`, `OocSetOpInputSink`, nested
// `OocSharedCteSink`, and `OocHashBuildSink` with `semi_reduction`,
// `allow_build_side_flip`, or `surrogate_dim_spec`), `total_readers >= 2`, and
// any `OnDemand` branch under an unordered `UNION ALL` must feed directly into
// the root `OocConcatSource` with no `LimitOp` in the plan. Otherwise
// `OocSharedCteSink` always materializes 1 full write + K full reads
// (`SharedCteMaterialize`).
bool IsSharedCteFanoutDisallowed(const Plan& root, const PlanBase* producer,
                                 size_t uses) {
  if (!root || producer == nullptr) {
    return false;
  }
  if (uses < 2) {
    return true;
  }
  constexpr uint8_t kHasBlocking = 1U << 0;
  constexpr uint8_t kConsumerEligible = 1U << 1;
  constexpr uint8_t kInRootConcat = 1U << 2;
  constexpr uint8_t kConsumerNeedsRootConcat = 1U << 3;
  constexpr uint8_t kOnDemandBlocked = 1U << 4;
  constexpr uint8_t kWrappedInSource = 1U << 5;
  bool has_limit = false;
  bool cte_uses_root_concat = false;
  struct Frame {
    const PlanBase* node{nullptr};
    uint8_t state{0};
  };
  std::vector<Frame> stack{{root.get(), 0}};
  std::unordered_map<const PlanBase*, uint64_t> seen_states;
  std::unordered_set<const PlanBase*> surrogate_dim_joins;
  auto push_child = [&](const PlanBase* kid, uint8_t st) {
    if (kid != nullptr) {
      stack.push_back(Frame{kid, st});
    }
  };
  auto blocking_child_state = [&](uint8_t st) noexcept -> uint8_t {
    if ((st & (kOnDemandBlocked | kConsumerNeedsRootConcat)) != 0U) {
      return static_cast<uint8_t>(kHasBlocking | kOnDemandBlocked);
    }
    if ((st & kInRootConcat) != 0U) {
      return static_cast<uint8_t>(kHasBlocking | kConsumerEligible |
                                  kConsumerNeedsRootConcat);
    }
    return static_cast<uint8_t>(kHasBlocking | kConsumerEligible);
  };
  while (!stack.empty()) {
    const Frame f = stack.back();
    stack.pop_back();
    if (f.node == nullptr) {
      continue;
    }
    const PlanKind pk = f.node->NodeKind();
    if (pk == PlanKind::kRelationRename) {
      const auto* rn = static_cast<const RelationRenamePlan*>(f.node);
      if (rn->IsSharedCte()) {
        if (rn->GetSource().get() == producer) {
          if ((f.state & kConsumerEligible) == 0U ||
              (f.state & kOnDemandBlocked) != 0U) {
            return true;
          }
          if ((f.state & kConsumerNeedsRootConcat) != 0U) {
            cte_uses_root_concat = true;
          }
          continue;
        }
        // A distinct shared CTE's `OocSharedCteSink` is not fanout-eligible.
        push_child(rn->GetSource().get(), kHasBlocking);
        continue;
      }
    }
    const uint64_t bit = uint64_t{1} << f.state;
    auto& visited = seen_states[f.node];
    if ((visited & bit) != 0U) {
      continue;
    }
    visited |= bit;
    switch (pk) {
      case PlanKind::kLimit:
        has_limit = true;
        for (const PlanBase* kid : f.node->PlanChildren()) {
          push_child(kid, f.state);
        }
        break;
      case PlanKind::kRelationRename:
      case PlanKind::kSelection:
      case PlanKind::kProjection:
      case PlanKind::kSample:
      case PlanKind::kUnnest:
        for (const PlanBase* kid : f.node->PlanChildren()) {
          push_child(kid, f.state);
        }
        break;
      case PlanKind::kAggregation: {
        const auto* agg = static_cast<const AggregationPlan*>(f.node);
        const bool is_hash_or_global =
            agg->Strategy() == AggregationStrategy::kHash ||
            agg->GroupKeys().empty();
        if (!is_hash_or_global) {
          const uint8_t ws =
              static_cast<uint8_t>((f.state & kHasBlocking) | kWrappedInSource);
          for (const PlanBase* kid : f.node->PlanChildren()) {
            push_child(kid, ws);
          }
          break;
        }
        if (agg->Strategy() == AggregationStrategy::kHash &&
            !agg->GroupKeys().empty() && agg->Child() != nullptr) {
          const PlanBase* unwrapped = agg->Child().get();
          while (unwrapped != nullptr &&
                 unwrapped->NodeKind() == PlanKind::kRelationRename) {
            const auto* rn = static_cast<const RelationRenamePlan*>(unwrapped);
            unwrapped = rn->IsSharedCte() ? nullptr : rn->GetSource().get();
          }
          if (unwrapped != nullptr &&
              unwrapped->NodeKind() == PlanKind::kProduct) {
            Exprs gkeys;
            gkeys.reserve(agg->GroupKeys().size());
            for (const NE& gk : agg->GroupKeys()) {
              gkeys.push_back(gk.expression);
            }
            const HashAggJoinFusionInfo fi = ClassifyHashAggJoinFusion(
                agg->Child(), gkeys, agg->Child()->GetSchema(), nullptr,
                c::kInvalidGroup, 0.0, /*require_in_memory_mode=*/false);
            if (fi.all_build_cols && !fi.group_join_fuse_shape) {
              surrogate_dim_joins.insert(unwrapped);
            }
          }
        }
        const uint8_t cs = blocking_child_state(f.state);
        for (const PlanBase* kid : f.node->PlanChildren()) {
          push_child(kid, cs);
        }
        break;
      }
      case PlanKind::kWindow:
      case PlanKind::kSort:
      case PlanKind::kTopN:
      case PlanKind::kDistinct:
      case PlanKind::kFreeJoin: {
        const uint8_t cs = blocking_child_state(f.state);
        for (const PlanBase* kid : f.node->PlanChildren()) {
          push_child(kid, cs);
        }
        break;
      }
      case PlanKind::kProduct: {
        const auto* pp = static_cast<const ProductPlan*>(f.node);
        const bool is_hash_join =
            pp->RightIndex() == nullptr && !pp->PrefersBatchNestedLoop() &&
            !pp->LeftKeys().empty() &&
            pp->LeftKeys().size() == pp->RightKeys().size() &&
            pp->Left() != nullptr && pp->Right() != nullptr;
        const uint8_t probe_state =
            static_cast<uint8_t>((f.state & kHasBlocking) | kWrappedInSource);
        if (!is_hash_join) {
          for (const PlanBase* kid : f.node->PlanChildren()) {
            push_child(kid, probe_state);
          }
          break;
        }
        const JK jk = pp->Kind();
        const bool build_left = jk != JK::kSingle &&
                                !(jk == JK::kMark && pp->MarkNullAware()) &&
                                pp->BuildLeft();
        const bool allow_flip =
            (jk != JK::kSingle && jk != JK::kMark) && pp->AllowBuildSideFlip();
        const bool build_disallowed = pp->PrefersSemiReduction() ||
                                      allow_flip ||
                                      surrogate_dim_joins.contains(pp);
        const uint8_t build_state =
            build_disallowed
                ? kHasBlocking
                : static_cast<uint8_t>(kHasBlocking | kConsumerEligible);
        push_child(build_left ? pp->Left().get() : pp->Right().get(),
                   build_state);
        push_child(build_left ? pp->Right().get() : pp->Left().get(),
                   probe_state);
        break;
      }
      case PlanKind::kSetOperation: {
        const auto* so = static_cast<const SetOperationPlan*>(f.node);
        if (so->Operation() == SetOperationKind::kUnionAll &&
            so->OrderKeys().empty()) {
          const uint8_t cs =
              (f.state &
               (kHasBlocking | kWrappedInSource | kOnDemandBlocked)) == 0U
                  ? kInRootConcat
                  : static_cast<uint8_t>((f.state & kHasBlocking) |
                                         kOnDemandBlocked);
          for (const PlanBase* kid : f.node->PlanChildren()) {
            push_child(kid, cs);
          }
        } else {
          // `OocSetOpInputSink` and `OocMergeAppendSource` are rejected as
          // direct fanout consumers; nested blocking stages inside their
          // branches are not marked `OnDemand`.
          for (const PlanBase* kid : f.node->PlanChildren()) {
            push_child(kid, kHasBlocking);
          }
        }
        break;
      }
      default: {
        const uint8_t ws =
            static_cast<uint8_t>((f.state & kHasBlocking) | kWrappedInSource);
        for (const PlanBase* kid : f.node->PlanChildren()) {
          push_child(kid, ws);
        }
        break;
      }
    }
  }
  return has_limit && cte_uses_root_concat;
}

Alts ImplCteAnchor(const RuleArgs& a) {
  if (a.ch.size() != 2 || !a.ch[1].plan) {
    return {};
  }
  if (!a.ch[0].plan) {
    c::PlanAlternative alt;
    alt.plan = a.ch[1].plan;
    alt.local_cost = 0.0;
    alt.estimated_rows = a.ch[1].estimated_rows;
    alt.child_cost_override = a.ch[1].cost;
    alt.rule_name = "cte_anchor_inline";
    alt.startup_cost = a.ch[1].startup_cost;
    alt.has_startup_cost = true;
    return {std::move(alt)};
  }
  const size_t uses = CountSharedCteUses(a.ch[1].plan, a.ch[0].plan.get());
  if (uses == 0) {
    c::PlanAlternative alt;
    alt.plan = a.ch[1].plan;
    alt.local_cost = 0.0;
    alt.estimated_rows = a.ch[1].estimated_rows;
    alt.child_cost_override = a.ch[1].cost;
    alt.rule_name = "cte_anchor_inline";
    alt.startup_cost = a.ch[1].startup_cost;
    alt.has_startup_cost = true;
    return {std::move(alt)};
  }
  double write_cost = 0.0;
  double base_read_cost = 0.0;
  double prod_rows = std::isfinite(a.ch[0].estimated_rows)
                         ? std::max(0.0, a.ch[0].estimated_rows)
                         : 0.0;
  cost_model::PlanCost write_bd{};
  if (a.ctx.active_ctes != nullptr) {
    if (const auto it = a.ctx.active_ctes->find(a.le.cte_id);
        it != a.ctx.active_ctes->end()) {
      write_cost = it->second.spool_write_cost;
      base_read_cost = it->second.spool_read_cost;
      write_bd = it->second.spool_write_bd;
      if (std::isfinite(it->second.producer_rows) &&
          it->second.producer_rows > 0.0) {
        prod_rows = it->second.producer_rows;
      }
    }
  }
  double local_startup = write_cost;
  if (IsSharedCteFanoutDisallowed(a.ch[1].plan, a.ch[0].plan.get(), uses) &&
      prod_rows > 0.0) {
    // Charge full SharedCteMaterialize I/O (1 full write + K full reads,
    // including per-stream spill I/O when exceeding the operator budget)
    // minus the baseline fanout-optimistic spool write/read already priced.
    const Schema& psc = a.ch[0].plan->GetSchema();
    const size_t rbytes =
        std::max<size_t>(16, c::EffectiveEstimatedRowBytes(a.ctx, psc, 16));
    const double wf = std::sqrt(std::max(1.0, ToD(rbytes) / 128.0));
    const size_t budget_bytes = c::EffectiveOperatorMemoryBudgetBytes(
        a.ctx, c::DefaultPlannerOperatorMemoryBudgetBytes(
                   a.ctx.concurrent_blocking_ops));
    const double total_bytes = prod_rows * ToD(rbytes);
    double per_stream_spill = 0.0;
    if (budget_bytes > 0 && std::isfinite(total_bytes) &&
        total_bytes > ToD(budget_bytes)) {
      per_stream_spill = (total_bytes - ToD(budget_bytes)) *
                         cost_model::kDefaultWeights.spill_byte_factor;
    }
    const double seq_stream =
        prod_rows * cost_model::kDefaultWeights.seq_row_scan * wf;
    const double mat_write_spill =
        std::max(write_bd.spill_io, per_stream_spill);
    const double mat_write_total = seq_stream + mat_write_spill;
    const double mat_read_total = seq_stream + per_stream_spill;
    const double extra_write = std::max(0.0, mat_write_total - write_cost);
    const double extra_read_all =
        ToD(uses) * std::max(0.0, mat_read_total - base_read_cost);
    if (std::isfinite(extra_write) && std::isfinite(extra_read_all)) {
      const double extra_write_spill = std::min(
          extra_write, std::max(0.0, mat_write_spill - write_bd.spill_io));
      const double extra_write_mem =
          std::max(0.0, extra_write - extra_write_spill);
      const double extra_read_spill =
          std::min(extra_read_all, ToD(uses) * per_stream_spill);
      const double extra_read_mem =
          std::max(0.0, extra_read_all - extra_read_spill);
      local_startup = write_cost + extra_write;
      write_cost = local_startup + extra_read_all;
      write_bd.startup = local_startup;
      write_bd.total = write_cost;
      write_bd.mem_bw += extra_write_mem;
      write_bd.seq_io += extra_read_mem;
      write_bd.spill_io += extra_write_spill + extra_read_spill;
    }
  }
  c::PlanAlternative alt;
  alt.plan = a.ch[1].plan;
  alt.local_cost = write_cost;
  alt.estimated_rows = a.ch[1].estimated_rows;
  alt.child_cost_override = a.ch[1].cost + a.ch[0].cost;
  alt.rule_name = "cte_anchor_shared";
  alt.cost_breakdown = write_bd;
  alt.startup_cost = a.ch[0].cost + local_startup + a.ch[1].startup_cost;
  alt.has_startup_cost = true;
  return {std::move(alt)};
}

Alts ImplVectorSearch(const RuleArgs& a) {
  const LE& le = a.le;
  if (le.vector_search == nullptr) {
    return {};
  }
  const c::VectorSearchLogicalSpec& spec = *le.vector_search;
  const auto& grp = a.m.Get(a.g);
  const std::string rel = ResolveScanRelation(grp, le.table, a.ctx);
  if (rel.empty()) {
    return {};
  }
  const Table& tbl = *a.ctx.tables.at(rel);
  const TS& st = *a.ctx.statistics.at(rel);
  const Schema& sc = tbl.GetSchema();
  const std::string& out_rel =
      (grp.relations.size() == 1 && !grp.relations[0].empty())
          ? grp.relations[0]
          : rel;
  if (spec.vector_col_idx >= sc.ColumnCount() || spec.top_k == 0) {
    return {};
  }
  const Column& vec_col = sc.GetColumn(spec.vector_col_idx);
  const Expr pushed_where = spec.pushed_where && !IsConstTrue(spec.pushed_where)
                                ? spec.pushed_where
                                : Expr{};
  Expr post_filter = RewriteQualifiers(grp.filter, out_rel, out_rel);
  if (IsConstTrue(post_filter)) {
    post_filter.reset();
  }
  const VectorIndexEntry* entry = tbl.FindVectorIndex(spec.index_name);
  const size_t base_ef =
      entry != nullptr ? static_cast<size_t>(entry->params.ef_search) : 32U;
  const size_t eff_ef = std::max({spec.top_k, spec.ef_search, base_ef});
  const double base_rows =
      st.IsMeasured()
          ? ToD(st.LiveRows())
          : (st.Rows() > 0
                 ? ToD(st.Rows())
                 : ToD(plan_detail::EstimateUnmeasuredTableRows(tbl)));
  const double est_matches =
      pushed_where
          ? ((st.IsMeasured() && st.LiveRows() != st.Rows())
                 ? LiveFilteredRows(st, sc, pushed_where, &a.ctx)
                 : base_rows *
                       std::clamp(Selectivity(st, sc, pushed_where, &a.ctx),
                                  0.0, 1.0))
          : base_rows;
  const double sel =
      base_rows > 0.0 ? std::clamp(est_matches / base_rows, 0.0, 1.0) : 0.0;
  const double pre_post_filter_rows =
      std::min(ToD(spec.top_k), std::max(0.0, est_matches));
  double out_rows = a.ctx.cardinality_override.value_or(
      a.ctx.group_rows.value_or(pre_post_filter_rows));
  if (post_filter && !a.ctx.cardinality_override.has_value() &&
      !a.ctx.group_rows.has_value()) {
    if (IsConstFalseOrNull(post_filter)) {
      out_rows = 0.0;
    } else if (pre_post_filter_rows > 0.0) {
      const Schema vs_sc = VectorSearchPlan::BuildOutputSchema(sc, out_rel);
      const size_t emit_rows = std::max<size_t>(
          1U, static_cast<size_t>(std::ceil(pre_post_filter_rows)));
      const TS vs_st =
          VectorSearchPlan::BuildOutputStats(st, sc, vs_sc, emit_rows);
      Expr pf = RewriteQualifiers(post_filter, sc.Name(), vs_sc.Name());
      pf = RewriteQualifiers(pf, rel, vs_sc.Name());
      const double pf_sel =
          std::clamp(Selectivity(vs_st, vs_sc, pf, &a.ctx), 0.0, 1.0);
      out_rows = pre_post_filter_rows * pf_sel;
    } else {
      out_rows = 0.0;
    }
  }

  const size_t dim = (entry != nullptr && entry->dim > 0)
                         ? static_cast<size_t>(entry->dim)
                         : (vec_col.VectorDimension() > 0
                                ? static_cast<size_t>(vec_col.VectorDimension())
                                : 128U);
  const double dim_units = std::max(2.0, ToD(dim) / 16.0);
  const double d_cost =
      1.0 + (cost_model::kDefaultWeights.expr_eval_unit * dim_units);
  const bool recall_collapse = pushed_where != nullptr && st.IsMeasured() &&
                               st.LiveRows() > 0 &&
                               (ToD(eff_ef) * sel < ToD(spec.top_k) * 2.0);

  auto wrap_post_filter = [&](Plan p, double* cpu_io, double* cost_io) -> Plan {
    if (post_filter) {
      p = make_shared<SelectionPlan>(std::move(p), post_filter, p->GetStats());
      const double pf_cpu =
          pre_post_filter_rows * cost_model::kDefaultWeights.expr_eval_unit;
      *cpu_io += pf_cpu;
      *cost_io += pf_cpu;
    }
    return p;
  };

  Alts out;

  // Alternative 1: Post-filter HNSW index scan (`VectorSearchPlan`).
  // Always available when unfiltered; suppressed on severe recall collapse so
  // selective filtered queries cannot lose recall below `top_k`.
  if (!recall_collapse) {
    Plan vs_plan = make_shared<VectorSearchPlan>(
        tbl, st, out_rel, spec.index_name, spec.vector_column,
        spec.vector_col_idx, spec.query_vector, spec.top_k, spec.ef_search,
        pushed_where);
    const double visited =
        std::max(1.0, std::log2(std::max(2.0, base_rows))) * ToD(eff_ef);
    const double hnsw_cpu = visited * d_cost;
    const double hnsw_rand_io =
        visited * (cost_model::kDefaultWeights.random_heap_fetch * 0.25);
    double post_cpu = hnsw_cpu;
    double post_cost = hnsw_cpu + hnsw_rand_io;
    vs_plan = wrap_post_filter(std::move(vs_plan), &post_cpu, &post_cost);
    Alt alt = MkAlt(std::move(vs_plan), post_cost, out_rows);
    alt.startup_cost = post_cost;
    alt.has_startup_cost = true;
    alt.cost_breakdown = {.startup = post_cost,
                          .total = post_cost,
                          .cpu = post_cpu,
                          .rand_io = hnsw_rand_io};
    out.push_back(std::move(alt));
  }

  // Alternative 2: Pre-filter exact pipeline via Cascades `ScanAlternatives`
  // (competing secondary IndexScan / IndexOnlyScan / BitmapScan / TLCS ZoneMap
  // FullScan + parallel DOP -> NULL-vector filter -> cosine_distance -> NaN
  // filter -> TopN(distance ASC[, pk ASC], top_k)). Also allowed on small
  // measured unfiltered tables so exact scan can beat HNSW graph traversal.
  const bool allow_exact =
      pushed_where != nullptr ||
      (st.IsMeasured() &&
       base_rows <= std::max<double>(ToD(eff_ef) * 16.0, 4096.0));
  if (allow_exact) {
    const bool filter_safe_before_vec_nn =
        pushed_where == nullptr || vec_col.IsNotNull() ||
        !SummarizeEffects(pushed_where, &sc).may_throw;
    c::Memo scan_memo;
    const GroupId sg = scan_memo.Build({rel});
    if (pushed_where != nullptr && filter_safe_before_vec_nn) {
      scan_memo.MergeScanFilter(sg, pushed_where);
    }
    LE scan_le{.operation = LO::kScan, .table = rel};
    RC scan_ctx = a.ctx;
    scan_ctx.scan_projections.clear();
    scan_ctx.cardinality_override = std::nullopt;
    scan_ctx.group_rows = filter_safe_before_vec_nn
                              ? std::optional<double>(est_matches)
                              : std::optional<double>(base_rows);
    Alts base_scans = ScanAlternatives(
        scan_memo, sg, scan_le, PP{}, scan_ctx,
        /*inc_idx=*/pushed_where != nullptr && filter_safe_before_vec_nn,
        /*inc_fs=*/true);
    if (!base_scans.empty()) {
      const auto best_it =
          rg::min_element(base_scans, [](const Alt& x, const Alt& y) {
            return x.local_cost < y.local_cost;
          });
      Plan scan = best_it->plan;
      const double base_scan_cost = best_it->local_cost;
      const std::string scan_rel = std::string(scan->GetSchema().Name());
      const Expr vec_col_exp =
          ColumnValueExp(ColumnName(scan_rel, vec_col.Name().name));
      // Match Table::VectorSearch: exclude NULL vectors before computing
      // cosine_distance (and before pushed_where when it may throw).
      if (!vec_col.IsNotNull()) {
        scan = make_shared<SelectionPlan>(
            std::move(scan),
            UnaryExpressionExp(vec_col_exp, UnaryOperation::kIsNotNull),
            scan->GetStats());
      }
      if (pushed_where != nullptr && !filter_safe_before_vec_nn) {
        const Expr rw_pushed =
            RewriteQualifiers(pushed_where, sc.Name(), scan_rel);
        scan = make_shared<SelectionPlan>(std::move(scan), rw_pushed,
                                          scan->GetStats());
      }
      NEs with_dist;
      with_dist.reserve(sc.ColumnCount() + 1);
      for (size_t i = 0; i < sc.ColumnCount(); ++i) {
        const std::string& cname = sc.GetColumn(i).Name().name;
        with_dist.emplace_back(cname,
                               ColumnValueExp(ColumnName(scan_rel, cname)));
      }
      with_dist.emplace_back(
          "distance",
          FunctionCallExp("cosine_distance",
                          {vec_col_exp, ConstantValueExp(spec.query_vector)}));
      Plan exact =
          make_shared<ProjectionPlan>(std::move(scan), std::move(with_dist));
      const Expr dist_col = ColumnValueExp("distance");
      exact = make_shared<SelectionPlan>(
          std::move(exact),
          BinaryExpressionExp(
              UnaryExpressionExp(dist_col, UnaryOperation::kIsNotNull),
              BinaryOperation::kAnd,
              BinaryExpressionExp(dist_col, BinaryOperation::kEquals,
                                  dist_col)),
          exact->GetStats());
      // `distance` is strictly NOT NULL (and non-NaN) after the filter above,
      // so ASC NULLS FIRST (default `ORDER BY distance ASC`) and ASC NULLS LAST
      // produce identical order. Default to `nulls_first = true` to match SQL
      // `ORDER BY distance ASC` and honor an explicit `NULLS LAST` request.
      const bool want_dist_nulls_last =
          !a.req.ordering.empty() &&
          IdentifierEquals(a.req.ordering[0].name, "distance") &&
          (a.req.sort_ascending.empty() || a.req.sort_ascending[0]) &&
          !a.req.sort_nulls_first.empty() &&
          a.req.sort_nulls_first[0].has_value() && !*a.req.sort_nulls_first[0];
      std::vector<TopNKey> topn_keys{
          TopNKey{.expression = dist_col,
                  .ascending = true,
                  .nulls_first = !want_dist_nulls_last}};
      for (size_t i = 0; i < tbl.IndexCount(); ++i) {
        const Index& idx = tbl.GetIndex(i);
        if (idx.IsUnique() && idx.sc_.key_.size() == 1 &&
            idx.sc_.key_[0] < sc.ColumnCount() &&
            idx.sc_.key_[0] != static_cast<slot_t>(spec.vector_col_idx)) {
          const std::string& pk_name =
              sc.GetColumn(idx.sc_.key_[0]).Name().name;
          topn_keys.push_back(TopNKey{.expression = ColumnValueExp(pk_name),
                                      .ascending = true,
                                      .nulls_first = false});
          break;
        }
      }
      auto topn = make_shared<TopNPlan>(std::move(exact), std::move(topn_keys),
                                        spec.top_k, /*offset=*/size_t{0},
                                        /*with_ties=*/false);
      topn->SetExplainLabel(
          "VectorSearchExact(table=" + std::string(sc.Name()) +
          ", index=" + spec.index_name + ", column=" + spec.vector_column +
          ", top_k=" + std::to_string(spec.top_k) + ", ef_search=" +
          std::to_string(spec.ef_search) + ", strategy=pre, approx=false)");
      exact = RenameToRelation(std::move(topn), out_rel, "");
      const PlanBase* leaf_scan = best_it->plan.get();
      while (leaf_scan != nullptr) {
        if (leaf_scan->NodeKind() == PlanKind::kSelection) {
          leaf_scan = static_cast<const SelectionPlan*>(leaf_scan)->Src().get();
        } else if (leaf_scan->NodeKind() == PlanKind::kRelationRename) {
          leaf_scan = static_cast<const RelationRenamePlan*>(leaf_scan)
                          ->GetSource()
                          .get();
        } else if (leaf_scan->NodeKind() == PlanKind::kProjection) {
          leaf_scan =
              static_cast<const ProjectionPlan*>(leaf_scan)->GetSource().get();
        } else {
          break;
        }
      }
      bool scan_is_parallel = false;
      if (leaf_scan != nullptr &&
          leaf_scan->NodeKind() == PlanKind::kFullScan) {
        const auto* fs = static_cast<const FullScanPlan*>(leaf_scan);
        scan_is_parallel =
            !fs->LockRows() && !fs->EmitRowPosition() &&
            fs->MaxRows() == std::numeric_limits<size_t>::max() &&
            !fs->ReportsClusteredOrder() && !fs->SearchIndex().has_value() &&
            base_rows >= ToD(kParallelScanMinRows) &&
            !platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN");
      }
      const size_t dop =
          EffectivePlannerDop(a.ctx, base_rows, scan_is_parallel);
      const double dfac =
          dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(dop, 0.85));
      const double dist_cpu = est_matches * d_cost * dfac;
      const double topn_cpu = est_matches *
                              std::log2(std::max(2.0, ToD(spec.top_k))) *
                              cost_model::kDefaultWeights.sort_compare * dfac;
      double exact_extra_cpu = dist_cpu + topn_cpu;
      double pre_cost = base_scan_cost + exact_extra_cpu;
      exact = wrap_post_filter(std::move(exact), &exact_extra_cpu, &pre_cost);
      Alt alt = MkAlt(std::move(exact), pre_cost, out_rows);
      alt.startup_cost = pre_cost;
      alt.has_startup_cost = true;
      cost_model::PlanCost exact_bd = best_it->cost_breakdown;
      exact_bd.cpu += exact_extra_cpu;
      exact_bd.startup = pre_cost;
      exact_bd.total = pre_cost;
      alt.cost_breakdown = exact_bd;
      out.push_back(std::move(alt));
    }
  }
  return out;
}

}  // namespace

const cascades::ImplementationRuleSet& DefaultImplementationRules() {
  namespace d = c::dsl;
  using RA = RuleArgs;
  using Pat = c::Pattern;
  static const c::ImplementationRuleSet rules = [] {
    c::ImplementationRuleSet built;
    const auto add = [&](const char* n, Pat p, auto fn,
                         std::optional<LO> op = std::nullopt) {
      if (!op) {
        op = p.RootOperation();
      }
      built.Add(c::ImplementationRule(
          n, std::move(p),
          [fn](GroupId g, const Memo& m, const c::Bindings&, const LE& le,
               const BPs& ch, const PP& req, const RC& ctx) -> Alts {
            return fn(RA{g, m, le, ch, req, ctx});
          },
          op));
    };
    const auto add_ops = [&](const char* n, std::initializer_list<LO> ops,
                             auto fn) {
      built.Add(c::ImplementationRule(
          n, Pat::Any(),
          [fn](GroupId g, const Memo& m, const c::Bindings&, const LE& le,
               const BPs& ch, const PP& req, const RC& ctx) -> Alts {
            return fn(RA{g, m, le, ch, req, ctx});
          },
          ops));
    };
    const auto add0 = [&](const char* n, LO op, auto fn) {
      add(n, Pat::Op(op, {}), fn, op);
    };
    const auto add1 = [&](const char* n, Pat p, auto fn) {
      add(n, std::move(p), [fn](const RA& a) -> Alts {
        return a.ch.size() == 1 ? fn(a) : Alts{};
      });
    };
    const auto join_ok = [](const RA& a) {
      const bool allow_row_pos =
          a.le.operation == LO::kSemiJoin || a.le.operation == LO::kAntiJoin;
      return a.ch.size() == 2 && (!a.req.require_row_position || allow_row_pos);
    };
    const auto addj = [&](const char* n, Pat p, auto fn) {
      add(n, std::move(p), [fn, join_ok](const RA& a) -> Alts {
        return join_ok(a) ? fn(a) : Alts{};
      });
    };
    const auto addj_ops = [&](const char* n, std::initializer_list<LO> ops,
                              auto fn) {
      add_ops(n, ops, [fn, join_ok](const RA& a) -> Alts {
        return join_ok(a) ? fn(a) : Alts{};
      });
    };
    const auto is_mark_or_single = [](const LE& le) {
      return le.operation == LO::kJoin &&
             (le.join_type == static_cast<uint8_t>(JK::kMark) ||
              le.join_type == static_cast<uint8_t>(JK::kSingle));
    };
    const auto outer_kind = [](const LE& le) {
      return le.join_type == 1
                 ? JK::kRightOuter
                 : (le.join_type == 2 ? JK::kFullOuter : JK::kLeftOuter);
    };
    add("dummy_scan", d::DummyScan(), [](const RA& a) -> Alts {
      return a.ch.empty() ? One(make_shared<DummyScanPlan>(), 0, 1) : Alts{};
    });
    add("values", d::Values(), ImplValues);
    add0("derived_plan", LO::kDerivedPlan, [](const RA& a) -> Alts {
      Plan dp = a.le.derived_plan;
      if (!a.ch.empty() || !dp) {
        return {};
      }
      const double base_emit = ToD(dp->EmitRowCount());
      double emit = base_emit;
      const bool is_shared_cte =
          dp->NodeKind() == PlanKind::kRelationRename &&
          static_cast<const RelationRenamePlan*>(dp.get())->IsSharedCte();
      double access = 0.0;
      cost_model::PlanCost bd{};
      bool has_startup = false;
      if (is_shared_cte) {
        const TableStatistics stats = dp->GetStats();
        const Schema sc = dp->GetSchema();
        bool has_filter = false;
        if (const Expr& gf = a.m.Get(a.g).filter;
            gf && !IsConstTrue(gf) && !relational_detail::ContainsQuery(gf)) {
          emit =
              EstimateSharedCteFilteredRows(stats, sc, gf, base_emit, &a.ctx);
          dp = make_shared<SelectionPlan>(std::move(dp), gf, stats);
          has_filter = true;
        }
        access = EstimateSharedCteSpoolReadCost(a.ctx, sc, stats, base_emit,
                                                has_filter);
        const double cpu = std::max(0.0, base_emit) * 0.02;
        bd = cost_model::PlanCost{.startup = 0.0,
                                  .total = access,
                                  .cpu = cpu,
                                  .mem_bw = std::max(0.0, access - cpu)};
        has_startup = true;
      } else {
        const auto& cum = dp->ExplainInfo().cumulative_cost;
        access = (cum.has_value() && std::isfinite(*cum) && *cum >= 0.0)
                     ? *cum
                     : ToD(std::max<size_t>(1, dp->AccessRowCount()));
        bd = {.total = access, .cpu = access};
      }
      if (a.ctx.cardinality_override.has_value()) {
        emit = *a.ctx.cardinality_override;
      }
      Alt alt = MkAlt(std::move(dp), access, emit);
      alt.cost_breakdown = bd;
      if (has_startup) {
        alt.startup_cost = 0.0;
        alt.has_startup_cost = true;
      }
      return {std::move(alt)};
    });
    add1("unnest", d::Unnest(), [](const RA& a) {
      const Expr uexpr = a.le.predicate.value_or(nullptr);
      const bool left_outer =
          a.le.join_type == static_cast<uint8_t>(JoinKind::kLeftOuter);
      const double rows = ToD(UnnestPlan::EstimateOutputRows(
          RowEstimate(a.ch[0].estimated_rows), &a.ch[0].plan->GetStats(),
          &a.ch[0].plan->GetSchema(), uexpr, left_outer));
      const double ucost = std::max(a.ch[0].estimated_rows, rows);
      Alt alt = MkAlt(make_shared<UnnestPlan>(
                          a.ch[0].plan, uexpr, a.le.unnest_alias,
                          a.le.offset_alias, a.le.output_schema, left_outer),
                      ucost, rows);
      alt.cost_breakdown = {.total = ucost, .cpu = ucost};
      return Alts{std::move(alt)};
    });
    add0("apply", LO::kApply, ImplApply);
    add0("recursive_cte", LO::kRecursiveCte, ImplRecCte);
    add_ops("cte", {LO::kCteAnchor, LO::kCteProducer, LO::kCteConsumer},
            [](const RA& a) -> Alts {
              switch (a.le.operation) {
                case LO::kCteAnchor:
                  return ImplCteAnchor(a);
                case LO::kCteProducer:
                  return ImplCteProducer(a);
                case LO::kCteConsumer:
                  return ImplCteConsumer(a);
                default:
                  return {};
              }
            });
    add("scan", d::Scan(), [](const RA& a) {
      return ScanAlternatives(a.m, a.g, a.le, a.req, a.ctx, true, true);
    });
    add("vector_search", d::VectorSearch(), ImplVectorSearch);
    add1("selection", d::Selection(), ImplSelection);
    add1("sample", d::Sample(), [](const RA& a) -> Alts {
      const LE& le = a.le;
      if (!le.sample_size) {
        return {};
      }
      Plan s = make_shared<SamplePlan>(
          a.ch[0].plan,
          TableSampleSpec{.method = le.sample_method,
                          .unit = le.sample_unit,
                          .size = le.sample_size,
                          .repeatable_seed = le.sample_seed,
                          .partition_by = le.partition_by,
                          .with_weight = le.sample_with_weight,
                          .weight_alias = le.sample_weight_alias});
      const double out = ToD(s->EmitRowCount());
      const double scost = a.ch[0].estimated_rows;
      Alt alt = MkAlt(std::move(s), scost, out);
      alt.cost_breakdown = {.total = scost, .cpu = scost};
      return Alts{std::move(alt)};
    });
    add1("projection", d::Projection(), ImplProjection);
    add1("aggregation", d::Aggregation(), ImplAggregation);
    add("sort", d::Sort(), [](const RA& a) {
      const GroupId cg = !a.ch.empty()
                             ? ResolveChildGroup(a.m, a.ch[0], a.le, 0)
                             : c::kInvalidGroup;
      return ImplementSort(a.m, cg, a.le, a.ch, a.req, a.ctx);
    });
    add1("window", d::Window(), ImplWindow);
    add("topn", d::TopN(), ImplTopN);
    add1("empty", d::Empty(), [](const RA& a) {
      if (a.ch[0].plan->NodeKind() == PlanKind::kEmpty) {
        return One(make_shared<EmptyPlan>(a.ch[0].plan->GetSchema()), 0, 0);
      }
      return One(make_shared<EmptyPlan>(a.ch[0].plan), 0, 0);
    });
    add1("distinct", d::Distinct(), [](const RA& a) {
      Alts out = ImplDistinct(a);
      auto append = [&](Alts more) {
        out.insert(out.end(), std::make_move_iterator(more.begin()),
                   std::make_move_iterator(more.end()));
      };
      append(ImplSortDistinct(a));
      append(ImplSkipScanDistinct(a));
      return out;
    });
    add_ops("set_operation",
            {LO::kUnion, LO::kUnionAll, LO::kIntersect, LO::kIntersectAll,
             LO::kExcept, LO::kExceptAll},
            [](const RA& a) -> Alts {
              using SO = SetOperationKind;
              switch (a.le.operation) {
                case LO::kUnion:
                  return ImplSetOp(SO::kUnion, a);
                case LO::kUnionAll:
                  return ImplSetOp(SO::kUnionAll, a);
                case LO::kIntersect:
                  return ImplSetOp(SO::kIntersect, a);
                case LO::kIntersectAll:
                  return ImplSetOp(SO::kIntersectAll, a);
                case LO::kExcept:
                  return ImplSetOp(SO::kExcept, a);
                case LO::kExceptAll:
                  return ImplSetOp(SO::kExceptAll, a);
                default:
                  return {};
              }
            });
    add1("limit", d::Limit(), ImplLimit);
    addj("free_join", d::Join(), [](const RA& a) -> Alts {
      if (a.ctx.distribution != nullptr || a.req.ordering_required ||
          a.le.join_type != 0 || a.m.Get(a.g).relations.size() < 3 ||
          !a.ch[0].plan || !a.ch[1].plan) {
        return {};
      }
      std::optional<double> full_lp_ub;
      std::optional<double> bin_inter_ub;
      if (a.ctx.ce_cache != nullptr && a.ctx.ce_cache->lp_snap != nullptr) {
        if (!EvalCachedLpSnapshotMayBeCyclic(a.ctx.ce_cache,
                                             a.m.Get(a.g).rel_bits)) {
          return {};
        }
        full_lp_ub =
            EvalCachedLpBoundSubset(a.ctx.ce_cache, a.m.Get(a.g).rel_bits);
        const auto l_ub = EvalCachedLpBoundSubset(
            a.ctx.ce_cache, a.m.Get(a.le.children[0]).rel_bits);
        const auto r_ub = EvalCachedLpBoundSubset(
            a.ctx.ce_cache, a.m.Get(a.le.children[1]).rel_bits);
        if (l_ub.has_value() || r_ub.has_value()) {
          bin_inter_ub = std::max(l_ub.value_or(0.0), r_ub.value_or(0.0));
        }
      }
      double est_rows = a.ctx.cardinality_override.value_or(
          std::min(a.ch[0].estimated_rows, a.ch[1].estimated_rows));
      if (!a.ctx.cardinality_override.has_value() && full_lp_ub.has_value()) {
        est_rows = std::min(est_rows, *full_lp_ub);
      }
      const double total_input_rows =
          a.ch[0].estimated_rows + a.ch[1].estimated_rows;
      const size_t hj_dop = EffectivePlannerDop(a.ctx, total_input_rows,
                                                total_input_rows >= 1024.0);
      const double hj_dfac =
          hj_dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(hj_dop, 0.88));
      bool has_distinct_ub = false;
      std::optional<double> cached_distinct_ub;
      std::optional<double> computed_distinct_ub;
      const bool use_lp_cache =
          a.ctx.ce_cache != nullptr && a.ctx.ce_cache->lp_snap != nullptr;
      if (use_lp_cache) {
        cached_distinct_ub = LookupCachedLpDistinctBound(
            a.ctx.ce_cache, a.m.Get(a.g).rel_bits, &has_distinct_ub);
      }
      const auto collect_plan_rels = [](const PlanBase* root_node,
                                        bool descend_shared_cte) {
        std::vector<std::string> rels;
        auto walk = [&](auto&& self, const PlanBase* node, size_t d) -> void {
          if (node == nullptr || d >= 32) {
            return;
          }
          if (node->NodeKind() == PlanKind::kRelationRename) {
            const auto* rr = static_cast<const RelationRenamePlan*>(node);
            if (!rr->RelationName().empty()) {
              if (descend_shared_cte && rr->IsSharedCte() && rr->GetSource()) {
                self(self, rr->GetSource().get(), d + 1);
                return;
              }
              if (rg::find(rels, rr->RelationName()) == rels.end()) {
                rels.push_back(rr->RelationName());
              }
              return;
            }
          }
          if (IsBaseScanKind(node->NodeKind())) {
            const std::string_view sn = node->GetSchema().Name();
            if (!sn.empty() && rg::find(rels, sn) == rels.end()) {
              rels.emplace_back(sn);
            }
            return;
          }
          for (const PlanBase* kid : node->PlanChildren()) {
            self(self, kid, d + 1);
          }
        };
        walk(walk, root_node, 0);
        rg::sort(rels);
        return rels;
      };
      std::vector<std::pair<const PlanBase*, size_t>> atom_groups;
      auto record_atom_groups = [&](auto&& self, const PlanBase* node,
                                    GroupId gid, size_t d) -> void {
        if (node == nullptr || d >= 32 || gid == c::kInvalidGroup ||
            gid >= a.m.GroupCount() ||
            node->NodeKind() == PlanKind::kFreeJoin) {
          return;
        }
        const GroupId canon = a.m.FindGroup(gid);
        if (canon >= a.m.GroupCount()) {
          return;
        }
        if (node->NodeKind() == PlanKind::kProduct) {
          const auto& p = static_cast<const ProductPlan&>(*node);
          const bool decomposable =
              p.Kind() == JK::kInner && p.Left() != nullptr &&
              p.Right() != nullptr && !p.Lookup().has_value() &&
              !p.LeftKeys().empty() &&
              p.LeftKeys().size() == p.RightKeys().size() &&
              !p.HasPinnedBuildSide() && !p.PrefersBatchNestedLoop() &&
              p.SafeKeyGuards().empty() &&
              !rg::any_of(p.KeyNullSafe(), std::identity{}) &&
              (!p.ResidualNote() ||
               (!ExpressionContainsQuery(p.ResidualNote()) &&
                !ContainsVolatileCall(p.ResidualNote())));
          if (decomposable) {
            const auto lrels = collect_plan_rels(p.Left().get(), false);
            const auto rrels = collect_plan_rels(p.Right().get(), false);
            if (!lrels.empty() && !rrels.empty()) {
              auto same_rels = [&](GroupId cg,
                                   const std::vector<std::string>& want) {
                std::vector<std::string> got = a.m.Get(cg).relations;
                if (got.size() != want.size()) {
                  return false;
                }
                rg::sort(got);
                return got == want;
              };
              GroupId lg_hit = c::kInvalidGroup;
              GroupId rg_hit = c::kInvalidGroup;
              bool l_ambig = false;
              bool r_ambig = false;
              for (const LE& je : a.m.Get(canon).expressions) {
                if (je.operation != LO::kJoin || je.join_type != 0 ||
                    je.children.size() != 2 ||
                    je.children[0] >= a.m.GroupCount() ||
                    je.children[1] >= a.m.GroupCount()) {
                  continue;
                }
                const GroupId c0 = a.m.FindGroup(je.children[0]);
                const GroupId c1 = a.m.FindGroup(je.children[1]);
                if (!same_rels(c0, lrels) || !same_rels(c1, rrels)) {
                  continue;
                }
                if (lg_hit == c::kInvalidGroup) {
                  lg_hit = c0;
                } else if (lg_hit != c0) {
                  l_ambig = true;
                }
                if (rg_hit == c::kInvalidGroup) {
                  rg_hit = c1;
                } else if (rg_hit != c1) {
                  r_ambig = true;
                }
              }
              if (!l_ambig && lg_hit != c::kInvalidGroup) {
                self(self, p.Left().get(), lg_hit, d + 1);
              }
              if (!r_ambig && rg_hit != c::kInvalidGroup) {
                self(self, p.Right().get(), rg_hit, d + 1);
              }
            }
            return;
          }
        }
        for (auto& [ptr, existing] : atom_groups) {
          if (ptr == node) {
            if (existing != canon) {
              existing = c::kInvalidGroup;
            }
            return;
          }
        }
        atom_groups.emplace_back(node, canon);
      };
      record_atom_groups(record_atom_groups, a.ch[0].plan.get(),
                         ResolveChildGroup(a.m, a.ch[0], a.le, 0), 0);
      record_atom_groups(record_atom_groups, a.ch[1].plan.get(),
                         ResolveChildGroup(a.m, a.ch[1], a.le, 1), 0);
      std::erase_if(atom_groups, [](const auto& kv) {
        return kv.second == c::kInvalidGroup;
      });
      const double fj_budget = ToD(EffectiveHashJoinMemoryBudgetBytes(a.ctx));
      auto built = TryBuildFreeJoinPlan(
          a.ch[0].plan, a.ch[1].plan, a.le.predicate.value_or(nullptr),
          est_rows, full_lp_ub, bin_inter_ub, hj_dfac, has_distinct_ub,
          cached_distinct_ub,
          (use_lp_cache && !has_distinct_ub) ? &computed_distinct_ub : nullptr,
          fj_budget, atom_groups, &a.ctx);
      if (use_lp_cache && !has_distinct_ub &&
          computed_distinct_ub.has_value()) {
        StoreCachedLpDistinctBound(a.ctx.ce_cache, a.m.Get(a.g).rel_bits,
                                   std::isfinite(*computed_distinct_ub)
                                       ? computed_distinct_ub
                                       : std::nullopt);
      }
      if (!built.has_value()) {
        return {};
      }
      double fj_cost = built->free_join_cost;
      double fj_cpu = built->cpu_cost;
      if (!a.ctx.cardinality_override.has_value() &&
          built->spill_io_cost == 0.0 && fj_budget > 0.0 &&
          std::isfinite(fj_budget) &&
          built->plan->NodeKind() == PlanKind::kFreeJoin) {
        // FreeJoin materializes its leaf atoms (never the binary intermediate
        // `a.ch[0]`), so sum worst-case bytes across leaf atoms rather than
        // pulling the binary intermediate's LpBound.
        const auto& fj_plan = static_cast<const FreeJoinPlan&>(*built->plan);
        double u_fj = 0.0;
        double worst_bytes = 0.0;
        for (const FreeJoinAtom& fa : fj_plan.Atoms()) {
          if (!fa.input) {
            continue;
          }
          const double atom_rows = ToD(fa.input->EmitRowCount());
          bool has_filter = false;
          std::string rel_alias;
          const PlanBase* cur = fa.input.get();
          for (size_t d = 0; cur != nullptr && d < 32; ++d) {
            const PlanKind pk = cur->NodeKind();
            if (pk == PlanKind::kRelationRename) {
              const auto* rr = static_cast<const RelationRenamePlan*>(cur);
              if (rel_alias.empty() && !rr->RelationName().empty()) {
                rel_alias = rr->RelationName();
              }
              if (rr->IsSharedCte()) {
                break;
              }
              cur = rr->GetSource().get();
            } else if (pk == PlanKind::kSelection) {
              const auto* sel = static_cast<const SelectionPlan*>(cur);
              if (sel->Predicate() && !IsConstTrue(sel->Predicate())) {
                has_filter = true;
              }
              cur = sel->Src().get();
            } else if (pk == PlanKind::kProjection) {
              cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
            } else if (pk == PlanKind::kLimit) {
              cur = static_cast<const LimitPlan*>(cur)->Src().get();
            } else {
              break;
            }
          }
          double u_atom = 0.0;
          std::optional<double> atom_lp;
          if (cur != nullptr && IsBaseScanKind(cur->NodeKind())) {
            if (cur->NodeKind() == PlanKind::kFullScan) {
              const auto* fs = static_cast<const FullScanPlan*>(cur);
              if (!fs->PeekCompares().empty() ||
                  fs->SearchIndex().has_value()) {
                has_filter = true;
              }
            } else if (cur->NodeKind() == PlanKind::kIndexScan ||
                       cur->NodeKind() == PlanKind::kIndexOnlyScan ||
                       cur->NodeKind() == PlanKind::kBitmapScan ||
                       cur->NodeKind() == PlanKind::kMultiIndexCoveringScan) {
              has_filter = true;
            }
            const std::string rel = !rel_alias.empty()
                                        ? rel_alias
                                        : std::string(cur->GetSchema().Name());
            GroupId ag = c::kInvalidGroup;
            if (fa.source_group.has_value() &&
                *fa.source_group < a.m.GroupCount()) {
              ag = a.m.FindGroup(*fa.source_group);
            } else if (!rel.empty()) {
              ag = a.m.FindGroup(std::vector<std::string>{rel});
            }
            if (ag != c::kInvalidGroup && ag < a.m.GroupCount()) {
              const BP atom_bp{
                  .plan = fa.input, .estimated_rows = atom_rows, .group = ag};
              u_atom =
                  EstimateSideUncertainty(&a.m, ag, atom_bp, &a.ctx, &atom_lp);
            }
            if (u_atom == 0.0 && has_filter) {
              const TS* ast = nullptr;
              if (const auto sit = a.ctx.statistics.find(rel);
                  sit != a.ctx.statistics.end() && sit->second != nullptr) {
                ast = sit->second.get();
              } else {
                ast = LookupBaseTableStats(&a.ctx, cur->ScanSource(), &a.m, ag);
              }
              if (ast == nullptr) {
                ast = &cur->GetStats();
              }
              u_atom = EstimateSingleTableFilterUncertainty(*ast);
            }
          } else {
            // Never query untagged `Memo::FindGroup(atom_rels)` for derived or
            // CTE atoms: that would pull the pre-aggregation/untagged base-join
            // `LpBound` and inflict a spurious spill-cliff penalty.
            const bool is_raw_inner_join =
                cur != nullptr && cur->NodeKind() == PlanKind::kProduct &&
                static_cast<const ProductPlan*>(cur)->Kind() == JK::kInner &&
                !rg::any_of(static_cast<const ProductPlan*>(cur)->KeyNullSafe(),
                            std::identity{});
            const bool is_exact_leaf = cur == nullptr ||
                                       cur->NodeKind() == PlanKind::kEmpty ||
                                       cur->NodeKind() == PlanKind::kValues ||
                                       cur->NodeKind() == PlanKind::kDummyScan;
            GroupId ag = c::kInvalidGroup;
            if (fa.source_group.has_value() &&
                *fa.source_group < a.m.GroupCount()) {
              const GroupId cand = a.m.FindGroup(*fa.source_group);
              if (cand < a.m.GroupCount()) {
                const auto& mg = a.m.Get(cand);
                if (mg.relations.size() <= 1 || !mg.tag.empty() ||
                    is_raw_inner_join) {
                  ag = cand;
                }
              }
            }
            if (ag != c::kInvalidGroup) {
              const BP atom_bp{
                  .plan = fa.input, .estimated_rows = atom_rows, .group = ag};
              u_atom = EstimateSideUncertainty(
                  &a.m, ag, atom_bp, &a.ctx,
                  is_raw_inner_join ? &atom_lp : nullptr);
              if (u_atom == 0.0 && has_filter) {
                u_atom =
                    EstimateSingleTableFilterUncertainty(fa.input->GetStats());
              }
            } else if (!is_exact_leaf) {
              const auto atom_rels = collect_plan_rels(
                  fa.input.get(), /*descend_shared_cte=*/true);
              if (atom_rels.size() >= 2) {
                u_atom = EstimateMultiRelDepthUncertainty(
                    atom_rels, &a.ctx, !fa.input->GetStats().IsMeasured());
              } else if (has_filter) {
                u_atom =
                    EstimateSingleTableFilterUncertainty(fa.input->GetStats());
              }
            }
          }
          const double w_atom =
              atom_lp.value_or(u_atom > 0.0 ? std::max(1.0, atom_rows) *
                                                  std::pow(2.0, 2.0 * u_atom)
                                            : atom_rows);
          // Match `TryBuildFreeJoinPlan` resident footprint (tuple bytes +
          // row pointer + at least one COLT hash-trie level).
          const double row_bytes = ToD(EstimateL12RowBytes(
              fa.input->GetSchema(), fa.input->GetStats(), a.ctx, 64));
          const double atom_rb = row_bytes + ToD(sizeof(const uint8_t*)) + 24.0;
          worst_bytes += w_atom * atom_rb;
          u_fj = std::max(u_fj, u_atom);
        }
        if (u_fj > 0.0 && std::isfinite(worst_bytes) &&
            worst_bytes > fj_budget) {
          const double pen = 0.15 * u_fj * built->free_join_cost;
          if (std::isfinite(pen) && pen > 0.0) {
            fj_cost += pen;
            fj_cpu += pen;
          }
        }
      }
      Alts out = One(std::move(built->plan), fj_cost, built->estimated_rows);
      out[0].child_cost_override = built->sum_atom_cost;
      // FreeJoin materializes all input atoms and constructs its hash tries
      // before emitting the first output row (blocking build phase).
      const double total = built->sum_atom_cost + fj_cost;
      out[0].startup_cost = total;
      out[0].has_startup_cost = true;
      out[0].cost_breakdown = cost_model::PlanCost{
          .startup = fj_cost,
          .total = fj_cost,
          .cpu = fj_cpu,
          .mem_bw = built->mem_bw_cost,
          .spill_io = built->spill_io_cost,
      };
      return out;
    });
    addj_ops(
        "hash_join", {LO::kJoin, LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin},
        [is_mark_or_single, outer_kind](const RA& a) -> Alts {
          const GroupId lg = ResolveChildGroup(a.m, a.ch[0], a.le, 0);
          switch (a.le.operation) {
            case LO::kJoin:
              if (is_mark_or_single(a.le)) {
                const JK k = static_cast<JK>(a.le.join_type);
                return JoinAlternatives(
                    a.m, a.le.children[1], a.le.predicate, a.ch[0],
                    k == JK::kMark ? QualifyExistenceInput(a.le.predicate,
                                                           a.ch[0], a.ch[1])
                                   : a.ch[1],
                    a.ctx, true, false, true, k, true, a.le.mark_column,
                    a.le.mark_null_aware, lg);
              }
              return JoinAlternatives(a.m, a.le.children[1], a.le.predicate,
                                      a.ch[0], a.ch[1], a.ctx, true, false,
                                      false, JK::kInner, false, {}, false, lg);
            case LO::kOuterJoin:
              return JoinAlternatives(a.m, a.le.children[1], a.le.predicate,
                                      a.ch[0], a.ch[1], a.ctx, true, false,
                                      false, outer_kind(a.le), true, {}, false,
                                      lg);
            case LO::kSemiJoin:
              return JoinAlternatives(
                  a.m, a.le.children[1], a.le.predicate, a.ch[0],
                  QualifyExistenceInput(a.le.predicate, a.ch[0], a.ch[1]),
                  a.ctx, true, false, false, JK::kSemi, true, {}, false, lg);
            case LO::kAntiJoin: {
              const JK k =
                  a.le.join_type == static_cast<uint8_t>(JK::kNullAwareAnti)
                      ? JK::kNullAwareAnti
                      : JK::kAnti;
              return JoinAlternatives(
                  a.m, a.le.children[1], a.le.predicate, a.ch[0],
                  QualifyExistenceInput(a.le.predicate, a.ch[0], a.ch[1]),
                  a.ctx, true, false, false, k, true, {}, false, lg);
            }
            default:
              return {};
          }
        });
    addj_ops(
        "merge_join", {LO::kJoin, LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin},
        [is_mark_or_single, outer_kind](const RA& a) -> Alts {
          const GroupId lg = ResolveChildGroup(a.m, a.ch[0], a.le, 0);
          const GroupId rg = ResolveChildGroup(a.m, a.ch[1], a.le, 1);
          switch (a.le.operation) {
            case LO::kJoin:
              if (is_mark_or_single(a.le) || a.req.require_row_position) {
                return {};
              }
              return MergeJoinAlternative(a.le.predicate, a.ch[0], a.ch[1],
                                          a.ctx, JK::kInner, &a.m, &a.req, lg,
                                          rg);
            case LO::kOuterJoin:
              return MergeJoinAlternative(a.le.predicate, a.ch[0], a.ch[1],
                                          a.ctx, outer_kind(a.le), &a.m, &a.req,
                                          lg, rg);
            case LO::kSemiJoin:
              if (a.req.require_row_position) {
                return {};
              }
              return MergeJoinAlternative(a.le.predicate, a.ch[0], a.ch[1],
                                          a.ctx, JK::kSemi, &a.m, &a.req, lg,
                                          rg);
            case LO::kAntiJoin:
              if (a.req.require_row_position ||
                  a.le.join_type == static_cast<uint8_t>(JK::kNullAwareAnti)) {
                return {};
              }
              return MergeJoinAlternative(a.le.predicate, a.ch[0], a.ch[1],
                                          a.ctx, JK::kAnti, &a.m, &a.req, lg,
                                          rg);
            default:
              return {};
          }
        });
    addj_ops(
        "band_join", {LO::kJoin, LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin},
        [is_mark_or_single, outer_kind](const RA& a) -> Alts {
          if (a.req.require_row_position) {
            return {};
          }
          const GroupId lg = ResolveChildGroup(a.m, a.ch[0], a.le, 0);
          const GroupId rg = ResolveChildGroup(a.m, a.ch[1], a.le, 1);
          switch (a.le.operation) {
            case LO::kJoin:
              if (is_mark_or_single(a.le)) {
                return {};
              }
              return BandJoinAlternative(a.le.predicate, a.ch[0], a.ch[1],
                                         JK::kInner, a.ctx, &a.m, lg, rg);
            case LO::kOuterJoin:
              return BandJoinAlternative(a.le.predicate, a.ch[0], a.ch[1],
                                         outer_kind(a.le), a.ctx, &a.m, lg, rg);
            case LO::kSemiJoin:
              return BandJoinAlternative(a.le.predicate, a.ch[0], a.ch[1],
                                         JK::kSemi, a.ctx, &a.m, lg, rg);
            case LO::kAntiJoin:
              if (a.le.join_type == static_cast<uint8_t>(JK::kNullAwareAnti)) {
                return {};
              }
              return BandJoinAlternative(a.le.predicate, a.ch[0], a.ch[1],
                                         JK::kAnti, a.ctx, &a.m, lg, rg);
            default:
              return {};
          }
        });
    addj_ops(
        "index_join", {LO::kJoin, LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin},
        [is_mark_or_single, outer_kind](const RA& a) -> Alts {
          if (a.req.require_row_position) {
            return {};
          }
          const GroupId lg = ResolveChildGroup(a.m, a.ch[0], a.le, 0);
          switch (a.le.operation) {
            case LO::kJoin:
              if (is_mark_or_single(a.le)) {
                return {};
              }
              return JoinAlternatives(a.m, a.le.children[1], a.le.predicate,
                                      a.ch[0], a.ch[1], a.ctx, false, true,
                                      false, JK::kInner, false, {}, false, lg);
            case LO::kOuterJoin: {
              const JK ok = outer_kind(a.le);
              if (ok != JK::kLeftOuter) {
                return {};
              }
              return JoinAlternatives(a.m, a.le.children[1], a.le.predicate,
                                      a.ch[0], a.ch[1], a.ctx, false, true,
                                      false, ok, true, {}, false, lg);
            }
            case LO::kSemiJoin:
              return JoinAlternatives(a.m, a.le.children[1], a.le.predicate,
                                      a.ch[0], a.ch[1], a.ctx, false, true,
                                      false, JK::kSemi, true, {}, false, lg);
            case LO::kAntiJoin:
              if (a.le.join_type == static_cast<uint8_t>(JK::kNullAwareAnti)) {
                return {};
              }
              return JoinAlternatives(a.m, a.le.children[1], a.le.predicate,
                                      a.ch[0], a.ch[1], a.ctx, false, true,
                                      false, JK::kAnti, true, {}, false, lg);
            default:
              return {};
          }
        });
    addj("late_materialization_join", d::Join(),
         [is_mark_or_single](const RA& a) {
           if (is_mark_or_single(a.le)) {
             return Alts{};
           }
           return LateMaterializationAlternative(a.m, a.le.children[1],
                                                 a.le.predicate, a.ch[0],
                                                 a.ch[1], a.req, a.ctx);
         });
    addj_ops(
        "nested_loop_join",
        {LO::kJoin, LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin,
         LO::kCrossJoin},
        [is_mark_or_single, outer_kind](const RA& a) -> Alts {
          switch (a.le.operation) {
            case LO::kJoin: {
              if (is_mark_or_single(a.le)) {
                return {};
              }
              const Expr pred = a.le.predicate.value_or(nullptr);
              if (pred && !IsConstTrue(pred)) {
                return BatchNestedLoopFor(a.le.predicate, a.ch[0], a.ch[1],
                                          std::nullopt, true, &a.ctx, &a.m);
              }
              if (a.m.HasBinarySpanningGraph() &&
                  a.m.HasColumnEqualityConjunct()) {
                return {};
              }
              return JoinAlternatives(a.m, a.le.children[1], a.le.predicate,
                                      a.ch[0], a.ch[1], a.ctx, false, false,
                                      true);
            }
            case LO::kCrossJoin:
              return (a.m.HasBinarySpanningGraph() &&
                      a.m.HasColumnEqualityConjunct())
                         ? Alts{}
                         : JoinAlternatives(a.m, a.le.children[1], std::nullopt,
                                            a.ch[0], a.ch[1], a.ctx, false,
                                            false, true);
            case LO::kOuterJoin: {
              if (a.le.join_type > 2 || !a.le.predicate || !*a.le.predicate) {
                return {};
              }
              const auto* ir = a.ctx.implementation_rules;
              const bool allow_equi =
                  ir != nullptr && !ir->Contains("hash_join");
              return BatchNestedLoopFor(a.le.predicate, a.ch[0], a.ch[1],
                                        outer_kind(a.le), false, &a.ctx, &a.m,
                                        allow_equi);
            }
            case LO::kSemiJoin:
              return BatchNestedLoopFor(
                  a.le.predicate, a.ch[0],
                  QualifyExistenceInput(a.le.predicate, a.ch[0], a.ch[1]),
                  JK::kSemi, false, &a.ctx, &a.m);
            case LO::kAntiJoin:
              if (!a.le.predicate || !*a.le.predicate) {
                return {};
              }
              return BatchNestedLoopFor(
                  a.le.predicate, a.ch[0],
                  QualifyExistenceInput(a.le.predicate, a.ch[0], a.ch[1]),
                  a.le.join_type == static_cast<uint8_t>(JK::kNullAwareAnti)
                      ? JK::kNullAwareAnti
                      : JK::kAnti,
                  false, &a.ctx, &a.m);
            default:
              return {};
          }
        });
    return built;
  }();
  return rules;
}

std::optional<cascades::GroupCardinality> EstimateLogicalLeafCardinality(
    const cascades::Memo& memo, cascades::GroupId group,
    const cascades::LogicalExpression& expr,
    const cascades::RuleContext& context) {
  if (group >= memo.GroupCount()) {
    return std::nullopt;
  }
  const c::Group& grp = memo.Get(group);
  switch (expr.operation) {
    case LO::kValues:
      return c::GroupCardinality{.rows = ToD(expr.ValuesRows().size()),
                                 .filter_version = grp.filter_version,
                                 .overridden = false};
    case LO::kDummyScan:
      return c::GroupCardinality{.rows = 1.0,
                                 .filter_version = grp.filter_version,
                                 .overridden = false};
    case LO::kCteConsumer: {
      if (!expr.children.empty() || context.active_ctes == nullptr) {
        return std::nullopt;
      }
      // Defer to an inlined 1-child kCteConsumer in the same group when
      // present so GroupCardinality uses exact base-table statistics.
      if (rg::any_of(grp.expressions, [](const LE& other) {
            return other.operation == LO::kCteConsumer &&
                   other.children.size() == 1;
          })) {
        return std::nullopt;
      }
      const auto it = context.active_ctes->find(expr.cte_id);
      if (it == context.active_ctes->end()) {
        return std::nullopt;
      }
      double emit = it->second.producer_rows;
      if (grp.filter && !IsConstTrue(grp.filter) &&
          !relational_detail::ContainsQuery(grp.filter)) {
        if (it->second.producer_plan) {
          const std::string alias =
              !expr.table.empty()
                  ? expr.table
                  : (grp.relations.size() == 1 ? grp.relations[0]
                                               : expr.cte_name);
          const Schema sc = BuildAliasedCteSchema(
              it->second.producer_plan->GetSchema(), alias);
          emit = EstimateSharedCteFilteredRows(
              it->second.producer_plan->GetStats(), sc, grp.filter, emit,
              &context);
        } else {
          emit = IsConstFalseOrNull(grp.filter)
                     ? 0.0
                     : (emit > 0.0 ? std::min(emit, std::max(1.0, emit * 0.25))
                                   : 0.0);
        }
      }
      return c::GroupCardinality{.rows = emit,
                                 .filter_version = grp.filter_version,
                                 .overridden = false};
    }
    case LO::kDerivedPlan: {
      const Plan& dp = expr.derived_plan;
      if (!dp) {
        return std::nullopt;
      }
      double emit = ToD(dp->EmitRowCount());
      const bool is_shared_cte =
          dp->NodeKind() == PlanKind::kRelationRename &&
          static_cast<const RelationRenamePlan*>(dp.get())->IsSharedCte();
      if (is_shared_cte && grp.filter && !IsConstTrue(grp.filter) &&
          !relational_detail::ContainsQuery(grp.filter)) {
        emit = EstimateSharedCteFilteredRows(dp->GetStats(), dp->GetSchema(),
                                             grp.filter, emit, &context);
      }
      return c::GroupCardinality{.rows = emit,
                                 .filter_version = grp.filter_version,
                                 .overridden = false};
    }
    case LO::kVectorSearch: {
      if (expr.vector_search == nullptr) {
        return std::nullopt;
      }
      const std::string rel = ResolveScanRelation(grp, expr.table, context);
      const std::string& out_rel =
          (grp.relations.size() == 1 && !grp.relations[0].empty())
              ? grp.relations[0]
              : rel;
      double est = ToD(expr.vector_search->top_k);
      const Table* tbl = nullptr;
      const TS* st = nullptr;
      if (!rel.empty()) {
        tbl = context.tables.at(rel).get();
        st = context.statistics.at(rel).get();
        const Schema& sc = tbl->GetSchema();
        const double base =
            st->IsMeasured()
                ? ToD(st->LiveRows())
                : (st->Rows() > 0
                       ? ToD(st->Rows())
                       : ToD(plan_detail::EstimateUnmeasuredTableRows(*tbl)));
        double filtered = base;
        if (expr.vector_search->pushed_where &&
            !IsConstTrue(expr.vector_search->pushed_where)) {
          filtered =
              (st->IsMeasured() && st->LiveRows() != st->Rows())
                  ? LiveFilteredRows(*st, sc, expr.vector_search->pushed_where,
                                     &context)
                  : base * Selectivity(*st, sc,
                                       expr.vector_search->pushed_where,
                                       &context);
        }
        est = std::min(est, std::max(0.0, filtered));
      }
      if (grp.filter && !IsConstTrue(grp.filter) &&
          !relational_detail::ContainsQuery(grp.filter)) {
        if (IsConstFalseOrNull(grp.filter)) {
          est = 0.0;
        } else if (est > 0.0 && tbl != nullptr && st != nullptr) {
          const Schema& base_sc = tbl->GetSchema();
          const Schema vs_sc =
              VectorSearchPlan::BuildOutputSchema(base_sc, out_rel);
          const size_t emit_rows =
              std::max<size_t>(1U, static_cast<size_t>(std::ceil(est)));
          const TS vs_st = VectorSearchPlan::BuildOutputStats(*st, base_sc,
                                                              vs_sc, emit_rows);
          Expr pf = RewriteQualifiers(grp.filter, base_sc.Name(), vs_sc.Name());
          if (!rel.empty()) {
            pf = RewriteQualifiers(pf, rel, vs_sc.Name());
          }
          const double pf_sel =
              std::clamp(Selectivity(vs_st, vs_sc, pf, &context), 0.0, 1.0);
          est *= pf_sel;
        } else if (est > 0.0) {
          est *= 0.25;
        }
      }
      return c::GroupCardinality{.rows = est,
                                 .filter_version = grp.filter_version,
                                 .overridden = false};
    }
    case LO::kScan: {
      if (grp.sample_barrier) {
        return std::nullopt;
      }
      const std::string rel = ResolveScanRelation(grp, expr.table, context);
      if (rel.empty()) {
        return std::nullopt;
      }
      const Table& tbl = *context.tables.at(rel);
      const TS& st = *context.statistics.at(rel);
      const Schema& sc = tbl.GetSchema();
      // The group's filter is qualified by its own relation, which differs
      // from the resolved context key for an aliased scan even when that
      // alias also names another context table.
      const std::string& out_rel =
          (grp.relations.size() == 1 && !grp.relations[0].empty() &&
           grp.relations[0] != rel)
              ? grp.relations[0]
              : rel;
      Expr raw_f = RewriteQualifiers(grp.filter, out_rel, sc.Name());
      if (out_rel != rel) {
        raw_f = RewriteQualifiers(raw_f, rel, sc.Name());
      }
      const Expr filter = IsConstTrue(raw_f) ? nullptr : std::move(raw_f);
      if (filter && IsConstFalseOrNull(filter)) {
        return c::GroupCardinality{.rows = 0.0,
                                   .filter_version = grp.filter_version,
                                   .overridden = false};
      }
      double rows = 0.0;
      if (!st.IsMeasured() && st.Rows() == 0) {
        const double base = ToD(plan_detail::EstimateUnmeasuredTableRows(tbl));
        rows = filter
                   ? std::max(0.0, base * Selectivity(st, sc, filter, &context))
                   : base;
      } else {
        rows = filter ? LiveFilteredRows(st, sc, filter, &context)
                      : ToD(st.LiveRows());
      }
      return c::GroupCardinality{.rows = rows,
                                 .filter_version = grp.filter_version,
                                 .overridden = false};
    }
    default:
      return std::nullopt;
  }
}

std::optional<cascades::GroupCardinality> EstimateLogicalOperatorCardinality(
    const cascades::Memo& memo, cascades::GroupId group,
    const cascades::LogicalExpression& expr,
    const std::vector<cascades::BestPlan>& children,
    const cascades::RuleContext& context) {
  if (group >= memo.GroupCount()) {
    return std::nullopt;
  }
  const uint64_t fver = memo.Get(group).filter_version;
  const auto make_gc = [&](double rows) {
    return c::GroupCardinality{
        .rows = std::isfinite(rows) ? std::max(0.0, rows) : rows,
        .filter_version = fver,
        .overridden = false};
  };
  switch (expr.operation) {
    case LO::kScan:
    case LO::kValues:
    case LO::kDummyScan:
    case LO::kDerivedPlan:
    case LO::kVectorSearch:
      return EstimateLogicalLeafCardinality(memo, group, expr, context);
    case LO::kCteAnchor:
      if (children.size() != 2) {
        return std::nullopt;
      }
      return make_gc(children[1].estimated_rows);
    case LO::kCteProducer:
      if (children.size() != 1) {
        return std::nullopt;
      }
      return make_gc(children[0].estimated_rows);
    case LO::kCteConsumer:
      if (children.size() == 1) {
        return make_gc(children[0].estimated_rows);
      }
      return EstimateLogicalLeafCardinality(memo, group, expr, context);
    case LO::kEmpty:
      return make_gc(0.0);
    case LO::kProjection:
    case LO::kSort:
      if (children.size() != 1) {
        return std::nullopt;
      }
      return make_gc(children[0].estimated_rows);
    case LO::kSelection: {
      if (children.size() != 1 || !children[0].plan) {
        return std::nullopt;
      }
      const BP& ch = children[0];
      if (!expr.predicate || !*expr.predicate || IsConstTrue(*expr.predicate)) {
        return make_gc(ch.estimated_rows);
      }
      const Expr& pred = *expr.predicate;
      if (IsConstFalseOrNull(pred)) {
        return make_gc(0.0);
      }
      if (ChildAlreadyEnforcesPredicate(ch.plan, pred)) {
        return make_gc(ch.estimated_rows);
      }
      const TS& cst = ch.plan->GetStats();
      const Schema& csc = ch.plan->GetSchema();
      if (cst.IsMeasured() && cst.LiveRows() > 0 &&
          std::fabs(ToD(cst.LiveRows()) - ch.estimated_rows) < 0.5) {
        return make_gc(LiveFilteredRows(cst, csc, pred, &context));
      }
      return make_gc(ch.estimated_rows * Selectivity(cst, csc, pred, &context));
    }
    case LO::kAggregation: {
      if (children.size() != 1 || !children[0].plan) {
        return std::nullopt;
      }
      const BP& ch = children[0];
      const Exprs& gkeys =
          expr.grouping_sets.empty() ? expr.partition_by : expr.grouping_sets;
      const double groups =
          gkeys.empty()
              ? 1.0
              : ((ch.plan->GetStats().Rows() == 0 && ch.estimated_rows > 0.0)
                     ? ch.estimated_rows
                     : std::min(ch.estimated_rows,
                                EstimateDistinctRows(ch.plan, gkeys)));
      if (!expr.predicate || !*expr.predicate || IsConstTrue(*expr.predicate)) {
        return make_gc(groups);
      }
      if (IsConstFalseOrNull(*expr.predicate)) {
        return make_gc(0.0);
      }
      AggregatePayload pl;
      pl.group_keys.reserve(gkeys.size());
      for (size_t i = 0; i < gkeys.size(); ++i) {
        const Expr& k = gkeys[i];
        pl.group_keys.emplace_back(
            IsCol(k) ? AsCol(k).name : "group_key_" + std::to_string(i), k);
      }
      pl.aggregates = expr.target_list;
      pl.having = *expr.predicate;
      pl.estimated_groups = groups;
      const HashAggregatePlan agg(ch.plan, std::move(pl));
      return make_gc(ToD(agg.EmitRowCount()));
    }
    case LO::kDistinct: {
      if (children.size() != 1 || !children[0].plan) {
        return std::nullopt;
      }
      const BP& ch = children[0];
      if (ch.estimated_rows <= 0.0) {
        return make_gc(0.0);
      }
      if (ch.plan->GetStats().Rows() == 0) {
        return make_gc(ch.estimated_rows);
      }
      const Schema& sc = ch.plan->GetSchema();
      Exprs cols;
      if (!expr.target_list.empty()) {
        cols.reserve(expr.target_list.size());
        for (const auto& it : expr.target_list) {
          cols.push_back(it.expression);
        }
      } else {
        cols.reserve(sc.ColumnCount());
        for (size_t i = 0; i < sc.ColumnCount(); ++i) {
          cols.push_back(ColumnValueExp(sc.GetColumn(i).Name()));
        }
      }
      return make_gc(
          std::min(ch.estimated_rows, EstimateDistinctRows(ch.plan, cols)));
    }
    case LO::kLimit: {
      if (children.size() != 1) {
        return std::nullopt;
      }
      const BP& ch = children[0];
      if (expr.with_ties && expr.limit_count.has_value() &&
          *expr.limit_count != 0) {
        if (const auto sort = std::dynamic_pointer_cast<SortPlan>(ch.plan)) {
          Exprs kexprs;
          kexprs.reserve(sort->Keys().size());
          for (const SortKey& k : sort->Keys()) {
            kexprs.push_back(k.expression);
          }
          return make_gc(ToD(TopNPlan::EstimateOutputRows(
              RowEstimate(ch.estimated_rows), &sort->Child()->GetStats(),
              &sort->Child()->GetSchema(), kexprs, expr.limit_count,
              expr.limit_offset, true)));
        }
        return make_gc(LimitOutputRows(ch.estimated_rows, std::nullopt,
                                       expr.limit_offset));
      }
      return make_gc(LimitOutputRows(ch.estimated_rows, expr.limit_count,
                                     expr.limit_offset));
    }
    case LO::kTopN: {
      if (children.size() != 1 || !children[0].plan) {
        return std::nullopt;
      }
      const BP& ch = children[0];
      Exprs kexprs;
      kexprs.reserve(expr.target_list.size());
      for (const NE& it : expr.target_list) {
        kexprs.push_back(it.expression);
      }
      return make_gc(ToD(TopNPlan::EstimateOutputRows(
          RowEstimate(ch.estimated_rows), &ch.plan->GetStats(),
          &ch.plan->GetSchema(), kexprs, expr.limit_count, expr.limit_offset,
          expr.with_ties)));
    }
    case LO::kWindow: {
      if (children.size() != 1 || !children[0].plan) {
        return std::nullopt;
      }
      const BP& ch = children[0];
      if (!expr.ranking_limit.has_value()) {
        return make_gc(ch.estimated_rows);
      }
      return make_gc(ToD(WindowPlan::EstimateOutputRows(
          RowEstimate(ch.estimated_rows), &ch.plan->GetStats(),
          &ch.plan->GetSchema(), expr.target_list, expr.ranking_limit)));
    }
    case LO::kUnion:
    case LO::kUnionAll:
    case LO::kIntersect:
    case LO::kIntersectAll:
    case LO::kExcept:
    case LO::kExceptAll: {
      if (children.empty()) {
        return make_gc(0.0);
      }
      if (expr.operation == LO::kUnionAll) {
        double sum = 0.0;
        for (const BP& kp : children) {
          sum += std::isfinite(kp.estimated_rows)
                     ? std::max(0.0, kp.estimated_rows)
                     : kp.estimated_rows;
        }
        return make_gc(sum);
      }
      using SO = SetOperationKind;
      const SO so = expr.operation == LO::kUnion          ? SO::kUnion
                    : expr.operation == LO::kIntersect    ? SO::kIntersect
                    : expr.operation == LO::kIntersectAll ? SO::kIntersectAll
                    : expr.operation == LO::kExcept       ? SO::kExcept
                                                          : SO::kExceptAll;
      std::vector<SetOperationPlan::BranchCardInput> inputs;
      inputs.reserve(children.size());
      for (const BP& kp : children) {
        inputs.push_back(SetOperationPlan::BranchCardInput{
            .rows = RowEstimate(kp.estimated_rows),
            .stats = kp.plan ? &kp.plan->GetStats() : nullptr,
            .schema = kp.plan ? &kp.plan->GetSchema() : nullptr});
      }
      return make_gc(ToD(SetOperationPlan::EstimateOutputRows(so, inputs)));
    }
    case LO::kUnnest: {
      if (children.size() > 1) {
        return std::nullopt;
      }
      const size_t in_rows =
          children.empty() ? 1 : RowEstimate(children[0].estimated_rows);
      const TS* cs = (!children.empty() && children[0].plan)
                         ? &children[0].plan->GetStats()
                         : nullptr;
      const Schema* sc = (!children.empty() && children[0].plan)
                             ? &children[0].plan->GetSchema()
                             : nullptr;
      return make_gc(ToD(UnnestPlan::EstimateOutputRows(
          in_rows, cs, sc, expr.predicate.value_or(nullptr),
          expr.join_type == static_cast<uint8_t>(JK::kLeftOuter))));
    }
    case LO::kRecursiveCte: {
      if (children.size() > 2) {
        return std::nullopt;
      }
      const size_t anchor_rows =
          children.empty() ? 1 : RowEstimate(children[0].estimated_rows);
      const std::optional<size_t> rec_rows =
          (children.size() == 2 && children[1].plan &&
           children[1].plan->GetStats().IsMeasured())
              ? std::optional<size_t>(RowEstimate(children[1].estimated_rows))
              : std::nullopt;
      auto ds = expr.depth_spec;
      if (!ds && expr.depth_limit > 0) {
        ds =
            RecursiveDepthSpec{.column = "depth",
                               .lower = 0,
                               .upper = static_cast<int64_t>(expr.depth_limit)};
      }
      return make_gc(
          ToD(RecursiveCtePlan::EstimateOutputRows(anchor_rows, rec_rows, ds)));
    }
    case LO::kApply: {
      if (children.size() != 1 && children.size() != 2) {
        return std::nullopt;
      }
      const std::optional<size_t> inner_rows =
          children.size() == 2
              ? std::optional<size_t>(RowEstimate(children[1].estimated_rows))
              : std::nullopt;
      const bool inner_measured = children.size() == 2 && children[1].plan &&
                                  children[1].plan->GetStats().IsMeasured();
      return make_gc(ToD(ApplyPlan::EstimateOutputRows(
          RowEstimate(children[0].estimated_rows),
          static_cast<JK>(expr.join_type), inner_rows, inner_measured,
          expr.relational_statement.get(),
          expr.predicate.has_value() && *expr.predicate != nullptr)));
    }
    case LO::kSample: {
      if (children.size() != 1 || !expr.sample_size) {
        return std::nullopt;
      }
      const TableSampleSpec spec{.method = expr.sample_method,
                                 .unit = expr.sample_unit,
                                 .size = expr.sample_size,
                                 .repeatable_seed = expr.sample_seed,
                                 .partition_by = expr.partition_by,
                                 .with_weight = expr.sample_with_weight,
                                 .weight_alias = expr.sample_weight_alias};
      return make_gc(ToD(SamplePlan::EstimateOutputRows(
          RowEstimate(children[0].estimated_rows), spec)));
    }
    case LO::kCrossJoin:
    case LO::kJoin:
    case LO::kOuterJoin:
    case LO::kSemiJoin:
    case LO::kAntiJoin:
      break;
  }
  if (children.size() != 2 || !children[0].plan || !children[1].plan) {
    return std::nullopt;
  }
  JK kind = JK::kInner;
  Expr pred = expr.predicate.value_or(nullptr);
  switch (expr.operation) {
    case LO::kCrossJoin:
      kind = JK::kInner;
      pred = nullptr;
      break;
    case LO::kJoin:
      kind = expr.join_type == static_cast<uint8_t>(JK::kMark)
                 ? JK::kMark
                 : (expr.join_type == static_cast<uint8_t>(JK::kSingle)
                        ? JK::kSingle
                        : JK::kInner);
      break;
    case LO::kOuterJoin:
      kind = expr.join_type == 1
                 ? JK::kRightOuter
                 : (expr.join_type == 2 ? JK::kFullOuter : JK::kLeftOuter);
      break;
    case LO::kSemiJoin:
      kind = JK::kSemi;
      break;
    case LO::kAntiJoin:
      kind = expr.join_type == static_cast<uint8_t>(JK::kNullAwareAnti)
                 ? JK::kNullAwareAnti
                 : JK::kAnti;
      break;
    default:
      return std::nullopt;
  }
  const BP& left = children[0];
  const BP& right = children[1];
  const Schema& lsc = left.plan->GetSchema();
  const Schema& rsc = right.plan->GetSchema();
  const bool allow_cross_transitive =
      kind != JK::kNullAwareAnti &&
      !(kind == JK::kMark && expr.mark_null_aware);
  const EquiSplit eq = SplitEquiJoin(pred, lsc, rsc, true, false, left.plan,
                                     right.plan, allow_cross_transitive);
  const auto is_redundant_nn = [&](const Expr& conj) {
    if (!conj || conj->Type() != TT::kUnaryExp) {
      return false;
    }
    const auto& u = conj->AsUnaryExpression();
    if (u.Op() != UnaryOperation::kIsNotNull || !u.Child() ||
        u.Child()->Type() != TT::kColumnValue) {
      return false;
    }
    const CN& col = u.Child()->AsColumnValue().GetColumnName();
    const int loff = lsc.Offset(col);
    const int roff = rsc.Offset(col);
    for (size_t i = 0; i < eq.lcols.size() && i < eq.rcols.size(); ++i) {
      if (i < eq.null_safe.size() && eq.null_safe[i]) {
        continue;
      }
      if ((loff >= 0 && lsc.Offset(eq.lcols[i]) == loff) ||
          (roff >= 0 && rsc.Offset(eq.rcols[i]) == roff)) {
        return true;
      }
    }
    return false;
  };
  Exprs card_res;
  card_res.reserve(eq.residuals.size());
  for (const Expr& conj : eq.residuals) {
    if (!is_redundant_nn(conj) &&
        !IsRedundantEquiJoinConj(left.plan, lsc, conj) &&
        !IsRedundantEquiJoinConj(right.plan, rsc, conj)) {
      card_res.push_back(conj);
    }
  }
  const JoinCardEstimate jce =
      EstimateJoinOutput(kind, left, right, eq.pairs, CombineOrNull(card_res),
                         &eq.null_safe, &context, &memo);
  double out_rows = ToD(jce.out_rows);
  const auto& mg = memo.Get(group);
  const bool want_lp = !EnvFlagEnabled("TINYLAMB_DISABLE_LPBOUND");
  const bool any_null_safe =
      rg::any_of(eq.null_safe, [](bool ns) noexcept { return ns; });
  if (kind == JK::kInner &&
      (expr.operation == LO::kCrossJoin ||
       (expr.operation == LO::kJoin && expr.join_type == 0)) &&
      mg.HasBaseCardinality() && !mg.sample_barrier &&
      mg.relations.size() >= 2 &&
      mg.relations.size() <= stats::kMaxLpQueryRels) {
    // Verify the logical subtree contains only pure inner/cross joins over
    // base scans (so empty outer/anti-join sides cannot make an inner-join
    // CE/LpBound unsound). Flatten and deduplicate conjuncts so coverage and
    // cache-freshness checks inspect each conjunct once.
    Exprs lp_preds;
    StrSet seen_lp;
    const auto add_lp_pred = [&](const Expr& e) {
      if (e) {
        DedupAppend(&lp_preds, &seen_lp, SplitConjuncts(e));
      }
    };
    for (const Expr& c : memo.ConjunctsWithin(mg.rel_bits)) {
      add_lp_pred(c);
    }
    add_lp_pred(pred);
    auto is_pure_inner = [&](auto&& self, GroupId g, int depth) -> bool {
      if (g == c::kInvalidGroup || g >= memo.GroupCount() || depth > 24) {
        return false;
      }
      const auto& grp = memo.Get(g);
      if (!grp.HasBaseCardinality()) {
        return false;
      }
      if (grp.relations.size() == 1) {
        return grp.tag.empty() && rg::any_of(grp.expressions, [](const LE& e) {
                 return e.operation == LO::kScan;
               });
      }
      const LE* chosen = nullptr;
      for (const LE& e : grp.expressions) {
        if (e.operation == LO::kOuterJoin || e.operation == LO::kSemiJoin ||
            e.operation == LO::kAntiJoin || e.operation == LO::kApply ||
            e.operation == LO::kUnion || e.operation == LO::kUnionAll ||
            e.operation == LO::kIntersect || e.operation == LO::kIntersectAll ||
            e.operation == LO::kExcept || e.operation == LO::kExceptAll ||
            e.operation == LO::kAggregation || e.operation == LO::kWindow) {
          return false;
        }
        if (chosen == nullptr && e.children.size() == 2 &&
            (e.operation == LO::kCrossJoin ||
             (e.operation == LO::kJoin && e.join_type == 0))) {
          chosen = &e;
        }
      }
      if (chosen == nullptr) {
        return false;
      }
      if (chosen->predicate && *chosen->predicate) {
        add_lp_pred(*chosen->predicate);
      }
      return self(self, chosen->children[0], depth + 1) &&
             self(self, chosen->children[1], depth + 1);
    };
    if (is_pure_inner(is_pure_inner, left.group, 0) &&
        is_pure_inner(is_pure_inner, right.group, 0)) {
      // `join_ce` handles cross-relation non-equi residuals (via CS2 direct
      // pair evaluation and `EstimateResidualNonEqSelectivity`, matching
      // DPhyp) plus base-group scan filters. Inspect ALL non-equi conjuncts in
      // `lp_preds` (including child join predicates and `memo.ConjunctsWithin`
      // for 3+ table joins), not just top-level `card_res`, so constant,
      // volatile/subquery, unpushed single-relation, `IS NOT DISTINCT FROM`,
      // and unprimed residuals are never overlooked.
      const auto resolve_rel_col = [&](const Expr& e, size_t* out_ri,
                                       slot_t* out_slot) -> bool {
        if (!IsCol(e)) {
          return false;
        }
        const CN& cn = AsCol(e);
        if (cn.name.empty() || cn.name == "*") {
          return false;
        }
        if (!cn.schema.empty()) {
          const auto it = rg::find(mg.relations, cn.schema);
          if (it == mg.relations.end()) {
            return false;
          }
          const auto tit = context.tables.find(*it);
          if (tit == context.tables.end() || tit->second == nullptr) {
            return false;
          }
          const int off = tit->second->GetSchema().Offset(CN("", cn.name));
          if (off < 0) {
            return false;
          }
          *out_ri = ToSz(it - mg.relations.begin());
          *out_slot = ToSlot(off);
          return true;
        }
        size_t found_ri = mg.relations.size();
        slot_t found_slot = 0;
        for (size_t ri = 0; ri < mg.relations.size(); ++ri) {
          const auto tit = context.tables.find(mg.relations[ri]);
          if (tit == context.tables.end() || tit->second == nullptr) {
            continue;
          }
          const int off = tit->second->GetSchema().Offset(CN("", cn.name));
          if (off >= 0) {
            if (found_ri < mg.relations.size()) {
              return false;
            }
            found_ri = ri;
            found_slot = ToSlot(off);
          }
        }
        if (found_ri >= mg.relations.size()) {
          return false;
        }
        *out_ri = found_ri;
        *out_slot = found_slot;
        return true;
      };
      Bools is_join_equi(lp_preds.size(), false);
      std::set<std::pair<size_t, slot_t>> equi_cols;
      for (size_t i = 0; i < lp_preds.size(); ++i) {
        const Expr& conj = lp_preds[i];
        if (!IsBin(conj) || conj->AsBinaryExpression().Op() != BO::kEquals) {
          continue;
        }
        const auto& b = conj->AsBinaryExpression();
        size_t r1 = 0;
        size_t r2 = 0;
        slot_t c1 = 0;
        slot_t c2 = 0;
        if (resolve_rel_col(b.Left(), &r1, &c1) &&
            resolve_rel_col(b.Right(), &r2, &c2) && r1 != r2) {
          const Column& m1 =
              context.tables.at(mg.relations[r1])->GetSchema().GetColumn(c1);
          const Column& m2 =
              context.tables.at(mg.relations[r2])->GetSchema().GetColumn(c2);
          if (m1.Type() == m2.Type() &&
              (m1.Type() != VT::kInt64 || m1.IsUnsigned() == m2.IsUnsigned()) &&
              CollationOf(m1.GetCollation()) ==
                  CollationOf(m2.GetCollation())) {
            is_join_equi[i] = true;
            equi_cols.emplace(r1, c1);
            equi_cols.emplace(r2, c2);
          }
        }
      }
      bool card_res_covered = true;
      bool sub_null_safe = any_null_safe;
      Exprs multi_rel_res;
      for (size_t i = 0; i < lp_preds.size(); ++i) {
        if (is_join_equi[i]) {
          continue;
        }
        const Expr& conj = lp_preds[i];
        if (!conj || IsConstTrue(conj)) {
          continue;
        }
        if (IsBin(conj) &&
            conj->AsBinaryExpression().Op() == BO::kIsNotDistinctFrom) {
          sub_null_safe = true;
          break;
        }
        if (conj->Type() == TT::kUnaryExp) {
          const auto& u = conj->AsUnaryExpression();
          size_t ri = 0;
          slot_t slot = 0;
          if (u.Op() == UnaryOperation::kIsNotNull &&
              resolve_rel_col(u.Child(), &ri, &slot) &&
              equi_cols.contains({ri, slot})) {
            continue;
          }
        }
        if (IsRedundantEquiJoinConj(left.plan, lsc, conj) ||
            IsRedundantEquiJoinConj(right.plan, rsc, conj)) {
          continue;
        }
        if (IsConstFalseOrNull(conj) || ExpressionContainsQuery(conj) ||
            ContainsVolatileCall(conj)) {
          card_res_covered = false;
          break;
        }
        uint16_t mask = 0;
        for (const CN& cn : conj->TouchedColumns()) {
          size_t ri = 0;
          slot_t slot = 0;
          if (resolve_rel_col(ColumnValueExp(cn), &ri, &slot)) {
            mask |= static_cast<uint16_t>(uint16_t{1} << ri);
          }
        }
        const int rel_cnt = std::popcount(mask);
        if (rel_cnt >= 2) {
          multi_rel_res.push_back(conj);
          continue;
        }
        bool in_base_filter = false;
        if (rel_cnt == 1) {
          const size_t ri = ToSz(std::countr_zero(mask));
          const GroupId sg = memo.FindGroup({mg.relations[ri]});
          if (sg != c::kInvalidGroup && sg < memo.GroupCount() &&
              memo.Get(sg).filter) {
            const StrSet base_texts =
                ExprTextSet(SplitConjuncts(memo.Get(sg).filter));
            in_base_filter = base_texts.contains(conj->ToString());
          }
        }
        if (!in_base_filter) {
          card_res_covered = false;
          break;
        }
      }
      const bool want_ce = card_res_covered && !sub_null_safe &&
                           !static_cast<bool>(context.cardinality_oracle);
      bool cache_untagged = mg.tag.empty();
      if (want_ce && cache_untagged && !multi_rel_res.empty() &&
          context.ce_cache != nullptr) {
        bool was_primed = false;
        Exprs primed;
        {
          std::lock_guard<std::mutex> lk(context.ce_cache->mu);
          was_primed = context.ce_cache->primed;
          if (was_primed) {
            primed = context.ce_cache->primed_conjs;
          }
        }
        if (was_primed) {
          StrSet primed_texts;
          for (const Expr& pc : primed) {
            for (const Expr& fc : SplitConjuncts(pc)) {
              if (fc) {
                primed_texts.insert(fc->ToString());
              }
            }
          }
          for (const Expr& conj : multi_rel_res) {
            if (!primed_texts.contains(conj->ToString())) {
              cache_untagged = false;
              break;
            }
          }
        }
      }
      const JoinCeOutcome outcome = TryEvalCachedOrLocalJoinCeAndLpBound(
          context.ce_cache, memo, mg.relations, lp_preds, mg.rel_bits,
          cache_untagged, want_ce, want_lp, context);
      if (want_ce && outcome.ce.source != JoinCeSource::kNone &&
          std::isfinite(outcome.ce.rows) && outcome.ce.rows >= 0.0) {
        out_rows = outcome.ce.rows;
      }
      if (want_lp && outcome.lp_bound.has_value() &&
          std::isfinite(*outcome.lp_bound) && *outcome.lp_bound >= 0.0) {
        out_rows = std::min(out_rows, *outcome.lp_bound);
      }
    }
  }
  return c::GroupCardinality{.rows = out_rows,
                             .filter_version = mg.filter_version,
                             .overridden = false};
}

std::optional<LpBoundSnapshot> BuildLpBoundSnapshot(
    const cascades::Memo& memo, const std::vector<std::string>& rels,
    const std::vector<Expression>& conj_exprs,
    const cascades::RuleContext& context) {
  if (rels.size() < 2 || rels.size() > stats::kMaxLpQueryRels) {
    return std::nullopt;
  }
  LpBoundSnapshot snap;
  snap.rels.reserve(rels.size());
  std::unordered_map<std::string, uint8_t> rel_to_idx;
  rel_to_idx.reserve(rels.size() * 2);
  std::vector<const Table*> tbls(rels.size(), nullptr);
  std::vector<const TS*> sts(rels.size(), nullptr);
  std::vector<std::optional<uint64_t>> deltas(rels.size());
  std::vector<std::vector<Expr>> rel_filters(rels.size());
  for (const std::string& rel : rels) {
    if (!memo.ContainsRelation({rel})) {
      return std::nullopt;
    }
    const GroupId sg = memo.FindGroup({rel});
    if (sg == c::kInvalidGroup || sg >= memo.GroupCount()) {
      return std::nullopt;
    }
    const auto bit = memo.RelBits({rel}).MinBit();
    if (!bit.has_value()) {
      return std::nullopt;
    }
    const auto idx = static_cast<uint8_t>(snap.rels.size());
    rel_to_idx.emplace(rel, idx);
    LpBoundRelSnap rs;
    rs.rel_bit = *bit;
    const auto& sgrp = memo.Get(sg);
    const bool is_base_scan =
        sgrp.tag.empty() && !sgrp.sample_barrier && !sgrp.branch_local &&
        rg::any_of(sgrp.expressions,
                   [](const LE& e) { return e.operation == LO::kScan; });
    const auto tit = context.tables.find(rel);
    const auto sit = context.statistics.find(rel);
    if (is_base_scan && tit != context.tables.end() && tit->second != nullptr &&
        sit != context.statistics.end() && sit->second != nullptr) {
      const Table& tbl = *tit->second;
      const TS& bst = *sit->second;
      const uint64_t gen = bst.LayoutGeneration();
      if (bst.IsMeasured() && !bst.IsSampled() && gen != 0) {
        const std::optional<uint64_t> delta_opt =
            tbl.UnanalyzedMutationUpperBound(gen);
        if (delta_opt.has_value()) {
          const double base_rows =
              RoundUpAdd(ToD(bst.Rows()), static_cast<double>(*delta_opt));
          if (std::isfinite(base_rows)) {
            rs.valid = true;
            rs.base_rows = base_rows;
            tbls[idx] = &tbl;
            sts[idx] = &bst;
            deltas[idx] = delta_opt;
            if (sgrp.filter) {
              CollectFilterConjuncts(sgrp.filter, &rel_filters[idx]);
            }
          }
        }
      }
    }
    snap.rels.push_back(std::move(rs));
  }
  auto resolve_col = [&](const Expr& e, uint8_t* out_r,
                         uint16_t* out_c) -> bool {
    if (!e || e->Type() != TT::kColumnValue) {
      return false;
    }
    const CN& cn = e->AsColumnValue().GetColumnName();
    if (cn.name.empty() || cn.name == "*") {
      return false;
    }
    if (!cn.schema.empty()) {
      const auto it = rel_to_idx.find(cn.schema);
      if (it == rel_to_idx.end() || tbls[it->second] == nullptr) {
        return false;
      }
      const int off = tbls[it->second]->GetSchema().Offset(CN("", cn.name));
      if (off < 0) {
        return false;
      }
      *out_r = it->second;
      *out_c = static_cast<uint16_t>(off);
      return true;
    }
    bool found = false;
    for (uint8_t i = 0; i < snap.rels.size(); ++i) {
      if (tbls[i] == nullptr) {
        continue;
      }
      const int off = tbls[i]->GetSchema().Offset(CN("", cn.name));
      if (off >= 0) {
        if (found) {
          return false;
        }
        *out_r = i;
        *out_c = static_cast<uint16_t>(off);
        found = true;
      }
    }
    return found;
  };
  for (const Expr& raw : conj_exprs) {
    if (!raw) {
      continue;
    }
    for (const Expr& c : SplitConjuncts(raw)) {
      if (!c || c->Type() != TT::kBinaryExp) {
        continue;
      }
      const auto& bin = c->AsBinaryExpression();
      if (bin.Op() != BO::kEquals) {
        continue;
      }
      uint8_t r1 = 0;
      uint8_t r2 = 0;
      uint16_t c1 = 0;
      uint16_t c2 = 0;
      if (!resolve_col(bin.Left(), &r1, &c1) ||
          !resolve_col(bin.Right(), &r2, &c2) || r1 == r2) {
        continue;
      }
      const Column& m1 = tbls[r1]->GetSchema().GetColumn(c1);
      const Column& m2 = tbls[r2]->GetSchema().GetColumn(c2);
      if (m1.Type() != m2.Type() ||
          (m1.Type() == VT::kInt64 && m1.IsUnsigned() != m2.IsUnsigned()) ||
          CollationOf(m1.GetCollation()) != CollationOf(m2.GetCollation())) {
        continue;
      }
      snap.eqs.push_back(LpBoundEqSnap{.r1 = r1, .c1 = c1, .r2 = r2, .c2 = c2});
    }
  }
  if (snap.eqs.empty()) {
    return snap;
  }
  // Populate per-relation single-column and composite norms for referenced
  // cols.
  for (uint8_t i = 0; i < snap.rels.size(); ++i) {
    if (!snap.rels[i].valid || tbls[i] == nullptr || sts[i] == nullptr) {
      continue;
    }
    const Table& tbl = *tbls[i];
    const TS& bst = *sts[i];
    const Schema& phys = tbl.GetSchema();
    std::vector<uint16_t> used_slots;
    for (const LpBoundEqSnap& eq : snap.eqs) {
      if (eq.r1 == i) used_slots.push_back(eq.c1);
      if (eq.r2 == i) used_slots.push_back(eq.c2);
    }
    rg::sort(used_slots);
    used_slots.erase(rg::unique(used_slots).begin(), used_slots.end());
    const std::optional<uint64_t> delta_opt = deltas[i];
    const double delta_rows = static_cast<double>(delta_opt.value_or(0));
    const LpShape sh{.unexpanded = true,
                     .layout_fresh = delta_opt.has_value(),
                     .delta_rows = delta_opt,
                     .base_table = &tbl,
                     .base_stats = &bst,
                     .filter_conjs = {}};
    for (const uint16_t slot : used_slots) {
      if (slot >= bst.Columns() || !bst.Column(slot).IsMeasured()) {
        continue;
      }
      const ColumnStats& cs = bst.Column(slot);
      bool uniq = phys.GetColumn(slot).GetConstraint().IsUnique() &&
                  phys.GetColumn(slot).Type() != VT::kDouble;
      if (!uniq && phys.GetColumn(slot).Type() != VT::kDouble) {
        for (size_t ii = 0; ii < tbl.IndexCount(); ++ii) {
          const Index& idx = tbl.GetIndex(ii);
          if (idx.IsUnique() && idx.sc_.key_.size() == 1 &&
              idx.sc_.key_.front() == slot) {
            uniq = true;
            break;
          }
        }
      }
      double l1 = RoundUpAdd(ToD(cs.NonNullCount()), delta_rows);
      double l2 = 0.0;
      double l4 = 0.0;
      double linf = 0.0;
      bool ne = false;
      bool le = false;
      const stats::JoinKeyNorms ext =
          bst.ExtractSoundJoinKeyNorms(slot, tbl, delta_opt);
      if (ext.exact_upper || ext.linf_exact_upper) {
        l1 = std::min(l1, ext.l1);
        linf = ext.linf;
        le = ext.linf_exact_upper;
        if (ext.exact_upper) {
          l2 = ext.l2;
          l4 = ext.l4;
          ne = true;
        }
      }
      if (uniq) {
        const double base_l1 = ToD(cs.NonNullCount());
        const stats::JoinKeyNorms uniq_base{
            .l1 = base_l1,
            .l2 = SoundL2Upper(cs, base_l1, sh, /*proven_unique=*/true),
            .linf = SoundLinfUpper(cs, base_l1, sh, /*proven_unique=*/true),
            .exact_upper = true,
            .l4 = SoundL4Upper(cs, base_l1, sh, /*proven_unique=*/true),
            .linf_exact_upper = true,
        };
        const stats::JoinKeyNorms ur =
            stats::RelaxJoinKeyNormsForDelta(uniq_base, delta_rows);
        if (ur.exact_upper) {
          l1 = std::min(l1, ur.l1);
          l2 = (ne && l2 > 0.0) ? std::min(l2, ur.l2) : ur.l2;
          l4 = (ne && l4 > 0.0) ? std::min(l4, ur.l4) : ur.l4;
          linf = (le && linf > 0.0) ? std::min(linf, ur.linf) : ur.linf;
          ne = true;
          le = true;
        }
      }
      TightenNormsFromConditionalLp(tbl, bst, slot, rel_filters[i], &l1, &l2,
                                    &l4, &linf, &ne, &le);
      snap.rels[i].cols.push_back(
          LpBoundRelSnap::ColNorm{.slot = slot,
                                  .l1 = l1,
                                  .l2 = l2,
                                  .l4 = l4,
                                  .linf = linf,
                                  .exact_upper = ne,
                                  .linf_exact_upper = le});
    }
    if (used_slots.size() >= 2) {
      stats::JoinKeyNorms cn;
      if (LookupCompositeLpNorms(tbl, bst, used_slots, &cn)) {
        snap.rels[i].comps.push_back(
            LpBoundRelSnap::CompNorm{.slots = used_slots,
                                     .l1 = cn.l1,
                                     .l2 = cn.l2,
                                     .l4 = cn.l4,
                                     .linf = cn.linf,
                                     .exact_upper = cn.exact_upper,
                                     .linf_exact_upper = cn.linf_exact_upper});
      }
      if (bst.ExtendedStats() != nullptr) {
        for (const ExtendedStatEntry& entry : *bst.ExtendedStats()) {
          if (entry.is_sampled || entry.cols.size() < 2 ||
              entry.cols == used_slots ||
              !rg::all_of(entry.cols, [&](uint16_t s) {
                return rg::binary_search(used_slots, s);
              })) {
            continue;
          }
          if (LookupCompositeLpNorms(tbl, bst, entry.cols, &cn)) {
            snap.rels[i].comps.push_back(LpBoundRelSnap::CompNorm{
                .slots = entry.cols,
                .l1 = cn.l1,
                .l2 = cn.l2,
                .l4 = cn.l4,
                .linf = cn.linf,
                .exact_upper = cn.exact_upper,
                .linf_exact_upper = cn.linf_exact_upper});
          }
        }
      }
    }
  }
  return snap;
}

std::optional<double> EvalLpBoundSnapshotSubset(
    const LpBoundSnapshot& snap, const plan_ir::RelBitSet& subset_bits) {
  std::array<uint8_t, stats::kMaxLpQueryRels> snap_to_sub{};
  snap_to_sub.fill(stats::kMaxLpQueryRels);
  std::array<uint8_t, stats::kMaxLpQueryRels> sub_to_snap{};
  uint8_t n = 0;
  for (uint8_t i = 0; i < snap.rels.size(); ++i) {
    if (!subset_bits.Test(snap.rels[i].rel_bit)) {
      continue;
    }
    if (!snap.rels[i].valid || n >= stats::kMaxLpQueryRels) {
      return std::nullopt;
    }
    snap_to_sub[i] = n;
    sub_to_snap[n] = i;
    ++n;
  }
  if (n < 2) {
    return std::nullopt;
  }
  // Build (sub_rel, slot) equivalence classes strictly from subset-internal
  // eqs.
  std::vector<uint32_t> node_keys;
  node_keys.reserve(snap.eqs.size() * 2);
  auto encode_rc = [](uint8_t r, uint16_t c) noexcept -> uint32_t {
    return (static_cast<uint32_t>(r) << 16U) | c;
  };
  for (const LpBoundEqSnap& eq : snap.eqs) {
    if (eq.r1 >= snap.rels.size() || eq.r2 >= snap.rels.size() ||
        snap_to_sub[eq.r1] >= n || snap_to_sub[eq.r2] >= n) {
      continue;
    }
    node_keys.push_back(encode_rc(snap_to_sub[eq.r1], eq.c1));
    node_keys.push_back(encode_rc(snap_to_sub[eq.r2], eq.c2));
  }
  if (node_keys.empty()) {
    return std::nullopt;
  }
  rg::sort(node_keys);
  node_keys.erase(rg::unique(node_keys).begin(), node_keys.end());
  auto find_node = [&](uint8_t r, uint16_t c) -> size_t {
    const uint32_t k = encode_rc(r, c);
    const auto it = rg::lower_bound(node_keys, k);
    return (it != node_keys.end() && *it == k)
               ? static_cast<size_t>(it - node_keys.begin())
               : node_keys.size();
  };
  std::vector<size_t> parent(node_keys.size());
  for (size_t i = 0; i < parent.size(); ++i) {
    parent[i] = i;
  }
  auto dsu_find = [&](size_t x) -> size_t {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  };
  for (const LpBoundEqSnap& eq : snap.eqs) {
    if (eq.r1 >= snap.rels.size() || eq.r2 >= snap.rels.size() ||
        snap_to_sub[eq.r1] >= n || snap_to_sub[eq.r2] >= n) {
      continue;
    }
    const size_t a = dsu_find(find_node(snap_to_sub[eq.r1], eq.c1));
    const size_t b = dsu_find(find_node(snap_to_sub[eq.r2], eq.c2));
    if (a != b) {
      parent[b] = a;
    }
  }
  std::vector<uint8_t> root_to_var(node_keys.size(), stats::kMaxLpQueryVars);
  uint8_t num_vars = 0;
  for (size_t i = 0; i < node_keys.size(); ++i) {
    const size_t rt = dsu_find(i);
    if (root_to_var[rt] == stats::kMaxLpQueryVars &&
        num_vars < stats::kMaxLpQueryVars) {
      root_to_var[rt] = num_vars++;
    }
  }

  stats::LpBoundQuery q;
  q.num_vars = num_vars;
  q.num_rels = n;
  for (uint8_t i = 0; i < n; ++i) {
    const LpBoundRelSnap& rs = snap.rels[sub_to_snap[i]];
    q.rel_l1[i] = rs.base_rows;
    q.rel_key_masks[i] = 0;
    for (const LpBoundRelSnap::ColNorm& cn : rs.cols) {
      const size_t ni = find_node(i, cn.slot);
      if (ni >= node_keys.size()) {
        continue;
      }
      q.rel_l1[i] = std::min(q.rel_l1[i], cn.l1);
      const uint8_t vid = root_to_var[dsu_find(ni)];
      if (vid >= num_vars) {
        continue;
      }
      const uint32_t vbit = uint32_t{1} << vid;
      q.rel_key_masks[i] |= vbit;
      if ((cn.exact_upper || cn.linf_exact_upper) && cn.linf > 0.0) {
        q.constraints.push_back({i, vbit, 0, cn.linf});
      }
      if (cn.exact_upper && cn.l4 > 0.0) {
        q.constraints.push_back({i, vbit, 1, cn.l4});
      }
      if (cn.exact_upper && cn.l2 > 0.0) {
        q.constraints.push_back({i, vbit, 2, cn.l2});
      }
    }
    for (const LpBoundRelSnap::CompNorm& cm : rs.comps) {
      uint32_t mask = 0;
      bool all_in = true;
      for (const uint16_t s : cm.slots) {
        const size_t ni = find_node(i, s);
        if (ni >= node_keys.size()) {
          all_in = false;
          break;
        }
        const uint8_t vid = root_to_var[dsu_find(ni)];
        if (vid >= num_vars) {
          all_in = false;
          break;
        }
        mask |= uint32_t{1} << vid;
      }
      if (!all_in || mask == 0) {
        continue;
      }
      q.rel_l1[i] = std::min(q.rel_l1[i], cm.l1);
      if ((cm.exact_upper || cm.linf_exact_upper) && cm.linf > 0.0) {
        q.constraints.push_back({i, mask, 0, cm.linf});
      }
      if (cm.exact_upper && cm.l4 > 0.0) {
        q.constraints.push_back({i, mask, 1, cm.l4});
      }
      if (cm.exact_upper && cm.l2 > 0.0) {
        q.constraints.push_back({i, mask, 2, cm.l2});
      }
    }
  }
  return stats::ComputeLpBoundQueryUpperBound(q);
}

}  // namespace tinylamb
