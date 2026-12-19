/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/rpt_transfer_pass.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <unordered_map>
#include <utility>

#include "common/join_kind.hpp"
#include "expression/column_value.hpp"
#include "expression/statement.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_skip_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/minmax_index_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/unnest_plan.hpp"
#include "plan/window_plan.hpp"
#include "plan/zigzag_join_plan.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

struct ColumnOrigin {
  size_t leaf_idx{std::numeric_limits<size_t>::max()};
  slot_t leaf_slot{0};
  ValueType type{ValueType::kNull};
  uint8_t collation{0};
  TextDomain text_domain{TextDomain::kUnspecified};
  bool valid{false};
};

struct LeafPlans {
  Plan leaf;
  Plan subtree;
};

struct JoinComponent {
  std::vector<LeafPlans> leaves;
  std::vector<RptGraphNode> nodes;
  std::vector<RptGraphEdge> edges;
  std::vector<const ProductPlan*> edge_joins;
  std::unordered_map<const PlanBase*, size_t> leaf_by_ptr;
};

bool IsTransferableKeyType(const Column& col) noexcept {
  if (col.IsUnsigned() || col.IsInterval()) {
    return false;
  }
  // Standalone OocTransferFilterBuildSink folds VarChar keys via
  // FoldCaseForCollation while DrainStringSetsToFilter builds a case-sensitive
  // filter, which would reject any probe value containing uppercase characters.
  return col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate;
}

bool CompatibleOrigins(const ColumnOrigin& l, const ColumnOrigin& r) noexcept {
  if (!l.valid || !r.valid || l.leaf_idx == r.leaf_idx || l.type != r.type) {
    return false;
  }
  const Collation lc = CollationOf(l.collation), rc = CollationOf(r.collation);
  if (lc == Collation::kCaseInsensitive || rc == Collation::kCaseInsensitive ||
      (lc != Collation::kNone && rc != Collation::kNone && lc != rc) ||
      l.text_domain == TextDomain::kTimestamp ||
      r.text_domain == TextDomain::kTimestamp) {
    return false;
  }
  return l.text_domain == TextDomain::kUnspecified ||
         r.text_domain == TextDomain::kUnspecified ||
         l.text_domain == r.text_domain;
}

template <typename T>
const T* As(const Plan& node) noexcept {
  return static_cast<const T*>(node.get());
}

std::vector<ColumnOrigin> CollectComponent(
    const Plan& node, JoinComponent* comp, std::vector<Plan>* nested,
    std::optional<size_t>* single_leaf_out) {
  if (!node) {
    return {};
  }
  const Schema& schema = node->GetSchema();
  std::vector<ColumnOrigin> origins(schema.ColumnCount());
  const auto push = [&](const Plan& ch) {
    if (ch) {
      nested->push_back(ch);
    }
  };
  const auto passthrough = [&](const Plan& child, bool selective) {
    std::optional<size_t> leaf;
    origins = CollectComponent(child, comp, nested, &leaf);
    if (leaf.has_value()) {
      comp->leaves[*leaf].subtree = node;
      if (selective) {
        comp->nodes[*leaf].est_rows = node->EmitRowCount();
        comp->nodes[*leaf].has_selective_pred = true;
      }
      if (single_leaf_out != nullptr) {
        *single_leaf_out = leaf;
      }
    }
  };

#define RPT_PUSH1(kind, T, getter) \
  case PlanKind::kind:             \
    push(As<T>(node)->getter());   \
    break
#define RPT_PUSH2(kind, T, g1, g2) \
  case PlanKind::kind:             \
    push(As<T>(node)->g1());       \
    push(As<T>(node)->g2());       \
    break

  switch (node->NodeKind()) {
    case PlanKind::kFullScan:
    case PlanKind::kIndexScan:
    case PlanKind::kIndexOnlyScan: {
      auto [it, ins] =
          comp->leaf_by_ptr.emplace(node.get(), comp->leaves.size());
      const size_t idx = it->second;
      if (ins) {
        const bool filtered = node->NodeKind() != PlanKind::kFullScan ||
                              node->EmitRowCount() < node->AccessRowCount();
        comp->leaves.push_back({node, node});
        comp->nodes.push_back({node->EmitRowCount(), filtered, true, true});
      }
      for (size_t c = 0; c < schema.ColumnCount(); ++c) {
        const Column& col = schema.GetColumn(c);
        if (IsTransferableKeyType(col)) {
          origins[c] = {.leaf_idx = idx,
                        .leaf_slot = static_cast<slot_t>(c),
                        .type = col.Type(),
                        .collation = col.GetCollation(),
                        .text_domain = col.GetTextDomain(),
                        .valid = true};
        }
      }
      if (single_leaf_out != nullptr) {
        *single_leaf_out = idx;
      }
      return origins;
    }
    case PlanKind::kSelection: {
      const auto* sel = As<SelectionPlan>(node);
      const bool is_bare_not_null =
          sel->Predicate() != nullptr &&
          sel->Predicate()->Type() == TypeTag::kUnaryExp &&
          sel->Predicate()->AsUnaryExpression().Op() ==
              UnaryOperation::kIsNotNull;
      const bool selective =
          sel->Src() == nullptr ||
          sel->EmitRowCount() * 10 < sel->Src()->EmitRowCount() * 9 ||
          (!is_bare_not_null && sel->EmitRowCount() <= 16384);
      passthrough(sel->Src(), selective);
      return origins;
    }
    case PlanKind::kRelationRename: {
      const auto* rn = As<RelationRenamePlan>(node);
      if (rn->IsSharedCte()) {
        push(rn->GetSource());
        return origins;
      }
      passthrough(rn->GetSource(), false);
      return origins;
    }
    case PlanKind::kProjection: {
      const auto* proj = As<ProjectionPlan>(node);
      std::optional<size_t> leaf;
      const auto co = CollectComponent(proj->GetSource(), comp, nested, &leaf);
      const Schema& cs = proj->GetSource()->GetSchema();
      const auto& cols = proj->Columns();
      for (size_t i = 0; i < cols.size() && i < origins.size(); ++i) {
        const Expression& e = cols[i].expression;
        if (e && e->NodeKind() == TypeTag::kColumnValue) {
          const int off = cs.Offset(e->AsColumnValue().GetColumnName());
          if (off >= 0 && static_cast<size_t>(off) < co.size()) {
            origins[i] = co[static_cast<size_t>(off)];
          }
        }
      }
      return origins;
    }
    case PlanKind::kProduct: {
      const auto* prod = As<ProductPlan>(node);
      const auto& lk = prod->LeftKeys();
      const auto& rk = prod->RightKeys();
      if (!prod->Left() || !prod->Right() || lk.empty() ||
          lk.size() != rk.size() ||
          (prod->Kind() != JoinKind::kInner &&
           prod->Kind() != JoinKind::kSemi)) {
        push(prod->Left());
        push(prod->Right());
        return origins;
      }
      std::optional<size_t> ls, rs;
      const auto lo_vec = CollectComponent(prod->Left(), comp, nested, &ls);
      const auto ro_vec = CollectComponent(prod->Right(), comp, nested, &rs);
      const Schema& lsc = prod->Left()->GetSchema();
      const Schema& rsc = prod->Right()->GetSchema();
      const auto& ns = prod->KeyNullSafe();
      const bool bl = prod->BuildLeft();
      const bool df = prod->PrefersDynamicFilter();
      const bool df_bl = prod->DynamicFilterBuildsLeft();
      const size_t base = comp->edges.size();
      for (size_t ki = 0; ki < lk.size(); ++ki) {
        if (ki < ns.size() && ns[ki]) {
          continue;
        }
        const int loff = lsc.Offset(lk[ki]), roff = rsc.Offset(rk[ki]);
        if (loff < 0 || roff < 0 ||
            static_cast<size_t>(loff) >= lo_vec.size() ||
            static_cast<size_t>(roff) >= ro_vec.size()) {
          continue;
        }
        const ColumnOrigin& lo = lo_vec[static_cast<size_t>(loff)];
        const ColumnOrigin& ro = ro_vec[static_cast<size_t>(roff)];
        if (!CompatibleOrigins(lo, ro)) {
          continue;
        }
        size_t ei = base;
        while (ei < comp->edges.size() && (comp->edges[ei].u != lo.leaf_idx ||
                                           comp->edges[ei].v != ro.leaf_idx)) {
          ++ei;
        }
        if (ei == comp->edges.size()) {
          comp->edges.push_back({lo.leaf_idx,
                                 ro.leaf_idx,
                                 {},
                                 {},
                                 {},
                                 ls.has_value() && bl,
                                 rs.has_value() && !bl,
                                 df && ls.has_value() && df_bl,
                                 df && rs.has_value() && !df_bl});
          comp->edge_joins.push_back(prod);
        }
        comp->edges[ei].u_slots.push_back(lo.leaf_slot);
        comp->edges[ei].v_slots.push_back(ro.leaf_slot);
        comp->edges[ei].key_types.push_back(lo.type);
      }
      const size_t ln = std::min(lo_vec.size(), origins.size());
      std::copy_n(lo_vec.begin(), ln, origins.begin());
      if (prod->Kind() == JoinKind::kInner && ln < origins.size()) {
        std::copy_n(ro_vec.begin(),
                    std::min(ro_vec.size(), origins.size() - ln),
                    origins.begin() + static_cast<ptrdiff_t>(ln));
      }
      return origins;
    }
    case PlanKind::kAggregation: {
      const auto* agg = As<AggregationPlan>(node);
      if (agg->GroupKeys().empty()) {
        push(agg->Child());
        return origins;
      }
      std::optional<size_t> leaf;
      const auto co = CollectComponent(agg->Child(), comp, nested, &leaf);
      const Schema& cs = agg->Child()->GetSchema();
      const auto& gkeys = agg->GroupKeys();
      for (size_t i = 0; i < gkeys.size() && i < origins.size(); ++i) {
        const Expression& e = gkeys[i].expression;
        if (e && e->NodeKind() == TypeTag::kColumnValue) {
          const int off = cs.Offset(e->AsColumnValue().GetColumnName());
          if (off >= 0 && static_cast<size_t>(off) < co.size()) {
            origins[i] = co[static_cast<size_t>(off)];
          }
        }
      }
      return origins;
    }
    case PlanKind::kGroupBy: {
      const auto* gb = As<GroupByPlan>(node);
      const auto& stmt = gb->Statement();
      auto has_window = [](const auto& self, const Expression& e) -> bool {
        if (!e) return false;
        if (e->NodeKind() == TypeTag::kWindowFunctionExp) return true;
        for (const Expression& ch : ExpressionChildren(e)) {
          if (self(self, ch)) return true;
        }
        return false;
      };
      const bool can_propagate =
          stmt != nullptr && !stmt->IsGroupAll() && !stmt->GroupBy().empty() &&
          !stmt->HasLimit() && stmt->Offset() == 0 &&
          stmt->Qualify() == nullptr &&
          std::ranges::none_of(stmt->SelectList(), [&](const auto& ne) {
            return has_window(has_window, ne.expression);
          });
      if (!can_propagate) {
        push(gb->Child());
        return origins;
      }
      std::optional<size_t> leaf;
      const auto co = CollectComponent(gb->Child(), comp, nested, &leaf);
      const Schema& cs = gb->Child()->GetSchema();
      std::vector<size_t> group_slots;
      group_slots.reserve(stmt->GroupBy().size());
      for (const Expression& ge : stmt->GroupBy()) {
        if (ge && ge->NodeKind() == TypeTag::kColumnValue) {
          const int off = cs.Offset(ge->AsColumnValue().GetColumnName());
          if (off >= 0 && static_cast<size_t>(off) < co.size()) {
            group_slots.push_back(static_cast<size_t>(off));
          }
        }
      }
      const auto& sl = stmt->SelectList();
      for (size_t i = 0; i < sl.size() && i < origins.size(); ++i) {
        const Expression& e = sl[i].expression;
        if (e && e->NodeKind() == TypeTag::kColumnValue) {
          const int off = cs.Offset(e->AsColumnValue().GetColumnName());
          if (off >= 0 && static_cast<size_t>(off) < co.size() &&
              std::ranges::find(group_slots, static_cast<size_t>(off)) !=
                  group_slots.end()) {
            origins[i] = co[static_cast<size_t>(off)];
          }
        }
      }
      return origins;
    }
      RPT_PUSH1(kMinMaxIndex, MinMaxIndexPlan, Child);
      RPT_PUSH1(kIndexSkipScan, IndexSkipScanPlan, GetSource);
      RPT_PUSH1(kSort, SortPlan, Child);
      RPT_PUSH1(kIncrementalSort, IncrementalSortPlan, Child);
      RPT_PUSH1(kTopN, TopNPlan, Child);
      RPT_PUSH1(kLimit, LimitPlan, Src);
    case PlanKind::kDistinct: {
      const auto* dist = As<DistinctPlan>(node);
      if (dist->HasDistinctOn()) {
        push(dist->Child());
        return origins;
      }
      std::optional<size_t> leaf;
      return CollectComponent(dist->Child(), comp, nested, &leaf);
    }
      RPT_PUSH1(kSortDistinct, SortDistinctPlan, Child);
      RPT_PUSH1(kWindow, WindowPlan, GetSource);
      RPT_PUSH1(kSample, SamplePlan, Child);
      RPT_PUSH1(kUnnest, UnnestPlan, Child);
      RPT_PUSH1(kLateMaterializationJoin, LateMaterializationJoinPlan, Left);
      RPT_PUSH2(kApply, ApplyPlan, Child, InnerChild);
      RPT_PUSH2(kRecursiveCte, RecursiveCtePlan, Child, RecursiveChild);
      RPT_PUSH2(kMergeJoin, MergeJoinPlan, Left, Right);
      RPT_PUSH2(kBandJoin, BandJoinPlan, Left, Right);
      RPT_PUSH2(kZigZagJoin, ZigZagJoinPlan, Left, Right);
    case PlanKind::kSetOperation:
      for (const Plan& ch : As<SetOperationPlan>(node)->Children()) {
        push(ch);
      }
      break;
    case PlanKind::kBitmapScan:
    case PlanKind::kMultiIndexCoveringScan:
    case PlanKind::kValues:
    case PlanKind::kDummyScan:
    case PlanKind::kEmpty:
    case PlanKind::kSkipScanDistinct:
    case PlanKind::kOther: {
      std::vector<size_t> slot_map;
      Plan child = node->FilterTransparentChild(&slot_map);
      if (!child) {
        break;
      }
      std::optional<size_t> leaf;
      const size_t before_nodes = comp->nodes.size();
      const auto co = CollectComponent(child, comp, nested, &leaf);
      for (size_t ni = before_nodes; ni < comp->nodes.size(); ++ni) {
        comp->nodes[ni].eligible_src = false;
      }
      for (size_t i = 0; i < slot_map.size() && i < origins.size(); ++i) {
        if (slot_map[i] < co.size()) {
          origins[i] = co[slot_map[i]];
        }
      }
      return origins;
    }
  }
#undef RPT_PUSH1
#undef RPT_PUSH2
  return origins;
}

void EmitTransferEdges(const JoinComponent& comp, const RptTransferOptions& opt,
                       RptTransferPlan* out) {
  if (comp.leaves.size() < 2 || comp.edges.empty()) {
    return;
  }
  ++out->components_analyzed;
  if (comp.leaves.size() == 2 && comp.edges.size() == 1) {
    const ProductPlan* join = comp.edge_joins.front();
    constexpr size_t kSmallJoinRows = 64;
    if (join != nullptr &&
        (join->PrefersSemiReduction() ||
         (join->Kind() == JoinKind::kInner &&
          std::ranges::all_of(comp.nodes, [](const RptGraphNode& nd) {
            return nd.est_rows > 0 && nd.est_rows <= kSmallJoinRows;
          })))) {
      return;
    }
  }
  RptGraphSolveResult solved = SolveRptTransferGraph(
      comp.nodes, comp.edges,
      {.max_standalone_src_rows = opt.max_standalone_src_rows,
       .min_reduction_ratio = opt.min_reduction_ratio,
       .max_edges_per_component = opt.max_edges_per_component,
       .enable_backward = opt.enable_backward,
       .max_backward_src_rows = opt.max_backward_src_rows,
       .min_backward_dst_rows = opt.min_backward_dst_rows});
  out->edges_pruned_unselective += solved.edges_pruned_unselective;
  out->forward_edges += solved.forward_edges;
  out->backward_edges += solved.backward_edges;
  for (RptSolvedEdge& se : solved.edges) {
    const ProductPlan* join = comp.edge_joins[se.graph_edge_idx];
    const bool piggy = se.piggyback && join != nullptr;
    out->edges.push_back(
        {comp.leaves[se.src_node].subtree, comp.leaves[se.src_node].leaf.get(),
         std::move(se.src_key_slots), comp.leaves[se.dst_node].leaf.get(),
         std::move(se.dst_key_slots), std::move(se.key_types),
         piggy ? join : nullptr, piggy && se.u_is_src, se.src_est_rows,
         se.dst_est_rows, se.hop_depth, se.direction});
  }
}

}  // namespace

RptTransferPlan ExtractRptForwardPlan(const Plan& root,
                                      const RptTransferOptions& options) {
  RptTransferPlan result;
  std::vector<Plan> worklist;
  if (root) {
    worklist.push_back(root);
  }
  while (!worklist.empty()) {
    Plan cur = std::move(worklist.back());
    worklist.pop_back();
    if (!cur) {
      continue;
    }
    JoinComponent comp;
    (void)CollectComponent(cur, &comp, &worklist, nullptr);
    EmitTransferEdges(comp, options, &result);
  }
  return result;
}

}  // namespace tinylamb
