/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/rpt_transfer_pass.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <queue>
#include <unordered_map>
#include <utility>

#include "common/join_kind.hpp"
#include "expression/column_value.hpp"
#include "expression/rewrite.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/window_plan.hpp"

namespace tinylamb {
namespace {

bool IsTransferableKeyType(const Column& col) noexcept {
  if (col.IsUnsigned()) {
    return false;
  }
  return col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate ||
         col.Type() == ValueType::kVarChar;
}

bool IsSupportedScanLeaf(const PlanBase* node) noexcept {
  return dynamic_cast<const FullScanPlan*>(node) != nullptr ||
         dynamic_cast<const IndexScanPlan*>(node) != nullptr ||
         dynamic_cast<const IndexOnlyScanPlan*>(node) != nullptr;
}

struct ColumnOrigin {
  size_t leaf_idx{std::numeric_limits<size_t>::max()};
  slot_t leaf_slot{0};
  ValueType type{ValueType::kNull};
  bool valid{false};
};

struct LeafInfo {
  Plan leaf_plan;
  // Highest contiguous SelectionPlan / RelationRenamePlan wrapper directly
  // above `leaf_plan` (safe to pre-scan for standalone transfer).
  Plan scan_subtree;
  size_t est_rows{0};
  bool has_selective_pred{false};
  bool has_volatile_pred{false};
};

struct GraphEdge {
  size_t u{0};
  size_t v{0};
  std::vector<slot_t> u_slots;
  std::vector<slot_t> v_slots;
  std::vector<ValueType> types;
  const ProductPlan* join_plan{nullptr};
  bool u_is_left{true};
  // True when the join's build side is exclusively leaf `u` or `v`.
  bool single_leaf_left{false};
  bool single_leaf_right{false};
  bool covered_by_existing_df{false};
};

struct JoinComponent {
  std::vector<LeafInfo> leaves;
  std::vector<GraphEdge> edges;
  std::unordered_map<const PlanBase*, size_t> leaf_index_by_ptr;
};

// Recursively analyzes a subtree inside an active INNER/SEMI join component.
// Returns the per-output-column lineage map for `node`. Any non-component
// boundary node is queued into `nested_roots` for independent analysis.
std::vector<ColumnOrigin> CollectComponent(
    const Plan& node, JoinComponent* comp, std::vector<Plan>* nested_roots,
    std::optional<size_t>* single_leaf_out) {
  if (!node) {
    return {};
  }
  const Schema& schema = node->GetSchema();
  std::vector<ColumnOrigin> origins(schema.ColumnCount());

  if (IsSupportedScanLeaf(node.get())) {
    size_t idx = 0;
    if (auto it = comp->leaf_index_by_ptr.find(node.get());
        it != comp->leaf_index_by_ptr.end()) {
      idx = it->second;
    } else {
      idx = comp->leaves.size();
      comp->leaf_index_by_ptr.emplace(node.get(), idx);
      const auto* iscan = dynamic_cast<const IndexScanPlan*>(node.get());
      const auto* ioscan = dynamic_cast<const IndexOnlyScanPlan*>(node.get());
      const bool index_filtered = iscan != nullptr || ioscan != nullptr;
      const bool volatile_scan =
          (iscan != nullptr && ContainsVolatileCall(iscan->ScanPredicate())) ||
          (ioscan != nullptr && ContainsVolatileCall(ioscan->ScanPredicate()));
      const bool row_reduced = node->EmitRowCount() < node->AccessRowCount();
      comp->leaves.push_back(LeafInfo{
          .leaf_plan = node,
          .scan_subtree = node,
          .est_rows = node->EmitRowCount(),
          .has_selective_pred = index_filtered || row_reduced,
          .has_volatile_pred = volatile_scan,
      });
    }
    for (size_t c = 0; c < schema.ColumnCount(); ++c) {
      const Column& col = schema.GetColumn(c);
      if (IsTransferableKeyType(col)) {
        origins[c] = ColumnOrigin{
            .leaf_idx = idx,
            .leaf_slot = static_cast<slot_t>(c),
            .type = col.Type(),
            .valid = true,
        };
      }
    }
    if (single_leaf_out != nullptr) {
      *single_leaf_out = idx;
    }
    return origins;
  }

  if (const auto* sel = dynamic_cast<const SelectionPlan*>(node.get())) {
    std::optional<size_t> child_leaf;
    origins = CollectComponent(sel->Src(), comp, nested_roots, &child_leaf);
    if (child_leaf.has_value()) {
      LeafInfo& leaf = comp->leaves[*child_leaf];
      if (ContainsVolatileCall(sel->Predicate())) {
        leaf.has_volatile_pred = true;
      }
      leaf.scan_subtree = node;
      leaf.est_rows = node->EmitRowCount();
      leaf.has_selective_pred = true;
      if (single_leaf_out != nullptr) {
        *single_leaf_out = child_leaf;
      }
    }
    return origins;
  }

  if (const auto* ren = dynamic_cast<const RelationRenamePlan*>(node.get())) {
    std::optional<size_t> child_leaf;
    origins =
        CollectComponent(ren->GetSource(), comp, nested_roots, &child_leaf);
    if (child_leaf.has_value()) {
      LeafInfo& leaf = comp->leaves[*child_leaf];
      leaf.scan_subtree = node;
      if (single_leaf_out != nullptr) {
        *single_leaf_out = child_leaf;
      }
    }
    return origins;
  }

  if (const auto* proj = dynamic_cast<const ProjectionPlan*>(node.get())) {
    std::optional<size_t> child_leaf;
    const std::vector<ColumnOrigin> child_origins =
        CollectComponent(proj->GetSource(), comp, nested_roots, &child_leaf);
    const Schema& child_schema = proj->GetSource()->GetSchema();
    const auto& cols = proj->Columns();
    for (size_t i = 0; i < cols.size() && i < origins.size(); ++i) {
      if (!cols[i].expression ||
          cols[i].expression->NodeKind() != TypeTag::kColumnValue) {
        continue;
      }
      const auto& cv = cols[i].expression->AsColumnValue();
      const int off = child_schema.Offset(cv.GetColumnName());
      if (off >= 0 && static_cast<size_t>(off) < child_origins.size()) {
        origins[i] = child_origins[static_cast<size_t>(off)];
      }
    }
    return origins;
  }

  if (const auto* prod = dynamic_cast<const ProductPlan*>(node.get())) {
    const bool is_equi_hash =
        prod->Left() != nullptr && prod->Right() != nullptr &&
        !prod->LeftKeys().empty() &&
        prod->LeftKeys().size() == prod->RightKeys().size() &&
        (prod->Kind() == JoinKind::kInner || prod->Kind() == JoinKind::kSemi);
    if (!is_equi_hash) {
      if (prod->Left()) {
        nested_roots->push_back(prod->Left());
      }
      if (prod->Right()) {
        nested_roots->push_back(prod->Right());
      }
      return origins;
    }

    std::optional<size_t> left_single;
    std::optional<size_t> right_single;
    const std::vector<ColumnOrigin> left_origins =
        CollectComponent(prod->Left(), comp, nested_roots, &left_single);
    const std::vector<ColumnOrigin> right_origins =
        CollectComponent(prod->Right(), comp, nested_roots, &right_single);

    const Schema& lschema = prod->Left()->GetSchema();
    const Schema& rschema = prod->Right()->GetSchema();
    const auto& lkeys = prod->LeftKeys();
    const auto& rkeys = prod->RightKeys();
    const auto& null_safe = prod->KeyNullSafe();

    // Group equi-join keys that connect the same pair of leaves on this join.
    struct PairKey {
      size_t a;
      size_t b;
      bool operator==(const PairKey&) const = default;
    };
    struct PairHash {
      size_t operator()(const PairKey& k) const noexcept {
        return (k.a * 1315423911ULL) ^ (k.b + 0x9e3779b97f4a7c15ULL);
      }
    };
    std::unordered_map<PairKey, GraphEdge, PairHash> grouped;
    for (size_t ki = 0; ki < lkeys.size(); ++ki) {
      if (ki < null_safe.size() && null_safe[ki]) {
        continue;
      }
      const int loff = lschema.Offset(lkeys[ki]);
      const int roff = rschema.Offset(rkeys[ki]);
      if (loff < 0 || roff < 0 ||
          static_cast<size_t>(loff) >= left_origins.size() ||
          static_cast<size_t>(roff) >= right_origins.size()) {
        continue;
      }
      const ColumnOrigin& lo = left_origins[static_cast<size_t>(loff)];
      const ColumnOrigin& ro = right_origins[static_cast<size_t>(roff)];
      if (!lo.valid || !ro.valid || lo.leaf_idx == ro.leaf_idx ||
          lo.type != ro.type) {
        continue;
      }
      const PairKey pk{.a = lo.leaf_idx, .b = ro.leaf_idx};
      auto& ge = grouped[pk];
      if (ge.types.empty()) {
        ge.u = lo.leaf_idx;
        ge.v = ro.leaf_idx;
        ge.join_plan = prod;
        ge.u_is_left = true;
        ge.single_leaf_left = left_single.has_value();
        ge.single_leaf_right = right_single.has_value();
        ge.covered_by_existing_df = prod->PrefersDynamicFilter();
      }
      ge.u_slots.push_back(lo.leaf_slot);
      ge.v_slots.push_back(ro.leaf_slot);
      ge.types.push_back(lo.type);
    }
    for (auto& [_, ge] : grouped) {
      comp->edges.push_back(std::move(ge));
    }

    // Output schema lineage: INNER concatenates left+right; SEMI emits left.
    for (size_t i = 0; i < left_origins.size() && i < origins.size(); ++i) {
      origins[i] = left_origins[i];
    }
    if (prod->Kind() == JoinKind::kInner) {
      const size_t base = left_origins.size();
      for (size_t i = 0;
           i < right_origins.size() && (base + i) < origins.size(); ++i) {
        origins[base + i] = right_origins[i];
      }
    }
    return origins;
  }

  // Opaque boundary nodes: recurse into their children as separate components.
  if (const auto* agg = dynamic_cast<const AggregationPlan*>(node.get())) {
    if (agg->Child()) {
      nested_roots->push_back(agg->Child());
    }
  } else if (const auto* sort = dynamic_cast<const SortPlan*>(node.get())) {
    if (sort->Child()) {
      nested_roots->push_back(sort->Child());
    }
  } else if (const auto* topn = dynamic_cast<const TopNPlan*>(node.get())) {
    if (topn->Child()) {
      nested_roots->push_back(topn->Child());
    }
  } else if (const auto* lim = dynamic_cast<const LimitPlan*>(node.get())) {
    if (lim->Src()) {
      nested_roots->push_back(lim->Src());
    }
  } else if (const auto* dist = dynamic_cast<const DistinctPlan*>(node.get())) {
    if (dist->Child()) {
      nested_roots->push_back(dist->Child());
    }
  } else if (const auto* sdist =
                 dynamic_cast<const SortDistinctPlan*>(node.get())) {
    if (sdist->Child()) {
      nested_roots->push_back(sdist->Child());
    }
  } else if (const auto* win = dynamic_cast<const WindowPlan*>(node.get())) {
    if (win->GetSource()) {
      nested_roots->push_back(win->GetSource());
    }
  } else if (const auto* setop =
                 dynamic_cast<const SetOperationPlan*>(node.get())) {
    for (const Plan& ch : setop->Children()) {
      if (ch) {
        nested_roots->push_back(ch);
      }
    }
  }
  return origins;
}

void EmitTransferEdgesForComponent(const JoinComponent& comp,
                                   const RptTransferOptions& options,
                                   RptTransferPlan* out) {
  const size_t n = comp.leaves.size();
  if (n < 2 || comp.edges.empty()) {
    return;
  }
  ++out->components_analyzed;
  if (n == 2 && comp.edges.size() == 1) {
    // Semi reduction already scans the probe key domain. Repeating the
    // scan cannot benefit another join in a two-table component.
    const auto* join = comp.edges.front().join_plan;
    if ((join != nullptr) && join->PrefersSemiReduction()) {
      return;
    }
    // A small inner hash join checks the exact key set during probing.
    // When both sides are tiny, avoid publishing another filter to the
    // scan and keep all probe statistics with that single lookup.
    constexpr size_t kSmallJoinRows = 64;
    if ((join != nullptr) && join->Kind() == JoinKind::kInner &&
        std::ranges::all_of(comp.leaves, [](const LeafInfo& leaf) {
          return leaf.est_rows > 0 && leaf.est_rows <= kSmallJoinRows;
        })) {
      return;
    }
  }

  std::vector<RptGraphNode> nodes;
  nodes.reserve(n);
  for (const LeafInfo& leaf : comp.leaves) {
    nodes.push_back(RptGraphNode{
        .est_rows = leaf.est_rows,
        .has_selective_pred = leaf.has_selective_pred,
        .eligible_src = !leaf.has_volatile_pred,
        .eligible_dst = true,
    });
  }

  auto expected_build_left_for = [](const GraphEdge& ge) -> bool {
    if (ge.join_plan == nullptr) {
      return false;
    }
    if (ge.join_plan->Kind() == JoinKind::kSemi) {
      return false;
    }
    if (ge.covered_by_existing_df) {
      return ge.join_plan->DynamicFilterBuildsLeft();
    }
    const size_t left_est =
        std::max<size_t>(1, ge.join_plan->Left()->EmitRowCount()) *
        std::max<size_t>(1, ge.join_plan->Left()->GetSchema().ColumnCount());
    const size_t right_est =
        std::max<size_t>(1, ge.join_plan->Right()->EmitRowCount()) *
        std::max<size_t>(1, ge.join_plan->Right()->GetSchema().ColumnCount());
    return left_est < right_est;
  };

  std::vector<RptGraphEdge> graph_edges;
  graph_edges.reserve(comp.edges.size());
  for (const GraphEdge& ge : comp.edges) {
    const bool exp_build_left = expected_build_left_for(ge);
    const bool u_is_left = ge.u_is_left;
    const bool v_is_left = !ge.u_is_left;
    const bool u_single =
        u_is_left ? ge.single_leaf_left : ge.single_leaf_right;
    const bool v_single =
        v_is_left ? ge.single_leaf_left : ge.single_leaf_right;

    RptGraphEdge e;
    e.u = ge.u;
    e.v = ge.v;
    e.u_slots = ge.u_slots;
    e.v_slots = ge.v_slots;
    e.key_types = ge.types;
    e.can_piggyback_u_to_v =
        ge.join_plan != nullptr && u_single && (u_is_left == exp_build_left);
    e.can_piggyback_v_to_u =
        ge.join_plan != nullptr && v_single && (v_is_left == exp_build_left);
    e.covered_by_existing_df_u_to_v =
        ge.covered_by_existing_df && u_single &&
        ge.join_plan->DynamicFilterBuildsLeft() == u_is_left;
    e.covered_by_existing_df_v_to_u =
        ge.covered_by_existing_df && v_single &&
        ge.join_plan->DynamicFilterBuildsLeft() == v_is_left;
    graph_edges.push_back(std::move(e));
  }

  RptGraphSolveOptions solve_opts;
  solve_opts.max_standalone_src_rows = options.max_standalone_src_rows;
  solve_opts.min_reduction_ratio = options.min_reduction_ratio;
  solve_opts.max_edges_per_component = options.max_edges_per_component;
  solve_opts.enable_backward = options.enable_backward;
  solve_opts.max_backward_src_rows = options.max_backward_src_rows;
  solve_opts.min_backward_dst_rows = options.min_backward_dst_rows;

  RptGraphSolveResult solved =
      SolveRptTransferGraph(nodes, graph_edges, solve_opts);
  out->edges_pruned_unselective += solved.edges_pruned_unselective;
  out->forward_edges += solved.forward_edges;
  out->backward_edges += solved.backward_edges;

  for (RptSolvedEdge& se : solved.edges) {
    const GraphEdge& ge = comp.edges[se.graph_edge_idx];
    const LeafInfo& src_leaf = comp.leaves[se.src_node];
    const LeafInfo& dst_leaf = comp.leaves[se.dst_node];

    RptTransferEdge edge;
    edge.src_subtree = src_leaf.scan_subtree;
    edge.src_leaf = src_leaf.leaf_plan.get();
    edge.dst_leaf = dst_leaf.leaf_plan.get();
    edge.src_key_slots = std::move(se.src_key_slots);
    edge.dst_key_slots = std::move(se.dst_key_slots);
    edge.key_types = std::move(se.key_types);
    if (se.piggyback && ge.join_plan != nullptr) {
      edge.producer_join = ge.join_plan;
      edge.producer_builds_left = se.u_is_src ? ge.u_is_left : !ge.u_is_left;
    }
    edge.src_est_rows = se.src_est_rows;
    edge.dst_est_rows = se.dst_est_rows;
    edge.hop_depth = se.hop_depth;
    edge.direction = se.direction;
    out->edges.push_back(std::move(edge));
  }
}

}  // namespace

RptTransferPlan ExtractRptForwardPlan(const Plan& root,
                                      const RptTransferOptions& options) {
  RptTransferPlan result;
  if (!root) {
    return result;
  }
  std::vector<Plan> worklist;
  worklist.push_back(root);
  while (!worklist.empty()) {
    Plan cur = std::move(worklist.back());
    worklist.pop_back();
    if (!cur) {
      continue;
    }
    JoinComponent comp;
    std::vector<Plan> nested_roots;
    (void)CollectComponent(cur, &comp, &nested_roots, nullptr);
    EmitTransferEdgesForComponent(comp, options, &result);
    for (Plan& nested : nested_roots) {
      worklist.push_back(std::move(nested));
    }
  }
  return result;
}

}  // namespace tinylamb
