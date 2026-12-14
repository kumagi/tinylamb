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
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/distinct_plan.hpp"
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

bool IsTransferableKeyType(const Column& col) noexcept {
  if (col.IsUnsigned() || col.IsInterval()) {
    return false;
  }
  if (col.Type() == ValueType::kVarChar) {
    return CollationOf(col.GetCollation()) != Collation::kCaseInsensitive &&
           col.GetTextDomain() != TextDomain::kTimestamp;
  }
  return col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate;
}

bool CompatibleTransferKeyMetadata(uint8_t lhs_collation, TextDomain lhs_domain,
                                   uint8_t rhs_collation,
                                   TextDomain rhs_domain) noexcept {
  const Collation lc = CollationOf(lhs_collation);
  const Collation rc = CollationOf(rhs_collation);
  if (lc == Collation::kCaseInsensitive || rc == Collation::kCaseInsensitive) {
    return false;
  }
  if (lc != Collation::kNone && rc != Collation::kNone && lc != rc) {
    return false;
  }
  if (lhs_domain == TextDomain::kTimestamp ||
      rhs_domain == TextDomain::kTimestamp) {
    return false;
  }
  return lhs_domain == TextDomain::kUnspecified ||
         rhs_domain == TextDomain::kUnspecified || lhs_domain == rhs_domain;
}

bool IsSupportedScanLeaf(const PlanBase* node) noexcept {
  if (node == nullptr) {
    return false;
  }
  const PlanKind kind = node->NodeKind();
  return kind == PlanKind::kFullScan || kind == PlanKind::kIndexScan ||
         kind == PlanKind::kIndexOnlyScan;
}

struct ColumnOrigin {
  size_t leaf_idx{std::numeric_limits<size_t>::max()};
  slot_t leaf_slot{0};
  ValueType type{ValueType::kNull};
  uint8_t collation{0};
  TextDomain text_domain{TextDomain::kUnspecified};
  bool valid{false};
};

struct LeafInfo {
  Plan leaf_plan;
  // Highest contiguous SelectionPlan / RelationRenamePlan wrapper directly
  // above `leaf_plan` (safe to pre-scan for standalone transfer).
  Plan scan_subtree;
  size_t est_rows{0};
  bool has_selective_pred{false};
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
      const bool index_filtered = node->NodeKind() == PlanKind::kIndexScan ||
                                  node->NodeKind() == PlanKind::kIndexOnlyScan;
      const bool row_reduced = node->EmitRowCount() < node->AccessRowCount();
      comp->leaves.push_back(LeafInfo{
          .leaf_plan = node,
          .scan_subtree = node,
          .est_rows = node->EmitRowCount(),
          .has_selective_pred = index_filtered || row_reduced,
      });
    }
    for (size_t c = 0; c < schema.ColumnCount(); ++c) {
      const Column& col = schema.GetColumn(c);
      if (IsTransferableKeyType(col)) {
        origins[c] = ColumnOrigin{
            .leaf_idx = idx,
            .leaf_slot = static_cast<slot_t>(c),
            .type = col.Type(),
            .collation = col.GetCollation(),
            .text_domain = col.GetTextDomain(),
            .valid = true,
        };
      }
    }
    if (single_leaf_out != nullptr) {
      *single_leaf_out = idx;
    }
    return origins;
  }

  switch (node->NodeKind()) {
    case PlanKind::kSelection: {
      const auto* sel = static_cast<const SelectionPlan*>(node.get());
      std::optional<size_t> child_leaf;
      origins = CollectComponent(sel->Src(), comp, nested_roots, &child_leaf);
      if (child_leaf.has_value()) {
        LeafInfo& leaf = comp->leaves[*child_leaf];
        leaf.scan_subtree = node;
        leaf.est_rows = node->EmitRowCount();
        leaf.has_selective_pred = true;
        if (single_leaf_out != nullptr) {
          *single_leaf_out = child_leaf;
        }
      }
      return origins;
    }
    case PlanKind::kRelationRename: {
      const auto* ren = static_cast<const RelationRenamePlan*>(node.get());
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
    case PlanKind::kProjection: {
      const auto* proj = static_cast<const ProjectionPlan*>(node.get());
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
    case PlanKind::kProduct: {
      const auto* prod = static_cast<const ProductPlan*>(node.get());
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

      // Group equi-join keys that connect the same pair of leaves on this
      // join.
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
            lo.type != ro.type ||
            !CompatibleTransferKeyMetadata(lo.collation, lo.text_domain,
                                           ro.collation, ro.text_domain)) {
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
    // Opaque boundary nodes: recurse into their children as separate
    // components.
    case PlanKind::kAggregation: {
      if (const Plan& ch =
              static_cast<const AggregationPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kGroupBy: {
      if (const Plan& ch =
              static_cast<const GroupByPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kMinMaxIndex: {
      if (const Plan& ch =
              static_cast<const MinMaxIndexPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kIndexSkipScan: {
      if (const Plan& ch =
              static_cast<const IndexSkipScanPlan*>(node.get())->GetSource()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kSort: {
      if (const Plan& ch = static_cast<const SortPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kIncrementalSort: {
      if (const Plan& ch =
              static_cast<const IncrementalSortPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kTopN: {
      if (const Plan& ch = static_cast<const TopNPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kLimit: {
      if (const Plan& ch = static_cast<const LimitPlan*>(node.get())->Src()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kDistinct: {
      if (const Plan& ch =
              static_cast<const DistinctPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kSortDistinct: {
      if (const Plan& ch =
              static_cast<const SortDistinctPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kWindow: {
      if (const Plan& ch =
              static_cast<const WindowPlan*>(node.get())->GetSource()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kSample: {
      if (const Plan& ch =
              static_cast<const SamplePlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kUnnest: {
      if (const Plan& ch =
              static_cast<const UnnestPlan*>(node.get())->Child()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kApply: {
      const auto* apply = static_cast<const ApplyPlan*>(node.get());
      if (apply->Child()) {
        nested_roots->push_back(apply->Child());
      }
      if (apply->InnerChild()) {
        nested_roots->push_back(apply->InnerChild());
      }
      break;
    }
    case PlanKind::kRecursiveCte: {
      const auto* cte = static_cast<const RecursiveCtePlan*>(node.get());
      if (cte->Child()) {
        nested_roots->push_back(cte->Child());
      }
      if (cte->RecursiveChild()) {
        nested_roots->push_back(cte->RecursiveChild());
      }
      break;
    }
    case PlanKind::kMergeJoin: {
      const auto* mj = static_cast<const MergeJoinPlan*>(node.get());
      if (mj->Left()) {
        nested_roots->push_back(mj->Left());
      }
      if (mj->Right()) {
        nested_roots->push_back(mj->Right());
      }
      break;
    }
    case PlanKind::kBandJoin: {
      const auto* bj = static_cast<const BandJoinPlan*>(node.get());
      if (bj->Left()) {
        nested_roots->push_back(bj->Left());
      }
      if (bj->Right()) {
        nested_roots->push_back(bj->Right());
      }
      break;
    }
    case PlanKind::kZigZagJoin: {
      const auto* zz = static_cast<const ZigZagJoinPlan*>(node.get());
      if (zz->Left()) {
        nested_roots->push_back(zz->Left());
      }
      if (zz->Right()) {
        nested_roots->push_back(zz->Right());
      }
      break;
    }
    case PlanKind::kLateMaterializationJoin: {
      if (const Plan& ch =
              static_cast<const LateMaterializationJoinPlan*>(node.get())
                  ->Left()) {
        nested_roots->push_back(ch);
      }
      break;
    }
    case PlanKind::kSetOperation: {
      const auto* setop = static_cast<const SetOperationPlan*>(node.get());
      for (const Plan& ch : setop->Children()) {
        if (ch) {
          nested_roots->push_back(ch);
        }
      }
      break;
    }
    case PlanKind::kFullScan:
    case PlanKind::kIndexScan:
    case PlanKind::kIndexOnlyScan:
    case PlanKind::kBitmapScan:
    case PlanKind::kMultiIndexCoveringScan:
    case PlanKind::kValues:
    case PlanKind::kDummyScan:
    case PlanKind::kEmpty:
    case PlanKind::kSkipScanDistinct:
    case PlanKind::kRelational:
    case PlanKind::kOther:
      break;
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
        .eligible_src = true,
        .eligible_dst = true,
    });
  }

  std::vector<RptGraphEdge> graph_edges;
  graph_edges.reserve(comp.edges.size());
  for (const GraphEdge& ge : comp.edges) {
    const bool exp_build_left =
        ge.join_plan != nullptr && ge.join_plan->BuildLeft();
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
