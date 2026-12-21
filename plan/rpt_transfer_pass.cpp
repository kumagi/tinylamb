/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/rpt_transfer_pass.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <unordered_map>
#include <utility>

#include "common/join_kind.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "expression/unary_expression.hpp"
#include "table/table.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

struct ColumnOrigin {
  size_t leaf_idx{std::numeric_limits<size_t>::max()};
  slot_t leaf_slot{0};
  slot_t subtree_slot{0};
  ValueType type{ValueType::kNull};
  uint8_t collation{0};
  bool is_unsigned{false};
  bool valid{false};
};

struct TransferLeaf {
  uint64_t leaf;
  size_t subtree;
};

struct JoinComponent {
  std::vector<TransferLeaf> leaves;
  std::vector<RptGraphNode> nodes;
  std::vector<RptGraphEdge> edges;
  std::vector<std::vector<slot_t>> u_src_slots;
  std::vector<std::vector<slot_t>> v_src_slots;
  std::vector<const LambOp*> edge_joins;
};

bool HasNonTrivialKeyRange(const HighScan& scan) noexcept {
  if (!scan.begin.empty() || !scan.end.empty() || !scan.points.empty() ||
      !scan.peek.empty() || static_cast<bool>(scan.where)) {
    return true;
  }
  for (const HighScan::Range& r : scan.ranges) {
    if (!r.begin_key.empty() || !r.end_key.empty()) {
      return true;
    }
  }
  return false;
}

bool CompatibleOrigins(const ColumnOrigin& l, const ColumnOrigin& r,
                       bool allow_extended_key_types) noexcept {
  if (!l.valid || !r.valid || l.leaf_idx == r.leaf_idx || l.type != r.type ||
      l.is_unsigned != r.is_unsigned) {
    return false;
  }
  const Collation lc = CollationOf(l.collation), rc = CollationOf(r.collation);
  const bool l_ci = lc == Collation::kCaseInsensitive;
  const bool r_ci = rc == Collation::kCaseInsensitive;
  if (allow_extended_key_types) {
    if (l_ci != r_ci) {
      return false;
    }
  } else if (l_ci || r_ci) {
    return false;
  }
  return lc == Collation::kNone || rc == Collation::kNone || lc == rc;
}

struct TransferAnalysis {
  const HighProgram& high;
  bool allow_extended_key_types{false};
  std::vector<size_t> nested;
  std::vector<bool> visited;
  std::unordered_map<uint64_t, size_t> references;
  std::vector<size_t> users;

  std::vector<ColumnOrigin> TraceOrigins(
      size_t id, JoinComponent* comp, std::optional<size_t>* single_leaf_out) {
    const auto code = high.Instructions();
    const auto& node = code[id];
    const auto& schema = node.schema;
    std::vector<ColumnOrigin> origins(schema.ColumnCount());
    if (visited[id]) return origins;
    visited[id] = true;
    const auto boundary = [&] {
      for (const auto& edge : node.inputs) nested.push_back(edge.producer);
      return origins;
    };
    if (node.shared_cte || !node.regions.empty() || users[id] > 1)
      return boundary();
    const auto& card = high.Cardinality(id);
    const size_t rows = card.rows.value_or(0);
    const auto child = [&] { return node.inputs.front().producer; };
    switch (node.op) {
      case HighOp::kScan:
      case HighOp::kIndexScan:
      case HighOp::kIndexOnlyScan: {
        if (!node.resource_id || references[node.resource_id] != 1 ||
            !node.Scan() || node.Scan()->lock_rows ||
            node.Scan()->max_rows != SIZE_MAX || node.Scan()->vector_search ||
            !high.Effects(id).CanDiscard(LambEvaluation::Scope::kRow))
          return origins;
        const auto access = card.access_rows;
        const bool index_reduced = card.rows && access && *access > 0 &&
                                   static_cast<long double>(rows) * 10.0L <
                                       static_cast<long double>(*access) * 9.0L;
        const bool filtered =
            node.op == HighOp::kScan
                ? (card.rows && rows < card.access_rows.value_or(0))
                : (index_reduced || ((!card.rows || !access || *access == 0) &&
                                     HasNonTrivialKeyRange(*node.Scan())));
        size_t est_rows = rows;
        if (est_rows == 0 && node.Scan()->table != nullptr) {
          est_rows = static_cast<size_t>(
              node.Scan()->table->BackingColumnarRowCount());
        }
        if (est_rows == 0) {
          est_rows = card.access_rows.value_or(0);
        }
        const size_t idx = comp->leaves.size();
        comp->leaves.push_back({node.resource_id, id});
        comp->nodes.push_back({est_rows, filtered, true, true});
        for (size_t c = 0; c < schema.ColumnCount(); ++c) {
          const Column& col = schema.GetColumn(c);
          const bool ok = allow_extended_key_types
                              ? IsTransferableKeyType(col)
                              : SupportsTransferKeyType(col);
          if (ok) {
            origins[c] = {.leaf_idx = idx,
                          .leaf_slot = static_cast<slot_t>(c),
                          .subtree_slot = static_cast<slot_t>(c),
                          .type = col.Type(),
                          .collation = col.GetCollation(),
                          .is_unsigned = col.IsUnsigned(),
                          .valid = true};
          }
        }
        if (single_leaf_out != nullptr) {
          *single_leaf_out = idx;
        }
        return origins;
      }

      case HighOp::kFilter:
      case HighOp::kAlias: {
        const auto& pred = node.predicate;
        if (!high.Effects(id).CanDiscard(LambEvaluation::Scope::kRow))
          return boundary();
        std::optional<size_t> leaf;
        origins = TraceOrigins(child(), comp, &leaf);
        if (leaf) {
          comp->leaves[*leaf].subtree = id;
          const bool bare =
              pred && pred->Type() == TypeTag::kUnaryExp &&
              pred->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull;
          // A real predicate can seed a transfer even before ANALYZE.
          // Unknown cardinality alone is never a reduction or an empty input.
          const auto before = high.Cardinality(child()).rows;
          const bool reduced =
              card.rows && before && rows * 10.0L < *before * 9.0L;
          const bool candidate = !bare && (!card.rows || rows <= 16384);
          if (node.op == HighOp::kFilter && pred && !node.predicate_enforced &&
              (reduced || candidate)) {
            if (card.rows) {
              comp->nodes[*leaf].est_rows = rows;
            }
            comp->nodes[*leaf].has_selective_pred = true;
          }
          if (single_leaf_out) *single_leaf_out = leaf;
        }
        return origins;
      }
      case HighOp::kDistinct:
      case HighOp::kUniqueAdjacent:
        if (!node.Distinct()->Readers().empty() ||
            !node.Distinct()->KeySlots().empty())
          return boundary();
        return TraceOrigins(child(), comp, nullptr);
      case HighOp::kMap:
      case HighOp::kReduce: {
        const auto& cols = node.op == HighOp::kReduce
                               ? node.ReduceSpec()->groups
                               : node.columns;
        if (cols.empty()) return boundary();
        const auto& input = code[child()].schema;
        // Only group keys are traced through a reduction. The filter
        // therefore drops complete groups, including their aggregate work.
        const auto scope = node.op == HighOp::kReduce
                               ? LambEvaluation::Scope::kWholeGroup
                               : LambEvaluation::Scope::kRow;
        if (!high.Effects(id).CanDiscard(scope,
                                         high.Cardinality(child()).upper_bound))
          return boundary();
        std::optional<size_t> child_leaf;
        const auto co = TraceOrigins(
            child(), comp, node.op == HighOp::kMap ? &child_leaf : nullptr);
        for (size_t i = 0; i < cols.size() && i < origins.size(); ++i) {
          const auto slot =
              high_detail::ResolveColumnExprOffset(input, cols[i].expression);
          if (slot && *slot < co.size()) {
            origins[i] = co[*slot];
            if (node.op == HighOp::kMap && child_leaf && origins[i].valid &&
                origins[i].leaf_idx == *child_leaf) {
              origins[i].subtree_slot = static_cast<slot_t>(i);
            }
          }
        }
        if (node.op == HighOp::kMap && child_leaf) {
          comp->leaves[*child_leaf].subtree = id;
          if (single_leaf_out != nullptr) {
            *single_leaf_out = child_leaf;
          }
        }
        return origins;
      }
      case HighOp::kJoin: {
        if (!node.Join() || node.inputs.size() != 2 || !node.resource_id ||
            node.Join()->lookup || node.Join()->nested_loop ||
            (node.Join()->kind != JoinKind::kInner &&
             node.Join()->kind != JoinKind::kSemi &&
             node.Join()->kind != JoinKind::kAnti &&
             node.Join()->kind != JoinKind::kLeftOuter &&
             node.Join()->kind != JoinKind::kRightOuter))
          return boundary();
        const bool is_left_preserving =
            node.Join()->kind == JoinKind::kLeftOuter ||
            node.Join()->kind == JoinKind::kAnti;
        const bool is_right_outer = node.Join()->kind == JoinKind::kRightOuter;
        const auto& lk = node.inputs[0].keys;
        const auto& rk = node.inputs[1].keys;
        if (lk.empty() || lk.size() != rk.size()) return boundary();
        std::optional<size_t> ls, rs;
        const auto lo_vec = TraceOrigins(child(), comp, &ls);
        const auto ro_vec = TraceOrigins(node.inputs[1].producer, comp, &rs);
        const auto& ns = node.Join()->null_safe;
        const bool bl = node.Join()->build_left;
        const bool df = node.HasProbeFilter();
        const size_t base = comp->edges.size();
        for (size_t ki = 0; ki < lk.size(); ++ki) {
          if (ki < ns.size() && ns[ki]) continue;
          if (lk[ki] >= lo_vec.size() || rk[ki] >= ro_vec.size()) continue;
          const auto& lo = lo_vec[lk[ki]];
          const auto& ro = ro_vec[rk[ki]];
          if (!CompatibleOrigins(lo, ro, allow_extended_key_types)) {
            continue;
          }
          size_t ei = base;
          while (ei < comp->edges.size() &&
                 (comp->edges[ei].u != lo.leaf_idx ||
                  comp->edges[ei].v != ro.leaf_idx)) {
            ++ei;
          }
          if (ei == comp->edges.size()) {
            comp->edges.push_back(
                {lo.leaf_idx,
                 ro.leaf_idx,
                 {},
                 {},
                 {},
                 !is_right_outer && ls.has_value() && bl,
                 !is_left_preserving && rs.has_value() && !bl,
                 !is_right_outer && df && ls.has_value() && bl,
                 !is_left_preserving && df && rs.has_value() && !bl,
                 /*allow_u_to_v=*/!is_right_outer,
                 /*allow_v_to_u=*/!is_left_preserving});
            comp->u_src_slots.emplace_back();
            comp->v_src_slots.emplace_back();
            comp->edge_joins.push_back(&node);
          }
          comp->edges[ei].u_slots.push_back(lo.leaf_slot);
          comp->edges[ei].v_slots.push_back(ro.leaf_slot);
          comp->u_src_slots[ei].push_back(lo.subtree_slot);
          comp->v_src_slots[ei].push_back(ro.subtree_slot);
          comp->edges[ei].key_types.push_back(lo.type);
        }
        const size_t ln = std::min(lo_vec.size(), origins.size());
        if (!is_right_outer) {
          std::copy_n(lo_vec.begin(), ln, origins.begin());
        }
        if ((node.Join()->kind == JoinKind::kInner || is_right_outer) &&
            ln < origins.size()) {
          std::copy_n(ro_vec.begin(),
                      std::min(ro_vec.size(), origins.size() - ln),
                      origins.begin() + static_cast<ptrdiff_t>(ln));
        }
        return origins;
      }

      default:
        return boundary();
    }
  }
};
void EmitTransferEdges(const JoinComponent& comp, const RptTransferOptions& opt,
                       RptTransferPlan* out) {
  if (comp.leaves.size() < 2 || comp.edges.empty()) {
    return;
  }
  ++out->components_analyzed;
  if (comp.leaves.size() == 2 && comp.edges.size() == 1) {
    const auto* join = comp.edge_joins.front();
    constexpr size_t kSmallJoinRows = 64;
    if (join->Join()->semi_reduction ||
        (join->Join()->kind == JoinKind::kInner &&
         std::ranges::all_of(comp.nodes, [](const RptGraphNode& nd) {
           return nd.est_rows > 0 && nd.est_rows <= kSmallJoinRows;
         }))) {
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
       .min_backward_dst_rows = opt.min_backward_dst_rows,
       .bloom_budget_bytes = opt.bloom_budget_bytes,
       .max_bloom_fpr = opt.max_bloom_fpr,
       .standalone_scan_cost_factor = opt.standalone_scan_cost_factor,
       .enable_cycle_pass = opt.enable_cycle_pass,
       .min_cycle_reduction = opt.min_cycle_reduction,
       .min_cycle_reduction_ratio = opt.min_cycle_reduction_ratio});
  out->edges_pruned_unselective += solved.edges_pruned_unselective;
  out->forward_edges += solved.forward_edges;
  out->backward_edges += solved.backward_edges;
  out->cycle_edges += solved.cycle_edges;
  for (RptSolvedEdge& se : solved.edges) {
    const auto* join = comp.edge_joins[se.graph_edge_idx];
    const bool piggy = se.piggyback;
    std::vector<slot_t> src_slots = se.u_is_src
                                        ? comp.u_src_slots[se.graph_edge_idx]
                                        : comp.v_src_slots[se.graph_edge_idx];
    out->edges.push_back(
        {comp.leaves[se.src_node].subtree, comp.leaves[se.src_node].leaf,
         std::move(src_slots), comp.leaves[se.dst_node].leaf,
         std::move(se.dst_key_slots), std::move(se.key_types),
         piggy ? join->resource_id : 0, piggy && se.u_is_src, se.src_est_rows,
         se.dst_est_rows, se.hop_depth, se.direction});
  }
}

}  // namespace

bool IsTransferableKeyType(const Column& col) noexcept {
  if (col.IsInterval()) {
    return false;
  }
  switch (col.Type()) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kDouble:
    case ValueType::kNumeric:
    case ValueType::kBytes:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kTime:
    case ValueType::kInterval:
      return true;
    case ValueType::kVarChar:
      return col.GetTextDomain() != TextDomain::kTimestamp;
    default:
      return false;
  }
}

bool SupportsTransferKeyType(const Column& col) noexcept {
  if (!IsTransferableKeyType(col)) {
    return false;
  }
  if (col.Type() == ValueType::kVarChar) {
    return CollationOf(col.GetCollation()) != Collation::kCaseInsensitive;
  }
  return col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate;
}

RptTransferPlan ExtractRptForwardPlan(const HighProgram& high,
                                      const RptTransferOptions& options) {
  RptTransferPlan result;
  if (!high.GetStatus().ok() || high.Instructions().empty()) return result;
  const size_t root = high.Output().producer;
  if (std::ranges::none_of(
          high.Instructions().first(root + 1), [](const auto& n) {
            return n.op == HighOp::kJoin && n.inputs.size() == 2;
          }))
    return result;
  TransferAnalysis analysis{high,   options.allow_extended_key_types,
                            {root}, std::vector<bool>(root + 1),
                            {},     std::vector<size_t>(root + 1)};
  for (const auto& node : high.Instructions()) {
    if (node.Scan()) ++analysis.references[node.resource_id];
    for (const auto& edge : node.inputs)
      if (edge.producer <= root) ++analysis.users[edge.producer];
  }
  while (!analysis.nested.empty()) {
    const auto id = analysis.nested.back();
    analysis.nested.pop_back();
    JoinComponent comp;
    analysis.TraceOrigins(id, &comp, nullptr);
    EmitTransferEdges(comp, options, &result);
  }
  return result;
}
}  // namespace tinylamb
