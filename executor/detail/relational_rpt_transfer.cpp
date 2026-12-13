/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/relational_rpt_transfer.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/decision_trace.hpp"
#include "common/platform/process.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/build_input_internal.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"

namespace tinylamb::relational_detail {
namespace {

bool IsIntOrDateFilterable(const Column& col) noexcept {
  return !col.IsUnsigned() &&
         (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate);
}

// Observe all non-null int64/date keys from column `col_idx` of `rel` into
// `builder`.
void ObserveRelationIntColumn(const Relation& rel, slot_t col_idx,
                              RuntimeFilterBuilder* builder) {
  if (rel.HasColumnarOnly()) {
    for (const ColumnarChunk& chunk : rel.columnar->chunks) {
      if (chunk.rows == 0 || col_idx >= chunk.columns.size()) {
        continue;
      }
      const ColumnarColumn& cc = chunk.columns[col_idx];
      if (cc.is_uniform && !cc.is_unsigned &&
          (cc.type == ValueType::kInt64 || cc.type == ValueType::kDate)) {
        for (size_t r = 0; r < chunk.rows; ++r) {
          if (!cc.IsNull(r)) {
            builder->Observe(cc.IntAt(r));
          }
        }
      } else {
        Value val;
        for (size_t r = 0; r < chunk.rows; ++r) {
          cc.WriteValueInto(r, &val);
          if (!val.IsNull()) {
            builder->Observe(val.value.int_value);
          }
        }
      }
    }
    return;
  }
  for (const Row& row : rel.InMemoryRows()) {
    if (col_idx < row.values_.size() && !row[col_idx].IsNull()) {
      builder->Observe(row[col_idx].value.int_value);
    }
  }
}

ScanRuntimeFilter BuildScanBindingFromRptFilters(
    const std::vector<RelationalRptFilter>& filters,
    const std::vector<slot_t>& proj) {
  ScanRuntimeFilter binding;
  if (filters.empty()) {
    return binding;
  }
  // RPT+ selectivity-ordered probing: prefer RejectAll, then lowest observed
  // runtime pass rate (if already sampled), then smallest DistinctKeys.
  // Skip filters already proven unselective and dynamically bypassed.
  std::vector<size_t> order(filters.size());
  for (size_t i = 0; i < filters.size(); ++i) {
    order[i] = i;
  }
  std::ranges::sort(order, [&](size_t a, size_t b) {
    const auto& fa = filters[a].group;
    const auto& fb = filters[b].group;
    const bool ra = fa && fa->RejectsAll();
    const bool rb = fb && fb->RejectsAll();
    if (ra != rb) {
      return ra > rb;
    }
    const double pa = fa ? fa->ObservedPassRate() : -1.0;
    const double pb = fb ? fb->ObservedPassRate() : -1.0;
    if (pa >= 0.0 && pb >= 0.0 && pa != pb) {
      return pa < pb;
    }
    const size_t da = fa ? fa->DistinctKeys() : SIZE_MAX;
    const size_t db = fb ? fb->DistinctKeys() : SIZE_MAX;
    return da < db;
  });
  for (const size_t fi : order) {
    const RelationalRptFilter& rf = filters[fi];
    if (!rf.group || rf.group->empty() || rf.group->IsDynamicallyBypassed()) {
      continue;
    }
    const auto pit = std::ranges::find(proj, rf.full_col);
    if (pit == proj.end()) {
      continue;
    }
    const auto proj_slot =
        static_cast<slot_t>(std::distance(proj.begin(), pit));
    ScanRuntimeFilter entry{
        .group = rf.group,
        .column = proj_slot,
        .type = rf.type,
    };
    if (!binding.enabled()) {
      binding = std::move(entry);
    } else if (binding.extra.size() < 7) {
      binding.extra.push_back(std::move(entry));
    }
  }
  return binding;
}

}  // namespace

StatusOr<RelationalRptTransferResult> RunRelationalRptTransfer(
    TransactionContext& context, const SelectStatement& statement,
    const Scope* outer, const CteMap& ctes,
    const std::vector<Relation>& relations,
    const std::vector<bool>& base_sources,
    const std::vector<bool>& deferred_derived, const std::vector<bool>& loaded,
    const std::vector<size_t>& estimated_rows,
    const std::vector<std::vector<slot_t>>& projections,
    const std::vector<bool>& can_reuse_source, bool allow_columnar_reuse,
    const std::vector<std::vector<Expression>>& local_predicates,
    const std::vector<PredicateInfo>& predicates,
    bool has_grouped_join_fusion) {
  RelationalRptTransferResult result;
  const size_t n = relations.size();
  result.filters_per_source.resize(n);
  result.reused_relations.resize(n);

  if (n < 2 || outer != nullptr ||
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_RPT") != nullptr ||
      StatementContainsVolatileFunction(statement)) {
    return result;
  }

  // 1. Build graph nodes for all sources in this INNER join component.
  size_t eligible_dst_count = 0;
  size_t largest_unpred_base_fact = n;
  size_t largest_unpred_base_rows = 0;
  std::vector<RptGraphNode> nodes(n);
  for (size_t i = 0; i < n; ++i) {
    const bool is_direct_base = base_sources[i] && !deferred_derived[i] &&
                                !statement.Sources()[i].sample;
    const bool is_loaded_in_mem = loaded[i] && !relations[i].HasSpill();
    nodes[i].eligible_src = is_loaded_in_mem || is_direct_base;
    nodes[i].eligible_dst = !loaded[i] && is_direct_base;
    nodes[i].est_rows =
        is_loaded_in_mem ? relations[i].TotalRows() : estimated_rows[i];
    nodes[i].has_selective_pred = !local_predicates[i].empty();
    if (nodes[i].eligible_dst) {
      ++eligible_dst_count;
    }
    if (has_grouped_join_fusion && is_direct_base && !loaded[i] &&
        i < can_reuse_source.size() && !can_reuse_source[i] &&
        nodes[i].est_rows >= 32768) {
      // Do not pre-scan a non-reusable large fact table that BuildInput will
      // stream directly through a 1-pass fused grouped join or TLCS JIT path.
      nodes[i].eligible_src = false;
    }
    if (is_direct_base && !loaded[i] && local_predicates[i].empty() &&
        nodes[i].est_rows >= 32768 &&
        nodes[i].est_rows > largest_unpred_base_rows) {
      largest_unpred_base_rows = nodes[i].est_rows;
      largest_unpred_base_fact = i;
    }
  }
  if (has_grouped_join_fusion && largest_unpred_base_fact < n) {
    nodes[largest_unpred_base_fact].eligible_src = false;
  }
  if (eligible_dst_count == 0) {
    return result;
  }

  // 2. Extract 2-table non-null-safe INT64/DATE equi-join edges.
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
  std::unordered_map<PairKey, RptGraphEdge, PairHash> grouped;
  for (const PredicateInfo& pred : predicates) {
    if (!pred.resolved || pred.contains_query || pred.sources.size() != 2 ||
        !pred.expression || pred.expression->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& bin = pred.expression->AsBinaryExpression();
    if (bin.Op() != BinaryOperation::kEquals || !bin.Left() || !bin.Right() ||
        bin.Left()->Type() != TypeTag::kColumnValue ||
        bin.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    auto it = pred.sources.begin();
    const size_t s0 = *it++;
    const size_t s1 = *it;
    if (s0 >= n || s1 >= n || s0 == s1) {
      continue;
    }
    const ColumnName& lcol = bin.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rcol = bin.Right()->AsColumnValue().GetColumnName();

    std::optional<slot_t> slot_s0;
    std::optional<slot_t> slot_s1;
    const auto l_in_s0 = LocalColumnOffset(relations[s0].schema, lcol);
    const auto r_in_s1 = LocalColumnOffset(relations[s1].schema, rcol);
    if (l_in_s0.has_value() && r_in_s1.has_value()) {
      slot_s0 = static_cast<slot_t>(*l_in_s0);
      slot_s1 = static_cast<slot_t>(*r_in_s1);
    } else {
      const auto l_in_s1 = LocalColumnOffset(relations[s1].schema, lcol);
      const auto r_in_s0 = LocalColumnOffset(relations[s0].schema, rcol);
      if (l_in_s1.has_value() && r_in_s0.has_value()) {
        slot_s0 = static_cast<slot_t>(*r_in_s0);
        slot_s1 = static_cast<slot_t>(*l_in_s1);
      } else {
        continue;
      }
    }

    const Column& c0 = relations[s0].schema.GetColumn(*slot_s0);
    const Column& c1 = relations[s1].schema.GetColumn(*slot_s1);
    if (c0.Type() != c1.Type() || !IsIntOrDateFilterable(c0) ||
        !IsIntOrDateFilterable(c1)) {
      continue;
    }

    const size_t u = std::min(s0, s1);
    const size_t v = std::max(s0, s1);
    const slot_t u_slot = (u == s0) ? *slot_s0 : *slot_s1;
    const slot_t v_slot = (u == s0) ? *slot_s1 : *slot_s0;
    RptGraphEdge& ge = grouped[PairKey{.a = u, .b = v}];
    if (ge.key_types.empty()) {
      ge.u = u;
      ge.v = v;
      // Single-hop small->large Forward RFs are already built for free by
      // BuildInput's load_order loop; mark them covered so
      // SolveRptTransferGraph only pre-scans them when a Backward pass or
      // multi-hop chain needs them.
      ge.covered_by_existing_df_u_to_v =
          (nodes[u].est_rows < nodes[v].est_rows);
      ge.covered_by_existing_df_v_to_u =
          (nodes[v].est_rows < nodes[u].est_rows);
    }
    // Deduplicate identical (u_slot, v_slot) pairs.
    bool dup = false;
    for (size_t k = 0; k < ge.u_slots.size(); ++k) {
      if (ge.u_slots[k] == u_slot && ge.v_slots[k] == v_slot) {
        dup = true;
        break;
      }
    }
    if (!dup) {
      ge.u_slots.push_back(u_slot);
      ge.v_slots.push_back(v_slot);
      ge.key_types.push_back(c0.Type());
    }
  }
  if (grouped.empty()) {
    return result;
  }

  std::vector<RptGraphEdge> graph_edges;
  graph_edges.reserve(grouped.size());
  for (auto& [_, ge] : grouped) {
    graph_edges.push_back(std::move(ge));
  }

  // 3. Solve Forward (bottom-up) + Backward (top-down) transfer plan.
  RptGraphSolveOptions solve_opts;
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_RPT_BACKWARD") !=
      nullptr) {
    solve_opts.enable_backward = false;
  }
  const RptGraphSolveResult solved =
      SolveRptTransferGraph(nodes, graph_edges, solve_opts);
  if (solved.edges.empty()) {
    return result;
  }

  // Track the last incoming edge index per node so we know when a source scan
  // has received all its RPT filters and can be reused directly into
  // BuildInput without a second scan.
  std::vector<size_t> last_incoming_edge(n, SIZE_MAX);
  for (size_t ei = 0; ei < solved.edges.size(); ++ei) {
    const size_t dst = solved.edges[ei].dst_node;
    if (dst < n) {
      last_incoming_edge[dst] = ei;
    }
  }

  // Per-source scan cache: avoids re-scanning the same source when it fans out
  // to multiple outgoing edges (e.g. a root with multiple Backward children),
  // and holds reusable projected relations to hand back to BuildInput.
  struct CachedScan {
    bool valid{false};
    bool reusable_for_build{false};
    size_t filter_count{0};
    std::vector<slot_t> proj;
    Relation rel;
  };
  std::vector<CachedScan> cached_scans(n);

  // 4. Execute each solved edge in topological order.
  for (size_t ei = 0; ei < solved.edges.size(); ++ei) {
    const RptSolvedEdge& edge = solved.edges[ei];
    const size_t src = edge.src_node;
    const size_t dst = edge.dst_node;
    if (src >= n || dst >= n || edge.src_key_slots.empty()) {
      continue;
    }
    const bool src_in_memory = loaded[src] && !relations[src].HasSpill();
    const bool reusable_src = !src_in_memory && src < can_reuse_source.size() &&
                              can_reuse_source[src];

    // Cost-based Backward gate before scanning a non-reusable large source:
    // if scanning `src` cannot be reused into BuildInput, paying an extra full
    // scan of a large source solely to filter a much smaller target cannot pay
    // off.
    if (edge.direction == RptTransferDirection::kBackward && !src_in_memory &&
        !reusable_src && !cached_scans[src].valid &&
        nodes[src].est_rows > 16384 &&
        edge.dst_est_rows * 2 < nodes[src].est_rows) {
      if (auto* trace = PlanDecisionTrace::Current()) {
        trace->RecordFilter(RuntimeFilterDecision{
            .stage = "rpt_backward",
            .driver = std::to_string(src),
            .target = std::to_string(dst),
            .outcome = "declined",
            .reason = "non_reusable_large_backward_source",
            .driver_rows = nodes[src].est_rows,
            .distinct_keys = 0,
            .target_rows = edge.dst_est_rows,
        });
      }
      continue;
    }

    const Relation* src_rel_ptr = nullptr;
    const std::vector<slot_t>* src_proj_ptr = nullptr;

    if (src_in_memory) {
      src_rel_ptr = &relations[src];
    } else if (cached_scans[src].valid &&
               cached_scans[src].filter_count ==
                   result.filters_per_source[src].size()) {
      src_rel_ptr = &cached_scans[src].rel;
      src_proj_ptr = &cached_scans[src].proj;
    } else {
      const bool no_future_incoming =
          (last_incoming_edge[src] == SIZE_MAX || last_incoming_edge[src] < ei);
      // Gather all key slots needed by outgoing edges from `src` in the
      // current phase (until any future incoming edge to `src`).
      std::vector<slot_t> needed_keys;
      for (size_t ej = ei; ej < solved.edges.size(); ++ej) {
        if (ej > ei && solved.edges[ej].dst_node == src) {
          break;
        }
        if (solved.edges[ej].src_node == src) {
          needed_keys.insert(needed_keys.end(),
                             solved.edges[ej].src_key_slots.begin(),
                             solved.edges[ej].src_key_slots.end());
        }
      }

      bool reuse_now = reusable_src && no_future_incoming &&
                       src < projections.size() && !projections[src].empty();
      if (reuse_now) {
        const auto& bproj = projections[src];
        for (const slot_t ks : needed_keys) {
          if (std::ranges::find(bproj, ks) == bproj.end()) {
            reuse_now = false;
            break;
          }
        }
        if (reuse_now) {
          for (const RelationalRptFilter& incoming :
               result.filters_per_source[src]) {
            if (std::ranges::find(bproj, incoming.full_col) == bproj.end()) {
              reuse_now = false;
              break;
            }
          }
        }
      }

      std::vector<slot_t> scan_proj;
      if (reuse_now) {
        scan_proj = projections[src];
      } else {
        scan_proj = std::move(needed_keys);
        for (const Expression& lp : local_predicates[src]) {
          if (!lp) {
            continue;
          }
          for (const ColumnName& cn : lp->TouchedColumns()) {
            if (const auto off = LocalColumnOffset(relations[src].schema, cn);
                off.has_value()) {
              scan_proj.push_back(static_cast<slot_t>(*off));
            }
          }
        }
        for (const RelationalRptFilter& incoming :
             result.filters_per_source[src]) {
          scan_proj.push_back(incoming.full_col);
        }
        std::ranges::sort(scan_proj);
        scan_proj.erase(std::unique(scan_proj.begin(), scan_proj.end()),
                        scan_proj.end());
      }

      const ScanRuntimeFilter src_binding = BuildScanBindingFromRptFilters(
          result.filters_per_source[src], scan_proj);

      ASSIGN_OR_RETURN(
          Relation, tmp_rel,
          LoadSource(context, statement.Sources()[src], outer, ctes, &scan_proj,
                     &local_predicates[src],
                     src_binding.enabled() ? &src_binding : nullptr, nullptr,
                     reuse_now ? allow_columnar_reuse : true));
      RETURN_IF_FAIL(tmp_rel.GetStatus());
      cached_scans[src].valid = true;
      cached_scans[src].reusable_for_build = reuse_now && !tmp_rel.HasSpill();
      cached_scans[src].filter_count = result.filters_per_source[src].size();
      cached_scans[src].proj = std::move(scan_proj);
      cached_scans[src].rel = std::move(tmp_rel);
      src_rel_ptr = &cached_scans[src].rel;
      src_proj_ptr = &cached_scans[src].proj;
    }

    if (src_rel_ptr->HasSpill()) {
      // Under tight memory pressure, LoadSource may spill to disk; never treat
      // spilled rows as empty or build an in-memory Bloom filter from them.
      continue;
    }

    const size_t src_rows = src_rel_ptr->TotalRows();
    if (src_rows == 0) {
      result.empty_short_circuit = true;
      return result;
    }

    // Cost-based Backward gate: if the surviving rows of `src` are at least 2x
    // the estimated rows of the target `dst`, building a Bloom/ExactSet filter
    // over `src_rows` keys costs more than scanning `dst` directly.
    if (edge.direction == RptTransferDirection::kBackward &&
        src_rows >= edge.dst_est_rows * 2) {
      if (auto* trace = PlanDecisionTrace::Current()) {
        trace->RecordFilter(RuntimeFilterDecision{
            .stage = "rpt_backward",
            .driver = std::to_string(src),
            .target = std::to_string(dst),
            .outcome = "declined",
            .reason = "surviving_source_exceeds_2x_target",
            .driver_rows = src_rows,
            .distinct_keys = 0,
            .target_rows = edge.dst_est_rows,
        });
      }
      continue;
    }

    for (size_t k = 0; k < edge.src_key_slots.size(); ++k) {
      slot_t src_col = edge.src_key_slots[k];
      if (!src_in_memory) {
        const auto pit = std::ranges::find(*src_proj_ptr, src_col);
        if (pit == src_proj_ptr->end()) {
          continue;
        }
        src_col =
            static_cast<slot_t>(std::distance(src_proj_ptr->begin(), pit));
      }
      RuntimeFilterBuilder builder(RuntimeFilterBuilder::kMaxJoinTrackedKeys);
      if (::tinylamb::platform::GetEnv(
              "TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER") == nullptr) {
        builder.EnableDynamicFlatOnOverflow(true);
      }
      builder.Reserve(src_rows);
      ObserveRelationIntColumn(*src_rel_ptr, src_col, &builder);
      auto group = builder.Build(/*allow_reject_all=*/true);
      if (!group) {
        continue;
      }
      if (group->RejectsAll()) {
        if (auto* trace = PlanDecisionTrace::Current()) {
          trace->RecordFilter(RuntimeFilterDecision{
              .stage = edge.direction == RptTransferDirection::kForward
                           ? "rpt_forward"
                           : "rpt_backward",
              .driver = std::to_string(src),
              .target = std::to_string(dst),
              .outcome = "built",
              .reason = "proven_empty_domain_short_circuit",
              .driver_rows = src_rows,
              .distinct_keys = 0,
              .target_rows = edge.dst_est_rows,
          });
        }
        result.empty_short_circuit = true;
        return result;
      }
      if (!group->empty()) {
        if (auto* trace = PlanDecisionTrace::Current()) {
          trace->RecordFilter(RuntimeFilterDecision{
              .stage = edge.direction == RptTransferDirection::kForward
                           ? "rpt_forward"
                           : "rpt_backward",
              .driver = std::to_string(src),
              .target = std::to_string(dst),
              .outcome = "built",
              .reason = "rpt_edge_scheduled",
              .driver_rows = src_rows,
              .distinct_keys = group->DistinctKeys(),
              .target_rows = edge.dst_est_rows,
          });
        }
        if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_RPT_DYNAMIC") ==
            nullptr) {
          group->EnableDynamicBypass();
        }
        result.filters_per_source[dst].push_back(RelationalRptFilter{
            .full_col = edge.dst_key_slots[k],
            .type = edge.key_types[k],
            .group = std::move(group),
            .direction = edge.direction,
        });
      }
    }

    if (edge.direction == RptTransferDirection::kForward) {
      ++result.forward_edges_executed;
    } else {
      ++result.backward_edges_executed;
    }
  }

  for (size_t i = 0; i < n; ++i) {
    if (cached_scans[i].valid && cached_scans[i].reusable_for_build &&
        !cached_scans[i].rel.HasSpill() &&
        cached_scans[i].filter_count == result.filters_per_source[i].size()) {
      result.reused_relations[i] = std::move(cached_scans[i].rel);
    }
  }

  return result;
}

}  // namespace tinylamb::relational_detail
