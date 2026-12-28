/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/free_join_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numeric>
#include <optional>
#include <ostream>
#include <queue>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/query_memory.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "plan/cascades.hpp"
#include "plan/output_statistics.hpp"
#include "plan/product_plan.hpp"
#include "table/stats/lp_bound.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

// Tighten with the distinct-key trie bound whenever the bag-semantics LpBound
// does not already beat the synthetic binary estimate comfortably, while
// keeping the final pre-gate loose so Cascades decides the winner after
// DF/Parachute/RPT/IndexJoin adjustments.
constexpr double kTrieTightenCostRatio = 0.90;
constexpr double kMaxFreeJoinSanityRatio = 2.0;
constexpr size_t kMaxFreeJoinAtoms = stats::kMaxLpQueryRels;
constexpr size_t kMaxFreeJoinVars = stats::kMaxLpQueryVars;

struct DecomposedEq {
  size_t l_atom{0};
  size_t l_col{0};
  size_t r_atom{0};
  size_t r_col{0};
};

struct BinaryStep {
  double inter_rows{0.0};
  double build_rows{0.0};
  double probe_rows{0.0};
  double build_row_bytes{64.0};
  double probe_row_bytes{64.0};
  double inter_row_bytes{64.0};
};

double RowBytesOf(const Plan& plan, const cascades::RuleContext* rule_ctx,
                  size_t floor_bytes = 64) noexcept {
  if (!plan) {
    return static_cast<double>(floor_bytes);
  }
  const Schema& sc = plan->GetSchema();
  const TableStatistics& st = plan->GetStats();
  if (rule_ctx != nullptr &&
      !(st.IsMeasured() && st.Columns() >= sc.ColumnCount())) {
    return static_cast<double>(
        cascades::EffectiveEstimatedRowBytes(*rule_ctx, sc, floor_bytes));
  }
  return static_cast<double>(
      plan_detail::EstimatePlanRowBytes(sc, &st, floor_bytes));
}

double ResolveFreeJoinMemoryBudgetBytes(
    double operator_memory_budget_bytes,
    const cascades::RuleContext* rule_ctx) noexcept {
  if (operator_memory_budget_bytes > 0.0 &&
      !std::isnan(operator_memory_budget_bytes)) {
    return operator_memory_budget_bytes;
  }
  const size_t ops =
      rule_ctx != nullptr ? rule_ctx->concurrent_blocking_ops : 1;
  const size_t def_mem = cascades::DefaultPlannerOperatorMemoryBudgetBytes(ops);
  const size_t bb =
      rule_ctx != nullptr
          ? cascades::EffectiveOperatorMemoryBudgetBytes(*rule_ctx, def_mem)
          : def_mem;
  const bool has_explicit_ctx_mem =
      rule_ctx != nullptr && rule_ctx->operator_memory_budget_bytes > 0;
  const size_t gl =
      has_explicit_ctx_mem ? 0 : QueryMemoryBudget::Global().Limit();
  return static_cast<double>(gl > 0 ? std::min(bb, gl / 4) : bb);
}

double WidthScale(double row_bytes) {
  return std::sqrt(std::max(1.0, row_bytes / 128.0));
}

// Mirrors `EstimateHashJoinSpillCost` + hybrid overhead in
// `plan/implementation_rules.cpp` (build spill via `EstimateMemorySpillCost` +
// proportional probe spill + `build_rows * 0.05` hybrid overhead).
double EstimateBinaryStepSpill(double build_rows, double build_row_bytes,
                               double probe_rows, double probe_row_bytes,
                               double mem_bytes, double spill_byte_factor) {
  constexpr double kPen = 1e18;
  if (!(mem_bytes > 0.0) || !std::isfinite(mem_bytes) || !(build_rows > 0.0) ||
      !std::isfinite(build_rows)) {
    return 0.0;
  }
  const double build_bytes = build_rows * build_row_bytes;
  if (!std::isfinite(build_bytes)) {
    return kPen;
  }
  if (build_bytes <= mem_bytes) {
    return 0.0;
  }
  cascades::MemoryBudget mb;
  mb.max_memory_bytes = mem_bytes;
  mb.row_size_bytes = build_row_bytes;
  double spill = cascades::EstimateMemorySpillCost(
                     cascades::OperatorCostKind::kSort, build_rows, mb) +
                 (build_rows * 0.05);
  if (std::isfinite(probe_rows) && probe_rows > 0.0) {
    const double fan = std::clamp(mem_bytes / 65536.0, 2.0, 32.0);
    const double passes = std::log(build_bytes / mem_bytes) / std::log(fan);
    const double spill_frac =
        std::clamp((build_bytes - mem_bytes) / build_bytes, 0.0, 1.0);
    spill += probe_rows * probe_row_bytes * spill_frac * (1.0 + passes) *
             spill_byte_factor;
  }
  return std::isfinite(spill) ? spill : kPen;
}

struct DecomposedState {
  std::vector<Plan> atom_plans;
  std::vector<std::optional<size_t>> atom_groups;
  std::vector<FreeJoinOutputRef> output_map;
  std::vector<DecomposedEq> eqs;
  std::vector<Expression> residuals;
  std::vector<BinaryStep> binary_steps;
};

std::optional<size_t> LookupAtomGroup(
    std::span<const std::pair<const PlanBase*, size_t>> atom_groups,
    const PlanBase* node) noexcept {
  for (const auto& [plan, gid] : atom_groups) {
    if (plan == node) {
      return gid;
    }
  }
  return std::nullopt;
}

bool ExprIsUnsafeForFreeJoin(const Expression& expr) {
  return expr != nullptr &&
         (ExpressionContainsQuery(expr) || ContainsVolatileCall(expr));
}

void AppendConjuncts(const Expression& expr, std::vector<Expression>* out) {
  if (!expr) {
    return;
  }
  if (expr->Type() == TypeTag::kBinaryExp) {
    const auto& be = static_cast<const BinaryExpression&>(*expr);
    if (be.Op() == BinaryOperation::kAnd) {
      AppendConjuncts(be.Left(), out);
      AppendConjuncts(be.Right(), out);
      return;
    }
  }
  out->push_back(expr);
}

Expression JoinResidualConjuncts(const std::vector<Expression>& conjuncts) {
  Expression out;
  for (const Expression& c : conjuncts) {
    if (!c) continue;
    out = out ? BinaryExpressionExp(out, BinaryOperation::kAnd, c) : c;
  }
  return out;
}

bool HasUniqueSchemaColumnNames(const Schema& sc) {
  const size_t n = sc.ColumnCount();
  for (size_t i = 0; i < n; ++i) {
    const ColumnName& ci = sc.GetColumn(i).Name();
    for (size_t j = i + 1; j < n; ++j) {
      if (sc.GetColumn(j).Name() == ci) {
        return false;
      }
    }
  }
  return true;
}

size_t CountSchemaMatches(const Schema& sc, const ColumnName& name) {
  size_t count = 0;
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const ColumnName& col = sc.GetColumn(i).Name();
    if (!name.schema.empty()) {
      if (col == name) ++count;
    } else {
      if (col.name == name.name) ++count;
    }
  }
  return count;
}

std::optional<size_t> UniqueOffset(const Schema& sc, const ColumnName& name) {
  std::optional<size_t> hit;
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const ColumnName& col = sc.GetColumn(i).Name();
    const bool match =
        !name.schema.empty() ? (col == name) : (col.name == name.name);
    if (!match) continue;
    if (hit.has_value()) return std::nullopt;
    hit = i;
  }
  return hit;
}

bool ResidualRefsUnambiguous(const Expression& expr, const Schema& sc) {
  if (!expr) return true;
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& cn =
        static_cast<const ColumnValue&>(*expr).GetColumnName();
    return CountSchemaMatches(sc, cn) == 1U;
  }
  for (const Expression& ch : ExpressionChildren(expr)) {
    if (!ResidualRefsUnambiguous(ch, sc)) return false;
  }
  return true;
}

bool HypergraphIsConnected(const std::vector<std::vector<size_t>>& atom_vars) {
  const size_t m = atom_vars.size();
  if (m == 0) return false;
  for (const auto& av : atom_vars) {
    if (av.empty()) return false;
  }
  std::vector<uint8_t> seen(m, 0);
  std::queue<size_t> q;
  seen[0] = 1;
  q.push(0);
  size_t visited = 1;
  while (!q.empty()) {
    const size_t u = q.front();
    q.pop();
    for (size_t v = 0; v < m; ++v) {
      if (seen[v]) continue;
      bool shares_var = false;
      for (size_t var : atom_vars[u]) {
        if (std::ranges::find(atom_vars[v], var) != atom_vars[v].end()) {
          shares_var = true;
          break;
        }
      }
      if (shares_var) {
        seen[v] = 1;
        ++visited;
        q.push(v);
      }
    }
  }
  return visited == m;
}

bool TryDecomposeSubtree(
    const Plan& node,
    std::span<const std::pair<const PlanBase*, size_t>> atom_groups,
    const cascades::RuleContext* rule_ctx,
    std::vector<FreeJoinOutputRef>* out_map, DecomposedState* st) {
  if (!node) {
    return false;
  }
  if (node->NodeKind() == PlanKind::kFreeJoin) {
    const auto& fj = static_cast<const FreeJoinPlan&>(*node);
    const size_t base = st->atom_plans.size();
    if (base + fj.Atoms().size() > kMaxFreeJoinAtoms) {
      return false;
    }
    if (ExprIsUnsafeForFreeJoin(fj.Residual())) {
      return false;
    }
    double child_sum_rows = 0.0;
    double child_max_rows = 0.0;
    double child_sum_bytes = 0.0;
    double child_max_atom_bytes = 64.0;
    for (const FreeJoinAtom& a : fj.Atoms()) {
      st->atom_plans.push_back(a.input);
      st->atom_groups.push_back(a.source_group);
      const double ar =
          a.input ? static_cast<double>(a.input->EmitRowCount()) : 0.0;
      const double ab = RowBytesOf(a.input, rule_ctx);
      child_sum_rows += ar;
      child_sum_bytes += ar * ab;
      if (ar > child_max_rows) {
        child_max_rows = ar;
        child_max_atom_bytes = ab;
      }
    }
    const double build_r = std::max(0.0, child_sum_rows - child_max_rows);
    const double build_bytes = std::max(
        0.0, child_sum_bytes - (child_max_rows * child_max_atom_bytes));
    st->binary_steps.push_back(BinaryStep{
        .inter_rows = static_cast<double>(fj.EmitRowCount()),
        .build_rows = build_r,
        .probe_rows = child_max_rows,
        .build_row_bytes =
            build_r > 0.0 ? std::max(64.0, build_bytes / build_r) : 64.0,
        .probe_row_bytes = child_max_atom_bytes,
        .inter_row_bytes = RowBytesOf(node, rule_ctx),
    });
    // Re-emit existing variable equalities as pairwise links between atoms.
    std::vector<std::optional<std::pair<size_t, int>>> first_var(fj.NumVars());
    for (size_t ai = 0; ai < fj.Atoms().size(); ++ai) {
      const FreeJoinAtom& a = fj.Atoms()[ai];
      const Schema& sc = a.input->GetSchema();
      for (size_t k = 0; k < a.key_vars.size(); ++k) {
        const size_t v = a.key_vars[k];
        if (v >= first_var.size()) return false;
        const int off = sc.Offset(a.key_cols[k]);
        if (off < 0) return false;
        if (!first_var[v].has_value()) {
          first_var[v] = {base + ai, off};
        } else {
          st->eqs.push_back({first_var[v]->first,
                             static_cast<size_t>(first_var[v]->second),
                             base + ai, static_cast<size_t>(off)});
        }
      }
    }
    AppendConjuncts(fj.Residual(), &st->residuals);
    for (const FreeJoinOutputRef& ref : fj.OutputMap()) {
      out_map->push_back({base + ref.atom, ref.col});
    }
    return true;
  }
  if (node->NodeKind() == PlanKind::kProduct) {
    const auto& p = static_cast<const ProductPlan&>(*node);
    if (p.Kind() == JoinKind::kInner && p.Right() != nullptr &&
        !p.Lookup().has_value() && !p.LeftKeys().empty() &&
        p.LeftKeys().size() == p.RightKeys().size() &&
        !p.HasPinnedBuildSide() && !p.PrefersBatchNestedLoop()) {
      const auto& ns = p.KeyNullSafe();
      for (size_t k = 0; k < ns.size(); ++k) {
        if (ns[k]) {
          return false;
        }
      }
      if (ExprIsUnsafeForFreeJoin(p.ResidualNote())) {
        return false;
      }
      std::vector<FreeJoinOutputRef> lmap;
      std::vector<FreeJoinOutputRef> rmap;
      if (!TryDecomposeSubtree(p.Left(), atom_groups, rule_ctx, &lmap, st) ||
          !TryDecomposeSubtree(p.Right(), atom_groups, rule_ctx, &rmap, st)) {
        return false;
      }
      const Schema& lschema = p.Left()->GetSchema();
      const Schema& rschema = p.Right()->GetSchema();
      for (size_t k = 0; k < p.LeftKeys().size(); ++k) {
        const auto loff = UniqueOffset(lschema, p.LeftKeys()[k]);
        const auto roff = UniqueOffset(rschema, p.RightKeys()[k]);
        if (!loff.has_value() || !roff.has_value() || *loff >= lmap.size() ||
            *roff >= rmap.size()) {
          return false;
        }
        const FreeJoinOutputRef& lr = lmap[*loff];
        const FreeJoinOutputRef& rr = rmap[*roff];
        st->eqs.push_back({lr.atom, lr.col, rr.atom, rr.col});
      }
      AppendConjuncts(p.ResidualNote(), &st->residuals);
      const double lrows = static_cast<double>(p.Left()->EmitRowCount());
      const double rrows = static_cast<double>(p.Right()->EmitRowCount());
      const double lbytes = RowBytesOf(p.Left(), rule_ctx);
      const double rbytes = RowBytesOf(p.Right(), rule_ctx);
      const bool bl = p.BuildLeft();
      st->binary_steps.push_back(BinaryStep{
          .inter_rows = static_cast<double>(p.EmitRowCount()),
          .build_rows = bl ? lrows : rrows,
          .probe_rows = bl ? rrows : lrows,
          .build_row_bytes = bl ? lbytes : rbytes,
          .probe_row_bytes = bl ? rbytes : lbytes,
          .inter_row_bytes = RowBytesOf(node, rule_ctx),
      });
      out_map->insert(out_map->end(), lmap.begin(), lmap.end());
      out_map->insert(out_map->end(), rmap.begin(), rmap.end());
      return true;
    }
  }
  const size_t atom_idx = st->atom_plans.size();
  if (atom_idx >= kMaxFreeJoinAtoms ||
      !HasUniqueSchemaColumnNames(node->GetSchema())) {
    return false;
  }
  st->atom_plans.push_back(node);
  st->atom_groups.push_back(LookupAtomGroup(atom_groups, node.get()));
  const size_t ncols = node->GetSchema().ColumnCount();
  for (size_t c = 0; c < ncols; ++c) {
    out_map->push_back({atom_idx, c});
  }
  return true;
}

// GYO ear-removal test for hypergraph alpha-cyclicity. Returns true iff the
// reduced core is non-empty (strictly cyclic — acyclic trees/stars belong on
// Yannakakis+ or binary joins).
bool IsAlphaCyclicHypergraph(const std::vector<std::vector<size_t>>& atom_vars,
                             size_t num_vars) {
  const size_t m = atom_vars.size();
  std::vector<uint8_t> atom_alive(m, 1);
  std::vector<uint8_t> var_alive(num_vars, 1);
  bool changed = true;
  while (changed) {
    changed = false;
    // Remove private variables (present in <= 1 alive atom).
    for (size_t v = 0; v < num_vars; ++v) {
      if (!var_alive[v]) continue;
      size_t deg = 0;
      for (size_t a = 0; a < m; ++a) {
        if (!atom_alive[a]) continue;
        if (std::ranges::find(atom_vars[a], v) != atom_vars[a].end()) {
          ++deg;
        }
      }
      if (deg <= 1) {
        var_alive[v] = 0;
        changed = true;
      }
    }
    // Remove empty atoms or ears (atoms whose alive vars are a subset of
    // another alive atom's alive vars).
    for (size_t a = 0; a < m; ++a) {
      if (!atom_alive[a]) continue;
      std::vector<size_t> va;
      for (size_t v : atom_vars[a]) {
        if (var_alive[v]) va.push_back(v);
      }
      if (va.empty()) {
        atom_alive[a] = 0;
        changed = true;
        continue;
      }
      for (size_t b = 0; b < m; ++b) {
        if (a == b || !atom_alive[b]) continue;
        bool subset = true;
        for (size_t v : va) {
          if (std::ranges::find(atom_vars[b], v) == atom_vars[b].end()) {
            subset = false;
            break;
          }
        }
        if (subset) {
          atom_alive[a] = 0;
          changed = true;
          break;
        }
      }
    }
  }
  return std::ranges::find(atom_alive, uint8_t{1}) != atom_alive.end();
}

// Builds a sound LpBoundQuery upper bound directly from the atoms'
// TableStatistics when no external LpBoundSnapshot is supplied.
std::optional<double> ComputeLocalLpBound(
    const std::vector<Plan>& atom_plans,
    const std::vector<std::vector<size_t>>& atom_vars,
    const std::vector<std::vector<size_t>>& atom_first_cols, size_t num_vars) {
  if (atom_plans.empty() || atom_plans.size() > stats::kMaxLpQueryRels ||
      num_vars > stats::kMaxLpQueryVars) {
    return std::nullopt;
  }
  stats::LpBoundQuery q;
  q.num_rels = static_cast<uint8_t>(atom_plans.size());
  q.num_vars = static_cast<uint8_t>(num_vars);
  for (size_t i = 0; i < atom_plans.size(); ++i) {
    const TableStatistics& ts = atom_plans[i]->GetStats();
    const Schema& sc = atom_plans[i]->GetSchema();
    const double rows = static_cast<double>(
        std::max<size_t>(ts.Rows(), atom_plans[i]->EmitRowCount()));
    q.rel_l1[i] = rows;
    q.rel_key_masks[i] = 0;
    for (size_t k = 0; k < atom_vars[i].size(); ++k) {
      const size_t v = atom_vars[i][k];
      const uint32_t vbit = uint32_t{1} << v;
      q.rel_key_masks[i] |= vbit;
      const size_t ci = atom_first_cols[i][k];
      if (ci < sc.ColumnCount() &&
          sc.GetColumn(ci).GetConstraint().IsUnique()) {
        q.constraints.push_back({static_cast<uint8_t>(i), vbit, 0, 1.0});
      }
      if (ci >= ts.Columns() || !ts.IsMeasured() || ts.IsSampled() ||
          atom_plans[i]->EmitRowCount() > ts.Rows() ||
          !ts.Column(ci).IsMeasured()) {
        continue;
      }
      const ColumnStats& cs = ts.Column(ci);
      const double nn = static_cast<double>(cs.NonNullCount());
      if (std::isfinite(nn) && nn >= 0.0) {
        q.rel_l1[i] = std::min(q.rel_l1[i], nn);
      }
      const double d = cs.DegreeLinfNorm();
      if (cs.LinfExactUpper() && std::isfinite(d) && d > 0.0) {
        q.constraints.push_back(
            {static_cast<uint8_t>(i), vbit, 0, std::min(d, rows)});
      }
      if (cs.NormsExactUpper()) {
        const double l4 = cs.DegreeL4Norm();
        const double l2 = cs.DegreeL2Norm();
        if (std::isfinite(l4) && l4 > 0.0) {
          q.constraints.push_back({static_cast<uint8_t>(i), vbit, 1, l4});
        }
        if (std::isfinite(l2) && l2 > 0.0) {
          q.constraints.push_back({static_cast<uint8_t>(i), vbit, 2, l2});
        }
      }
    }
  }
  return stats::ComputeLpBoundQueryUpperBound(q);
}

// Computes the set-semantics distinct-key trie intersection upper bound when
// every atom is measured and its key columns' NDV product supports near-unique
// trie entries (`prod_ndv >= rows * 0.5`). Never used for bag `est_rows`.
std::optional<double> ComputeDistinctTrieProbeBound(
    const std::vector<Plan>& atom_plans,
    const std::vector<std::vector<size_t>>& atom_vars,
    const std::vector<std::vector<size_t>>& atom_first_cols, size_t num_vars) {
  if (atom_plans.empty() || atom_plans.size() > stats::kMaxLpQueryRels ||
      num_vars > stats::kMaxLpQueryVars) {
    return std::nullopt;
  }
  stats::LpBoundQuery q;
  q.num_rels = static_cast<uint8_t>(atom_plans.size());
  q.num_vars = static_cast<uint8_t>(num_vars);
  for (size_t i = 0; i < atom_plans.size(); ++i) {
    const TableStatistics& ts = atom_plans[i]->GetStats();
    if (!ts.IsMeasured()) {
      return std::nullopt;
    }
    const double rows = static_cast<double>(
        std::max<size_t>(ts.Rows(), atom_plans[i]->EmitRowCount()));
    q.rel_l1[i] = rows;
    q.rel_key_masks[i] = 0;
    double ndv_prod = 1.0;
    bool all_cols_measured = true;
    for (size_t k = 0; k < atom_vars[i].size(); ++k) {
      const size_t v = atom_vars[i][k];
      const uint32_t vbit = uint32_t{1} << v;
      q.rel_key_masks[i] |= vbit;
      const size_t ci = atom_first_cols[i][k];
      if (ci >= ts.Columns() || !ts.Column(ci).IsMeasured()) {
        all_cols_measured = false;
        continue;
      }
      const ColumnStats& cs = ts.Column(ci);
      if (cs.Distinct() > 0) {
        ndv_prod =
            std::min(1e18, ndv_prod * static_cast<double>(cs.Distinct()));
      } else {
        all_cols_measured = false;
      }
      const double d = cs.DegreeLinfNorm();
      if (cs.LinfExactUpper() && std::isfinite(d) && d > 0.0) {
        q.constraints.push_back(
            {static_cast<uint8_t>(i), vbit, 0, std::min(d, rows)});
      }
    }
    if (!all_cols_measured || q.rel_key_masks[i] == 0 ||
        ndv_prod < rows * 0.5) {
      return std::nullopt;
    }
    q.constraints.push_back(
        {static_cast<uint8_t>(i), q.rel_key_masks[i], 0, 1.0});
  }
  return stats::ComputeLpBoundQueryUpperBound(q);
}

// Estimates the pairwise worst-case binary join upper bound across all pairs
// of atoms sharing a variable (captures O(h^2) hub blowup even when uniform
// NDV estimates underestimate it). Unmeasured columns are skipped rather than
// falling back to a Cartesian product `ri * rj`.
double EstimateSkewedBinaryUpperBound(
    const std::vector<Plan>& atom_plans,
    const std::vector<std::vector<size_t>>& atom_vars,
    const std::vector<std::vector<size_t>>& atom_first_cols) {
  double max_pair_ub = 0.0;
  for (size_t i = 0; i < atom_plans.size(); ++i) {
    const TableStatistics& tsi = atom_plans[i]->GetStats();
    const double ri = static_cast<double>(
        std::max<size_t>(tsi.Rows(), atom_plans[i]->EmitRowCount()));
    for (size_t ki = 0; ki < atom_vars[i].size(); ++ki) {
      const size_t v = atom_vars[i][ki];
      const size_t ci = atom_first_cols[i][ki];
      bool has_linf_i = false;
      double linf_i = 0.0;
      if (ci < tsi.Columns()) {
        const double d = tsi.Column(ci).DegreeLinfNorm();
        if (tsi.Column(ci).LinfExactUpper() && std::isfinite(d) && d > 0.0) {
          linf_i = std::min(d, ri);
          has_linf_i = true;
        } else if (tsi.Column(ci).Distinct() > 0) {
          linf_i =
              std::min(ri, std::max(1.0, ri / static_cast<double>(
                                                  tsi.Column(ci).Distinct())));
          has_linf_i = true;
        }
      }
      if (!has_linf_i) {
        continue;
      }
      for (size_t j = i + 1; j < atom_plans.size(); ++j) {
        const TableStatistics& tsj = atom_plans[j]->GetStats();
        const double rj = static_cast<double>(
            std::max<size_t>(tsj.Rows(), atom_plans[j]->EmitRowCount()));
        for (size_t kj = 0; kj < atom_vars[j].size(); ++kj) {
          if (atom_vars[j][kj] != v) continue;
          const size_t cj = atom_first_cols[j][kj];
          bool has_linf_j = false;
          double linf_j = 0.0;
          if (cj < tsj.Columns()) {
            const double d = tsj.Column(cj).DegreeLinfNorm();
            if (tsj.Column(cj).LinfExactUpper() && std::isfinite(d) &&
                d > 0.0) {
              linf_j = std::min(d, rj);
              has_linf_j = true;
            } else if (tsj.Column(cj).Distinct() > 0) {
              linf_j = std::min(
                  rj, std::max(1.0, rj / static_cast<double>(
                                             tsj.Column(cj).Distinct())));
              has_linf_j = true;
            }
          }
          if (!has_linf_j) {
            continue;
          }
          // Pairwise upper bound: min(|Ri| * linf_j, |Rj| * linf_i).
          const double pair_ub = std::min(ri * linf_j, rj * linf_i);
          max_pair_ub = std::max(max_pair_ub, pair_ub);
        }
      }
    }
  }
  return max_pair_ub;
}

bool IsNaNValue(const Value& v) noexcept {
  return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
}

std::optional<Value> ExtractFreeJoinBoundary(
    const std::vector<ValueFrequency>& vals, Collation coll, bool want_max) {
  std::optional<Value> best;
  for (const ValueFrequency& vf : vals) {
    if (vf.truncated || vf.value.IsNull() || IsNaNValue(vf.value)) {
      return std::nullopt;
    }
    if (!best.has_value()) {
      best = vf.value;
      continue;
    }
    const int cmp = CompareUnderCollation(vf.value, *best, coll);
    if (want_max ? (cmp > 0) : (cmp < 0)) {
      best = vf.value;
    }
  }
  return best;
}

// Propagates real output column statistics for a multi-way NULL-rejecting
// equi-inner FreeJoin (comparable to plan_detail::JoinedStats): scales each
// atom's column distributions to `est_rows`, clears layout proofs, clears NULLs
// and intersects NDV/[min,max] domains across every join variable's equivalence
// class, and remaps intra-atom functional dependencies into the output schema.
TableStatistics BuildFreeJoinStats(
    const std::vector<Plan>& atom_plans,
    const std::vector<std::vector<std::pair<size_t, size_t>>>& var_members,
    const std::vector<FreeJoinOutputRef>& output_map, const Schema& out_schema,
    size_t est_rows) {
  const size_t m = atom_plans.size();
  std::vector<std::vector<ColumnStats>> atom_cols(m);
  for (size_t a = 0; a < m; ++a) {
    const Schema& asc = atom_plans[a]->GetSchema();
    const TableStatistics& ast = atom_plans[a]->GetStats();
    const TableStatistics scaled =
        ast.ScaleCardinality(est_rows, /*is_subset=*/false);
    atom_cols[a].reserve(asc.ColumnCount());
    for (size_t c = 0; c < asc.ColumnCount(); ++c) {
      ColumnStats cs = c < scaled.Columns()
                           ? scaled.Column(c)
                           : ColumnStats(asc.GetColumn(c).Type());
      cs.ClearLayoutProofs();
      atom_cols[a].push_back(std::move(cs));
    }
  }

  for (const auto& members : var_members) {
    if (members.size() < 2) {
      continue;
    }
    bool any_measured = false;
    size_t ndv_cap = std::numeric_limits<size_t>::max();
    bool same_domain = true;
    std::optional<ValueType> domain_type;
    uint8_t domain_coll = 0;
    bool domain_unsigned = false;
    std::optional<Value> lo_bound;
    std::optional<Value> hi_bound;

    for (const auto& [a, c] : members) {
      const TableStatistics& ast = atom_plans[a]->GetStats();
      if (c >= ast.Columns() || !ast.Column(c).IsMeasured()) {
        same_domain = false;
        continue;
      }
      const ColumnStats& orig = ast.Column(c);
      any_measured = true;
      ndv_cap = std::min(ndv_cap, orig.Distinct());
      const ValueType t = orig.Type();
      const bool is_u = atom_plans[a]->GetSchema().GetColumn(c).IsUnsigned();
      if (t == ValueType::kNull || t == ValueType::kArray ||
          t == ValueType::kStruct) {
        same_domain = false;
        continue;
      }
      if (!domain_type.has_value()) {
        domain_type = t;
        domain_coll = orig.CollationId();
        domain_unsigned = is_u;
      } else if (*domain_type != t || domain_coll != orig.CollationId() ||
                 (t == ValueType::kInt64 && domain_unsigned != is_u)) {
        same_domain = false;
      }
      if (same_domain) {
        const Collation coll = CollationOf(domain_coll);
        const auto cmin = ExtractFreeJoinBoundary(orig.LowestValues(), coll,
                                                  /*want_max=*/false);
        const auto cmax = ExtractFreeJoinBoundary(orig.HighestValues(), coll,
                                                  /*want_max=*/true);
        if (cmin.has_value()) {
          if (!lo_bound.has_value() ||
              CompareUnderCollation(*cmin, *lo_bound, coll) > 0) {
            lo_bound = cmin;
          }
        }
        if (cmax.has_value()) {
          if (!hi_bound.has_value() ||
              CompareUnderCollation(*cmax, *hi_bound, coll) < 0) {
            hi_bound = cmax;
          }
        }
      }
    }

    const bool bounds_valid =
        same_domain && domain_type.has_value() &&
        (!lo_bound.has_value() || !hi_bound.has_value() ||
         CompareUnderCollation(*lo_bound, *hi_bound,
                               CollationOf(domain_coll)) <= 0);

    for (const auto& [a, c] : members) {
      if (c >= atom_cols[a].size()) {
        continue;
      }
      ColumnStats& dst = atom_cols[a][c];
      if (!dst.IsMeasured()) {
        continue;
      }
      // FreeJoin is always NULL-rejecting (null_safe == false).
      const size_t nn = est_rows;
      size_t ndv = dst.Distinct();
      if (any_measured) {
        ndv = std::min(ndv, ndv_cap);
        if (nn > 0 && ndv == 0 && ndv_cap > 0) {
          ndv = 1;
        }
      }
      dst.SetCounts(nn, /*null_count=*/0, nn == 0 ? 0 : std::min(ndv, nn));
      dst.SetHll(nullptr);
      if (same_domain && (lo_bound.has_value() || hi_bound.has_value())) {
        dst.ClipToRange(lo_bound, true, hi_bound, true);
        if (bounds_valid && dst.NonNullCount() > 0 &&
            (dst.LowestValues().empty() || dst.HighestValues().empty()) &&
            dst.Histogram().empty() && dst.MostCommonValues().empty()) {
          std::vector<ValueFrequency> lo_vec = dst.LowestValues();
          std::vector<ValueFrequency> hi_vec = dst.HighestValues();
          if (dst.DistScale() != 1.0) {
            for (ValueFrequency& vf : lo_vec) {
              vf.count = 0;
            }
            for (ValueFrequency& vf : hi_vec) {
              vf.count = 0;
            }
          }
          if (lo_vec.empty() && lo_bound.has_value()) {
            lo_vec.push_back(ValueFrequency{.value = *lo_bound, .count = 0});
          }
          if (hi_vec.empty() && hi_bound.has_value()) {
            hi_vec.push_back(ValueFrequency{.value = *hi_bound, .count = 0});
          }
          const double l1 = dst.DegreeL1Norm();
          const double l2 = dst.DegreeL2Norm();
          const double l4 = dst.DegreeL4Norm();
          const double linf = dst.DegreeLinfNorm();
          const double l2_est = dst.DegreeL2Est();
          const bool exact_u = dst.NormsExactUpper();
          const bool linf_u = dst.LinfExactUpper();
          auto vstats = dst.VectorStats();
          dst = ColumnStats::FromRawParts(
              dst.Type(), dst.NonNullCount(), dst.NullCount(), dst.Distinct(),
              {}, std::move(lo_vec), std::move(hi_vec), {}, 0.0, l2, linf,
              dst.AvgWidthBytes(), dst.CollationId(), exact_u,
              /*is_measured=*/true, /*is_non_decreasing=*/false,
              dst.BaseDomainNdv(), nullptr, dst.HasTruncatedValues());
          dst.SetNormsV9(l1, l2, l4, linf, l2_est, exact_u, linf_u);
          if (vstats.has_value()) {
            dst.SetVectorStats(std::move(vstats));
          }
        }
      }
    }
  }

  std::vector<ColumnStats> out_cols;
  out_cols.reserve(output_map.size());
  std::vector<uint8_t> atom_used(m, 0);
  std::vector<std::vector<int>> atom_out_slot(m);
  for (size_t a = 0; a < m; ++a) {
    atom_out_slot[a].assign(atom_plans[a]->GetSchema().ColumnCount(), -1);
  }
  for (size_t out_i = 0; out_i < output_map.size(); ++out_i) {
    const FreeJoinOutputRef& ref = output_map[out_i];
    atom_used[ref.atom] = 1;
    if (ref.col < atom_out_slot[ref.atom].size() &&
        atom_out_slot[ref.atom][ref.col] < 0) {
      atom_out_slot[ref.atom][ref.col] = static_cast<int>(out_i);
    }
    if (ref.col < atom_cols[ref.atom].size()) {
      out_cols.push_back(atom_cols[ref.atom][ref.col]);
    } else {
      out_cols.emplace_back(out_schema.GetColumn(out_i).Type());
    }
  }

  bool out_measured = !output_map.empty();
  for (size_t a = 0; a < m; ++a) {
    if (atom_used[a] && !atom_plans[a]->GetStats().IsMeasured()) {
      out_measured = false;
      break;
    }
  }

  std::vector<stats::FunctionalDependencyStat> merged_fds;
  for (size_t a = 0; a < m; ++a) {
    const auto* src_fds = atom_plans[a]->GetStats().FunctionalDeps();
    if (src_fds == nullptr || src_fds->empty()) {
      continue;
    }
    for (const auto& fd : *src_fds) {
      if (fd.determinant_cols.empty() ||
          fd.dependent_col >= atom_out_slot[a].size() ||
          atom_out_slot[a][fd.dependent_col] < 0) {
        continue;
      }
      bool ok = true;
      stats::FunctionalDependencyStat remapped;
      remapped.dependent_col =
          static_cast<size_t>(atom_out_slot[a][fd.dependent_col]);
      remapped.degree = fd.degree;
      remapped.support_rows = fd.support_rows;
      remapped.exact_full_scan = fd.exact_full_scan;
      remapped.determinant_cols.reserve(fd.determinant_cols.size());
      for (const size_t d : fd.determinant_cols) {
        if (d >= atom_out_slot[a].size() || atom_out_slot[a][d] < 0) {
          ok = false;
          break;
        }
        remapped.determinant_cols.push_back(
            static_cast<size_t>(atom_out_slot[a][d]));
      }
      if (ok) {
        merged_fds.push_back(std::move(remapped));
      }
    }
  }
  std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>> out_fds;
  if (!merged_fds.empty()) {
    out_fds = std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
        std::move(merged_fds));
  }

  TableStatistics stats(out_schema);
  stats.Assign(est_rows, std::move(out_cols), /*layout_generation=*/0,
               out_measured, /*row_sample=*/nullptr, std::move(out_fds));
  return stats;
}

}  // namespace

bool IsFreeJoinHashableKeyType(ValueType type, Collation collation) noexcept {
  switch (type) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kBytes:
      return true;
    case ValueType::kVarChar:
      return collation == Collation::kNone || collation == Collation::kBinary;
    default:
      return false;
  }
}

FreeJoinPlan::FreeJoinPlan(std::vector<FreeJoinAtom> atoms,
                           std::vector<FreeJoinLevel> levels,
                           std::vector<FreeJoinOutputRef> output_map,
                           size_t num_vars, Expression residual,
                           Schema output_schema, TableStatistics stats)
    : atoms_(std::move(atoms)),
      levels_(std::move(levels)),
      output_map_(std::move(output_map)),
      num_vars_(num_vars),
      residual_(std::move(residual)),
      schema_(std::move(output_schema)),
      stats_(std::move(stats)) {}

bool FreeJoinPlan::ContainsParameterSlots() const {
  if (residual_ && ContainsParameterSlot(residual_)) {
    return true;
  }
  return std::ranges::any_of(atoms_, [](const FreeJoinAtom& a) {
    return a.input && a.input->ContainsParameterSlots();
  });
}

bool FreeJoinPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                         size_t* cursor,
                                         std::vector<Expression>* slots) {
  for (FreeJoinAtom& a : atoms_) {
    if (a.input && !a.input->InstallParameterSlots(parameters, cursor, slots)) {
      return false;
    }
  }
  return !residual_ || CollectParameterSlots(&residual_, slots);
}

size_t FreeJoinPlan::AccessRowCount() const {
  size_t total = 0;
  for (const FreeJoinAtom& a : atoms_) {
    if (!a.input) continue;
    const size_t n = a.input->AccessRowCount();
    total = (n > std::numeric_limits<size_t>::max() - total)
                ? std::numeric_limits<size_t>::max()
                : total + n;
  }
  return total;
}

size_t FreeJoinPlan::EmitRowCount() const { return stats_.Rows(); }

std::vector<const PlanBase*> FreeJoinPlan::PlanChildren() const {
  std::vector<const PlanBase*> out;
  out.reserve(atoms_.size());
  for (const FreeJoinAtom& a : atoms_) {
    if (a.input) {
      out.push_back(a.input.get());
    }
  }
  return out;
}

std::string FreeJoinPlan::ToString() const {
  std::string out = "FreeJoin(atoms=" + std::to_string(atoms_.size()) +
                    ", vars=" + std::to_string(num_vars_) +
                    ", levels=" + std::to_string(levels_.size()) + ")";
  return out;
}

void FreeJoinPlan::Dump(std::ostream& o, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  o << pad << ToString();
  if (residual_) {
    o << " residual=" << residual_->ToString();
  }
  o << "\n";
  for (const FreeJoinAtom& a : atoms_) {
    if (a.input) {
      a.input->Dump(o, indent + 2);
    }
  }
}

std::optional<FreeJoinBuildResult> TryBuildFreeJoinPlan(
    const Plan& left, const Plan& right, const Expression& root_predicate,
    double root_estimated_rows, std::optional<double> external_full_lp_ub,
    std::optional<double> external_binary_inter_ub, double binary_dop_factor,
    bool has_cached_distinct_trie_ub,
    std::optional<double> cached_distinct_trie_ub,
    std::optional<double>* computed_distinct_trie_ub,
    double operator_memory_budget_bytes,
    std::span<const std::pair<const PlanBase*, size_t>> atom_groups,
    const cascades::RuleContext* rule_ctx) {
  if (!left || !right || ExprIsUnsafeForFreeJoin(root_predicate)) {
    return std::nullopt;
  }
  DecomposedState st;
  std::vector<FreeJoinOutputRef> lmap;
  std::vector<FreeJoinOutputRef> rmap;
  if (!TryDecomposeSubtree(left, atom_groups, rule_ctx, &lmap, &st) ||
      !TryDecomposeSubtree(right, atom_groups, rule_ctx, &rmap, &st)) {
    return std::nullopt;
  }
  const size_t m = st.atom_plans.size();
  if (m < 3 || m > kMaxFreeJoinAtoms || st.eqs.empty()) {
    return std::nullopt;
  }
  st.output_map.insert(st.output_map.end(), lmap.begin(), lmap.end());
  st.output_map.insert(st.output_map.end(), rmap.begin(), rmap.end());
  const size_t eqs_before_root = st.eqs.size();
  std::vector<Expression> root_conjs;
  AppendConjuncts(root_predicate, &root_conjs);
  const Schema& lschema = left->GetSchema();
  const Schema& rschema = right->GetSchema();
  for (const Expression& c : root_conjs) {
    bool extracted = false;
    if (c && c->Type() == TypeTag::kBinaryExp) {
      const auto& be = static_cast<const BinaryExpression&>(*c);
      if (be.Op() == BinaryOperation::kEquals && be.Left() && be.Right() &&
          be.Left()->Type() == TypeTag::kColumnValue &&
          be.Right()->Type() == TypeTag::kColumnValue) {
        const ColumnName& ln =
            static_cast<const ColumnValue&>(*be.Left()).GetColumnName();
        const ColumnName& rn =
            static_cast<const ColumnValue&>(*be.Right()).GetColumnName();
        const size_t ln_in_l = CountSchemaMatches(lschema, ln);
        const size_t ln_in_r = CountSchemaMatches(rschema, ln);
        const size_t rn_in_l = CountSchemaMatches(lschema, rn);
        const size_t rn_in_r = CountSchemaMatches(rschema, rn);
        std::optional<size_t> loff;
        std::optional<size_t> roff;
        if (ln_in_l == 1 && ln_in_r == 0 && rn_in_l == 0 && rn_in_r == 1) {
          loff = UniqueOffset(lschema, ln);
          roff = UniqueOffset(rschema, rn);
        } else if (ln_in_l == 0 && ln_in_r == 1 && rn_in_l == 1 &&
                   rn_in_r == 0) {
          loff = UniqueOffset(lschema, rn);
          roff = UniqueOffset(rschema, ln);
        }
        if (loff.has_value() && roff.has_value() && *loff < lmap.size() &&
            *roff < rmap.size()) {
          const FreeJoinOutputRef& lr = lmap[*loff];
          const FreeJoinOutputRef& rr = rmap[*roff];
          st.eqs.push_back({lr.atom, lr.col, rr.atom, rr.col});
          extracted = true;
        }
      }
    }
    if (!extracted) {
      st.residuals.push_back(c);
    }
  }
  if (st.eqs.size() == eqs_before_root) {
    return std::nullopt;
  }
  const double lrows_root = static_cast<double>(left->EmitRowCount());
  const double rrows_root = static_cast<double>(right->EmitRowCount());
  const double lbytes_root = RowBytesOf(left, rule_ctx);
  const double rbytes_root = RowBytesOf(right, rule_ctx);
  const double lraw_root = RowBytesOf(left, rule_ctx, 0);
  const double rraw_root = RowBytesOf(right, rule_ctx, 0);
  const bool root_bl = (lrows_root * lbytes_root) <= (rrows_root * rbytes_root);
  st.binary_steps.push_back(BinaryStep{
      .inter_rows = std::max(0.0, root_estimated_rows),
      .build_rows = root_bl ? lrows_root : rrows_root,
      .probe_rows = root_bl ? rrows_root : lrows_root,
      .build_row_bytes = root_bl ? lbytes_root : rbytes_root,
      .probe_row_bytes = root_bl ? rbytes_root : lbytes_root,
      .inter_row_bytes = std::max(64.0, lraw_root + rraw_root - 16.0),
  });

  // Build equivalence classes over `(atom_idx, col_idx)`.
  struct AtomCol {
    size_t atom{0};
    size_t col{0};
    auto operator<=>(const AtomCol&) const = default;
  };
  std::vector<AtomCol> nodes;
  nodes.reserve(st.eqs.size() * 2);
  for (const DecomposedEq& eq : st.eqs) {
    nodes.push_back({eq.l_atom, eq.l_col});
    nodes.push_back({eq.r_atom, eq.r_col});
  }
  std::ranges::sort(nodes);
  nodes.erase(std::unique(nodes.begin(), nodes.end()), nodes.end());
  auto find_id = [&](size_t atom, size_t col) -> size_t {
    const auto it = std::ranges::lower_bound(nodes, AtomCol{atom, col});
    return static_cast<size_t>(it - nodes.begin());
  };
  std::vector<size_t> dsu(nodes.size());
  std::iota(dsu.begin(), dsu.end(), 0);
  auto dsu_find = [&](size_t x) {
    while (dsu[x] != x) {
      dsu[x] = dsu[dsu[x]];
      x = dsu[x];
    }
    return x;
  };
  for (const DecomposedEq& eq : st.eqs) {
    const size_t a = dsu_find(find_id(eq.l_atom, eq.l_col));
    const size_t b = dsu_find(find_id(eq.r_atom, eq.r_col));
    if (a != b) {
      dsu[b] = a;
    }
  }
  std::vector<size_t> root_to_var(nodes.size(), kMaxFreeJoinVars);
  std::vector<ValueType> var_types;
  std::vector<uint8_t> var_unsigned;
  std::vector<uint8_t> var_is_bool;
  size_t num_vars = 0;
  for (size_t i = 0; i < nodes.size(); ++i) {
    const AtomCol& ac = nodes[i];
    const Column& col = st.atom_plans[ac.atom]->GetSchema().GetColumn(ac.col);
    if (!IsFreeJoinHashableKeyType(
            col.Type(), static_cast<Collation>(col.GetCollation()))) {
      return std::nullopt;
    }
    const size_t rt = dsu_find(i);
    if (root_to_var[rt] == kMaxFreeJoinVars) {
      if (num_vars >= kMaxFreeJoinVars) {
        return std::nullopt;
      }
      root_to_var[rt] = num_vars++;
      var_types.push_back(col.Type());
      var_unsigned.push_back(col.IsUnsigned() ? 1U : 0U);
      var_is_bool.push_back(col.IsBool() ? 1U : 0U);
    } else {
      const size_t v = root_to_var[rt];
      if (var_types[v] != col.Type() ||
          var_unsigned[v] != (col.IsUnsigned() ? 1U : 0U) ||
          var_is_bool[v] != (col.IsBool() ? 1U : 0U)) {
        return std::nullopt;
      }
    }
  }

  // Deduplicate variables per atom; intra-atom self-equalities move to
  // `residual`. Record all `(atom, col)` members per variable for stats
  // propagation.
  std::vector<std::vector<size_t>> atom_vars(m);
  std::vector<std::vector<size_t>> atom_first_cols(m);
  std::vector<std::vector<std::pair<size_t, size_t>>> var_members(num_vars);
  for (size_t i = 0; i < nodes.size(); ++i) {
    const AtomCol& ac = nodes[i];
    const size_t v = root_to_var[dsu_find(i)];
    var_members[v].emplace_back(ac.atom, ac.col);
    auto& av = atom_vars[ac.atom];
    const auto it = std::ranges::find(av, v);
    if (it == av.end()) {
      av.push_back(v);
      atom_first_cols[ac.atom].push_back(ac.col);
    } else {
      const size_t first_col =
          atom_first_cols[ac.atom][static_cast<size_t>(it - av.begin())];
      const Schema& sc = st.atom_plans[ac.atom]->GetSchema();
      st.residuals.push_back(
          BinaryExpressionExp(ColumnValueExp(sc.GetColumn(first_col).Name()),
                              BinaryOperation::kEquals,
                              ColumnValueExp(sc.GetColumn(ac.col).Name())));
    }
  }

  // Must be a single connected component with every atom participating in at
  // least one join variable, and strictly alpha-cyclic (acyclic trees/stars
  // use Yannakakis+ / binary joins).
  if (!HypergraphIsConnected(atom_vars) ||
      !IsAlphaCyclicHypergraph(atom_vars, num_vars)) {
    return std::nullopt;
  }

  // Compute sound LpBound / AGM upper bound and compare against binary join
  // intermediate blowup. Skip local LP when the cached snapshot already
  // supplied `external_full_lp_ub`.
  std::optional<double> full_lp_ub = external_full_lp_ub;
  if (!full_lp_ub.has_value()) {
    full_lp_ub = ComputeLocalLpBound(st.atom_plans, atom_vars, atom_first_cols,
                                     num_vars);
  }
  double sum_atom_rows = 0.0;
  double sum_atom_cost = 0.0;
  for (const Plan& ap : st.atom_plans) {
    sum_atom_rows += static_cast<double>(ap->EmitRowCount());
    sum_atom_cost += ap->ExplainInfo().cumulative_cost.value_or(
        static_cast<double>(ap->AccessRowCount()) *
        cost_model::kDefaultWeights.seq_row_scan);
  }
  if (!full_lp_ub.has_value() || !std::isfinite(*full_lp_ub) ||
      sum_atom_rows <= 0.0) {
    return std::nullopt;
  }

  // Greedy cycle-closing variable order with COLT multi-variable level
  // grouping (Wang, Willsey & Suciu, SIGMOD 2023): variables sharing the exact
  // same participating atom set collapse into a single composite
  // `FreeJoinLevel` so `OocFreeJoinSource` builds one composite hash-trie group
  // instead of redundant nested single-variable levels.
  std::vector<std::vector<size_t>> var_atoms(num_vars);
  for (size_t a = 0; a < m; ++a) {
    for (size_t v : atom_vars[a]) {
      var_atoms[v].push_back(a);
    }
  }
  std::vector<uint8_t> var_bound(num_vars, 0);
  std::vector<size_t> var_order;
  var_order.reserve(num_vars);
  std::vector<FreeJoinLevel> levels;
  levels.reserve(num_vars);
  while (var_order.size() < num_vars) {
    size_t best_v = num_vars;
    size_t best_bound_inc = 0;
    size_t best_deg = 0;
    double best_min_rows = std::numeric_limits<double>::infinity();
    for (size_t v = 0; v < num_vars; ++v) {
      if (var_bound[v] || var_atoms[v].empty()) continue;
      const size_t deg = var_atoms[v].size();
      size_t bound_inc = 0;
      double min_rows = std::numeric_limits<double>::infinity();
      for (size_t a : var_atoms[v]) {
        min_rows = std::min(
            min_rows, static_cast<double>(st.atom_plans[a]->EmitRowCount()));
        const bool has_bound = std::ranges::any_of(
            atom_vars[a], [&](size_t u) { return var_bound[u] != 0; });
        if (has_bound) ++bound_inc;
      }
      if (best_v == num_vars || bound_inc > best_bound_inc ||
          (bound_inc == best_bound_inc && deg > best_deg) ||
          (bound_inc == best_bound_inc && deg == best_deg &&
           min_rows < best_min_rows)) {
        best_v = v;
        best_bound_inc = bound_inc;
        best_deg = deg;
        best_min_rows = min_rows;
      }
    }
    if (best_v == num_vars) {
      break;
    }
    std::vector<size_t> level_vars;
    level_vars.push_back(best_v);
    const std::vector<size_t>& target_atoms = var_atoms[best_v];
    for (size_t u = 0; u < num_vars; ++u) {
      if (u != best_v && !var_bound[u] && var_atoms[u] == target_atoms) {
        level_vars.push_back(u);
      }
    }
    std::vector<size_t> touched = target_atoms;
    auto bound_count = [&](size_t a) {
      size_t c = 0;
      for (size_t u : atom_vars[a]) {
        if (var_bound[u]) ++c;
      }
      return c;
    };
    std::ranges::sort(touched, [&](size_t a, size_t b) {
      const size_t ba = bound_count(a);
      const size_t bb = bound_count(b);
      if (ba != bb) return ba > bb;
      const size_t ra = st.atom_plans[a]->EmitRowCount();
      const size_t rb = st.atom_plans[b]->EmitRowCount();
      if (ra != rb) return ra < rb;
      return a < b;
    });
    FreeJoinLevel lvl;
    lvl.vars = level_vars;
    lvl.cover_atom = touched.front();
    lvl.probe_atoms.assign(touched.begin() + 1, touched.end());
    levels.push_back(std::move(lvl));
    for (size_t v : level_vars) {
      var_order.push_back(v);
      var_bound[v] = 1;
    }
  }
  if (levels.empty()) {
    return std::nullopt;
  }

  // Track per-atom grouped COLT levels and each atom's root-level variables so
  // the cost model reflects both multi-variable level collapsing and
  // `OocFreeJoinSource`'s lazy sub-trie threshold (`kFjLinearThreshold = 8`).
  std::vector<size_t> atom_group_count(m, 0);
  std::vector<std::vector<size_t>> atom_root_vars(m);
  for (const FreeJoinLevel& lvl : levels) {
    auto note_atom = [&](size_t a) {
      if (atom_group_count[a] == 0) {
        atom_root_vars[a] = lvl.vars;
      }
      ++atom_group_count[a];
    };
    note_atom(lvl.cover_atom);
    for (size_t pa : lvl.probe_atoms) {
      note_atom(pa);
    }
  }

  // Order each atom's key columns to match the global trie-level sequence.
  constexpr double kColtLinearThreshold = 8.0;
  std::vector<FreeJoinAtom> atoms;
  atoms.reserve(m);
  double fj_build_rows = 0.0;
  double fj_build_bw_extra = 0.0;
  double fj_resident_bytes = 0.0;
  double sum_atom_bytes = 0.0;
  double sum_atom_build_weighted = 0.0;
  double min_raw_rb1 = std::numeric_limits<double>::infinity();
  double min_raw_rb2 = std::numeric_limits<double>::infinity();
  double min_atom_rows1 = std::numeric_limits<double>::infinity();
  double min_atom_rows2 = std::numeric_limits<double>::infinity();
  double min_atom_bytes = std::numeric_limits<double>::infinity();
  double min_atom_bytes_rows = 0.0;
  double min_atom_bytes_rb = 64.0;
  for (size_t a = 0; a < m; ++a) {
    FreeJoinAtom fa;
    fa.input = st.atom_plans[a];
    fa.source_group = st.atom_groups[a];
    const Schema& sc = fa.input->GetSchema();
    std::vector<size_t> root_key_slots;
    for (size_t v : var_order) {
      const auto it = std::ranges::find(atom_vars[a], v);
      if (it == atom_vars[a].end()) continue;
      const size_t col_idx =
          atom_first_cols[a][static_cast<size_t>(it - atom_vars[a].begin())];
      const Column& col = sc.GetColumn(col_idx);
      fa.key_vars.push_back(v);
      fa.key_cols.push_back(col.Name());
      fa.key_types.push_back(col.Type());
      fa.key_is_unsigned.push_back(col.IsUnsigned() ? 1U : 0U);
      if (std::ranges::find(atom_root_vars[a], v) != atom_root_vars[a].end()) {
        root_key_slots.push_back(col_idx);
      }
    }
    const double atom_rows = static_cast<double>(fa.input->EmitRowCount());
    const size_t grouped_levels = std::max<size_t>(1, atom_group_count[a]);
    double effective_levels = 1.0;
    if (grouped_levels > 1) {
      double sub_frac = 1.0;
      const TableStatistics& ast = fa.input->GetStats();
      if (ast.IsMeasured() && atom_rows > 0.0 && !root_key_slots.empty()) {
        const double root_ndv = std::clamp(
            ast.EstimateDistinctRows(root_key_slots), 1.0, atom_rows);
        const double avg_bucket = atom_rows / root_ndv;
        sub_frac =
            avg_bucket <= kColtLinearThreshold
                ? 0.15
                : std::clamp((avg_bucket - kColtLinearThreshold) / avg_bucket,
                             0.15, 1.0);
      }
      effective_levels += static_cast<double>(grouped_levels - 1) * sub_frac;
    }
    const double row_bytes = RowBytesOf(fa.input, rule_ctx);
    const double raw_row_bytes = RowBytesOf(fa.input, rule_ctx, 0);
    const double wscale = WidthScale(row_bytes);
    const double atom_bytes = atom_rows * row_bytes;
    sum_atom_bytes += atom_bytes;
    sum_atom_build_weighted += atom_rows * wscale;
    if (raw_row_bytes < min_raw_rb1) {
      min_raw_rb2 = min_raw_rb1;
      min_raw_rb1 = raw_row_bytes;
    } else if (raw_row_bytes < min_raw_rb2) {
      min_raw_rb2 = raw_row_bytes;
    }
    if (atom_rows < min_atom_rows1) {
      min_atom_rows2 = min_atom_rows1;
      min_atom_rows1 = atom_rows;
    } else if (atom_rows < min_atom_rows2) {
      min_atom_rows2 = atom_rows;
    }
    if (atom_rows > 0.0 && atom_bytes < min_atom_bytes) {
      min_atom_bytes = atom_bytes;
      min_atom_bytes_rows = atom_rows;
      min_atom_bytes_rb = row_bytes;
    }
    fj_build_rows += atom_rows * effective_levels;
    fj_build_bw_extra += atom_rows * effective_levels * (wscale - 1.0);
    // Resident footprint: materialized tuple storage + row pointer index +
    // lazy COLT hash-trie overhead per materialized level.
    fj_resident_bytes +=
        atom_rows * (row_bytes + static_cast<double>(sizeof(const uint8_t*)) +
                     (24.0 * effective_levels));
    atoms.push_back(std::move(fa));
  }

  const auto& w = cost_model::kDefaultWeights;
  const double mem_budget =
      ResolveFreeJoinMemoryBudgetBytes(operator_memory_budget_bytes, rule_ctx);
  double bin_cpu_serial = 0.0;
  double bin_spill_io = 0.0;
  for (const BinaryStep& step : st.binary_steps) {
    const double build_work =
        step.build_rows * w.hash_build_row * WidthScale(step.build_row_bytes);
    const double probe_work =
        step.probe_rows * w.hash_probe_row * WidthScale(step.probe_row_bytes);
    const double in_sum = step.build_rows + step.probe_rows;
    const double emit_excess =
        (std::isfinite(step.inter_rows) && step.inter_rows > in_sum)
            ? (step.inter_rows - in_sum)
            : 0.0;
    bin_cpu_serial += build_work + probe_work + (emit_excess * w.seq_row_scan);
    bin_spill_io += EstimateBinaryStepSpill(
        step.build_rows, step.build_row_bytes, step.probe_rows,
        step.probe_row_bytes, mem_budget, w.spill_byte_factor);
  }
  const double skew_pair_ub =
      EstimateSkewedBinaryUpperBound(st.atom_plans, atom_vars, atom_first_cols);
  const double eff_bin_inter =
      std::max(skew_pair_ub, external_binary_inter_ub.value_or(0.0));
  if (eff_bin_inter > 0.0) {
    const double min_pair_rb =
        (std::isfinite(min_raw_rb1) && std::isfinite(min_raw_rb2))
            ? std::max(64.0, min_raw_rb1 + min_raw_rb2 - 16.0)
            : 64.0;
    const double min_pair_in =
        (std::isfinite(min_atom_rows1) && std::isfinite(min_atom_rows2))
            ? (min_atom_rows1 + min_atom_rows2)
            : 0.0;
    const double emit_excess =
        (std::isfinite(eff_bin_inter) && eff_bin_inter > min_pair_in)
            ? (eff_bin_inter - min_pair_in)
            : 0.0;
    bin_cpu_serial =
        std::max(bin_cpu_serial,
                 (eff_bin_inter * w.hash_probe_row * WidthScale(min_pair_rb)) +
                     (sum_atom_build_weighted * w.hash_build_row) +
                     (emit_excess * w.seq_row_scan));
    if (std::isfinite(min_atom_bytes) && min_atom_bytes_rows > 0.0) {
      const auto max_eff_spill = [&](double other_r, double other_rb) {
        if (!(other_r > 0.0) || !std::isfinite(other_r)) {
          return;
        }
        const double other_bytes = other_r * other_rb;
        const double inter_bytes = eff_bin_inter * min_pair_rb;
        const bool build_inter =
            std::isfinite(inter_bytes) && inter_bytes <= other_bytes;
        const double eff_br = build_inter ? eff_bin_inter : other_r;
        const double eff_brb = build_inter ? min_pair_rb : other_rb;
        const double eff_pr = build_inter ? other_r : eff_bin_inter;
        const double eff_prb = build_inter ? other_rb : min_pair_rb;
        bin_spill_io =
            std::max(bin_spill_io,
                     EstimateBinaryStepSpill(eff_br, eff_brb, eff_pr, eff_prb,
                                             mem_budget, w.spill_byte_factor));
      };
      max_eff_spill(min_atom_bytes_rows, min_atom_bytes_rb);
      if (lrows_root * lbytes_root <= rrows_root * rbytes_root) {
        max_eff_spill(lrows_root, lbytes_root);
      } else {
        max_eff_spill(rrows_root, rbytes_root);
      }
    }
  }
  // `OocFreeJoinSource::BuildResidentTries` (`ooc_free_join_sink.cpp`) builds
  // hash tries serially, whereas root-range probe pull scales in parallel by
  // `binary_dop_factor` when resident in memory; when resident tries exceed the
  // operator memory grant, `OocFreeJoinSource::OpenFallbackChain` spills atoms
  // to `SpillableStore` and falls back to a serial hash-join chain.
  const double bin_dfac = std::isfinite(binary_dop_factor)
                              ? std::clamp(binary_dop_factor, 1e-6, 1.0)
                              : 1.0;
  const double bin_cost = (bin_cpu_serial * bin_dfac) + bin_spill_io;

  const bool exceeds_grant =
      mem_budget > 0.0 && std::isfinite(mem_budget) &&
      (!std::isfinite(fj_resident_bytes) || fj_resident_bytes > mem_budget);
  double fj_spill_io = 0.0;
  if (exceeds_grant) {
    cascades::MemoryBudget fj_mb;
    fj_mb.max_memory_bytes = mem_budget;
    fj_mb.row_size_bytes = fj_resident_bytes;
    fj_spill_io = cascades::EstimateMemorySpillCost(
        cascades::OperatorCostKind::kSort, 1.0, fj_mb);
  }
  const double fj_probe_dfac = exceeds_grant ? 1.0 : bin_dfac;
  const double fj_probe_row_bytes =
      sum_atom_rows > 0.0 ? std::max(64.0, sum_atom_bytes / sum_atom_rows)
                          : 64.0;
  const double fj_probe_wscale = WidthScale(fj_probe_row_bytes);
  const auto compute_fj_costs = [&](double probe_rows) {
    const double cpu =
        (fj_build_rows * w.hash_build_row) +
        (probe_rows * w.hash_probe_row * fj_probe_wscale * fj_probe_dfac);
    const double mem_bw = fj_build_bw_extra * w.hash_build_row;
    // Fallback chain loses WCOJ intersection and executes a serial binary
    // hash-join chain over spilled atoms (paying both atom spill and the
    // serial chain's own CPU and spill costs).
    const double fallback_cpu =
        exceeds_grant ? std::max(cpu, bin_cpu_serial) : cpu;
    const double total_spill =
        exceeds_grant ? (fj_spill_io + bin_spill_io) : fj_spill_io;
    return std::tuple<double, double, double, double>{
        fallback_cpu + mem_bw + total_spill, fallback_cpu, mem_bw, total_spill};
  };

  auto [fj_cost, fj_cpu, fj_mem_bw, fj_spill] = compute_fj_costs(*full_lp_ub);
  if (!exceeds_grant && !(fj_cost < bin_cost * kTrieTightenCostRatio)) {
    std::optional<double> trie_ub;
    if (has_cached_distinct_trie_ub) {
      trie_ub = cached_distinct_trie_ub;
    } else {
      trie_ub = ComputeDistinctTrieProbeBound(st.atom_plans, atom_vars,
                                              atom_first_cols, num_vars);
      if (computed_distinct_trie_ub != nullptr) {
        *computed_distinct_trie_ub =
            trie_ub.value_or(std::numeric_limits<double>::quiet_NaN());
      }
    }
    if (trie_ub.has_value() && std::isfinite(*trie_ub) && *trie_ub >= 0.0) {
      std::tie(fj_cost, fj_cpu, fj_mem_bw, fj_spill) =
          compute_fj_costs(std::min(*full_lp_ub, *trie_ub));
    }
  }
  if (exceeds_grant ? !(fj_cost < bin_cost)
                    : !(fj_cost < bin_cost * kMaxFreeJoinSanityRatio)) {
    return std::nullopt;
  }

  std::vector<Column> out_cols;
  out_cols.reserve(st.output_map.size());
  for (const FreeJoinOutputRef& ref : st.output_map) {
    out_cols.push_back(st.atom_plans[ref.atom]->GetSchema().GetColumn(ref.col));
  }
  Schema out_schema("", std::move(out_cols));
  for (const Expression& r : st.residuals) {
    if (!ResidualRefsUnambiguous(r, out_schema)) {
      return std::nullopt;
    }
  }
  const size_t est_rows = static_cast<size_t>(
      std::clamp(std::max(0.0, root_estimated_rows), 0.0,
                 static_cast<double>(std::numeric_limits<size_t>::max() / 2)));
  TableStatistics stats = BuildFreeJoinStats(
      st.atom_plans, var_members, st.output_map, out_schema, est_rows);
  Expression residual = JoinResidualConjuncts(st.residuals);
  Plan plan = std::make_shared<FreeJoinPlan>(
      std::move(atoms), std::move(levels), std::move(st.output_map), num_vars,
      std::move(residual), std::move(out_schema), std::move(stats));
  return FreeJoinBuildResult{
      .plan = std::move(plan),
      .estimated_rows = static_cast<double>(est_rows),
      .free_join_cost = fj_cost,
      .binary_inter_cost = bin_cost,
      .sum_atom_cost = sum_atom_cost,
      .cpu_cost = fj_cpu,
      .mem_bw_cost = fj_mem_bw,
      .spill_io_cost = fj_spill,
  };
}

}  // namespace tinylamb
