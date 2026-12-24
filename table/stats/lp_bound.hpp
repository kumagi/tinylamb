/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_STATS_LP_BOUND_HPP
#define TINYLAMB_TABLE_STATS_LP_BOUND_HPP

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace tinylamb::stats {

inline constexpr uint8_t kMaxLpQueryVars = 16;
inline constexpr uint8_t kMaxLpQueryRels = 12;
inline constexpr uint8_t kMaxShannonLpVars = 5;

// Degree-sequence norms for one join key of one relation.
// Only norms with `exact_upper == true` (or `linf_exact_upper == true` for
// `l1`/`linf` alone) may be used as sound upper bounds (Phase 2A/4C invariant).
struct JoinKeyNorms {
  double l1{0.0};    // |R| (non-null count)
  double l2{0.0};    // ||deg||_2 (0 = unavailable)
  double linf{0.0};  // max_v deg(v) (0 = unavailable)
  bool exact_upper{false};
  double l4{0.0};                // ||deg||_4 (0 = unavailable)
  bool linf_exact_upper{false};  // l1 and linf alone are sound upper bounds
};

// Relaxes sound `JoinKeyNorms` for an additive non-negative degree perturbation
// `e >= 0` with `||e||_1 <= delta_rows` (e.g. `delta_rows` unanalyzed inserts,
// or up to `delta_rows` bounded in-place row rewrites + live MVCC pre-images).
//
// Soundness proof (Minkowski + monotonicity of l_p norms):
//   ||d_0 + e||_p <= ||d_0||_p + ||e||_p <= ||d_0||_p + ||e||_1
//                 <= ||d_0||_p + delta_rows   for all p in {1, 2, 4, inf},
// and ||d_0 + e||_p <= ||d_0 + e||_1 <= l1_0 + delta_rows. Deletions only
// decrease degrees and never violate an upper bound.
//
// MVCC precondition: `TableIncarnation::RowsRewrittenInPlace()` is a sticky
// 1-bit latch without a cumulative rewrite/version-chain count, so callers that
// observe `RowsRewrittenInPlace() == true` without an explicit upper bound on
// cumulative rewrites + active historical versions must continue to fail closed
// (`exact_upper = false, linf_exact_upper = false`). Invalid or negative
// `delta_rows` also fails closed.
[[nodiscard]] inline JoinKeyNorms RelaxJoinKeyNormsForDelta(
    const JoinKeyNorms& base, double delta_rows) noexcept {
  auto fail_closed = [&]() noexcept {
    JoinKeyNorms out = base;
    out.exact_upper = false;
    out.linf_exact_upper = false;
    return out;
  };
  if (!std::isfinite(delta_rows) || delta_rows < 0.0 ||
      (!base.exact_upper && !base.linf_exact_upper) ||
      !std::isfinite(base.l1) || base.l1 < 0.0) {
    return fail_closed();
  }
  if (delta_rows == 0.0) {
    return base;
  }
  auto round_up_add = [](double a, double b) noexcept -> double {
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
  };
  const double new_l1 = round_up_add(base.l1, delta_rows);
  if (!std::isfinite(new_l1)) {
    return fail_closed();
  }
  JoinKeyNorms out = base;
  out.l1 = new_l1;
  if (std::isfinite(base.linf) && base.linf > 0.0) {
    out.linf = std::min(new_l1, round_up_add(base.linf, delta_rows));
  } else if (base.l1 == 0.0) {
    out.linf = new_l1;
  }
  if (base.exact_upper) {
    if (std::isfinite(base.l2) && base.l2 > 0.0) {
      out.l2 = std::min(new_l1, round_up_add(base.l2, delta_rows));
    } else if (base.l1 == 0.0) {
      out.l2 = new_l1;
    }
    if (std::isfinite(base.l4) && base.l4 > 0.0) {
      out.l4 = std::min(new_l1, round_up_add(base.l4, delta_rows));
    } else if (base.l1 == 0.0) {
      out.l4 = new_l1;
    }
    if (out.l4 > 0.0 && out.linf > out.l4) {
      out.l4 = out.linf;
    }
    if (out.l2 > 0.0 && out.l4 > out.l2) {
      out.l2 = out.l4;
    }
  }
  return out;
}

// Multi-way LpBound upper bound for an equi-join chain / star on a shared key
// or binary join using generalized Holder over p in {1, 2, 4, inf}:
//   sum_x prod_i deg_i(x) <= prod_i ||deg_i||_{p_i} whenever sum_i 1/p_i >= 1.
// Uses an exact 5-state DP over 4 * sum(1/p_i) in {0, 1, 2, 3, 4} in O(K) time
// with long double arithmetic and a tiny upward rounding cushion.
// Returns std::nullopt if any participating relation lacks exact_upper and
// linf_exact_upper norms.
[[nodiscard]] inline std::optional<double> ComputeExactLpUpperBound(
    std::span<const JoinKeyNorms> rels) noexcept {
  if (rels.empty()) {
    return std::nullopt;
  }
  for (const auto& r : rels) {
    if ((!r.exact_upper && !r.linf_exact_upper) || !std::isfinite(r.l1) ||
        r.l1 < 0.0) {
      return std::nullopt;
    }
    if (r.l1 == 0.0) {
      return 0.0;
    }
  }
  if (rels.size() == 1) {
    return rels[0].l1;
  }
  constexpr long double kInf = std::numeric_limits<long double>::infinity();
  std::array<long double, 5> dp{1.0L, kInf, kInf, kInf, kInf};
  for (const auto& r : rels) {
    const long double l1 = static_cast<long double>(r.l1);
    const bool has_linf = std::isfinite(r.linf) && r.linf > 0.0;
    const long double linf =
        has_linf ? std::min(static_cast<long double>(r.linf), l1) : kInf;
    const bool has_l4 = r.exact_upper && std::isfinite(r.l4) && r.l4 > 0.0;
    const long double l4 =
        has_l4 ? std::min(static_cast<long double>(r.l4), l1) : kInf;
    const bool has_l2 = r.exact_upper && std::isfinite(r.l2) && r.l2 > 0.0;
    const long double l2 =
        has_l2 ? std::min(static_cast<long double>(r.l2), l1) : kInf;
    std::array<long double, 5> next{kInf, kInf, kInf, kInf, kInf};
    for (size_t s = 0; s < 5; ++s) {
      if (!std::isfinite(dp[s])) {
        continue;
      }
      if (has_linf) {
        next[s] = std::min(next[s], dp[s] * linf);
      }
      if (has_l4) {
        const size_t ns = std::min<size_t>(4, s + 1);
        next[ns] = std::min(next[ns], dp[s] * l4);
      }
      if (has_l2) {
        const size_t ns = std::min<size_t>(4, s + 2);
        next[ns] = std::min(next[ns], dp[s] * l2);
      }
      next[4] = std::min(next[4], dp[s] * l1);
    }
    dp = next;
  }
  const long double best = dp[4];
  if (!std::isfinite(best) ||
      best > static_cast<long double>(std::numeric_limits<double>::max())) {
    return std::nullopt;
  }
  double out = static_cast<double>(best);
  if (static_cast<long double>(out) < best) {
    out = std::nextafter(out, std::numeric_limits<double>::infinity());
  }
  return out;
}

// Single sound L_p norm constraint on relation `rel_idx` and non-empty key
// subset `key_mask`: ||deg_{R}(Y)||_p <= bound, where p = 4 / inv_p_num
// (inv_p_num == 0 => p = inf, 1 => p = 4, 2 => p = 2).
struct LpNormConstraint {
  uint8_t rel_idx{0};
  uint32_t key_mask{0};
  uint8_t inv_p_num{0};  // 0 (inf), 1 (L4), or 2 (L2)
  double bound{0.0};
};

// Multi-way / cyclic equi-join upper-bound query under bag semantics.
// Every `rel_l1[i]` and `constraints[k].bound` must be a sound upper bound.
struct LpBoundQuery {
  uint8_t num_vars{0};
  uint8_t num_rels{0};
  std::array<uint32_t, kMaxLpQueryRels> rel_key_masks{};
  std::array<double, kMaxLpQueryRels> rel_l1{};
  std::vector<LpNormConstraint> constraints;
};

namespace detail {

// Solves the bag-semantics LpBound polymatroid LP for `m <= kMaxShannonLpVars`
// join-key equivalence classes and `r` relations:
//   Variables: h(S) for non-empty S subseteq {0..m-1}, and d_i = H(w_i | K_i)
//              for each relation i = 0..r-1 (all >= 0).
//   Objective: max h(K) + sum_i d_i.
//   Constraints (all RHS b_k >= 0, so x = 0 is initially feasible):
//     - d_i + h(K_i) <= log2(l1_i)
//     - d_i + h(K_i) - (1 - 1/p) * h(Y) <= log2(bound)
//     - Elemental monotonicity: h(K \ {v}) - h(K) <= 0
//     - Elemental submodularity: h(S u {u,v}) + h(S) - h(S u {u}) - h(S u {v})
//     <= 0
// Uses compact dictionary primal simplex with Bland's rule, then extracts the
// dual y >= 0 and independently verifies dual feasibility in long double (with
// explicit residual repair) so early stop or rounding can never underestimate.
[[nodiscard]] inline std::optional<long double> SolveShannonLpDualVerified(
    uint8_t m, uint8_t r, const std::array<uint32_t, kMaxLpQueryRels>& rmasks,
    const std::array<long double, kMaxLpQueryRels>& rl1,
    const std::vector<LpNormConstraint>& cons, size_t max_pivots = 512) {
  if (m == 0 || m > kMaxShannonLpVars || r == 0 || r > kMaxLpQueryRels) {
    return std::nullopt;
  }
  const size_t full = (size_t{1} << m) - 1U;
  const size_t n = full + r;
  struct Row {
    std::vector<std::pair<uint16_t, double>> coeffs;
    double rhs{0.0};
  };
  std::vector<Row> rows;
  rows.reserve(r + cons.size() + m + (size_t{1} << m) * m);
  auto add_row = [&](std::vector<std::pair<uint16_t, double>> cs,
                     long double rhs_ld) {
    // Coalesce duplicate variable indices.
    std::sort(cs.begin(), cs.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    std::vector<std::pair<uint16_t, double>> merged;
    merged.reserve(cs.size());
    for (const auto& [idx, val] : cs) {
      if (!merged.empty() && merged.back().first == idx) {
        merged.back().second += val;
      } else {
        merged.emplace_back(idx, val);
      }
    }
    merged.erase(std::remove_if(merged.begin(), merged.end(),
                                [](const auto& kv) {
                                  return std::fabs(kv.second) == 0.0;
                                }),
                 merged.end());
    if (merged.empty()) {
      return;
    }
    const double rhs =
        rhs_ld <= 0.0L ? 0.0 : static_cast<double>(rhs_ld + 1e-15L);
    rows.push_back(Row{.coeffs = std::move(merged), .rhs = rhs});
  };

  long double total_log_l1 = 0.0L;
  for (uint8_t i = 0; i < r; ++i) {
    const long double l1_safe = std::max(1.0L, rl1[i]);
    const long double log_l1 = std::log2l(l1_safe);
    total_log_l1 += log_l1;
    std::vector<std::pair<uint16_t, double>> cs;
    cs.emplace_back(static_cast<uint16_t>(full + i), 1.0);
    if (rmasks[i] != 0) {
      cs.emplace_back(static_cast<uint16_t>(rmasks[i] - 1U), 1.0);
    }
    add_row(std::move(cs), log_l1);
  }
  for (const LpNormConstraint& c : cons) {
    if (c.rel_idx >= r || c.key_mask == 0 ||
        (c.key_mask & ~rmasks[c.rel_idx]) != 0 || c.inv_p_num > 2 ||
        !std::isfinite(c.bound) || c.bound <= 0.0) {
      continue;
    }
    const double coeff_y = -(1.0 - (0.25 * static_cast<double>(c.inv_p_num)));
    const long double b_safe =
        std::max(1.0L, std::min(static_cast<long double>(c.bound),
                                std::max(1.0L, rl1[c.rel_idx])));
    std::vector<std::pair<uint16_t, double>> cs;
    cs.emplace_back(static_cast<uint16_t>(full + c.rel_idx), 1.0);
    if (rmasks[c.rel_idx] != 0) {
      cs.emplace_back(static_cast<uint16_t>(rmasks[c.rel_idx] - 1U), 1.0);
    }
    cs.emplace_back(static_cast<uint16_t>(c.key_mask - 1U), coeff_y);
    add_row(std::move(cs), std::log2l(b_safe));
  }
  // Elemental monotonicity: h(K \ {v}) - h(K) <= 0.
  for (uint8_t v = 0; v < m; ++v) {
    const size_t without_v = full & ~(size_t{1} << v);
    std::vector<std::pair<uint16_t, double>> cs;
    if (without_v != 0) {
      cs.emplace_back(static_cast<uint16_t>(without_v - 1U), 1.0);
    }
    cs.emplace_back(static_cast<uint16_t>(full - 1U), -1.0);
    add_row(std::move(cs), 0.0L);
  }
  // Elemental submodularity: h(S u {u,v}) + h(S) - h(S u {u}) - h(S u {v}) <=
  // 0.
  for (uint8_t u = 0; u < m; ++u) {
    for (uint8_t v = static_cast<uint8_t>(u + 1); v < m; ++v) {
      const size_t bu = size_t{1} << u;
      const size_t bv = size_t{1} << v;
      const size_t buv = bu | bv;
      for (size_t s = 0; s <= full; ++s) {
        if ((s & buv) != 0) {
          continue;
        }
        std::vector<std::pair<uint16_t, double>> cs;
        cs.emplace_back(static_cast<uint16_t>((s | buv) - 1U), 1.0);
        if (s != 0) {
          cs.emplace_back(static_cast<uint16_t>(s - 1U), 1.0);
        }
        cs.emplace_back(static_cast<uint16_t>((s | bu) - 1U), -1.0);
        cs.emplace_back(static_cast<uint16_t>((s | bv) - 1U), -1.0);
        add_row(std::move(cs), 0.0L);
      }
    }
  }

  const size_t nrows = rows.size();
  const size_t stride = n + 1U;
  std::vector<double> tab((nrows + 1U) * stride, 0.0);
  for (size_t i = 0; i < nrows; ++i) {
    for (const auto& [col, val] : rows[i].coeffs) {
      tab[i * stride + col] = val;
    }
    tab[i * stride + n] = rows[i].rhs;
  }
  // Objective row: max h(K) + sum_i d_i.
  std::vector<double> obj_c(n, 0.0);
  obj_c[full - 1U] = 1.0;
  tab[nrows * stride + (full - 1U)] = 1.0;
  for (uint8_t i = 0; i < r; ++i) {
    obj_c[full + i] = 1.0;
    tab[nrows * stride + full + i] = 1.0;
  }

  std::vector<uint32_t> basic(nrows);
  std::vector<uint32_t> nonbasic(n);
  for (size_t i = 0; i < nrows; ++i) {
    basic[i] = static_cast<uint32_t>(n + i);
  }
  for (size_t j = 0; j < n; ++j) {
    nonbasic[j] = static_cast<uint32_t>(j);
  }

  constexpr double kEps = 1e-10;
  bool optimal = false;
  for (size_t iter = 0; iter < max_pivots; ++iter) {
    size_t enter = n;
    uint32_t best_nb = std::numeric_limits<uint32_t>::max();
    for (size_t j = 0; j < n; ++j) {
      if (tab[nrows * stride + j] > kEps && nonbasic[j] < best_nb) {
        best_nb = nonbasic[j];
        enter = j;
      }
    }
    if (enter == n) {
      optimal = true;
      break;
    }
    size_t leave = nrows;
    double best_ratio = std::numeric_limits<double>::infinity();
    uint32_t best_b = std::numeric_limits<uint32_t>::max();
    for (size_t i = 0; i < nrows; ++i) {
      const double a = tab[i * stride + enter];
      if (a <= kEps) {
        continue;
      }
      const double ratio = std::max(0.0, tab[i * stride + n]) / a;
      if (ratio + 1e-12 < best_ratio ||
          (std::fabs(ratio - best_ratio) <= 1e-12 && basic[i] < best_b)) {
        best_ratio = ratio;
        best_b = basic[i];
        leave = i;
      }
    }
    if (leave == nrows) {
      return std::nullopt;
    }
    double* lrow = &tab[leave * stride];
    const double inv_p = 1.0 / lrow[enter];
    if (!std::isfinite(inv_p)) {
      return std::nullopt;
    }
    for (size_t j = 0; j <= n; ++j) {
      if (j != enter) {
        lrow[j] *= inv_p;
      }
    }
    lrow[enter] = inv_p;
    for (size_t i = 0; i <= nrows; ++i) {
      if (i == leave) {
        continue;
      }
      double* irow = &tab[i * stride];
      const double f = irow[enter];
      if (f == 0.0) {
        continue;
      }
      for (size_t j = 0; j < n; ++j) {
        if (j != enter) {
          irow[j] -= f * lrow[j];
        }
      }
      irow[n] += (i == nrows ? f : -f) * lrow[n];
      irow[enter] = -f * inv_p;
    }
    std::swap(basic[leave], nonbasic[enter]);
  }
  if (!optimal) {
    return std::nullopt;
  }

  // Independent dual feasibility verification in long double.
  std::vector<long double> y(nrows, 0.0L);
  for (size_t j = 0; j < n; ++j) {
    if (nonbasic[j] >= n) {
      const double rc = tab[nrows * stride + j];
      if (rc < 0.0 && std::isfinite(rc)) {
        y[nonbasic[j] - n] = static_cast<long double>(-rc);
      }
    }
  }
  std::vector<long double> aty(n, 0.0L);
  long double dual_obj = 0.0L;
  for (size_t i = 0; i < nrows; ++i) {
    if (y[i] == 0.0L) {
      continue;
    }
    dual_obj += static_cast<long double>(rows[i].rhs) * y[i];
    for (const auto& [col, val] : rows[i].coeffs) {
      aty[col] += static_cast<long double>(val) * y[i];
    }
  }
  const long double x_upper = std::max(1.0L, total_log_l1);
  long double repair = 0.0L;
  for (size_t j = 0; j < n; ++j) {
    const long double cj = static_cast<long double>(obj_c[j]);
    if (aty[j] < cj) {
      const long double deficit = cj - aty[j];
      if (deficit > 1e-6L || !std::isfinite(deficit)) {
        return std::nullopt;
      }
      repair += deficit * x_upper;
    }
  }
  const long double log_ub = dual_obj + repair;
  if (!std::isfinite(log_ub) || log_ub < 0.0L || log_ub > 1000.0L) {
    return std::nullopt;
  }
  return std::exp2l(log_ub) * (1.0L + 1e-11L);
}

}  // namespace detail

// Computes a sound bag-semantics upper bound for an equi-join query (acyclic
// or cyclic) combining:
//   1. Exact per-EC generalized Holder bounds (p in {1, 2, 4, inf}),
//   2. Greedy chain extension via minimum conditional L_inf degree,
//   3. Bag-semantics triangle AGM bounds sqrt(l1_i l1_j l1_k linf_i linf_j
//   linf_k),
//   4. Dual-verified Shannon polymatroid LP when active join-key ECs <= 5 and
//      the join is cyclic or has >= 2 constraints across >= 3 relations.
// Never underestimates even under early LP termination or FP rounding.
[[nodiscard]] inline std::optional<double> ComputeLpBoundQueryUpperBound(
    const LpBoundQuery& q) {
  if (q.num_rels == 0 || q.num_rels > kMaxLpQueryRels ||
      q.num_vars > kMaxLpQueryVars) {
    return std::nullopt;
  }
  constexpr long double kInf = std::numeric_limits<long double>::infinity();
  long double cross_factor = 1.0L;
  std::array<uint8_t, kMaxLpQueryRels> rel_remap{};
  rel_remap.fill(kMaxLpQueryRels);
  std::array<uint32_t, kMaxLpQueryRels> rmasks{};
  std::array<long double, kMaxLpQueryRels> rl1{};
  uint8_t ar = 0;
  uint32_t used_var_mask = 0;
  for (uint8_t i = 0; i < q.num_rels; ++i) {
    if (!std::isfinite(q.rel_l1[i]) || q.rel_l1[i] < 0.0) {
      return std::nullopt;
    }
    if (q.rel_l1[i] == 0.0) {
      return 0.0;
    }
    const long double l1 = static_cast<long double>(q.rel_l1[i]);
    const uint32_t km = q.rel_key_masks[i];
    if (km == 0) {
      cross_factor *= l1;
      continue;
    }
    rel_remap[i] = ar;
    rmasks[ar] = km;
    rl1[ar] = l1;
    used_var_mask |= km;
    ++ar;
  }
  auto to_opt = [](long double v) -> std::optional<double> {
    if (!std::isfinite(v) ||
        v > static_cast<long double>(std::numeric_limits<double>::max())) {
      return std::nullopt;
    }
    double out = static_cast<double>(v);
    if (static_cast<long double>(out) < v) {
      out = std::nextafter(out, std::numeric_limits<double>::infinity());
    }
    return out;
  };
  if (ar == 0) {
    return to_opt(cross_factor);
  }
  // Compact used join-key ECs into contiguous 0..am-1.
  std::array<uint8_t, kMaxLpQueryVars> var_remap{};
  var_remap.fill(kMaxLpQueryVars);
  uint8_t am = 0;
  for (uint8_t v = 0; v < q.num_vars; ++v) {
    if ((used_var_mask & (uint32_t{1} << v)) != 0) {
      var_remap[v] = am++;
    }
  }
  auto remap_mask = [&](uint32_t mask) -> uint32_t {
    uint32_t out = 0;
    while (mask != 0) {
      const auto b = static_cast<uint8_t>(std::countr_zero(mask));
      mask &= mask - 1U;
      if (b < q.num_vars && var_remap[b] < am) {
        out |= uint32_t{1} << var_remap[b];
      }
    }
    return out;
  };
  for (uint8_t i = 0; i < ar; ++i) {
    rmasks[i] = remap_mask(rmasks[i]);
  }
  std::vector<LpNormConstraint> cons;
  cons.reserve(q.constraints.size());
  for (const LpNormConstraint& c : q.constraints) {
    if (c.rel_idx >= q.num_rels || rel_remap[c.rel_idx] >= ar ||
        c.inv_p_num > 2 || !std::isfinite(c.bound) || c.bound <= 0.0) {
      continue;
    }
    const uint8_t nr = rel_remap[c.rel_idx];
    const uint32_t nm = remap_mask(c.key_mask);
    if (nm == 0 || (nm & ~rmasks[nr]) != 0) {
      continue;
    }
    cons.push_back(LpNormConstraint{.rel_idx = nr,
                                    .key_mask = nm,
                                    .inv_p_num = c.inv_p_num,
                                    .bound = c.bound});
  }

  long double best = 1.0L;
  for (uint8_t i = 0; i < ar; ++i) {
    best *= rl1[i];
  }
  if (ar == 1) {
    return to_opt(best * cross_factor);
  }

  auto min_linf_on_subset = [&](uint8_t i, uint32_t covered) -> long double {
    long double res = rl1[i];
    for (const LpNormConstraint& c : cons) {
      if (c.rel_idx == i && c.inv_p_num == 0 && (c.key_mask & ~covered) == 0) {
        res = std::min(res, static_cast<long double>(c.bound));
      }
    }
    return res;
  };

  // 1. Greedy chain extension from each pivot relation using L_inf.
  for (uint8_t pivot = 0; pivot < ar; ++pivot) {
    uint32_t covered = rmasks[pivot];
    uint16_t used = static_cast<uint16_t>(uint16_t{1} << pivot);
    long double cur = rl1[pivot];
    for (uint8_t step = 1; step < ar; ++step) {
      uint8_t pick = ar;
      long double pick_cost = kInf;
      for (uint8_t j = 0; j < ar; ++j) {
        if ((used & (uint16_t{1} << j)) != 0) {
          continue;
        }
        const long double cost = min_linf_on_subset(j, covered);
        if (cost < pick_cost) {
          pick_cost = cost;
          pick = j;
        }
      }
      if (pick == ar) {
        break;
      }
      used |= static_cast<uint16_t>(uint16_t{1} << pick);
      covered |= rmasks[pick];
      cur *= pick_cost;
    }
    best = std::min(best, cur);
  }

  // 2. Per-EC generalized Holder bound combined with remaining relations.
  size_t ec_with_multi_rel = 0;
  for (uint8_t v = 0; v < am; ++v) {
    const uint32_t vbit = uint32_t{1} << v;
    std::array<JoinKeyNorms, kMaxLpQueryRels> kn{};
    size_t kcnt = 0;
    uint16_t used = 0;
    uint32_t covered = 0;
    for (uint8_t i = 0; i < ar; ++i) {
      if ((rmasks[i] & vbit) == 0) {
        continue;
      }
      JoinKeyNorms nrm{
          .l1 = static_cast<double>(rl1[i]),
          .l2 = 0.0,
          .linf = 0.0,
          .exact_upper = true,
          .l4 = 0.0,
          .linf_exact_upper = true,
      };
      for (const LpNormConstraint& c : cons) {
        if (c.rel_idx != i || c.key_mask != vbit) {
          continue;
        }
        if (c.inv_p_num == 0) {
          nrm.linf = nrm.linf > 0.0 ? std::min(nrm.linf, c.bound) : c.bound;
        } else if (c.inv_p_num == 1) {
          nrm.l4 = nrm.l4 > 0.0 ? std::min(nrm.l4, c.bound) : c.bound;
        } else if (c.inv_p_num == 2) {
          nrm.l2 = nrm.l2 > 0.0 ? std::min(nrm.l2, c.bound) : c.bound;
        }
      }
      kn[kcnt++] = nrm;
      used |= static_cast<uint16_t>(uint16_t{1} << i);
      covered |= rmasks[i];
    }
    if (kcnt < 2) {
      continue;
    }
    ++ec_with_multi_rel;
    if (const auto hb = ComputeExactLpUpperBound({kn.data(), kcnt});
        hb.has_value()) {
      long double cur = static_cast<long double>(*hb);
      for (uint8_t j = 0; j < ar; ++j) {
        if ((used & (uint16_t{1} << j)) == 0) {
          cur *= min_linf_on_subset(j, covered);
        }
      }
      best = std::min(best, cur);
    }
  }

  // 3. Bag-semantics triangle AGM: for any 3 relations with pairwise overlaps
  //    P_i = K_i n (K_j u K_k), P_j = K_j n (K_i u K_k), P_k = K_k n (K_i u
  //    K_j), every EC in P_i u P_j u P_k is covered >= 2 times, so:
  //      |J_{ijk}| <= sqrt(l1_i l1_j l1_k * linf_i(P_i) linf_j(P_j)
  //      linf_k(P_k)).
  bool has_cycle = false;
  if (ar >= 3 && am >= 3) {
    for (uint8_t i = 0; i < ar; ++i) {
      if (std::popcount(rmasks[i]) < 2) continue;
      for (uint8_t j = static_cast<uint8_t>(i + 1); j < ar; ++j) {
        const uint32_t ij = rmasks[i] & rmasks[j];
        if (ij == 0 || std::popcount(rmasks[j]) < 2) continue;
        for (uint8_t k = static_cast<uint8_t>(j + 1); k < ar; ++k) {
          const uint32_t ik = rmasks[i] & rmasks[k];
          const uint32_t jk = rmasks[j] & rmasks[k];
          if (ik == 0 || jk == 0) continue;
          const uint32_t tri_vars = ij | ik | jk;
          if (std::popcount(tri_vars) < 3) continue;
          has_cycle = true;
          const long double li = min_linf_on_subset(i, ij | ik);
          const long double lj = min_linf_on_subset(j, ij | jk);
          const long double lk = min_linf_on_subset(k, ik | jk);
          const long double prod = rl1[i] * rl1[j] * rl1[k] * li * lj * lk;
          long double cur = std::sqrt(prod);
          uint32_t covered = rmasks[i] | rmasks[j] | rmasks[k];
          for (uint8_t o = 0; o < ar; ++o) {
            if (o != i && o != j && o != k) {
              cur *= min_linf_on_subset(o, covered);
            }
          }
          best = std::min(best, cur);
        }
      }
    }
  }

  // 4. Dual-verified Shannon polymatroid LP for compact queries (am <= 5) when
  //    cyclic or when multi-EC + L_p constraints can interact beyond closed
  //    forms.
  if (!has_cycle && am >= 2 && ar >= 3) {
    // Detect longer cycles (e.g. 4-cycle, 5-cycle) via bipartite incidence
    // graph Euler characteristic: |E| > |V| - 1 (or >= ar + am - 1).
    size_t inc_edges = 0;
    for (uint8_t i = 0; i < ar; ++i) {
      inc_edges += static_cast<size_t>(std::popcount(rmasks[i]));
    }
    if (inc_edges >= static_cast<size_t>(ar) + static_cast<size_t>(am)) {
      has_cycle = true;
    }
  }
  const bool run_lp =
      am <= kMaxShannonLpVars && !cons.empty() &&
      (has_cycle || (ar >= 3 && ec_with_multi_rel >= 2 && cons.size() >= 2));
  if (run_lp) {
    const size_t pivot_cap = am <= 4 ? 512U : 256U;
    if (const auto lp = detail::SolveShannonLpDualVerified(am, ar, rmasks, rl1,
                                                           cons, pivot_cap);
        lp.has_value()) {
      best = std::min(best, *lp);
    }
  }
  return to_opt(best * cross_factor);
}

}  // namespace tinylamb::stats

#endif  // TINYLAMB_TABLE_STATS_LP_BOUND_HPP
