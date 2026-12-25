/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_JOIN_CE_HPP
#define TINYLAMB_PLAN_JOIN_CE_HPP

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "expression/expression.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/ir/column_id.hpp"

namespace tinylamb {
namespace plan_detail {

inline constexpr size_t kMaxIbjsKeysPerJoin = 32;
struct JoinCeSnapshot;
struct FilteredSampleCache;

void TightenLpBoundSnapshotWithRangeConditionalLp(
    const cascades::Memo& memo, const std::vector<std::string>& rels,
    const cascades::RuleContext& context, LpBoundSnapshot* snap);

}  // namespace plan_detail

// Per-query cache shared between DPhyp and Cascades search. `mu` guards ONLY
// cache metadata/maps and IBJS probe reservations — never held across snapshot
// construction, LpBound evaluation, or storage/MVCC IBJS probes.
struct JoinCeCache {
  mutable std::mutex mu;
  uint64_t memo_revision{std::numeric_limits<uint64_t>::max()};
  std::vector<std::string> rels;
  std::vector<Expression> primed_conjs;
  std::vector<uint64_t> filter_versions;
  std::vector<uint8_t> rel_base_flags;
  std::shared_ptr<plan_detail::JoinCeSnapshot> ce_snap;
  std::shared_ptr<LpBoundSnapshot> lp_snap;
  std::shared_ptr<plan_detail::FilteredSampleCache> sample_cache;
  uint64_t lp_build_count{0};
  size_t ibjs_probes_used{0};
  size_t ibjs_probes_reserved{0};
  bool primed{false};
  bool want_lp{true};
  std::unordered_map<uint16_t, double> lp_cache;
  std::unordered_map<uint16_t, bool> lp_cyclic_cache;
  std::unordered_map<uint16_t, double> lp_distinct_cache;
  std::unordered_map<uint16_t, JoinCeResult> ce_cache;
};

[[nodiscard]] bool EvalCachedLpSnapshotMayBeCyclic(
    const std::shared_ptr<JoinCeCache>& cache,
    const plan_ir::RelBitSet& subset_bits);

[[nodiscard]] std::optional<double> EvalCachedLpBoundSubset(
    const std::shared_ptr<JoinCeCache>& cache,
    const plan_ir::RelBitSet& subset_bits);

// Looks up a cached distinct-key trie probe bound for `subset_bits`. Sets
// `*hit = true` when present (returning `std::nullopt` for cached failures).
[[nodiscard]] std::optional<double> LookupCachedLpDistinctBound(
    const std::shared_ptr<JoinCeCache>& cache,
    const plan_ir::RelBitSet& subset_bits, bool* hit);

void StoreCachedLpDistinctBound(const std::shared_ptr<JoinCeCache>& cache,
                                const plan_ir::RelBitSet& subset_bits,
                                std::optional<double> value);

[[nodiscard]] JoinCeOutcome TryEvalCachedOrLocalJoinCeAndLpBound(
    const std::shared_ptr<JoinCeCache>& cache, const cascades::Memo& memo,
    const std::vector<std::string>& mg_rels,
    const std::vector<Expression>& lp_preds,
    const plan_ir::RelBitSet& subset_bits, bool untagged, bool want_ce,
    bool want_lp, const cascades::RuleContext& context);

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_JOIN_CE_HPP
