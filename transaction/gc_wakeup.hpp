/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TRANSACTION_GC_WAKEUP_HPP
#define TINYLAMB_TRANSACTION_GC_WAKEUP_HPP

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>

namespace tinylamb::mvcc {

// ============================================================================
// EngineDecisions.MVCC.GcWakeup
// Lean proof:
//   lean/TinylambOpt/ResearchProofs/EngineDecisions/Goal_MVCC_GcWakeup.lean
//     (GcWakeup.Goal)
// After one GC sweep over an oldest-first committed version chain, another
// sweep can release an entry at `(snap, durable)` if and only if either:
//   1. `live.size() >= 2` and `live[1].ts <= snap`, OR
//   2. `!pending` and `!live.empty()` and `live.back().ts <= snap &&
//      live.back().lsn <= durable`.
// ============================================================================
struct GcVersionStamp {
  uint64_t ts{0};
  uint64_t lsn{0};
};

[[nodiscard]] inline bool IsGcChainWakeupDue(
    std::span<const GcVersionStamp> live_oldest_first, bool pending,
    uint64_t snap, uint64_t durable) noexcept {
  return (live_oldest_first.size() >= 2 && live_oldest_first[1].ts <= snap) ||
         (!pending && !live_oldest_first.empty() &&
          live_oldest_first.back().ts <= snap &&
          live_oldest_first.back().lsn <= durable);
}

// Aggregate wakeup fence across all chains retained by a full GC sweep.
struct GcSweepWakeupFence {
  uint64_t min_second_ts{std::numeric_limits<uint64_t>::max()};
  uint64_t min_tail_ts{std::numeric_limits<uint64_t>::max()};
  uint64_t min_tail_lsn{std::numeric_limits<uint64_t>::max()};
  bool has_second{false}, has_unpinned_tail{false};

  void ObserveEndpoints(std::optional<uint64_t> second_ts,
                        std::optional<GcVersionStamp> tail,
                        bool pending) noexcept {
    if (second_ts.has_value()) {
      has_second = true;
      min_second_ts = std::min(*second_ts, min_second_ts);
    }
    if (!pending && tail.has_value()) {
      has_unpinned_tail = true;
      min_tail_ts = std::min(tail->ts, min_tail_ts);
      min_tail_lsn = std::min(tail->lsn, min_tail_lsn);
    }
  }
  void Observe(std::span<const GcVersionStamp> live_oldest_first,
               bool pending) noexcept {
    ObserveEndpoints(live_oldest_first.size() >= 2
                         ? std::optional<uint64_t>(live_oldest_first[1].ts)
                         : std::nullopt,
                     live_oldest_first.empty() ? std::nullopt
                                               : std::optional<GcVersionStamp>(
                                                     live_oldest_first.back()),
                     pending);
  }
  [[nodiscard]] bool MayReleaseAt(uint64_t snap,
                                  uint64_t durable) const noexcept {
    return (has_second && min_second_ts <= snap) ||
           (has_unpinned_tail && min_tail_ts <= snap &&
            min_tail_lsn <= durable);
  }
};

}  // namespace tinylamb::mvcc

#endif  // TINYLAMB_TRANSACTION_GC_WAKEUP_HPP
