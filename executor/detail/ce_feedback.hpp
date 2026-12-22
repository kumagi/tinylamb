/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
#define TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace tinylamb::feedback {

enum class ObservationKind : uint8_t {
  kPartial = 0,
  kSampled = 1,
  kComplete = 2,
};

struct FeedbackKey {
  uint64_t plan_signature{0};
  uint64_t layout_generation{0};

  bool operator==(const FeedbackKey&) const noexcept = default;
};

[[nodiscard]] inline uint64_t MixHash64(uint64_t seed,
                                        uint64_t value) noexcept {
  return seed ^ (value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U));
}

// Canonical, relation-order-independent signature for (op_tag, relations,
// predicate_text). Sorts and deduplicates `relations` and mixes the unique
// relation count before `predicate_text` so relation/predicate boundaries
// cannot collide (e.g. {"a","b"}+"" vs {"a"}+"b").
[[nodiscard]] inline uint64_t MakePlanFeedbackSignature(
    uint8_t op_tag, std::span<const std::string> relations,
    std::string_view predicate_text) noexcept {
  uint64_t sig = static_cast<uint64_t>(op_tag) * 0x9e3779b97f4a7c15ULL;
  auto hash_sorted = [&](std::string_view* begin, std::string_view* end) {
    std::sort(begin, end);
    std::string_view* uend = std::unique(begin, end);
    sig = MixHash64(sig, static_cast<uint64_t>(uend - begin));
    for (std::string_view* it = begin; it != uend; ++it) {
      sig = MixHash64(sig, std::hash<std::string_view>{}(*it));
    }
  };
  constexpr size_t kInlineCap = 64;
  if (relations.size() <= kInlineCap) {
    std::array<std::string_view, kInlineCap> buf{};
    for (size_t i = 0; i < relations.size(); ++i) {
      buf[i] = relations[i];
    }
    hash_sorted(buf.data(), buf.data() + relations.size());
  } else {
    std::unique_ptr<std::string_view[]> heap(
        new (std::nothrow) std::string_view[relations.size()]);
    if (heap != nullptr) {
      for (size_t i = 0; i < relations.size(); ++i) {
        heap[i] = relations[i];
      }
      hash_sorted(heap.get(), heap.get() + relations.size());
    } else {
      // Allocation-free commutative fallback under extreme OOM.
      uint64_t sum = 0;
      uint64_t xsum = 0;
      for (const std::string& rn : relations) {
        const uint64_t h =
            MixHash64(0x517cc1b727220a95ULL, std::hash<std::string_view>{}(rn));
        sum += h;
        xsum ^= h;
      }
      sig = MixHash64(sig, static_cast<uint64_t>(relations.size()));
      sig = MixHash64(sig, sum);
      sig = MixHash64(sig, xsum);
    }
  }
  sig = MixHash64(sig, predicate_text.empty() ? 0ULL : 1ULL);
  if (!predicate_text.empty()) {
    sig = MixHash64(sig, std::hash<std::string_view>{}(predicate_text));
  }
  return sig;
}

struct FeedbackKeyHash {
  size_t operator()(const FeedbackKey& k) const noexcept {
    size_t h = std::hash<uint64_t>{}(k.plan_signature);
    h ^= std::hash<uint64_t>{}(k.layout_generation) + 0x9e3779b97f4a7c15ULL +
         (h << 6U) + (h >> 2U);
    return h;
  }
};

struct CardinalityObservation {
  double observed_rows{0.0};
  double estimated_rows{0.0};
  uint64_t sample_count{0};
};

// Bounded, session-scoped, LayoutGeneration-keyed LRU cardinality feedback
// cache (docs/ir/74-lambir.md §4.12):
//   - Strictly session-scoped; never mutates shared catalog TableStatistics or
//     cached LambPrograms.
//   - Accepts ONLY complete, untruncated observations (kComplete).
//   - Keyed by (plan_signature, layout_generation) and cleared on session
//     DML/DDL/ANALYZE or SchemaEpoch change (bumping `generation_` so
//     in-flight observers from before an invalidation cannot re-populate it).
//   - Bounded fixed LRU capacity; Lookup() refreshes recency.
class CeFeedbackCache {
 public:
  explicit CeFeedbackCache(size_t max_entries = 1024)
      : max_entries_(max_entries == 0 ? 1 : max_entries) {}

  void Record(FeedbackKey key, double estimated_rows, double observed_rows,
              ObservationKind kind = ObservationKind::kComplete,
              std::span<const std::string> tables = {}) {
    RecordImpl(key, estimated_rows, observed_rows, kind, std::nullopt, tables);
  }

  // Records a complete observation only if no Clear()/epoch invalidation has
  // occurred since `expected_generation` was captured.
  void RecordIfGeneration(FeedbackKey key, double estimated_rows,
                          double observed_rows, uint64_t expected_generation,
                          ObservationKind kind = ObservationKind::kComplete,
                          std::span<const std::string> tables = {}) {
    RecordImpl(key, estimated_rows, observed_rows, kind, expected_generation,
               tables);
  }

  [[nodiscard]] std::optional<CardinalityObservation> Lookup(
      FeedbackKey key) const {
    std::scoped_lock lock(mu_);
    auto it = index_.find(key);
    if (it == index_.end()) {
      ++misses_;
      return std::nullopt;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    ++hits_;
    return it->second->obs;
  }

  // Read-only lookup without mutating hit/miss counters or LRU order (used by
  // PSP hysteresis checks in ServeFromPlanCache).
  [[nodiscard]] std::optional<CardinalityObservation> Peek(
      FeedbackKey key) const {
    std::scoped_lock lock(mu_);
    auto it = index_.find(key);
    return it == index_.end()
               ? std::nullopt
               : std::optional<CardinalityObservation>(it->second->obs);
  }

  // Clears cached observations whenever the observed database SchemaEpoch
  // changes. Returns true if an epoch change triggered invalidation.
  bool SyncSchemaEpoch(uint64_t epoch) {
    std::scoped_lock lock(mu_);
    if (!has_schema_epoch_) {
      schema_epoch_ = epoch;
      has_schema_epoch_ = true;
      return false;
    }
    if (schema_epoch_ == epoch) {
      return false;
    }
    schema_epoch_ = epoch;
    lru_.clear();
    index_.clear();
    table_stats_epochs_.clear();
    ++generation_;
    return true;
  }

  // Removes only observations referencing `canonical` (already lowercase),
  // preserving unrelated tables' cached feedback.
  bool InvalidateTable(std::string_view canonical) {
    std::scoped_lock lock(mu_);
    bool removed = false;
    for (auto it = lru_.begin(); it != lru_.end();) {
      const bool match = std::find(it->tables.begin(), it->tables.end(),
                                   canonical) != it->tables.end();
      if (match) {
        index_.erase(it->key);
        it = lru_.erase(it);
        removed = true;
      } else {
        ++it;
      }
    }
    // Always advance generation_ (even when no stored entry matched) so
    // in-flight observations begun before this invalidation are discarded.
    ++generation_;
    return removed;
  }

  // Tracks per-table TableStatsEpoch and invalidates only entries referencing
  // `canonical` when its committed stats epoch changes.
  bool SyncTableStatsEpoch(std::string_view canonical, uint64_t epoch) {
    std::scoped_lock lock(mu_);
    auto it = table_stats_epochs_.find(std::string(canonical));
    if (it == table_stats_epochs_.end()) {
      bool evicted = false;
      if (table_stats_epochs_.size() >= kMaxTrackedTableEpochs) {
        evicted = !lru_.empty();
        lru_.clear();
        index_.clear();
        table_stats_epochs_.clear();
        ++generation_;
      }
      table_stats_epochs_.emplace(std::string(canonical), epoch);
      return evicted;
    }
    if (it->second == epoch) {
      return false;
    }
    it->second = epoch;
    bool removed = false;
    for (auto lit = lru_.begin(); lit != lru_.end();) {
      const bool match = std::find(lit->tables.begin(), lit->tables.end(),
                                   canonical) != lit->tables.end();
      if (match) {
        index_.erase(lit->key);
        lit = lru_.erase(lit);
        removed = true;
      } else {
        ++lit;
      }
    }
    ++generation_;
    return removed;
  }

  void Clear() {
    std::scoped_lock lock(mu_);
    lru_.clear();
    index_.clear();
    table_stats_epochs_.clear();
    ++generation_;
  }

  [[nodiscard]] uint64_t Generation() const {
    std::scoped_lock lock(mu_);
    return generation_;
  }

  [[nodiscard]] size_t Size() const {
    std::scoped_lock lock(mu_);
    return lru_.size();
  }

  [[nodiscard]] uint64_t HitCount() const {
    std::scoped_lock lock(mu_);
    return hits_;
  }

  [[nodiscard]] uint64_t MissCount() const {
    std::scoped_lock lock(mu_);
    return misses_;
  }

 private:
  void RecordImpl(FeedbackKey key, double estimated_rows, double observed_rows,
                  ObservationKind kind,
                  std::optional<uint64_t> expected_generation,
                  std::span<const std::string> tables) {
    if (kind != ObservationKind::kComplete || !std::isfinite(observed_rows) ||
        observed_rows < 0.0 || !std::isfinite(estimated_rows) ||
        estimated_rows < 0.0) {
      return;
    }
    std::scoped_lock lock(mu_);
    if (expected_generation.has_value() &&
        generation_ != *expected_generation) {
      return;
    }
    if (auto it = index_.find(key); it != index_.end()) {
      auto& entry = it->second->obs;
      // Exponential moving average so noisy outliers dampen smoothly.
      entry.observed_rows = 0.5 * entry.observed_rows + 0.5 * observed_rows;
      entry.estimated_rows = estimated_rows;
      entry.sample_count += 1;
      if (it->second->tables.empty() && !tables.empty()) {
        it->second->tables.assign(tables.begin(), tables.end());
      }
      lru_.splice(lru_.begin(), lru_, it->second);
      return;
    }
    if (lru_.size() >= max_entries_) {
      index_.erase(lru_.back().key);
      lru_.pop_back();
    }
    lru_.push_front(Entry{
        .key = key,
        .obs = CardinalityObservation{.observed_rows = observed_rows,
                                      .estimated_rows = estimated_rows,
                                      .sample_count = 1},
        .tables = std::vector<std::string>(tables.begin(), tables.end()),
    });
    index_[key] = lru_.begin();
  }

  struct Entry {
    FeedbackKey key{};
    CardinalityObservation obs{};
    std::vector<std::string> tables;
  };
  static constexpr size_t kMaxTrackedTableEpochs = 4096;
  size_t max_entries_;
  mutable std::mutex mu_;
  mutable std::list<Entry> lru_;
  std::unordered_map<FeedbackKey, std::list<Entry>::iterator, FeedbackKeyHash>
      index_;
  std::unordered_map<std::string, uint64_t> table_stats_epochs_;
  mutable uint64_t hits_{0};
  mutable uint64_t misses_{0};
  uint64_t generation_{0};
  uint64_t schema_epoch_{0};
  bool has_schema_epoch_{false};
};

}  // namespace tinylamb::feedback

#endif  // TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
