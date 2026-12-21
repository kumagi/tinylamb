/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
#define TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <list>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace tinylamb::feedback {

struct FeedbackKey {
  uint64_t plan_signature{0};
  uint64_t layout_generation{0};

  bool operator==(const FeedbackKey&) const noexcept = default;
};

[[nodiscard]] inline uint64_t MixHash64(uint64_t seed,
                                        uint64_t value) noexcept {
  return seed ^ (value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U));
}

[[nodiscard]] inline uint64_t MakePlanFeedbackSignature(
    uint8_t op_tag, std::span<const std::string> relations,
    std::string_view predicate_text) noexcept {
  uint64_t sig = static_cast<uint64_t>(op_tag) * 0x9e3779b97f4a7c15ULL;
  for (const std::string& rn : relations) {
    sig = MixHash64(sig, std::hash<std::string>{}(rn));
  }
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

// Independent LayoutGeneration-scoped LRU cardinality feedback cache
// (Phase 7B, strictly compliant with docs/ir/74-lambir.md §4.12):
//   - Never mutates shared catalog TableStatistics or cached HighPrograms.
//   - Keyed by (plan_signature, layout_generation) so any compaction / layout
//     change automatically misses stale observations.
//   - Bounded fixed LRU capacity (zero unbounded memory growth).
class CeFeedbackCache {
 public:
  explicit CeFeedbackCache(size_t max_entries = 1024)
      : max_entries_(max_entries == 0 ? 1 : max_entries) {}

  void Record(FeedbackKey key, double estimated_rows, double observed_rows) {
    if (!std::isfinite(observed_rows) || observed_rows < 0.0 ||
        !std::isfinite(estimated_rows) || estimated_rows < 0.0) {
      return;
    }
    std::scoped_lock lock(mu_);
    if (auto it = index_.find(key); it != index_.end()) {
      auto& entry = it->second->second;
      // Exponential moving average so noisy outliers dampen smoothly.
      entry.observed_rows = 0.5 * entry.observed_rows + 0.5 * observed_rows;
      entry.estimated_rows = estimated_rows;
      entry.sample_count += 1;
      lru_.splice(lru_.begin(), lru_, it->second);
      return;
    }
    if (lru_.size() >= max_entries_) {
      index_.erase(lru_.back().first);
      lru_.pop_back();
    }
    lru_.emplace_front(key,
                       CardinalityObservation{.observed_rows = observed_rows,
                                              .estimated_rows = estimated_rows,
                                              .sample_count = 1});
    index_[key] = lru_.begin();
  }

  [[nodiscard]] std::optional<CardinalityObservation> Lookup(
      FeedbackKey key) const {
    std::scoped_lock lock(mu_);
    auto it = index_.find(key);
    if (it == index_.end()) {
      return std::nullopt;
    }
    return it->second->second;
  }

  void Clear() {
    std::scoped_lock lock(mu_);
    lru_.clear();
    index_.clear();
  }

  [[nodiscard]] size_t Size() const {
    std::scoped_lock lock(mu_);
    return lru_.size();
  }

 private:
  using Entry = std::pair<FeedbackKey, CardinalityObservation>;
  size_t max_entries_;
  mutable std::mutex mu_;
  std::list<Entry> lru_;
  std::unordered_map<FeedbackKey, std::list<Entry>::iterator, FeedbackKeyHash>
      index_;
};

}  // namespace tinylamb::feedback

#endif  // TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
