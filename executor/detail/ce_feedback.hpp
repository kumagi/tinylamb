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
              ObservationKind kind = ObservationKind::kComplete) {
    RecordImpl(key, estimated_rows, observed_rows, kind, std::nullopt);
  }

  // Records a complete observation only if no Clear()/epoch invalidation has
  // occurred since `expected_generation` was captured.
  void RecordIfGeneration(FeedbackKey key, double estimated_rows,
                          double observed_rows, uint64_t expected_generation,
                          ObservationKind kind = ObservationKind::kComplete) {
    RecordImpl(key, estimated_rows, observed_rows, kind, expected_generation);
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
    return it->second->second;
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
    ++generation_;
    return true;
  }

  void Clear() {
    std::scoped_lock lock(mu_);
    lru_.clear();
    index_.clear();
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
                  std::optional<uint64_t> expected_generation) {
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

  using Entry = std::pair<FeedbackKey, CardinalityObservation>;
  size_t max_entries_;
  mutable std::mutex mu_;
  mutable std::list<Entry> lru_;
  std::unordered_map<FeedbackKey, std::list<Entry>::iterator, FeedbackKeyHash>
      index_;
  mutable uint64_t hits_{0};
  mutable uint64_t misses_{0};
  uint64_t generation_{0};
  uint64_t schema_epoch_{0};
  bool has_schema_epoch_{false};
};

}  // namespace tinylamb::feedback

#endif  // TINYLAMB_EXECUTOR_DETAIL_CE_FEEDBACK_HPP
