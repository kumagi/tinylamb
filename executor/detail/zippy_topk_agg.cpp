/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/zippy_topk_agg.hpp"

#include <algorithm>
#include <atomic>
#include <string_view>

#include "common/platform/process.hpp"

namespace tinylamb::relational_detail::partitioned_detail {

namespace {
std::atomic<uint64_t> g_zippy_topk_activations{0};

inline bool IsEnvTruthy(const char* name) noexcept {
  const char* env = ::tinylamb::platform::GetEnv(name);
  return env != nullptr && env[0] != '\0' && std::string_view(env) != "0" &&
         std::string_view(env) != "false";
}

inline bool CheckedAddNonNeg(int64_t a, int64_t b, int64_t* out) noexcept {
  if (b < 0) {
    return false;
  }
  return !__builtin_add_overflow(a, b, out);
}
}  // namespace

bool IsZippyTopKEnabled() noexcept {
  return IsEnvTruthy("TINYLAMB_ENABLE_ZIPPY_TOPK") &&
         !IsEnvTruthy("TINYLAMB_DISABLE_ZIPPY_TOPK");
}

uint64_t ZippyTopKActivationsForTest() noexcept {
  return g_zippy_topk_activations.load(std::memory_order_relaxed);
}

void RecordZippyTopKActivation() noexcept {
  g_zippy_topk_activations.fetch_add(1, std::memory_order_relaxed);
}

void ResetZippyTopKActivationsForTest() noexcept {
  g_zippy_topk_activations.store(0, std::memory_order_relaxed);
}

void ZippyTopKAggregator::Reset() noexcept {
  for (HotSlot& s : hot_) {
    s.key = kEmptyKey;
    s.agg = 0;
  }
  cold_upper_.fill(0);
  hot_has_val_.fill(0);
  hot_count_ = 0;
  frozen_ = false;
  cold_used_ = false;
  invalid_ = false;
  saw_null_val_ = false;
  has_min_key_ = false;
  min_key_has_val_ = false;
  min_key_agg_ = 0;
  has_null_key_ = false;
  null_key_has_val_ = false;
  null_key_agg_ = 0;
}

int64_t ZippyTopKAggregator::MaxColdUpper() const noexcept {
  if (!cold_used_) {
    return 0;
  }
  return *std::max_element(cold_upper_.begin(), cold_upper_.end());
}

void ZippyTopKAggregator::AddColdHash(uint64_t h, int64_t val) noexcept {
  cold_used_ = true;
  const size_t bucket = static_cast<size_t>(h >> 16) & kColdMask;
  int64_t next = 0;
  if (!CheckedAddNonNeg(cold_upper_[bucket], val, &next)) [[unlikely]] {
    invalid_ = true;
    return;
  }
  cold_upper_[bucket] = next;
}

void ZippyTopKAggregator::AddCount(int64_t key) noexcept {
  if (key == kEmptyKey) [[unlikely]] {
    has_min_key_ = true;
    min_key_has_val_ = true;
    ++min_key_agg_;
    return;
  }
  const uint64_t h = FastHash(static_cast<uint64_t>(key));
  const size_t s0 = static_cast<size_t>(h) & kHotPairMask;
  if (hot_[s0].key == key) {
    ++hot_[s0].agg;
    return;
  }
  if (hot_[s0 + 1].key == key) {
    ++hot_[s0 + 1].agg;
    return;
  }
  if (!frozen_) {
    const size_t dst =
        (hot_[s0].key == kEmptyKey)
            ? s0
            : ((hot_[s0 + 1].key == kEmptyKey) ? (s0 + 1) : kHotSlots);
    if (dst < kHotSlots) {
      hot_[dst].key = key;
      hot_[dst].agg = 1;
      hot_has_val_[dst] = 1;
      ++hot_count_;
      if (hot_count_ >= kHotCap) {
        frozen_ = true;
      }
      return;
    }
  }
  AddColdHash(h, 1);
}

void ZippyTopKAggregator::AddNullKeyCount() noexcept {
  has_null_key_ = true;
  null_key_has_val_ = true;
  ++null_key_agg_;
}

void ZippyTopKAggregator::AddCountBatch(const int64_t* keys,
                                        size_t n) noexcept {
  size_t i = 0;
  while (i < n && !frozen_) {
    AddCount(keys[i++]);
  }
  if (i >= n) {
    return;
  }
  // Steady-state frozen L1 loop: 2-way set-associative same-cache-line
  // branchless CSEL between hot pair and cold bucket.
  cold_used_ = true;
  HotSlot* __restrict hot = hot_.data();
  int64_t* __restrict cold = cold_upper_.data();
  for (; i < n; ++i) {
    const int64_t key = keys[i];
    if (key == kEmptyKey) [[unlikely]] {
      has_min_key_ = true;
      min_key_has_val_ = true;
      ++min_key_agg_;
      continue;
    }
    const uint64_t h = FastHash(static_cast<uint64_t>(key));
    const size_t s0 = static_cast<size_t>(h) & kHotPairMask;
    const size_t b = static_cast<size_t>(h >> 16) & kColdMask;
    int64_t* target = &cold[b];
    target = (hot[s0].key == key) ? &hot[s0].agg : target;
    target = (hot[s0 + 1].key == key) ? &hot[s0 + 1].agg : target;
    ++(*target);
  }
}

void ZippyTopKAggregator::AddSum(int64_t key, int64_t val) noexcept {
  if (invalid_ || val < 0) [[unlikely]] {
    invalid_ = true;
    return;
  }
  if (key == kEmptyKey) [[unlikely]] {
    has_min_key_ = true;
    int64_t next = 0;
    if (__builtin_add_overflow(min_key_agg_, val, &next)) [[unlikely]] {
      invalid_ = true;
      return;
    }
    min_key_agg_ = next;
    min_key_has_val_ = true;
    return;
  }
  const uint64_t h = FastHash(static_cast<uint64_t>(key));
  const size_t s0 = static_cast<size_t>(h) & kHotPairMask;
  if (hot_[s0].key == key || hot_[s0 + 1].key == key) {
    const size_t slot = (hot_[s0].key == key) ? s0 : (s0 + 1);
    int64_t next = 0;
    if (__builtin_add_overflow(hot_[slot].agg, val, &next)) [[unlikely]] {
      invalid_ = true;
      return;
    }
    hot_[slot].agg = next;
    if (saw_null_val_) {
      hot_has_val_[slot] = 1;
    }
    return;
  }
  if (!frozen_) {
    const size_t dst =
        (hot_[s0].key == kEmptyKey)
            ? s0
            : ((hot_[s0 + 1].key == kEmptyKey) ? (s0 + 1) : kHotSlots);
    if (dst < kHotSlots) {
      hot_[dst].key = key;
      hot_[dst].agg = val;
      hot_has_val_[dst] = 1;
      ++hot_count_;
      if (hot_count_ >= kHotCap) {
        frozen_ = true;
      }
      return;
    }
  }
  AddColdHash(h, val);
}

void ZippyTopKAggregator::AddNullValKey(int64_t key) noexcept {
  if (invalid_) {
    return;
  }
  saw_null_val_ = true;
  if (key == kEmptyKey) [[unlikely]] {
    has_min_key_ = true;
    return;
  }
  const uint64_t h = FastHash(static_cast<uint64_t>(key));
  const size_t s0 = static_cast<size_t>(h) & kHotPairMask;
  if (hot_[s0].key == key || hot_[s0 + 1].key == key) {
    return;
  }
  if (!frozen_) {
    const size_t dst =
        (hot_[s0].key == kEmptyKey)
            ? s0
            : ((hot_[s0 + 1].key == kEmptyKey) ? (s0 + 1) : kHotSlots);
    if (dst < kHotSlots) {
      hot_[dst].key = key;
      hot_[dst].agg = 0;
      hot_has_val_[dst] = 0;
      ++hot_count_;
      if (hot_count_ >= kHotCap) {
        frozen_ = true;
      }
      return;
    }
  }
  // Key could not be admitted to the hot table (2-way pair collision or
  // frozen_): mark cold_used_ so TryExtractExactTopK cannot drop this NULL
  // group when hot groups alone do not certify topk_cap strictly above 0.
  cold_used_ = true;
}

void ZippyTopKAggregator::AddNullKeySum(int64_t val) noexcept {
  if (invalid_ || val < 0) [[unlikely]] {
    invalid_ = true;
    return;
  }
  has_null_key_ = true;
  int64_t next = 0;
  if (__builtin_add_overflow(null_key_agg_, val, &next)) [[unlikely]] {
    invalid_ = true;
    return;
  }
  null_key_agg_ = next;
  null_key_has_val_ = true;
}

void ZippyTopKAggregator::AddNullKeyNullVal() noexcept { has_null_key_ = true; }

void ZippyTopKAggregator::AddSumBatch(const int64_t* keys, const int64_t* vals,
                                      size_t n) noexcept {
  if (invalid_) {
    return;
  }
  size_t i = 0;
  while (i < n && !frozen_) {
    AddSum(keys[i], vals[i]);
    if (invalid_) {
      return;
    }
    ++i;
  }
  if (i >= n) {
    return;
  }
  if (saw_null_val_) {
    for (; i < n; ++i) {
      AddSum(keys[i], vals[i]);
      if (invalid_) {
        return;
      }
    }
    return;
  }
  // Steady-state frozen L1 loop: 2-way set-associative same-cache-line
  // branchless CSEL + deferred sign-bit overflow check (zero UB via uint64_t).
  cold_used_ = true;
  HotSlot* __restrict hot = hot_.data();
  int64_t* __restrict cold = cold_upper_.data();
  uint64_t sign_or = 0;
  for (; i < n; ++i) {
    const int64_t key = keys[i];
    const int64_t val = vals[i];
    if (key == kEmptyKey) [[unlikely]] {
      AddSum(key, val);
      if (invalid_) {
        return;
      }
      continue;
    }
    const uint64_t h = FastHash(static_cast<uint64_t>(key));
    const size_t s0 = static_cast<size_t>(h) & kHotPairMask;
    const size_t b = static_cast<size_t>(h >> 16) & kColdMask;
    int64_t* target = &cold[b];
    target = (hot[s0].key == key) ? &hot[s0].agg : target;
    target = (hot[s0 + 1].key == key) ? &hot[s0 + 1].agg : target;
    const auto uval = static_cast<uint64_t>(val);
    const uint64_t next_u = static_cast<uint64_t>(*target) + uval;
    *target = static_cast<int64_t>(next_u);
    sign_or |= uval | next_u;
  }
  if ((sign_or >> 63U) != 0) {
    invalid_ = true;
  }
}

bool ZippyTopKAggregator::TryExtractExactTopK(size_t topk_cap,
                                              std::vector<Entry>* out,
                                              int64_t* out_tau) const {
  if (invalid_ || topk_cap == 0 || out == nullptr) {
    return false;
  }
  out->clear();
  out->reserve(hot_count_ + (has_min_key_ ? 1 : 0) + (has_null_key_ ? 1 : 0));

  for (size_t i = 0; i < kHotSlots; ++i) {
    if (hot_[i].key != kEmptyKey) {
      const bool has_v = !saw_null_val_ || (hot_has_val_[i] != 0);
      out->push_back(Entry{
          .key_is_null = false,
          .agg_is_null = !has_v,
          .key = hot_[i].key,
          .agg = has_v ? hot_[i].agg : 0,
      });
    }
  }
  if (has_min_key_) {
    out->push_back(Entry{
        .key_is_null = false,
        .agg_is_null = !min_key_has_val_,
        .key = kEmptyKey,
        .agg = min_key_has_val_ ? min_key_agg_ : 0,
    });
  }
  if (has_null_key_) {
    out->push_back(Entry{
        .key_is_null = true,
        .agg_is_null = !null_key_has_val_,
        .key = 0,
        .agg = null_key_has_val_ ? null_key_agg_ : 0,
    });
  }

  const int64_t max_cold = MaxColdUpper();
  if (!cold_used_) {
    std::sort(out->begin(), out->end(), [](const Entry& a, const Entry& b) {
      if (a.agg_is_null != b.agg_is_null) {
        return !a.agg_is_null;
      }
      if (a.agg != b.agg) {
        return a.agg > b.agg;
      }
      if (a.key_is_null != b.key_is_null) {
        return !a.key_is_null;
      }
      return a.key < b.key;
    });
    if (out_tau != nullptr) {
      *out_tau = 0;
    }
    return true;
  }

  std::vector<int64_t> non_null_aggs;
  non_null_aggs.reserve(out->size());
  for (const Entry& e : *out) {
    if (!e.agg_is_null) {
      non_null_aggs.push_back(e.agg);
    }
  }
  if (non_null_aggs.size() < topk_cap) {
    out->clear();
    return false;
  }

  std::nth_element(non_null_aggs.begin(),
                   std::next(non_null_aggs.begin(),
                             static_cast<std::ptrdiff_t>(topk_cap - 1)),
                   non_null_aggs.end(), std::greater<int64_t>{});
  const int64_t tau = non_null_aggs[topk_cap - 1];
  if (tau <= max_cold) {
    out->clear();
    return false;
  }

  std::erase_if(*out,
                [tau](const Entry& e) { return e.agg_is_null || e.agg < tau; });
  std::sort(out->begin(), out->end(), [](const Entry& a, const Entry& b) {
    if (a.agg != b.agg) {
      return a.agg > b.agg;
    }
    if (a.key_is_null != b.key_is_null) {
      return !a.key_is_null;
    }
    return a.key < b.key;
  });
  if (out_tau != nullptr) {
    *out_tau = tau;
  }
  return true;
}

}  // namespace tinylamb::relational_detail::partitioned_detail
