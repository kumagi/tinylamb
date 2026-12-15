/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/dynamic_flat_filter.hpp"

#include <algorithm>
#include <limits>
#include <new>

#include "common/platform/process.hpp"

#ifdef __ARM_NEON
#include <arm_neon.h>
#elif defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace tinylamb {
namespace {

enum class BucketInsert { kDup, kInserted, kFull };

BucketInsert TryInsertSlots(std::array<uint16_t, 8>& slots, uint16_t fp,
                            bool deduplicate) noexcept {
  size_t empty_slot = 8;
  for (size_t s = 0; s < 8; ++s) {
    if (deduplicate && slots[s] == fp) {
      return BucketInsert::kDup;
    }
    if (slots[s] == 0 && empty_slot == 8) {
      empty_slot = s;
    }
  }
  if (empty_slot == 8) {
    return BucketInsert::kFull;
  }
  slots[empty_slot] = fp;
  return BucketInsert::kInserted;
}

}  // namespace

bool IsDynamicFlatFilterEnabled() noexcept {
  return !platform::EnvTruthy("TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER") &&
         platform::EnvTruthy("TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER");
}

DynamicFlatFilter::DynamicFlatFilter(size_t initial_expected_keys,
                                     size_t max_memory_bytes, bool deduplicate)
    : deduplicate_(deduplicate),
      max_memory_bytes_(
          std::max<size_t>(max_memory_bytes, sizeof(Bucket) * 16)) {
  const size_t needed =
      initial_expected_keys > std::numeric_limits<size_t>::max() - 5
          ? std::numeric_limits<size_t>::max() / 6
          : std::max<size_t>(16, (initial_expected_keys + 5) / 6);
  const size_t max_buckets = max_memory_bytes_ / sizeof(Bucket);
  uint8_t d = 4;
  while ((size_t{1} << d) < needed && d < 28 &&
         (size_t{1} << (d + 1)) <= max_buckets) {
    ++d;
  }
  depth_ = d;
  try {
    buckets_.resize(size_t{1} << depth_);
  } catch (const std::bad_alloc&) {
    std::vector<Bucket>().swap(buckets_);
    MarkSaturated();
  }
}

void DynamicFlatFilter::MarkSaturated() noexcept {
  saturated_ = true;
  std::vector<uint64_t>().swap(overflow_table_);
  overflow_count_ = 0;
}

bool DynamicFlatFilter::FindOverflowSlot(uint64_t tag,
                                         size_t* idx_out) const noexcept {
  if (overflow_count_ == 0 || overflow_table_.empty()) {
    return false;
  }
  const size_t mask = overflow_table_.size() - 1;
  size_t idx = static_cast<size_t>(Mix64(tag)) & mask;
  while (true) {
    const uint64_t cur = overflow_table_[idx];
    if (cur == tag || cur == 0) {
      *idx_out = idx;
      return cur == tag;
    }
    idx = (idx + 1) & mask;
  }
}

bool DynamicFlatFilter::OverflowInsert(uint32_t b, uint16_t fp) {
  if (saturated_) {
    return false;
  }
  const uint64_t tag = PackOverflowTag(b, fp);
  if (deduplicate_ && OverflowContains(b, fp)) {
    return false;
  }
  if (overflow_count_ >= kMaxOverflowEntries) {
    MarkSaturated();
    return false;
  }
  if (overflow_table_.empty() ||
      (overflow_count_ + 1) * 2 > overflow_table_.size()) {
    const size_t new_cap = overflow_table_.empty()
                               ? 64
                               : std::min<size_t>(overflow_table_.size() * 2,
                                                  kMaxOverflowTableSlots);
    if ((overflow_count_ + 1) * 2 > new_cap) {
      MarkSaturated();
      return false;
    }
    std::vector<uint64_t> next_table;
    try {
      next_table.assign(new_cap, 0);
    } catch (const std::bad_alloc&) {
      MarkSaturated();
      return false;
    }
    const size_t new_mask = new_cap - 1;
    for (const uint64_t existing : overflow_table_) {
      if (existing == 0) {
        continue;
      }
      size_t idx = static_cast<size_t>(Mix64(existing)) & new_mask;
      while (next_table[idx] != 0) {
        idx = (idx + 1) & new_mask;
      }
      next_table[idx] = existing;
    }
    overflow_table_.swap(next_table);
  }
  const size_t mask = overflow_table_.size() - 1;
  size_t idx = static_cast<size_t>(Mix64(tag)) & mask;
  while (overflow_table_[idx] != 0) {
    if (deduplicate_ && overflow_table_[idx] == tag) {
      return false;
    }
    idx = (idx + 1) & mask;
  }
  overflow_table_[idx] = tag;
  ++overflow_count_;
  return true;
}

bool DynamicFlatFilter::OverflowDelete(uint32_t b, uint16_t fp) noexcept {
  size_t hole = 0;
  if (!FindOverflowSlot(PackOverflowTag(b, fp), &hole)) {
    return false;
  }
  const size_t mask = overflow_table_.size() - 1;
  size_t next = (hole + 1) & mask;
  while (overflow_table_[next] != 0) {
    const size_t home =
        static_cast<size_t>(Mix64(overflow_table_[next])) & mask;
    if (((hole - home) & mask) < ((next - home) & mask)) {
      overflow_table_[hole] = overflow_table_[next];
      hole = next;
    }
    next = (next + 1) & mask;
  }
  overflow_table_[hole] = 0;
  --overflow_count_;
  return true;
}

void DynamicFlatFilter::DoubleDirectory() {
  if (!CanDouble()) {
    return;
  }
  const size_t old_n = buckets_.size();
  if (old_n > std::numeric_limits<size_t>::max() / (2 * sizeof(Bucket))) {
    MarkSaturated();
    return;
  }
  std::vector<Bucket> next_buckets;
  try {
    next_buckets.resize(old_n * 2);
  } catch (const std::bad_alloc&) {
    MarkSaturated();
    return;
  }

  const auto next_doublings = static_cast<uint8_t>(doublings_ + 1);
  const auto next_mask = static_cast<uint16_t>(
      (static_cast<uint16_t>(0xFFFEU) << next_doublings) | 1U);
  std::vector<uint64_t> old_ov;
  old_ov.swap(overflow_table_);
  overflow_count_ = 0;

  auto migrate = [&](size_t old_b, uint16_t fp) -> bool {
    const size_t bidx = (old_b << 1U) | static_cast<size_t>(fp >> 15U);
    const auto shifted = static_cast<uint16_t>(((fp << 1U) & next_mask) | 1U);
    if (TryInsertSlots(next_buckets[bidx].slots, shifted, deduplicate_) ==
        BucketInsert::kFull) {
      (void)OverflowInsert(static_cast<uint32_t>(bidx), shifted);
    }
    return !saturated_;
  };
  for (size_t b = 0; b < old_n; ++b) {
    for (const uint16_t fp : buckets_[b].slots) {
      if (fp != 0 && !migrate(b, fp)) {
        return;
      }
    }
  }
  for (const uint64_t tag : old_ov) {
    if (tag != 0 && !migrate(static_cast<size_t>(tag >> 16U),
                             static_cast<uint16_t>(tag & 0xFFFFU))) {
      return;
    }
  }

  buckets_.swap(next_buckets);
  depth_ = static_cast<uint8_t>(depth_ + 1);
  doublings_ = next_doublings;
  valid_fp_mask_ = next_mask;
}

void DynamicFlatFilter::Insert(uint64_t key) {
  if (saturated_) [[unlikely]] {
    return;
  }
  const uint64_t h = Mix64(key);
  size_t b = BucketIndex(h);
  uint16_t fp = Fingerprint(h);
  const BucketInsert res = TryInsertSlots(buckets_[b].slots, fp, deduplicate_);
  if (res != BucketInsert::kFull) {
    count_ += (res == BucketInsert::kInserted ? 1 : 0);
    return;
  }
  if (deduplicate_ && overflow_count_ != 0 &&
      OverflowContains(static_cast<uint32_t>(b), fp)) {
    return;
  }
  if (CanDouble()) {
    DoubleDirectory();
    if (saturated_) [[unlikely]] {
      return;
    }
    b = BucketIndex(h);
    fp = Fingerprint(h);
    const BucketInsert r2 = TryInsertSlots(buckets_[b].slots, fp, deduplicate_);
    if (r2 != BucketInsert::kFull) {
      count_ += (r2 == BucketInsert::kInserted ? 1 : 0);
      return;
    }
  }
  if (OverflowInsert(static_cast<uint32_t>(b), fp)) {
    ++count_;
  }
}

bool DynamicFlatFilter::Contains(uint64_t key) const noexcept {
  if (saturated_) [[unlikely]] {
    return true;
  }
  const uint64_t h = Mix64(key);
  const size_t b = BucketIndex(h);
  const uint16_t fp = Fingerprint(h);
  const auto& slots = buckets_[b].slots;
#ifdef __ARM_NEON
  if (vmaxvq_u16(vceqq_u16(vld1q_u16(slots.data()), vdupq_n_u16(fp))) != 0) {
    return true;
  }
#elif defined(__SSE2__)
  const __m128i eq = _mm_cmpeq_epi16(
      _mm_loadu_si128(reinterpret_cast<const __m128i*>(slots.data())),
      _mm_set1_epi16(static_cast<short>(fp)));
  if (_mm_movemask_epi8(eq) != 0) {
    return true;
  }
#else
  for (size_t s = 0; s < kSlotsPerBucket; ++s) {
    if (slots[s] == fp) {
      return true;
    }
  }
#endif
  return overflow_count_ != 0 && OverflowContains(static_cast<uint32_t>(b), fp);
}

bool DynamicFlatFilter::Delete(uint64_t key) noexcept {
  if (saturated_) [[unlikely]] {
    return false;
  }
  const uint64_t h = Mix64(key);
  const size_t b = BucketIndex(h);
  const uint16_t fp = Fingerprint(h);
  for (uint16_t& slot : buckets_[b].slots) {
    if (slot == fp) {
      slot = 0;
      --count_;
      return true;
    }
  }
  if (OverflowDelete(static_cast<uint32_t>(b), fp)) {
    --count_;
    return true;
  }
  return false;
}

}  // namespace tinylamb
