/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "common/dynamic_flat_filter.hpp"

#include <algorithm>
#include <limits>
#include <new>
#include <string_view>

#include "common/platform/process.hpp"

#ifdef __ARM_NEON
#include <arm_neon.h>
#elif defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace tinylamb {

bool IsDynamicFlatFilterEnabled() noexcept {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER")) {
    return false;
  }
  return ::tinylamb::platform::EnvTruthy("TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER");
}

DynamicFlatFilter::DynamicFlatFilter(size_t initial_expected_keys,
                                     size_t max_memory_bytes, bool deduplicate)
    : deduplicate_(deduplicate),
      max_memory_bytes_(
          std::max<size_t>(max_memory_bytes, sizeof(Bucket) * 16)) {
  // Target ~75% initial load factor with 8 slots/bucket, clamped to
  // max_memory_bytes_.
  const size_t needed_buckets =
      initial_expected_keys > std::numeric_limits<size_t>::max() - 5
          ? std::numeric_limits<size_t>::max() / 6
          : std::max<size_t>(16, (initial_expected_keys + 5) / 6);
  const size_t max_buckets = max_memory_bytes_ / sizeof(Bucket);
  uint8_t d = 4;
  while ((size_t{1} << d) < needed_buckets && d < 28 &&
         (size_t{1} << (d + 1)) <= max_buckets) {
    ++d;
  }
  depth_ = d;
  doublings_ = 0;
  valid_fp_mask_ = 0xFFFFU;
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

bool DynamicFlatFilter::OverflowContains(uint32_t b,
                                         uint16_t fp) const noexcept {
  if (overflow_count_ == 0 || overflow_table_.empty()) {
    return false;
  }
  const uint64_t tag = PackOverflowTag(b, fp);
  const size_t mask = overflow_table_.size() - 1;
  size_t idx = static_cast<size_t>(Mix64(tag)) & mask;
  while (true) {
    const uint64_t cur = overflow_table_[idx];
    if (cur == tag) {
      return true;
    }
    if (cur == 0) {
      return false;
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
  if (overflow_count_ == 0 || overflow_table_.empty()) {
    return false;
  }
  const uint64_t tag = PackOverflowTag(b, fp);
  const size_t mask = overflow_table_.size() - 1;
  size_t idx = static_cast<size_t>(Mix64(tag)) & mask;
  while (true) {
    const uint64_t cur = overflow_table_[idx];
    if (cur == 0) {
      return false;
    }
    if (cur == tag) {
      size_t hole = idx;
      size_t next = (hole + 1) & mask;
      while (overflow_table_[next] != 0) {
        const size_t home =
            static_cast<size_t>(Mix64(overflow_table_[next])) & mask;
        const size_t dist_next = (next - home) & mask;
        const size_t dist_hole = (hole - home) & mask;
        if (dist_hole < dist_next) {
          overflow_table_[hole] = overflow_table_[next];
          hole = next;
        }
        next = (next + 1) & mask;
      }
      overflow_table_[hole] = 0;
      --overflow_count_;
      return true;
    }
    idx = (idx + 1) & mask;
  }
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
    // Degrade gracefully to pass-through saturated mode rather than leaking
    // std::bad_alloc out of Insert (preserves 0% false-negative contract).
    MarkSaturated();
    return;
  }

  const auto next_doublings = static_cast<uint8_t>(doublings_ + 1);
  const auto next_mask = static_cast<uint16_t>(
      (static_cast<uint16_t>(0xFFFEU) << next_doublings) | 1U);

  std::vector<uint64_t> old_ov;
  old_ov.swap(overflow_table_);
  overflow_count_ = 0;

  auto insert_into_bucket = [&](size_t bidx, uint16_t fp) {
    auto& slots = next_buckets[bidx].slots;
    size_t empty_slot = kSlotsPerBucket;
    for (size_t s = 0; s < kSlotsPerBucket; ++s) {
      if (deduplicate_ && slots[s] == fp) {
        return;
      }
      if (slots[s] == 0 && empty_slot == kSlotsPerBucket) {
        empty_slot = s;
      }
    }
    if (empty_slot < kSlotsPerBucket) {
      slots[empty_slot] = fp;
      return;
    }
    (void)OverflowInsert(static_cast<uint32_t>(bidx), fp);
  };

  // Split every existing bucket b into 2*b and 2*b + 1 using the MSB of each
  // stored fingerprint (which holds bit `depth_` of the original 64-bit hash).
  for (size_t b = 0; b < old_n; ++b) {
    const auto& slots = buckets_[b].slots;
    for (size_t s = 0; s < kSlotsPerBucket; ++s) {
      const uint16_t fp = slots[s];
      if (fp == 0) {
        continue;
      }
      const auto child_bit = static_cast<size_t>(fp >> 15U);
      const auto shifted_fp =
          static_cast<uint16_t>(((fp << 1U) & next_mask) | 1U);
      insert_into_bucket((b << 1U) | child_bit, shifted_fp);
      if (saturated_) {
        return;
      }
    }
  }

  // Re-route any existing overflow entries cleanly into the doubled directory.
  for (const uint64_t tag : old_ov) {
    if (tag == 0) {
      continue;
    }
    const auto old_b = static_cast<size_t>(tag >> 16U);
    const auto fp = static_cast<uint16_t>(tag & 0xFFFFU);
    const auto child_bit = static_cast<size_t>(fp >> 15U);
    const auto shifted_fp =
        static_cast<uint16_t>(((fp << 1U) & next_mask) | 1U);
    insert_into_bucket((old_b << 1U) | child_bit, shifted_fp);
    if (saturated_) {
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

  auto& slots = buckets_[b].slots;
  size_t empty_slot = kSlotsPerBucket;
  for (size_t s = 0; s < kSlotsPerBucket; ++s) {
    if (deduplicate_ && slots[s] == fp) {
      return;
    }
    if (slots[s] == 0 && empty_slot == kSlotsPerBucket) {
      empty_slot = s;
    }
  }
  if (empty_slot < kSlotsPerBucket) {
    slots[empty_slot] = fp;
    ++count_;
    return;
  }
  if (deduplicate_ && overflow_count_ != 0 &&
      OverflowContains(static_cast<uint32_t>(b), fp)) {
    return;
  }

  // Bucket full: if we can still double within max_memory_bytes_, split in
  // place so the filter stays single-bucket flat with zero cuckoo cascades.
  if (CanDouble()) {
    DoubleDirectory();
    if (saturated_) [[unlikely]] {
      return;
    }
    b = BucketIndex(h);
    fp = Fingerprint(h);
    auto& new_slots = buckets_[b].slots;
    size_t new_empty = kSlotsPerBucket;
    for (size_t s = 0; s < kSlotsPerBucket; ++s) {
      if (deduplicate_ && new_slots[s] == fp) {
        return;
      }
      if (new_slots[s] == 0 && new_empty == kSlotsPerBucket) {
        new_empty = s;
      }
    }
    if (new_empty < kSlotsPerBucket) {
      new_slots[new_empty] = fp;
      ++count_;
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
  // Single 128-bit NEON parallel compare across all 8 uint16_t slots.
  const uint16x8_t v_slots = vld1q_u16(slots.data());
  const uint16x8_t v_fp = vdupq_n_u16(fp);
  const uint16x8_t eq = vceqq_u16(v_slots, v_fp);
  if (vmaxvq_u16(eq) != 0) {
    return true;
  }
#elif defined(__SSE2__)
  // Single 128-bit SSE2 parallel compare across all 8 uint16_t slots.
  const __m128i v_slots =
      _mm_loadu_si128(reinterpret_cast<const __m128i*>(slots.data()));
  const __m128i v_fp = _mm_set1_epi16(static_cast<short>(fp));
  const __m128i eq = _mm_cmpeq_epi16(v_slots, v_fp);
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

  if (overflow_count_ != 0) [[unlikely]] {
    return OverflowContains(static_cast<uint32_t>(b), fp);
  }
  return false;
}

bool DynamicFlatFilter::Delete(uint64_t key) noexcept {
  if (saturated_) [[unlikely]] {
    return false;
  }
  const uint64_t h = Mix64(key);
  const size_t b = BucketIndex(h);
  const uint16_t fp = Fingerprint(h);
  auto& slots = buckets_[b].slots;
  for (size_t s = 0; s < kSlotsPerBucket; ++s) {
    if (slots[s] == fp) {
      slots[s] = 0;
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
