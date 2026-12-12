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

#if defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace tinylamb {

DynamicFlatFilter::DynamicFlatFilter(size_t initial_expected_keys) {
  // Target ~75% initial load factor with 8 slots/bucket.
  const size_t needed_buckets =
      std::max<size_t>(16, (initial_expected_keys + 5) / 6);
  uint8_t d = 4;
  while ((size_t{1} << d) < needed_buckets && d < 28) {
    ++d;
  }
  depth_ = d;
  doublings_ = 0;
  valid_fp_mask_ = 0xFFFFU;
  buckets_.resize(size_t{1} << depth_);
}

void DynamicFlatFilter::DoubleDirectory() {
  if (doublings_ >= kMaxDoublings || depth_ >= 28) {
    return;
  }
  const size_t old_n = buckets_.size();
  std::vector<Bucket> next_buckets(old_n * 2);

  const uint8_t next_doublings = static_cast<uint8_t>(doublings_ + 1);
  const auto next_mask = static_cast<uint16_t>(
      (static_cast<uint16_t>(0xFFFEU) << next_doublings) | 1U);

  auto insert_into_bucket = [&](size_t bidx, uint16_t fp) {
    auto& slots = next_buckets[bidx].slots;
    for (size_t s = 0; s < kSlotsPerBucket; ++s) {
      if (slots[s] == 0) {
        slots[s] = fp;
        return;
      }
    }
    overflow_.emplace_back(static_cast<uint32_t>(bidx), fp);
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
      const size_t child_bit = static_cast<size_t>(fp >> 15U);
      const auto shifted_fp =
          static_cast<uint16_t>(((fp << 1U) & next_mask) | 1U);
      insert_into_bucket((b << 1U) | child_bit, shifted_fp);
    }
  }

  // Re-route any existing overflow entries cleanly into the doubled directory.
  if (!overflow_.empty()) {
    std::vector<std::pair<uint32_t, uint16_t>> old_ov;
    old_ov.swap(overflow_);
    for (const auto& [old_b, fp] : old_ov) {
      const size_t child_bit = static_cast<size_t>(fp >> 15U);
      const auto shifted_fp =
          static_cast<uint16_t>(((fp << 1U) & next_mask) | 1U);
      insert_into_bucket((static_cast<size_t>(old_b) << 1U) | child_bit,
                         shifted_fp);
    }
  }

  buckets_.swap(next_buckets);
  depth_ = static_cast<uint8_t>(depth_ + 1);
  doublings_ = next_doublings;
  valid_fp_mask_ = next_mask;
}

void DynamicFlatFilter::Insert(uint64_t key) {
  const uint64_t h = Mix64(key);
  size_t b = BucketIndex(h);
  uint16_t fp = Fingerprint(h);

  auto& slots = buckets_[b].slots;
  for (size_t s = 0; s < kSlotsPerBucket; ++s) {
    if (slots[s] == 0) {
      slots[s] = fp;
      ++count_;
      return;
    }
  }

  // Bucket full: if we can still double the flat directory, split in place so
  // the filter stays single-bucket flat with zero cuckoo eviction chains.
  if (doublings_ < kMaxDoublings && depth_ < 28) {
    DoubleDirectory();
    b = BucketIndex(h);
    fp = Fingerprint(h);
    auto& new_slots = buckets_[b].slots;
    for (size_t s = 0; s < kSlotsPerBucket; ++s) {
      if (new_slots[s] == 0) {
        new_slots[s] = fp;
        ++count_;
        return;
      }
    }
  }

  overflow_.emplace_back(static_cast<uint32_t>(b), fp);
  ++count_;
}

bool DynamicFlatFilter::Contains(uint64_t key) const noexcept {
  const uint64_t h = Mix64(key);
  const size_t b = BucketIndex(h);
  const uint16_t fp = Fingerprint(h);
  const auto& slots = buckets_[b].slots;

#if defined(__ARM_NEON)
  // Single 128-bit NEON parallel compare across all 8 uint16_t slots.
  const uint16x8_t v_slots = vld1q_u16(slots.data());
  const uint16x8_t v_fp = vdupq_n_u16(fp);
  const uint16x8_t eq = vceqq_u16(v_slots, v_fp);
  if (vmaxvq_u16(eq) != 0) {
    return true;
  }
#else
  for (size_t s = 0; s < kSlotsPerBucket; ++s) {
    if (slots[s] == fp) {
      return true;
    }
  }
#endif

  if (__builtin_expect(!overflow_.empty(), 0)) {
    const auto b32 = static_cast<uint32_t>(b);
    for (const auto& [ob, ofp] : overflow_) {
      if (ob == b32 && ofp == fp) {
        return true;
      }
    }
  }
  return false;
}

bool DynamicFlatFilter::Delete(uint64_t key) noexcept {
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
  const auto b32 = static_cast<uint32_t>(b);
  for (size_t i = 0; i < overflow_.size(); ++i) {
    if (overflow_[i].first == b32 && overflow_[i].second == fp) {
      overflow_[i] = overflow_.back();
      overflow_.pop_back();
      --count_;
      return true;
    }
  }
  return false;
}

}  // namespace tinylamb
