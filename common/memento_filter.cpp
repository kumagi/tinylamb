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

#include "common/memento_filter.hpp"

#include <algorithm>
#include <bit>
#include <limits>

namespace tinylamb {

namespace {

size_t NextPow2AtLeast(size_t n) noexcept {
  if (n <= 64) {
    return 64;
  }
  return std::bit_ceil(n);
}

}  // namespace

MementoFilter::Level MementoFilter::MakeLevel(size_t capacity) {
  const size_t cap = NextPow2AtLeast(capacity);
  Level lvl;
  lvl.slots.assign(cap, 0U);
  lvl.mask = cap - 1;
  lvl.count = 0;
  // Keep load factor <= 65% so linear probe chains stay within 1 cache line.
  lvl.max_count = std::max<size_t>(1, (cap * 65U) / 100U);
  return lvl;
}

MementoFilter::MementoFilter(size_t expected_keys, uint8_t memento_bits)
    : memento_bits_(
          std::clamp(memento_bits, kMinMementoBits, kMaxMementoBits)),
      memento_mask_((uint32_t{1} << memento_bits_) - 1U) {
  const size_t target_cap =
      NextPow2AtLeast(std::max<size_t>(64, (expected_keys * 100U) / 60U + 16U));
  levels_.push_back(MakeLevel(target_cap));
}

uint8_t MementoFilter::ChooseMementoBits(
    std::span<const int64_t> keys) noexcept {
  if (keys.size() < 2) {
    return kDefaultMementoBits;
  }
  uint64_t min_u = std::numeric_limits<uint64_t>::max();
  uint64_t max_u = 0;
  for (const int64_t k : keys) {
    const uint64_t u = ToOrderedU64(k);
    if (u < min_u) {
      min_u = u;
    }
    if (u > max_u) {
      max_u = u;
    }
  }
  const uint64_t span = max_u - min_u;
  if (span == 0) {
    return 8;
  }
  // Choose memento width so average inter-key gap or typical block range fits
  // in ~1-2 prefixes while preserving high precision inside each prefix.
  const uint64_t avg_gap = std::max<uint64_t>(1, span / keys.size());
  uint8_t bits = static_cast<uint8_t>(std::bit_width(avg_gap));
  // Clamp to [8, 14] so typical TLCS range queries (256..16384 wide) touch
  // only 1-2 prefix buckets while keeping memento granularity sharp.
  return std::clamp<uint8_t>(bits, 8, 14);
}

std::shared_ptr<MementoFilter> MementoFilter::BuildFromKeys(
    std::span<const int64_t> keys, uint8_t memento_bits) {
  const uint8_t mbits =
      (memento_bits == 0) ? ChooseMementoBits(keys) : memento_bits;
  auto filter = std::make_shared<MementoFilter>(keys.size(), mbits);
  for (const int64_t k : keys) {
    filter->Insert(k);
  }
  return filter;
}

bool MementoFilter::InsertIntoLevel(Level& lvl, uint64_t prefix,
                                    uint32_t memento) noexcept {
  const uint64_t h = Mix64(prefix);
  const uint32_t fp15 = static_cast<uint32_t>((h >> 49U) & 0x7FFFU);
  const uint32_t entry = PackSlot(fp15, memento);
  size_t idx = static_cast<size_t>(h) & lvl.mask;
  for (;;) {
    const uint32_t cur = lvl.slots[idx];
    if (cur == 0U) {
      lvl.slots[idx] = entry;
      ++lvl.count;
      return true;
    }
    if (cur == entry) {
      return false;  // Duplicate (fp, memento) already present.
    }
    idx = (idx + 1U) & lvl.mask;
  }
}

void MementoFilter::Insert(int64_t key) {
  const uint64_t u = ToOrderedU64(key);
  const uint64_t prefix = u >> memento_bits_;
  const uint32_t memento = static_cast<uint32_t>(u & memento_mask_);
  if (levels_.back().count >= levels_.back().max_count) {
    levels_.push_back(MakeLevel(levels_.back().slots.size() * 2U));
  }
  if (InsertIntoLevel(levels_.back(), prefix, memento)) {
    ++count_;
  }
}

bool MementoFilter::LevelHasRange(const Level& lvl, uint64_t prefix,
                                  uint32_t m_lo, uint32_t m_hi) noexcept {
  const uint64_t h = Mix64(prefix);
  const uint32_t want_tag =
      (uint32_t{1} << 31U) | (static_cast<uint32_t>((h >> 49U) & 0x7FFFU) << 16U);
  size_t idx = static_cast<size_t>(h) & lvl.mask;
  for (;;) {
    const uint32_t cur = lvl.slots[idx];
    if (cur == 0U) {
      return false;
    }
    if ((cur & 0xFFFF0000U) == want_tag) {
      const uint32_t m = cur & 0xFFFFU;
      if (m >= m_lo && m <= m_hi) {
        return true;
      }
    }
    idx = (idx + 1U) & lvl.mask;
  }
}

bool MementoFilter::LevelHasAny(const Level& lvl, uint64_t prefix) noexcept {
  const uint64_t h = Mix64(prefix);
  const uint32_t want_tag =
      (uint32_t{1} << 31U) | (static_cast<uint32_t>((h >> 49U) & 0x7FFFU) << 16U);
  size_t idx = static_cast<size_t>(h) & lvl.mask;
  for (;;) {
    const uint32_t cur = lvl.slots[idx];
    if (cur == 0U) {
      return false;
    }
    if ((cur & 0xFFFF0000U) == want_tag) {
      return true;
    }
    idx = (idx + 1U) & lvl.mask;
  }
}

bool MementoFilter::MayContainPoint(int64_t key) const noexcept {
  if (count_ == 0) {
    return false;
  }
  const uint64_t u = ToOrderedU64(key);
  const uint64_t prefix = u >> memento_bits_;
  const uint32_t m = static_cast<uint32_t>(u & memento_mask_);
  for (const Level& lvl : levels_) {
    if (LevelHasRange(lvl, prefix, m, m)) {
      return true;
    }
  }
  return false;
}

bool MementoFilter::MayContainRange(int64_t lo, int64_t hi) const noexcept {
  if (count_ == 0 || lo > hi) {
    return false;
  }
  const uint64_t u_lo = ToOrderedU64(lo);
  const uint64_t u_hi = ToOrderedU64(hi);
  const uint64_t p_lo = u_lo >> memento_bits_;
  const uint64_t p_hi = u_hi >> memento_bits_;
  const uint32_t m_lo = static_cast<uint32_t>(u_lo & memento_mask_);
  const uint32_t m_hi = static_cast<uint32_t>(u_hi & memento_mask_);

  if (p_lo == p_hi) {
    for (const Level& lvl : levels_) {
      if (LevelHasRange(lvl, p_lo, m_lo, m_hi)) {
        return true;
      }
    }
    return false;
  }

  const uint64_t num_prefixes = (p_hi - p_lo) + 1ULL;
  if (num_prefixes > kMaxPrefixProbesPerQuery) {
    return true;  // Conservatively accept wide ranges (0% false negatives).
  }

  for (const Level& lvl : levels_) {
    if (LevelHasRange(lvl, p_lo, m_lo, memento_mask_)) {
      return true;
    }
    if (LevelHasRange(lvl, p_hi, 0U, m_hi)) {
      return true;
    }
    for (uint64_t p = p_lo + 1ULL; p < p_hi; ++p) {
      if (LevelHasAny(lvl, p)) {
        return true;
      }
    }
  }
  return false;
}

size_t MementoFilter::MemoryBytes() const noexcept {
  size_t total = sizeof(*this);
  for (const Level& lvl : levels_) {
    total += sizeof(Level) + (lvl.slots.capacity() * sizeof(uint32_t));
  }
  return total;
}

}  // namespace tinylamb
