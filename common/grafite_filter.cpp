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

#include "common/grafite_filter.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstring>

#include "common/platform/process.hpp"

namespace tinylamb {

namespace {

std::atomic<uint64_t> g_grafite_filters_built{0};
std::atomic<uint64_t> g_grafite_blocks_pruned{0};

uint64_t SplitMix64(uint64_t x) noexcept {
  x += 0x9E3779B97F4A7C15ULL;
  x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9ULL;
  x = (x ^ (x >> 27U)) * 0x94D049BB133111EBULL;
  return x ^ (x >> 31U);
}

}  // namespace

bool GrafiteFilter::Enabled() noexcept {
  const char* env = platform::GetEnv("TINYLAMB_DISABLE_GRAFITE_FILTER");
  return env == nullptr || env[0] == '\0' || std::strcmp(env, "0") == 0;
}

void GrafiteFilter::RecordFilterBuilt() noexcept {
  g_grafite_filters_built.fetch_add(1, std::memory_order_relaxed);
}

void GrafiteFilter::RecordBlockPruned() noexcept {
  g_grafite_blocks_pruned.fetch_add(1, std::memory_order_relaxed);
}

uint64_t GrafiteFilter::FiltersBuilt() noexcept {
  return g_grafite_filters_built.load(std::memory_order_relaxed);
}

uint64_t GrafiteFilter::BlocksPruned() noexcept {
  return g_grafite_blocks_pruned.load(std::memory_order_relaxed);
}

void GrafiteFilter::ResetStats() noexcept {
  g_grafite_filters_built.store(0, std::memory_order_relaxed);
  g_grafite_blocks_pruned.store(0, std::memory_order_relaxed);
}

std::shared_ptr<const GrafiteFilter> GrafiteFilter::Build(
    std::span<const int64_t> keys, uint8_t extra_bits, uint64_t seed) {
  auto f = std::make_shared<GrafiteFilter>();
  if (keys.empty()) {
    return f;
  }

  const uint8_t b = std::clamp<uint8_t>(extra_bits, 2U, 32U);
  const size_t n_raw = keys.size();
  const unsigned log2_n =
      (n_raw <= 1U) ? 1U : static_cast<unsigned>(std::bit_width(n_raw - 1U));
  const unsigned l_bits = std::min<unsigned>(64U, log2_n + b);

  f->universe_bits_ = static_cast<uint8_t>(l_bits);
  f->mask_l_ =
      (l_bits >= 64U) ? ~uint64_t{0} : ((uint64_t{1} << l_bits) - 1ULL);
  f->shift_ = SplitMix64(seed ^ (static_cast<uint64_t>(n_raw) *
                                 0xD6E8FEB86659FD93ULL));

  std::vector<uint64_t> hashes;
  hashes.reserve(n_raw);
  const uint64_t shift = f->shift_;
  const uint64_t mask_l = f->mask_l_;
  for (const int64_t k : keys) {
    hashes.push_back((ToOrderPreserving(k) + shift) & mask_l);
  }
  std::ranges::sort(hashes);
  hashes.erase(std::unique(hashes.begin(), hashes.end()), hashes.end());

  const size_t m = hashes.size();
  f->count_ = m;
  f->min_hash_ = hashes.front();
  f->max_hash_ = hashes.back();

  // Elias-Fano split: choose upper_bits so that the number of buckets is in
  // [m, 2m), minimizing total bits to ~2 + low_bits per key.
  const unsigned u_bits = static_cast<unsigned>(std::bit_width(m));
  const unsigned low_b = (l_bits > u_bits) ? (l_bits - u_bits) : 0U;
  f->low_bits_ = static_cast<uint8_t>(low_b);
  f->low_mask_ = (low_b == 0U) ? 0ULL : ((uint64_t{1} << low_b) - 1ULL);

  // Pack lower_bits_ (pad by 1 extra word for branchless unaligned reads).
  if (low_b > 0U) {
    const size_t total_low_bits = m * static_cast<size_t>(low_b);
    const size_t low_words = (total_low_bits + 63U) / 64U + 1U;
    f->lower_bits_.assign(low_words, 0ULL);
    const uint64_t lmask = f->low_mask_;
    for (size_t i = 0; i < m; ++i) {
      const uint64_t lo = hashes[i] & lmask;
      const size_t bit_pos = i * static_cast<size_t>(low_b);
      const size_t w = bit_pos >> 6U;
      const unsigned off = static_cast<unsigned>(bit_pos & 63U);
      f->lower_bits_[w] |= (lo << off);
      if (off + low_b > 64U) {
        f->lower_bits_[w + 1U] |= (lo >> (64U - off));
      }
    }
  }

  // Pack upper_bits_ unary representation: bit (i + (hashes[i] >> low_b)) = 1.
  const uint64_t max_hi = hashes.back() >> low_b;
  const size_t upper_bits_len = m + static_cast<size_t>(max_hi) + 1U;
  f->upper_num_bits_ = upper_bits_len;
  const size_t upper_words = (upper_bits_len + 63U) / 64U + 1U;
  f->upper_bits_.assign(upper_words, 0ULL);
  for (size_t i = 0; i < m; ++i) {
    const size_t pos = i + static_cast<size_t>(hashes[i] >> low_b);
    f->upper_bits_[pos >> 6U] |= (uint64_t{1} << (pos & 63U));
  }

  // Build select0 sample table (every kSelect0Step-th zero bit position).
  const size_t num_zeros = static_cast<size_t>(max_hi) + 1U;
  f->select0_samples_.reserve((num_zeros / kSelect0Step) + 1U);
  size_t zeros_seen = 0;
  for (size_t w = 0; w < upper_words; ++w) {
    uint64_t inv = ~f->upper_bits_[w];
    const size_t base_pos = w << 6U;
    if (base_pos >= upper_bits_len) {
      break;
    }
    const size_t rem = upper_bits_len - base_pos;
    if (rem < 64U) {
      inv &= (uint64_t{1} << rem) - 1ULL;
    }
    while (inv != 0ULL) {
      const unsigned bit = static_cast<unsigned>(std::countr_zero(inv));
      if ((zeros_seen % kSelect0Step) == 0U) {
        f->select0_samples_.push_back(static_cast<uint32_t>(base_pos + bit));
      }
      ++zeros_seen;
      inv &= (inv - 1ULL);
    }
  }

  RecordFilterBuilt();
  return f;
}

uint64_t GrafiteFilter::GetLow(size_t idx) const noexcept {
  if (low_bits_ == 0U) {
    return 0ULL;
  }
  const size_t bit_pos = idx * static_cast<size_t>(low_bits_);
  const size_t w = bit_pos >> 6U;
  const unsigned off = static_cast<unsigned>(bit_pos & 63U);
  uint64_t val = lower_bits_[w] >> off;
  if (off + low_bits_ > 64U) {
    val |= (lower_bits_[w + 1U] << (64U - off));
  }
  return val & low_mask_;
}

size_t GrafiteFilter::Select0(size_t zero_idx) const noexcept {
  const size_t sample_i = zero_idx / kSelect0Step;
  size_t rem = zero_idx % kSelect0Step;
  const size_t start_pos = select0_samples_[sample_i];
  if (rem == 0U) {
    return start_pos;
  }
  size_t w = start_pos >> 6U;
  const unsigned bit_off = static_cast<unsigned>(start_pos & 63U);
  // Clear bits <= bit_off in the inverted word (we already counted start_pos).
  uint64_t inv = ~upper_bits_[w];
  if (bit_off < 63U) {
    inv &= (~uint64_t{0}) << (bit_off + 1U);
  } else {
    inv = 0ULL;
  }
  while (true) {
    const unsigned zc = static_cast<unsigned>(std::popcount(inv));
    if (rem <= zc) {
      // Find the (rem - 1)-th set bit in inv (1-indexed rem).
      for (size_t k = 1U; k < rem; ++k) {
        inv &= (inv - 1ULL);
      }
      return (w << 6U) + static_cast<size_t>(std::countr_zero(inv));
    }
    rem -= zc;
    ++w;
    inv = ~upper_bits_[w];
  }
}

std::optional<uint64_t> GrafiteFilter::Successor(
    uint64_t target) const noexcept {
  if (count_ == 0U || target > max_hash_) {
    return std::nullopt;
  }
  if (target <= min_hash_) {
    return min_hash_;
  }
  const uint64_t target_hi = target >> low_bits_;
  const uint64_t target_lo = target & low_mask_;

  size_t pos = (target_hi == 0ULL)
                   ? 0U
                   : (Select0(static_cast<size_t>(target_hi - 1ULL)) + 1U);
  size_t idx = pos - static_cast<size_t>(target_hi);

  // Scan elements inside bucket `target_hi` (each 1-bit before the next 0-bit).
  while (idx < count_ &&
         ((upper_bits_[pos >> 6U] >> (pos & 63U)) & 1ULL) != 0ULL) {
    const uint64_t lo = GetLow(idx);
    if (lo >= target_lo) {
      return (target_hi << low_bits_) | lo;
    }
    ++pos;
    ++idx;
  }

  if (idx >= count_) {
    return std::nullopt;
  }

  // First element in a strictly greater bucket: find the next 1-bit from `pos`.
  size_t w = pos >> 6U;
  const unsigned bit_off = static_cast<unsigned>(pos & 63U);
  uint64_t word = upper_bits_[w] & ((~uint64_t{0}) << bit_off);
  while (word == 0ULL) {
    ++w;
    word = upper_bits_[w];
  }
  const size_t next_one_pos =
      (w << 6U) + static_cast<size_t>(std::countr_zero(word));
  const uint64_t next_hi = static_cast<uint64_t>(next_one_pos - idx);
  return (next_hi << low_bits_) | GetLow(idx);
}

bool GrafiteFilter::MayContainRange(int64_t lo, int64_t hi) const noexcept {
  if (count_ == 0U || lo > hi) {
    return false;
  }
  const uint64_t ulo = ToOrderPreserving(lo);
  const uint64_t uhi = ToOrderPreserving(hi);
  const uint64_t span = uhi - ulo;
  if (universe_bits_ < 64U && span >= mask_l_) {
    return true;
  }
  const uint64_t hlo = (ulo + shift_) & mask_l_;
  const uint64_t hhi = (uhi + shift_) & mask_l_;
  if (hlo <= hhi) {
    const std::optional<uint64_t> succ = Successor(hlo);
    return succ.has_value() && *succ <= hhi;
  }
  // Range wraps around 2^L: intersects stored hashes iff min_hash_ <= hhi or
  // max_hash_ >= hlo.
  return min_hash_ <= hhi || max_hash_ >= hlo;
}

size_t GrafiteFilter::SizeBytes() const noexcept {
  return sizeof(GrafiteFilter) +
         (upper_bits_.size() * sizeof(uint64_t)) +
         (select0_samples_.size() * sizeof(uint32_t)) +
         (lower_bits_.size() * sizeof(uint64_t));
}

}  // namespace tinylamb
