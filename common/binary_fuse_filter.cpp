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

#include "common/binary_fuse_filter.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdlib>
#include <string_view>

namespace tinylamb {
namespace {

std::atomic<uint64_t> g_binary_fuse_filters_built{0};

uint32_t CalculateSegmentLength(size_t size) noexcept {
  if (size <= 1) {
    return 4;
  }
  const double raw = std::floor(std::log(static_cast<double>(size)) /
                                    std::log(3.33) +
                                2.25);
  const int log_len = std::clamp(static_cast<int>(raw), 2, 18);
  return uint32_t{1} << static_cast<unsigned>(log_len);
}

double CalculateSizeFactor(size_t size) noexcept {
  if (size < 100) {
    return 1.25;
  }
  return std::max(
      1.125, 0.875 + 0.25 * std::max(1.0, std::log(1000000.0) /
                                              std::log(static_cast<double>(
                                                  size))));
}

}  // namespace

bool BinaryFuseFilter::Enabled() noexcept {
  const char* env = std::getenv("TINYLAMB_DISABLE_BINARY_FUSE_FILTER");
  return env == nullptr || std::string_view(env) != "1";
}

uint64_t BinaryFuseFilter::FiltersBuilt() noexcept {
  return g_binary_fuse_filters_built.load(std::memory_order_relaxed);
}

void BinaryFuseFilter::ResetStats() noexcept {
  g_binary_fuse_filters_built.store(0, std::memory_order_relaxed);
}

bool BinaryFuseFilter::Build(std::span<const int64_t> sorted_distinct_keys) {
  std::vector<uint64_t> ukeys;
  ukeys.resize(sorted_distinct_keys.size());
  for (size_t i = 0; i < sorted_distinct_keys.size(); ++i) {
    ukeys[i] = static_cast<uint64_t>(sorted_distinct_keys[i]);
  }
  return BuildU64(ukeys);
}

bool BinaryFuseFilter::BuildU64(std::span<const uint64_t> distinct_keys) {
  fingerprints_.clear();
  size_ = 0;
  const size_t n = distinct_keys.size();
  if (n == 0) {
    return false;
  }

  const uint32_t seg_len = CalculateSegmentLength(n);
  const uint32_t seg_len_mask = seg_len - 1U;
  const double size_factor = CalculateSizeFactor(n);
  uint32_t capacity = static_cast<uint32_t>(
      std::ceil(static_cast<double>(n) * size_factor));
  // Round up to a multiple of seg_len, minimum 3 segments.
  uint32_t seg_count = (capacity + seg_len - 1U) / seg_len;
  if (seg_count < 3U) {
    seg_count = 3U;
  }
  capacity = seg_count * seg_len;
  const uint32_t seg_count_len = (seg_count - 2U) * seg_len;

  std::vector<uint8_t> t2count(capacity, 0);
  std::vector<uint64_t> t2hash(capacity, 0);
  std::vector<uint32_t> alone(capacity);
  std::vector<uint64_t> reverse_order(n);
  std::vector<uint8_t> reverse_h(n);

  constexpr int kMaxAttempts = 16;
  uint64_t rng = 0x726B2B9D438B9D4DULL ^ static_cast<uint64_t>(n);

  for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
    rng += 0x9E3779B97F4A7C15ULL;
    const uint64_t candidate_seed = Mix64(rng);

    std::fill(t2count.begin(), t2count.end(), 0);
    std::fill(t2hash.begin(), t2hash.end(), 0);

    bool count_overflow = false;
    for (uint64_t key : distinct_keys) {
      const uint64_t h = Mix64(key + candidate_seed);
      const uint32_t h0 = static_cast<uint32_t>(
          MulHi64(h, static_cast<uint64_t>(seg_count_len)));
      uint32_t h1 = h0 + seg_len;
      uint32_t h2 = h1 + seg_len;
      h1 ^= static_cast<uint32_t>((h >> 18U) & seg_len_mask);
      h2 ^= static_cast<uint32_t>(h & seg_len_mask);

      if (t2count[h0] == 255 || t2count[h1] == 255 || t2count[h2] == 255) {
        count_overflow = true;
        break;
      }
      ++t2count[h0];
      t2hash[h0] ^= h;
      ++t2count[h1];
      t2hash[h1] ^= h;
      ++t2count[h2];
      t2hash[h2] ^= h;
    }
    if (count_overflow) {
      continue;
    }

    size_t alone_size = 0;
    for (uint32_t i = 0; i < capacity; ++i) {
      if (t2count[i] == 1) {
        alone[alone_size++] = i;
      }
    }

    size_t stack_size = 0;
    while (alone_size > 0) {
      const uint32_t idx = alone[--alone_size];
      if (t2count[idx] != 1) {
        continue;
      }
      const uint64_t h = t2hash[idx];
      const uint32_t h0 = static_cast<uint32_t>(
          MulHi64(h, static_cast<uint64_t>(seg_count_len)));
      uint32_t h1 = h0 + seg_len;
      uint32_t h2 = h1 + seg_len;
      h1 ^= static_cast<uint32_t>((h >> 18U) & seg_len_mask);
      h2 ^= static_cast<uint32_t>(h & seg_len_mask);

      uint8_t found = 0;
      if (idx == h0) {
        found = 0;
      } else if (idx == h1) {
        found = 1;
      } else {
        found = 2;
      }

      reverse_order[stack_size] = h;
      reverse_h[stack_size] = found;
      ++stack_size;

      --t2count[h0];
      t2hash[h0] ^= h;
      if (t2count[h0] == 1) {
        alone[alone_size++] = h0;
      }
      --t2count[h1];
      t2hash[h1] ^= h;
      if (t2count[h1] == 1) {
        alone[alone_size++] = h1;
      }
      --t2count[h2];
      t2hash[h2] ^= h;
      if (t2count[h2] == 1) {
        alone[alone_size++] = h2;
      }
    }

    if (stack_size != n) {
      continue;
    }

    // Reverse assignment populates 8-bit fingerprints in O(N).
    fingerprints_.assign(capacity, 0);
    for (size_t i = n; i-- > 0;) {
      const uint64_t h = reverse_order[i];
      const uint8_t found = reverse_h[i];
      const uint32_t h0 = static_cast<uint32_t>(
          MulHi64(h, static_cast<uint64_t>(seg_count_len)));
      uint32_t h1 = h0 + seg_len;
      uint32_t h2 = h1 + seg_len;
      h1 ^= static_cast<uint32_t>((h >> 18U) & seg_len_mask);
      h2 ^= static_cast<uint32_t>(h & seg_len_mask);
      const uint8_t fp = static_cast<uint8_t>(h ^ (h >> 32U));
      if (found == 0) {
        fingerprints_[h0] =
            static_cast<uint8_t>(fp ^ fingerprints_[h1] ^ fingerprints_[h2]);
      } else if (found == 1) {
        fingerprints_[h1] =
            static_cast<uint8_t>(fp ^ fingerprints_[h0] ^ fingerprints_[h2]);
      } else {
        fingerprints_[h2] =
            static_cast<uint8_t>(fp ^ fingerprints_[h0] ^ fingerprints_[h1]);
      }
    }

    seed_ = candidate_seed;
    segment_length_ = seg_len;
    segment_length_mask_ = seg_len_mask;
    segment_count_length_ = seg_count_len;
    size_ = n;
    g_binary_fuse_filters_built.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  fingerprints_.clear();
  return false;
}

}  // namespace tinylamb
