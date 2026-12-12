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

#ifndef TINYLAMB_COMMON_BINARY_FUSE_FILTER_HPP
#define TINYLAMB_COMMON_BINARY_FUSE_FILTER_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace tinylamb {

// Thomas Mueller Graf & Daniel Lemire, "Binary Fuse Filters: Fast and Smaller
// Than Xor Filters" (ACM JEA 27, 2022; widely adopted in modern OLAP engines
// for immutable hash-join runtime filters).
//
// 3-wise Binary Fuse-8 filter:
//   - ~9.04 bits/key (~1.13 B/key) vs ~12-16 bits/key for Blocked Bloom
//   - 0.39% false-positive rate (1/256) with ZERO false negatives
//   - 3 cache-localized 1-byte array lookups + 2 XORs, branchless probe.
class BinaryFuseFilter {
 public:
  BinaryFuseFilter() = default;

  // Builds a Binary Fuse-8 filter over `sorted_distinct_keys` (must be
  // deduplicated). Returns false if empty or if peeling fails after retries.
  [[nodiscard]] bool Build(std::span<const int64_t> sorted_distinct_keys);
  [[nodiscard]] bool BuildU64(std::span<const uint64_t> distinct_keys);

  // Returns true if `key` may be in the set (100% true for all inserted keys;
  // ~1/256 false positive rate for absent keys).
  [[nodiscard]] bool Contains(uint64_t key) const noexcept {
    if (fingerprints_.empty()) [[unlikely]] {
      return false;
    }
    const uint64_t h = Mix64(key + seed_);
    const uint32_t h0 = static_cast<uint32_t>(
        MulHi64(h, static_cast<uint64_t>(segment_count_length_)));
    uint32_t h1 = h0 + segment_length_;
    uint32_t h2 = h1 + segment_length_;
    h1 ^= static_cast<uint32_t>((h >> 18U) & segment_length_mask_);
    h2 ^= static_cast<uint32_t>(h & segment_length_mask_);
    const uint8_t fp = static_cast<uint8_t>(h ^ (h >> 32U));
    return static_cast<uint8_t>(fingerprints_[h0] ^ fingerprints_[h1] ^
                                fingerprints_[h2]) == fp;
  }

  [[nodiscard]] bool ContainsI64(int64_t key) const noexcept {
    return Contains(static_cast<uint64_t>(key));
  }

  [[nodiscard]] bool Empty() const noexcept { return fingerprints_.empty(); }
  [[nodiscard]] size_t Size() const noexcept { return size_; }
  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return sizeof(*this) + fingerprints_.size();
  }

  // Opt-out control (`TINYLAMB_DISABLE_BINARY_FUSE_FILTER=1`) & observability.
  [[nodiscard]] static bool Enabled() noexcept;
  [[nodiscard]] static uint64_t FiltersBuilt() noexcept;
  static void ResetStats() noexcept;

 private:
  static uint64_t Mix64(uint64_t x) noexcept {
    x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27U)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31U);
  }

  static uint64_t MulHi64(uint64_t a, uint64_t b) noexcept {
#if defined(__SIZEOF_INT128__)
    return static_cast<uint64_t>((static_cast<unsigned __int128>(a) *
                                  static_cast<unsigned __int128>(b)) >>
                                 64U);
#else
    const uint64_t a_lo = static_cast<uint32_t>(a);
    const uint64_t a_hi = a >> 32U;
    const uint64_t b_lo = static_cast<uint32_t>(b);
    const uint64_t b_hi = b >> 32U;
    const uint64_t p0 = a_lo * b_lo;
    const uint64_t p1 = a_lo * b_hi;
    const uint64_t p2 = a_hi * b_lo;
    const uint64_t p3 = a_hi * b_hi;
    const uint64_t mid = (p0 >> 32U) + static_cast<uint32_t>(p1) +
                         static_cast<uint32_t>(p2);
    return p3 + (p1 >> 32U) + (p2 >> 32U) + (mid >> 32U);
#endif
  }

  uint64_t seed_{0};
  uint32_t segment_length_{0};
  uint32_t segment_length_mask_{0};
  uint32_t segment_count_length_{0};
  size_t size_{0};
  std::vector<uint8_t> fingerprints_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_BINARY_FUSE_FILTER_HPP
