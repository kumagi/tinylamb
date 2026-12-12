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

#ifndef TINYLAMB_COMMON_MEMENTO_FILTER_HPP
#define TINYLAMB_COMMON_MEMENTO_FILTER_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

namespace tinylamb {

// SIGMOD 2025: Memento Filter (Eslami & Dayan) — a fast, dynamic, zero-false-
// negative range filter over 64-bit signed integer keys.
//
// Each key `k` is mapped to order-preserving unsigned `u = uint64_t(k) ^ (1ULL
// << 63)` and split into:
//   - prefix  `p = u >> memento_bits_`
//   - memento `m = u & ((1U << memento_bits_) - 1)` (1..16 bits)
//
// Prefixes are hashed into a compact 32-bit-slot open-addressed table:
//   `[bit 31: occupied | bits 30..16: 15-bit prefix fingerprint | bits 15..0:
//   memento]`
// Dynamic insertions never saturate: when a level reaches 70% load, a new
// level of 2x capacity is appended (typically 1 level for bulk builds).
//
// Soundness contract:
//   - MayContainPoint(k) == false  => `k` was definitely never inserted.
//   - MayContainRange(lo, hi) == false => NO key in `[lo, hi]` was inserted.
class MementoFilter {
 public:
  static constexpr uint8_t kDefaultMementoBits = 10;  // 1024-wide prefix blocks
  static constexpr uint8_t kMinMementoBits = 1;
  static constexpr uint8_t kMaxMementoBits = 16;
  // Maximum number of distinct prefix buckets probed in a single range query
  // before conservatively returning true (keeps range queries O(1) bounded).
  static constexpr uint64_t kMaxPrefixProbesPerQuery = 16;

  explicit MementoFilter(size_t expected_keys = 1024,
                         uint8_t memento_bits = kDefaultMementoBits);

  // Bulk-constructs a single-level MementoFilter sized for `keys`, optionally
  // auto-tuning `memento_bits` (when `memento_bits == 0`) from the key
  // distribution.
  [[nodiscard]] static std::shared_ptr<MementoFilter> BuildFromKeys(
      std::span<const int64_t> keys, uint8_t memento_bits = 0);

  void Insert(int64_t key);

  [[nodiscard]] bool MayContainPoint(int64_t key) const noexcept;
  [[nodiscard]] bool MayContainRange(int64_t lo, int64_t hi) const noexcept;

  [[nodiscard]] size_t Size() const noexcept { return count_; }
  [[nodiscard]] bool Empty() const noexcept { return count_ == 0; }
  [[nodiscard]] uint8_t MementoBits() const noexcept { return memento_bits_; }
  [[nodiscard]] size_t LevelCount() const noexcept { return levels_.size(); }
  [[nodiscard]] size_t MemoryBytes() const noexcept;

  [[nodiscard]] static uint8_t ChooseMementoBits(
      std::span<const int64_t> keys) noexcept;

 private:
  struct Level {
    std::vector<uint32_t> slots;
    size_t mask{0};
    size_t count{0};
    size_t max_count{0};
  };

  static uint64_t ToOrderedU64(int64_t k) noexcept {
    return static_cast<uint64_t>(k) ^ (uint64_t{1} << 63U);
  }
  static uint64_t Mix64(uint64_t z) noexcept {
    z = (z ^ (z >> 30U)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27U)) * 0x94D049BB133111EBULL;
    z ^= z >> 31U;
    return z;
  }
  static uint32_t PackSlot(uint32_t fp15, uint32_t memento) noexcept {
    return (uint32_t{1} << 31U) | ((fp15 & 0x7FFFU) << 16U) |
           (memento & 0xFFFFU);
  }

  static Level MakeLevel(size_t capacity);
  static bool InsertIntoLevel(Level& lvl, uint64_t prefix,
                              uint32_t memento) noexcept;
  static bool LevelHasRange(const Level& lvl, uint64_t prefix, uint32_t m_lo,
                            uint32_t m_hi) noexcept;
  static bool LevelHasAny(const Level& lvl, uint64_t prefix) noexcept;

  uint8_t memento_bits_{kDefaultMementoBits};
  uint32_t memento_mask_{(1U << kDefaultMementoBits) - 1U};
  size_t count_{0};
  std::vector<Level> levels_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_MEMENTO_FILTER_HPP
