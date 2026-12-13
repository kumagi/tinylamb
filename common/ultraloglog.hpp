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

#ifndef TINYLAMB_COMMON_ULTRALOGLOG_HPP
#define TINYLAMB_COMMON_ULTRALOGLOG_HPP

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

namespace tinylamb {

// Otmar Ertl, "UltraLogLog: A Practical and More Space-Efficient Alternative to
// HyperLogLog for Approximate Distinct Counting" (PVLDB 17(7): 1655-1668,
// 2024).
//
// Each 1-byte register packs:
//   - upper 6 bits: maximum leading-zero rank q in [1, 63] (0 = empty)
//   - lower 2 bits: history bitmap for levels (q - 1) and (q - 2)
//
// Combined with exact Poisson Maximum Likelihood Estimation over the register
// state histogram, UltraLogLog achieves ~28% better space efficiency (~24%
// lower relative standard error at identical byte budget) than HyperLogLog
// across the entire cardinality range (0 to >10^12), with O(1) updates and
// associative/commutative sketch merging.
class UltraLogLog {
 public:
  static constexpr uint8_t kMinPrecision = 4;
  static constexpr uint8_t kMaxPrecision = 16;
  static constexpr uint8_t kDefaultPrecision = 10;  // 1024 bytes (~2.4% RSE)

  explicit UltraLogLog(uint8_t precision = kDefaultPrecision);

  // Inserts a pre-hashed 64-bit uniform hash value in O(1).
  void AddHash(uint64_t hash) noexcept;

  // Convenience hashers (SplitMix64 / FNV-1a + finalizer).
  void AddU64(uint64_t v) noexcept;
  void AddI64(int64_t v) noexcept { AddU64(static_cast<uint64_t>(v)); }
  void AddBytes(std::string_view sv) noexcept;

  // Merges `other` (must have identical precision) into `*this`.
  bool Merge(const UltraLogLog& other) noexcept;

  // Computes the exact Poisson Maximum Likelihood distinct-count estimate.
  [[nodiscard]] double Estimate() const noexcept;

  void Reset() noexcept;

  [[nodiscard]] uint8_t Precision() const noexcept { return precision_; }
  [[nodiscard]] size_t NumRegisters() const noexcept { return regs_.size(); }
  [[nodiscard]] size_t MemoryBytes() const noexcept { return regs_.size(); }

  // Opt-out control (`TINYLAMB_DISABLE_ULTRALOGLOG_NDV=1`) and observability
  // for TableStatistics / ANALYZE integration.
  [[nodiscard]] static bool NdvEnabled() noexcept;
  [[nodiscard]] static uint64_t NdvEstimatesComputed() noexcept;
  static void RecordNdvEstimate() noexcept;
  static void ResetNdvStats() noexcept;

 private:
  uint8_t precision_{kDefaultPrecision};
  std::vector<uint8_t> regs_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_ULTRALOGLOG_HPP
