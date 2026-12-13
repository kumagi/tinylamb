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

#ifndef TINYLAMB_EXECUTOR_DETAIL_VECTORIZED_CHUNK_COMPACTOR_HPP
#define TINYLAMB_EXECUTOR_DETAIL_VECTORIZED_CHUNK_COMPACTOR_HPP

#include <array>
#include <cstddef>
#include <cstdint>

namespace tinylamb {

// Data Chunk Compaction in Vectorized Execution
// (Yiming Qiao, Huanchen Zhang — SIGMOD 2025 / DuckDB).
//
// AdaptiveCompactionController dynamically selects the fill threshold
// (fraction of vector_size) online using an EMA cost model measuring total
// nanoseconds per output tuple (including copy + downstream consume) across
// candidate thresholds, with round-robin periodic re-exploration across all
// arms.
class AdaptiveCompactionController {
 public:
  static constexpr size_t kNumArms = 5;
  static constexpr std::array<double, kNumArms> kCandidateRatios = {
      0.0, 0.25, 0.50, 0.75, 1.0};

  explicit AdaptiveCompactionController(size_t vector_size = 2048);

  // Selects the active compaction threshold (in rows) for the next window.
  [[nodiscard]] size_t CurrentThresholdRows() const noexcept;
  [[nodiscard]] size_t CurrentArm() const noexcept { return active_arm_; }

  // Records observed execution cost (nanoseconds) and tuples processed for the
  // current arm and updates the active arm online.
  void ObserveWindow(uint64_t elapsed_ns, size_t tuples_processed) noexcept;

  [[nodiscard]] double ArmCostPerTupleNs(size_t arm) const noexcept {
    return arm < kNumArms ? ema_ns_per_tuple_[arm] : 0.0;
  }
  [[nodiscard]] uint64_t ArmSamples(size_t arm) const noexcept {
    return arm < kNumArms ? arm_samples_[arm] : 0;
  }

 private:
  size_t vector_size_{2048};
  size_t active_arm_{3};  // Start near 0.75 * vector_size
  size_t next_explore_arm_{0};
  uint64_t total_windows_{0};
  std::array<uint64_t, kNumArms> arm_samples_{};
  std::array<double, kNumArms> ema_ns_per_tuple_{};
};

// Default OFF (opt-in): returns true only when
// `TINYLAMB_ENABLE_CHUNK_COMPACTION` is set to a truthy value and
// `TINYLAMB_DISABLE_CHUNK_COMPACTION` is not truthy.
[[nodiscard]] bool ChunkCompactionEnabled() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_VECTORIZED_CHUNK_COMPACTOR_HPP
