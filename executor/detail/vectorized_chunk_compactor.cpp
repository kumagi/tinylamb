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

#include "executor/detail/vectorized_chunk_compactor.hpp"

#include <algorithm>
#include <limits>

namespace tinylamb {

AdaptiveCompactionController::AdaptiveCompactionController(size_t vector_size)
    : vector_size_(std::max<size_t>(1, vector_size)) {
  ema_ns_per_tuple_.fill(0.0);
  arm_samples_.fill(0);
}

size_t AdaptiveCompactionController::CurrentThresholdRows() const noexcept {
  const double ratio = kCandidateRatios[active_arm_];
  return static_cast<size_t>(ratio * static_cast<double>(vector_size_));
}

void AdaptiveCompactionController::ObserveWindow(
    uint64_t elapsed_ns, size_t tuples_processed) noexcept {
  if (tuples_processed == 0) {
    return;
  }
  const double ns_per_tuple =
      static_cast<double>(elapsed_ns) / static_cast<double>(tuples_processed);
  if (arm_samples_[active_arm_] == 0) {
    ema_ns_per_tuple_[active_arm_] = ns_per_tuple;
  } else {
    constexpr double kAlpha = 0.30;
    ema_ns_per_tuple_[active_arm_] =
        (kAlpha * ns_per_tuple) +
        ((1.0 - kAlpha) * ema_ns_per_tuple_[active_arm_]);
  }
  ++arm_samples_[active_arm_];
  ++total_windows_;

  // Initial exploration: sample each candidate threshold at least once.
  for (size_t a = 0; a < kNumArms; ++a) {
    if (arm_samples_[a] == 0) {
      active_arm_ = a;
      return;
    }
  }

  // Periodic lightweight re-exploration every 16 windows to adapt to
  // selectivity shifts within the same query.
  if ((total_windows_ % 16) == 0) {
    active_arm_ = (active_arm_ + 1) % kNumArms;
    return;
  }

  // Exploit lowest observed ns/tuple arm.
  size_t best_arm = 0;
  double best_cost = std::numeric_limits<double>::infinity();
  for (size_t a = 0; a < kNumArms; ++a) {
    if (ema_ns_per_tuple_[a] < best_cost) {
      best_cost = ema_ns_per_tuple_[a];
      best_arm = a;
    }
  }
  active_arm_ = best_arm;
}

LogicalChunkCompactor::LogicalChunkCompactor(size_t vector_size,
                                             size_t threshold_rows)
    : vector_size_(std::max<size_t>(1, vector_size)),
      threshold_rows_(std::min(threshold_rows, vector_size_)) {
  keys_.reserve(vector_size_);
  refs_.reserve(vector_size_);
}

void LogicalChunkCompactor::SetThresholdRows(size_t threshold_rows) noexcept {
  threshold_rows_ = std::min(threshold_rows, vector_size_);
}

PhysicalChunkCompactor::PhysicalChunkCompactor(size_t num_payload_cols,
                                               size_t vector_size,
                                               size_t threshold_rows)
    : vector_size_(std::max<size_t>(1, vector_size)),
      threshold_rows_(std::min(threshold_rows, vector_size_)) {
  staging_.join_keys.reserve(vector_size_);
  staging_.payload_cols.resize(num_payload_cols);
  for (auto& col : staging_.payload_cols) {
    col.reserve(vector_size_);
  }
}

}  // namespace tinylamb
