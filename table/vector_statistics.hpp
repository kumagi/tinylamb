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

#ifndef TINYLAMB_TABLE_VECTOR_STATISTICS_HPP
#define TINYLAMB_TABLE_VECTOR_STATISTICS_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/status_or.hpp"

namespace tinylamb {

// Budgeted e-means column statistics for VECTOR(n) columns (docs/vector.md).
// Planning-only cardinality estimator: NEVER authorizes runtime row skipping.
struct VectorCentroidStats {
  static constexpr size_t kHistogramBins = 8;

  std::vector<float> center;  // unit-normalized FP32 centroid
  uint64_t count{0};          // exact full-snapshot assigned row count
  double max_euclid_dist{0.0};
  std::array<uint64_t, kHistogramBins> hist_bins{};
  bool operator==(const VectorCentroidStats&) const = default;
};

struct VectorColumnStatistics {
  static constexpr uint32_t kFormatMagic = 0x54534556U;  // "VEST"
  static constexpr uint32_t kFormatVersion = 1;
  static constexpr size_t kDefaultByteBudget = 65536;  // 64 KiB
  static constexpr size_t kHeaderBytes = 4 + 4 + 2 + 8 + 8 + 8 + 8 + 4;  // 46 B

  uint16_t dim{0};
  uint64_t total_rows{0};
  uint64_t null_count{0};
  uint64_t zero_count{0};
  uint64_t sample_count{0};
  std::vector<VectorCentroidStats> centroids;

  [[nodiscard]] size_t SerializedBytes() const noexcept;

  // Learns up to `k` unit-sphere centroids via e-means within `byte_budget`
  // (accounting for header + centroid FP32 + counters + 8-bin histograms),
  // fixes FP32 centroids, then assigns ALL rows to compute exact cluster
  // counts, max Euclidean radii, and distance histograms.
  [[nodiscard]] static StatusOr<VectorColumnStatistics> Build(
      uint16_t dim,
      const std::vector<std::optional<std::string_view>>& payloads,
      size_t byte_budget = kDefaultByteBudget, uint64_t seed = 42,
      size_t max_sample_rows = 4096);

  // Streaming two-pass builder (O(dim) per-row memory after bounded sampling):
  // 1. `BuildCentroidsFromSample` learns fixed FP32 unit-sphere centroids
  //    within `byte_budget` from a bounded reservoir of non-null payloads.
  // 2. `AccumulateRow` streams all rows to compute exact `total_rows`,
  //    `null_count`, `zero_count`, per-centroid `count`, and `max_euclid_dist`.
  // 3. `AccumulateHistogramRow` streams all rows once more (when centroids are
  //    non-empty) to populate exact 8-bin distance histograms using the
  //    finalized `max_euclid_dist`.
  [[nodiscard]] static StatusOr<VectorColumnStatistics>
  BuildCentroidsFromSample(uint16_t dim,
                           const std::vector<std::string>& sample_payloads,
                           size_t byte_budget = kDefaultByteBudget,
                           uint64_t seed = 42);
  [[nodiscard]] Status AccumulateRow(std::optional<std::string_view> payload);
  [[nodiscard]] Status AccumulateHistogramRow(
      std::optional<std::string_view> payload);

  // Estimates selectivity in [0.0, 1.0] for `COSINE_DISTANCE(v, q) <= r`
  // using unit-sphere Euclidean radius `sqrt(2 * r)` and cluster/bin overlap.
  [[nodiscard]] double EstimateCosineRangeSelectivity(
      std::span<const float> query, double cosine_threshold) const;

  [[nodiscard]] Status Serialize(std::string* out) const;
  [[nodiscard]] static StatusOr<VectorColumnStatistics> Deserialize(
      std::string_view data);
  bool operator==(const VectorColumnStatistics&) const = default;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_VECTOR_STATISTICS_HPP
