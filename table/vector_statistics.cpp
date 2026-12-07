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

#include "table/vector_statistics.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <random>

#include "type/vector.hpp"

namespace tinylamb {
namespace {

template <typename T>
void AppendPod(std::string* dst, T v) {
  char buf[sizeof(T)];
  std::memcpy(buf, &v, sizeof(T));
  dst->append(buf, sizeof(T));
}

template <typename T>
bool ReadPod(std::string_view* src, T* out) noexcept {
  if (src->size() < sizeof(T)) {
    return false;
  }
  std::memcpy(out, src->data(), sizeof(T));
  src->remove_prefix(sizeof(T));
  return true;
}

bool NormalizeUnit(std::span<const float> in, std::vector<float>* out) {
  double norm_sq = 0.0;
  float norm_sq_f = 0.0f;
  for (const float x : in) {
    norm_sq += static_cast<double>(x) * static_cast<double>(x);
    norm_sq_f += x * x;
  }
  // Treat vectors whose FP32 squared norm underflows to 0.0f as zero vectors,
  // matching `VectorCosineDistanceRaw` returning NaN when FP32 norm is 0.0f.
  if (norm_sq == 0.0 || norm_sq_f == 0.0f || !std::isfinite(norm_sq)) {
    return false;
  }
  const double inv = 1.0 / std::sqrt(norm_sq);
  out->resize(in.size());
  for (size_t i = 0; i < in.size(); ++i) {
    (*out)[i] = static_cast<float>(static_cast<double>(in[i]) * inv);
  }
  return true;
}

double EuclidDist(std::span<const float> a, std::span<const float> b) noexcept {
  double sum = 0.0;
  for (size_t i = 0; i < a.size(); ++i) {
    const double d = static_cast<double>(a[i]) - static_cast<double>(b[i]);
    sum += d * d;
  }
  return std::sqrt(sum);
}

size_t PerCentroidBytes(uint16_t dim) noexcept {
  return (static_cast<size_t>(dim) * sizeof(uint32_t)) + sizeof(uint64_t) +
         sizeof(double) +
         (VectorCentroidStats::kHistogramBins * sizeof(uint64_t));
}

std::vector<std::vector<float>> LearnCentroids(
    uint16_t dim, const std::vector<std::vector<float>>& sample_vecs,
    size_t max_k_by_budget, std::mt19937_64* rng) {
  if (sample_vecs.empty() || max_k_by_budget == 0) {
    return {};
  }
  const size_t k = std::min({max_k_by_budget, sample_vecs.size(), size_t{64}});

  // K-means++ initialization on unit sphere.
  std::vector<std::vector<float>> centers;
  centers.reserve(k);
  centers.push_back(sample_vecs[0]);
  std::vector<double> min_d2(sample_vecs.size(),
                             std::numeric_limits<double>::max());
  for (size_t c = 1; c < k; ++c) {
    double sum_d2 = 0.0;
    for (size_t s = 0; s < sample_vecs.size(); ++s) {
      const double d = EuclidDist(sample_vecs[s], centers.back());
      min_d2[s] = std::min(min_d2[s], d * d);
      sum_d2 += min_d2[s];
    }
    if (sum_d2 <= 0.0) {
      break;
    }
    std::uniform_real_distribution<double> pick(0.0, sum_d2);
    const double target = pick(*rng);
    double acc = 0.0;
    size_t chosen = sample_vecs.size() - 1;
    for (size_t s = 0; s < sample_vecs.size(); ++s) {
      acc += min_d2[s];
      if (acc >= target) {
        chosen = s;
        break;
      }
    }
    centers.push_back(sample_vecs[chosen]);
  }

  // E-means / spherical Lloyd iterations (bounded iterations, re-seeding any
  // empty cluster with the farthest sample point).
  const size_t actual_k = centers.size();
  std::vector<size_t> assign(sample_vecs.size(), 0);
  std::vector<std::vector<double>> accum(actual_k,
                                         std::vector<double>(dim, 0.0));
  std::vector<size_t> counts(actual_k, 0);
  for (int iter = 0; iter < 10; ++iter) {
    for (size_t c = 0; c < actual_k; ++c) {
      std::fill(accum[c].begin(), accum[c].end(), 0.0);
      counts[c] = 0;
    }
    bool changed = false;
    size_t farthest_s = 0;
    double farthest_d = -1.0;
    for (size_t s = 0; s < sample_vecs.size(); ++s) {
      const auto& v = sample_vecs[s];
      size_t best_c = 0;
      double best_d = EuclidDist(v, centers[0]);
      for (size_t c = 1; c < actual_k; ++c) {
        const double d = EuclidDist(v, centers[c]);
        if (d < best_d) {
          best_d = d;
          best_c = c;
        }
      }
      if (best_d > farthest_d) {
        farthest_d = best_d;
        farthest_s = s;
      }
      if (assign[s] != best_c) {
        assign[s] = best_c;
        changed = true;
      }
      ++counts[best_c];
      for (uint16_t j = 0; j < dim; ++j) {
        accum[best_c][j] += static_cast<double>(v[j]);
      }
    }
    for (size_t c = 0; c < actual_k; ++c) {
      if (counts[c] == 0) {
        centers[c] = sample_vecs[farthest_s];
        continue;
      }
      std::vector<float> raw(dim);
      for (uint16_t j = 0; j < dim; ++j) {
        raw[j] =
            static_cast<float>(accum[c][j] / static_cast<double>(counts[c]));
      }
      std::vector<float> norm_c;
      if (NormalizeUnit(raw, &norm_c)) {
        centers[c] = std::move(norm_c);
      }
    }
    if (!changed) {
      break;
    }
  }
  return centers;
}

}  // namespace

size_t VectorColumnStatistics::SerializedBytes() const noexcept {
  return kHeaderBytes + (centroids.size() * PerCentroidBytes(dim));
}

StatusOr<VectorColumnStatistics>
VectorColumnStatistics::BuildCentroidsFromSample(
    uint16_t dim, const std::vector<std::string>& sample_payloads,
    size_t byte_budget, uint64_t seed) {
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid dimension for VectorColumnStatistics");
  }
  VectorColumnStatistics stats;
  stats.dim = dim;

  std::vector<std::vector<float>> sample_vecs;
  sample_vecs.reserve(sample_payloads.size());
  std::vector<float> tmp;
  for (const std::string& payload : sample_payloads) {
    uint16_t rdim = 0;
    RETURN_IF_FAIL(DecodeVectorPayload(payload, &rdim, &tmp));
    if (rdim != dim) {
      return StatusError(StatusCode::kInvalidArgument,
                         "vector dimension mismatch in statistics build");
    }
    std::vector<float> u;
    if (!NormalizeUnit(tmp, &u)) {
      continue;
    }
    sample_vecs.push_back(std::move(u));
  }

  if (sample_vecs.empty() || byte_budget <= kHeaderBytes) {
    return stats;
  }
  const size_t per_c = PerCentroidBytes(dim);
  const size_t max_k_by_budget = (byte_budget - kHeaderBytes) / per_c;
  if (max_k_by_budget == 0) {
    return stats;
  }
  stats.sample_count = sample_vecs.size();
  std::mt19937_64 rng(seed);
  std::vector<std::vector<float>> centers =
      LearnCentroids(dim, sample_vecs, max_k_by_budget, &rng);
  stats.centroids.resize(centers.size());
  for (size_t c = 0; c < centers.size(); ++c) {
    stats.centroids[c].center = std::move(centers[c]);
  }
  return stats;
}

Status VectorColumnStatistics::AccumulateRow(
    std::optional<std::string_view> payload) {
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid dimension for VectorColumnStatistics");
  }
  if (!payload.has_value()) {
    ++total_rows;
    ++null_count;
    return Status::kSuccess;
  }
  uint16_t rdim = 0;
  std::vector<float> tmp;
  RETURN_IF_FAIL(DecodeVectorPayload(*payload, &rdim, &tmp));
  if (rdim != dim) {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector dimension mismatch in statistics accumulate");
  }
  ++total_rows;
  std::vector<float> u;
  if (!NormalizeUnit(tmp, &u)) {
    ++zero_count;
    return Status::kSuccess;
  }
  if (centroids.empty()) {
    return Status::kSuccess;
  }
  size_t best_c = 0;
  double best_d = EuclidDist(u, centroids[0].center);
  for (size_t c = 1; c < centroids.size(); ++c) {
    const double d = EuclidDist(u, centroids[c].center);
    if (d < best_d) {
      best_d = d;
      best_c = c;
    }
  }
  auto& cs = centroids[best_c];
  ++cs.count;
  cs.max_euclid_dist = std::max(cs.max_euclid_dist, best_d);
  return Status::kSuccess;
}

Status VectorColumnStatistics::AccumulateHistogramRow(
    std::optional<std::string_view> payload) {
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid dimension for VectorColumnStatistics");
  }
  if (!payload.has_value() || centroids.empty()) {
    return Status::kSuccess;
  }
  uint16_t rdim = 0;
  std::vector<float> tmp;
  RETURN_IF_FAIL(DecodeVectorPayload(*payload, &rdim, &tmp));
  if (rdim != dim) {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector dimension mismatch in statistics accumulate");
  }
  std::vector<float> u;
  if (!NormalizeUnit(tmp, &u)) {
    return Status::kSuccess;
  }
  size_t best_c = 0;
  double best_d = EuclidDist(u, centroids[0].center);
  for (size_t c = 1; c < centroids.size(); ++c) {
    const double d = EuclidDist(u, centroids[c].center);
    if (d < best_d) {
      best_d = d;
      best_c = c;
    }
  }
  auto& cs = centroids[best_c];
  size_t bin = 0;
  if (cs.max_euclid_dist > 0.0) {
    const double frac = std::clamp(best_d / cs.max_euclid_dist, 0.0, 1.0);
    bin = std::min<size_t>(
        VectorCentroidStats::kHistogramBins - 1,
        static_cast<size_t>(frac * VectorCentroidStats::kHistogramBins));
  }
  ++cs.hist_bins[bin];
  return Status::kSuccess;
}

StatusOr<VectorColumnStatistics> VectorColumnStatistics::Build(
    uint16_t dim, const std::vector<std::optional<std::string_view>>& payloads,
    size_t byte_budget, uint64_t seed, size_t max_sample_rows) {
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid dimension for VectorColumnStatistics");
  }
  VectorColumnStatistics stats;
  stats.dim = dim;
  stats.total_rows = payloads.size();

  // Decode and normalize all non-null, non-zero vectors (keeping exact counts).
  std::vector<std::vector<float>> unit_vecs;
  std::vector<float> tmp;
  for (const auto& opt : payloads) {
    if (!opt.has_value()) {
      ++stats.null_count;
      continue;
    }
    uint16_t rdim = 0;
    RETURN_IF_FAIL(DecodeVectorPayload(*opt, &rdim, &tmp));
    if (rdim != dim) {
      return StatusError(StatusCode::kInvalidArgument,
                         "vector dimension mismatch in statistics build");
    }
    std::vector<float> u;
    if (!NormalizeUnit(tmp, &u)) {
      ++stats.zero_count;
      continue;
    }
    unit_vecs.push_back(std::move(u));
  }

  if (unit_vecs.empty() || byte_budget <= kHeaderBytes ||
      max_sample_rows == 0) {
    return stats;
  }
  const size_t per_c = PerCentroidBytes(dim);
  const size_t max_k_by_budget = (byte_budget - kHeaderBytes) / per_c;
  if (max_k_by_budget == 0) {
    return stats;
  }

  // Reservoir-style deterministic sample for centroid learning.
  std::mt19937_64 rng(seed);
  std::vector<std::vector<float>> sample_vecs;
  if (unit_vecs.size() > max_sample_rows) {
    std::vector<size_t> sample_idx(unit_vecs.size());
    for (size_t i = 0; i < unit_vecs.size(); ++i) {
      sample_idx[i] = i;
    }
    std::shuffle(sample_idx.begin(), sample_idx.end(), rng);
    sample_idx.resize(max_sample_rows);
    sample_vecs.reserve(sample_idx.size());
    for (const size_t idx : sample_idx) {
      sample_vecs.push_back(unit_vecs[idx]);
    }
  } else {
    sample_vecs = unit_vecs;
  }
  stats.sample_count = sample_vecs.size();

  std::vector<std::vector<float>> centers =
      LearnCentroids(dim, sample_vecs, max_k_by_budget, &rng);
  const size_t actual_k = centers.size();

  // Fix FP32 centroids, then assign ALL visible non-zero rows to compute exact
  // per-centroid counts, max Euclidean radii, and 8-bin distance histograms.
  stats.centroids.resize(actual_k);
  for (size_t c = 0; c < actual_k; ++c) {
    stats.centroids[c].center = std::move(centers[c]);
  }
  std::vector<std::pair<size_t, double>> full_assign;
  full_assign.reserve(unit_vecs.size());
  for (const auto& v : unit_vecs) {
    size_t best_c = 0;
    double best_d = EuclidDist(v, stats.centroids[0].center);
    for (size_t c = 1; c < actual_k; ++c) {
      const double d = EuclidDist(v, stats.centroids[c].center);
      if (d < best_d) {
        best_d = d;
        best_c = c;
      }
    }
    auto& cs = stats.centroids[best_c];
    ++cs.count;
    cs.max_euclid_dist = std::max(cs.max_euclid_dist, best_d);
    full_assign.emplace_back(best_c, best_d);
  }
  for (const auto& [c, d] : full_assign) {
    auto& cs = stats.centroids[c];
    size_t bin = 0;
    if (cs.max_euclid_dist > 0.0) {
      const double frac = std::clamp(d / cs.max_euclid_dist, 0.0, 1.0);
      bin = std::min<size_t>(
          VectorCentroidStats::kHistogramBins - 1,
          static_cast<size_t>(frac * VectorCentroidStats::kHistogramBins));
    }
    ++cs.hist_bins[bin];
  }
  return stats;
}

double VectorColumnStatistics::EstimateCosineRangeSelectivity(
    std::span<const float> query, double cosine_threshold) const {
  if (total_rows == 0 || query.size() != dim || std::isnan(cosine_threshold) ||
      cosine_threshold < 0.0) {
    return 0.0;
  }
  std::vector<float> q_unit;
  if (!NormalizeUnit(query, &q_unit)) {
    return 0.0;  // Zero query vector produces NaN cosine distance.
  }
  const uint64_t invalid_rows = null_count + zero_count;
  const uint64_t valid_rows =
      invalid_rows >= total_rows ? 0 : total_rows - invalid_rows;
  if (valid_rows == 0) {
    return 0.0;
  }
  if (cosine_threshold >= 2.0) {
    return static_cast<double>(valid_rows) / static_cast<double>(total_rows);
  }
  // On the unit sphere: ||u - v||_2 = sqrt(2 * cosine_distance(u, v)).
  const double query_radius = std::sqrt(2.0 * cosine_threshold);
  if (centroids.empty()) {
    // Uniform fallback when budget prevented storing centroids.
    return std::clamp(cosine_threshold / 2.0, 0.0, 1.0) *
           (static_cast<double>(valid_rows) / static_cast<double>(total_rows));
  }
  double estimated_matches = 0.0;
  for (const VectorCentroidStats& cs : centroids) {
    if (cs.count == 0) {
      continue;
    }
    const double d_qc = EuclidDist(q_unit, cs.center);
    if (d_qc + cs.max_euclid_dist <= query_radius) {
      // Entire cluster lies inside the query ball.
      estimated_matches += static_cast<double>(cs.count);
      continue;
    }
    if (d_qc - cs.max_euclid_dist > query_radius) {
      // Entire cluster lies outside the query ball.
      continue;
    }
    // Partial overlap: accumulate per-bin overlap fraction.
    const double bin_w =
        cs.max_euclid_dist /
        static_cast<double>(VectorCentroidStats::kHistogramBins);
    for (size_t b = 0; b < VectorCentroidStats::kHistogramBins; ++b) {
      if (cs.hist_bins[b] == 0) {
        continue;
      }
      const double r_lo = static_cast<double>(b) * bin_w;
      const double r_hi = static_cast<double>(b + 1) * bin_w;
      if (d_qc + r_hi <= query_radius) {
        estimated_matches += static_cast<double>(cs.hist_bins[b]);
      } else if (r_lo <= d_qc + query_radius && r_hi >= d_qc - query_radius) {
        // Fractional overlap estimate across the shell [r_lo, r_hi], using the
        // triangle inequality |d_qc - r| <= query_radius.
        const double overlap_lo = std::max(r_lo, d_qc - query_radius);
        const double overlap_hi = std::min(r_hi, d_qc + query_radius);
        const double inside =
            bin_w > 0.0
                ? std::clamp((overlap_hi - overlap_lo) / bin_w, 0.0, 1.0)
                : 0.0;
        estimated_matches += static_cast<double>(cs.hist_bins[b]) * inside;
      }
    }
  }
  return std::clamp(estimated_matches / static_cast<double>(total_rows), 0.0,
                    1.0);
}

Status VectorColumnStatistics::Serialize(std::string* out) const {
  out->clear();
  out->reserve(SerializedBytes());
  AppendPod(out, kFormatMagic);
  AppendPod(out, kFormatVersion);
  AppendPod(out, dim);
  AppendPod(out, total_rows);
  AppendPod(out, null_count);
  AppendPod(out, zero_count);
  AppendPod(out, sample_count);
  AppendPod(out, static_cast<uint32_t>(centroids.size()));
  for (const VectorCentroidStats& cs : centroids) {
    for (uint16_t j = 0; j < dim; ++j) {
      AppendPod(out, std::bit_cast<uint32_t>(cs.center[j]));
    }
    AppendPod(out, cs.count);
    AppendPod(out, cs.max_euclid_dist);
    for (const uint64_t b : cs.hist_bins) {
      AppendPod(out, b);
    }
  }
  return Status::kSuccess;
}

StatusOr<VectorColumnStatistics> VectorColumnStatistics::Deserialize(
    std::string_view data) {
  uint32_t magic = 0;
  uint32_t version = 0;
  uint32_t ncentroids = 0;
  VectorColumnStatistics s;
  if (!ReadPod(&data, &magic) || magic != kFormatMagic ||
      !ReadPod(&data, &version) || version != kFormatVersion ||
      !ReadPod(&data, &s.dim) || s.dim == 0 || s.dim > kMaxVectorDimension ||
      !ReadPod(&data, &s.total_rows) || !ReadPod(&data, &s.null_count) ||
      !ReadPod(&data, &s.zero_count) || !ReadPod(&data, &s.sample_count) ||
      !ReadPod(&data, &ncentroids)) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt VectorColumnStatistics header");
  }
  if (data.size() !=
      static_cast<size_t>(ncentroids) * PerCentroidBytes(s.dim)) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt VectorColumnStatistics payload length");
  }
  s.centroids.resize(ncentroids);
  for (uint32_t c = 0; c < ncentroids; ++c) {
    auto& cs = s.centroids[c];
    cs.center.resize(s.dim);
    for (uint16_t j = 0; j < s.dim; ++j) {
      uint32_t bits = 0;
      if (!ReadPod(&data, &bits)) {
        return StatusError(StatusCode::kCorrupt, "truncated centroid");
      }
      cs.center[j] = std::bit_cast<float>(bits);
      if (!std::isfinite(cs.center[j])) {
        return StatusError(StatusCode::kCorrupt, "non-finite centroid");
      }
    }
    if (!ReadPod(&data, &cs.count) || !ReadPod(&data, &cs.max_euclid_dist)) {
      return StatusError(StatusCode::kCorrupt, "truncated centroid stats");
    }
    for (uint64_t& b : cs.hist_bins) {
      if (!ReadPod(&data, &b)) {
        return StatusError(StatusCode::kCorrupt, "truncated histogram bin");
      }
    }
  }
  return s;
}

}  // namespace tinylamb
