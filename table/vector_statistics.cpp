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
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <random>

#include "type/vector.hpp"

namespace tinylamb {
namespace {

static_assert(sizeof(float) == sizeof(uint32_t));

Status Corrupt(const char* msg) {
  return StatusError(StatusCode::kCorrupt, msg);
}

template <typename... Ts>
void AppendPods(std::string* dst, Ts... vs) {
  (..., [&] {
    const auto bytes = std::bit_cast<std::array<char, sizeof(Ts)>>(vs);
    dst->append(bytes.data(), bytes.size());
  }());
}

void TakeBytes(std::string_view* src, void* dst, size_t n) noexcept {
  std::memcpy(dst, src->data(), n);
  src->remove_prefix(n);
}

template <typename... Ts>
bool ReadPods(std::string_view* src, Ts*... out) noexcept {
  if (src->size() < (sizeof(Ts) + ...)) {
    return false;
  }
  (TakeBytes(src, out, sizeof(Ts)), ...);
  return true;
}

bool NormalizeUnit(std::span<const float> in, std::vector<float>* out) {
  double norm_sq = 0.0;
  float norm_sq_f = 0.0F;
  for (const float x : in) {
    norm_sq += static_cast<double>(x) * static_cast<double>(x);
    norm_sq_f += x * x;
  }
  // Treat vectors whose FP32 squared norm underflows to 0.0f as zero vectors,
  // matching `VectorCosineDistanceRaw` returning NaN when FP32 norm is 0.0f.
  if (norm_sq == 0.0 || norm_sq_f == 0.0F || !std::isfinite(norm_sq)) {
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

std::pair<size_t, double> NearestCentroid(
    std::span<const float> u,
    const std::vector<VectorCentroidStats>& centroids) noexcept {
  size_t best_c = 0;
  double best_d = EuclidDist(u, centroids[0].center);
  for (size_t c = 1; c < centroids.size(); ++c) {
    if (const double d = EuclidDist(u, centroids[c].center); d < best_d) {
      best_d = d;
      best_c = c;
    }
  }
  return {best_c, best_d};
}

size_t MaxCentroidsForBudget(size_t budget, uint16_t dim) noexcept {
  return budget > VectorColumnStatistics::kHeaderBytes
             ? (budget - VectorColumnStatistics::kHeaderBytes) /
                   PerCentroidBytes(dim)
             : 0;
}

void PopulateCentroids(uint16_t dim,
                       const std::vector<std::vector<float>>& samples,
                       size_t max_k, std::mt19937_64* rng,
                       VectorColumnStatistics* stats) {
  if (samples.empty() || max_k == 0) {
    return;
  }
  stats->sample_count = samples.size();
  const size_t k = std::min({max_k, samples.size(), size_t{64}});
  auto& cs = stats->centroids;
  cs.reserve(k);
  cs.push_back({.center = samples[0]});
  // K-means++ initialization on unit sphere.
  std::vector<double> min_d2(samples.size(),
                             std::numeric_limits<double>::max());
  for (size_t c = 1; c < k; ++c) {
    double sum_d2 = 0.0;
    for (size_t s = 0; s < samples.size(); ++s) {
      const double d = EuclidDist(samples[s], cs.back().center);
      min_d2[s] = std::min(min_d2[s], d * d);
      sum_d2 += min_d2[s];
    }
    if (sum_d2 <= 0.0) {
      break;
    }
    const double target =
        std::uniform_real_distribution<double>(0.0, sum_d2)(*rng);
    double acc = 0.0;
    size_t chosen = samples.size() - 1;
    for (size_t s = 0; s < samples.size(); ++s) {
      acc += min_d2[s];
      if (acc >= target) {
        chosen = s;
        break;
      }
    }
    cs.push_back({.center = samples[chosen]});
  }
  // Bounded spherical Lloyd iterations; re-seed empty clusters with farthest.
  const size_t ak = cs.size();
  std::vector<size_t> assign(samples.size(), 0), counts(ak, 0);
  std::vector<std::vector<double>> accum(ak, std::vector<double>(dim, 0.0));
  std::vector<float> raw(dim);
  for (int iter = 0; iter < 10; ++iter) {
    for (size_t c = 0; c < ak; ++c) {
      std::fill(accum[c].begin(), accum[c].end(), 0.0);
      counts[c] = 0;
    }
    bool changed = false;
    size_t farthest_s = 0;
    double farthest_d = -1.0;
    for (size_t s = 0; s < samples.size(); ++s) {
      const auto [best_c, best_d] = NearestCentroid(samples[s], cs);
      if (best_d > farthest_d) {
        farthest_d = best_d;
        farthest_s = s;
      }
      changed = changed || (assign[s] != best_c);
      assign[s] = best_c;
      ++counts[best_c];
      for (uint16_t j = 0; j < dim; ++j) {
        accum[best_c][j] += static_cast<double>(samples[s][j]);
      }
    }
    for (size_t c = 0; c < ak; ++c) {
      if (counts[c] == 0) {
        cs[c].center = samples[farthest_s];
        continue;
      }
      const auto denom = static_cast<double>(counts[c]);
      for (uint16_t j = 0; j < dim; ++j) {
        raw[j] = static_cast<float>(accum[c][j] / denom);
      }
      (void)NormalizeUnit(raw, &cs[c].center);
    }
    if (!changed) {
      break;
    }
  }
}

Status ValidateVectorDim(uint16_t dim) {
  return (dim == 0 || dim > kMaxVectorDimension)
             ? StatusError(StatusCode::kInvalidArgument,
                           "invalid dimension for VectorColumnStatistics")
             : Status::kSuccess;
}

// Decodes `payload`, enforces `dim`, and normalizes into `unit`. Returns true
// for non-zero unit vectors, false for zero vectors.
StatusOr<bool> DecodeAndNormalize(uint16_t dim, std::string_view payload,
                                  std::vector<float>* tmp,
                                  std::vector<float>* unit,
                                  const char* mismatch_msg) {
  uint16_t rdim = 0;
  RETURN_IF_FAIL(DecodeVectorPayload(payload, &rdim, tmp));
  if (rdim != dim) {
    return StatusError(StatusCode::kInvalidArgument, mismatch_msg);
  }
  return NormalizeUnit(*tmp, unit);
}

constexpr const char* kBuildDimErr =
    "vector dimension mismatch in statistics build";
constexpr const char* kAccumDimErr =
    "vector dimension mismatch in statistics accumulate";

}  // namespace

size_t VectorColumnStatistics::SerializedBytes() const noexcept {
  return kHeaderBytes + (centroids.size() * PerCentroidBytes(dim));
}

StatusOr<VectorColumnStatistics>
VectorColumnStatistics::BuildCentroidsFromSample(
    uint16_t dim, const std::vector<std::string>& sample_payloads,
    size_t byte_budget, uint64_t seed) {
  RETURN_IF_FAIL(ValidateVectorDim(dim));
  VectorColumnStatistics stats;
  stats.dim = dim;

  std::vector<std::vector<float>> samples;
  samples.reserve(sample_payloads.size());
  std::vector<float> tmp;
  for (const std::string& payload : sample_payloads) {
    std::vector<float> u;
    ASSIGN_OR_RETURN(bool, nz,
                     DecodeAndNormalize(dim, payload, &tmp, &u, kBuildDimErr));
    if (nz) {
      samples.push_back(std::move(u));
    }
  }
  std::mt19937_64 rng(seed);
  PopulateCentroids(dim, samples, MaxCentroidsForBudget(byte_budget, dim), &rng,
                    &stats);
  return stats;
}

Status VectorColumnStatistics::AccumulateRow(
    std::optional<std::string_view> payload) {
  RETURN_IF_FAIL(ValidateVectorDim(dim));
  if (!payload.has_value()) {
    ++total_rows;
    ++null_count;
    return Status::kSuccess;
  }
  std::vector<float> tmp, u;
  ASSIGN_OR_RETURN(bool, nz,
                   DecodeAndNormalize(dim, *payload, &tmp, &u, kAccumDimErr));
  ++total_rows;
  if (!nz) {
    ++zero_count;
  } else if (!centroids.empty()) {
    const auto [best_c, best_d] = NearestCentroid(u, centroids);
    ++centroids[best_c].count;
    centroids[best_c].max_euclid_dist =
        std::max(centroids[best_c].max_euclid_dist, best_d);
  }
  return Status::kSuccess;
}

Status VectorColumnStatistics::AccumulateHistogramRow(
    std::optional<std::string_view> payload) {
  RETURN_IF_FAIL(ValidateVectorDim(dim));
  if (!payload.has_value() || centroids.empty()) {
    return Status::kSuccess;
  }
  std::vector<float> tmp, u;
  ASSIGN_OR_RETURN(bool, nz,
                   DecodeAndNormalize(dim, *payload, &tmp, &u, kAccumDimErr));
  if (!nz) {
    return Status::kSuccess;
  }
  const auto [best_c, best_d] = NearestCentroid(u, centroids);
  auto& cs = centroids[best_c];
  constexpr size_t kBins = VectorCentroidStats::kHistogramBins;
  const size_t bin =
      cs.max_euclid_dist > 0.0
          ? std::min<size_t>(
                kBins - 1,
                static_cast<size_t>(
                    std::clamp(best_d / cs.max_euclid_dist, 0.0, 1.0) * kBins))
          : 0;
  ++cs.hist_bins[bin];
  return Status::kSuccess;
}

StatusOr<VectorColumnStatistics> VectorColumnStatistics::Build(
    uint16_t dim, const std::vector<std::optional<std::string_view>>& payloads,
    size_t byte_budget, uint64_t seed, size_t max_sample_rows) {
  RETURN_IF_FAIL(ValidateVectorDim(dim));
  VectorColumnStatistics stats;
  stats.dim = dim;
  const size_t max_k = MaxCentroidsForBudget(byte_budget, dim);
  if (max_k > 0 && max_sample_rows > 0 && !payloads.empty()) {
    std::mt19937_64 rng(seed);
    std::vector<std::vector<float>> samples;
    samples.reserve(std::min(payloads.size(), max_sample_rows));
    std::vector<float> tmp;
    uint64_t seen = 0;
    for (const auto& opt : payloads) {
      if (!opt.has_value()) {
        continue;
      }
      std::vector<float> u;
      ASSIGN_OR_RETURN(bool, nz,
                       DecodeAndNormalize(dim, *opt, &tmp, &u, kBuildDimErr));
      if (!nz) {
        continue;
      }
      if (samples.size() < max_sample_rows) {
        samples.push_back(std::move(u));
      } else if (const uint64_t j =
                     std::uniform_int_distribution<uint64_t>(0, seen)(rng);
                 j < max_sample_rows) {
        samples[static_cast<size_t>(j)] = std::move(u);
      }
      ++seen;
    }
    PopulateCentroids(dim, samples, max_k, &rng, &stats);
  }

  for (const auto& opt : payloads) {
    RETURN_IF_FAIL(stats.AccumulateRow(opt));
  }
  if (!stats.centroids.empty()) {
    for (const auto& opt : payloads) {
      RETURN_IF_FAIL(stats.AccumulateHistogramRow(opt));
    }
  }
  return stats;
}

double VectorColumnStatistics::EstimateCosineRangeSelectivity(
    std::span<const float> query, double cosine_threshold) const {
  if (total_rows == 0 || query.size() != dim || std::isnan(cosine_threshold) ||
      cosine_threshold < 0.0 || null_count >= total_rows ||
      zero_count >= total_rows - null_count) {
    return 0.0;
  }
  std::vector<float> q_unit;
  if (!NormalizeUnit(query, &q_unit)) {
    return 0.0;
  }
  const auto total_d = static_cast<double>(total_rows);
  const double valid_frac =
      static_cast<double>(total_rows - null_count - zero_count) / total_d;
  if (cosine_threshold >= 2.0 || centroids.empty()) {
    return std::clamp(cosine_threshold / 2.0, 0.0, 1.0) * valid_frac;
  }
  // On the unit sphere: ||u - v||_2 = sqrt(2 * cosine_distance(u, v)).
  const double qr = std::sqrt(2.0 * cosine_threshold);
  constexpr size_t kBins = VectorCentroidStats::kHistogramBins;
  double est = 0.0;
  for (const VectorCentroidStats& cs : centroids) {
    if (cs.count == 0 || !std::isfinite(cs.max_euclid_dist) ||
        cs.max_euclid_dist < 0.0) {
      continue;
    }
    const double d_qc = EuclidDist(q_unit, cs.center);
    if (d_qc + cs.max_euclid_dist <= qr) {
      est += static_cast<double>(cs.count);
      continue;
    }
    if (d_qc - cs.max_euclid_dist > qr) {
      continue;
    }
    const double bw = cs.max_euclid_dist / static_cast<double>(kBins);
    for (size_t b = 0; b < kBins; ++b) {
      if (cs.hist_bins[b] == 0) {
        continue;
      }
      const double lo = static_cast<double>(b) * bw;
      const double hi = static_cast<double>(b + 1) * bw;
      if (d_qc + hi <= qr) {
        est += static_cast<double>(cs.hist_bins[b]);
      } else if (bw > 0.0 && lo <= d_qc + qr && hi >= d_qc - qr) {
        const double ov = std::min(hi, d_qc + qr) - std::max(lo, d_qc - qr);
        est += static_cast<double>(cs.hist_bins[b]) *
               std::clamp(ov / bw, 0.0, 1.0);
      }
    }
  }
  return std::clamp(est / total_d, 0.0, 1.0);
}

Status VectorColumnStatistics::Serialize(std::string* out) const {
  out->clear();
  out->reserve(SerializedBytes());
  AppendPods(out, kFormatMagic, kFormatVersion, dim, total_rows, null_count,
             zero_count, sample_count, static_cast<uint32_t>(centroids.size()));
  const size_t center_bytes = static_cast<size_t>(dim) * sizeof(float);
  for (const VectorCentroidStats& cs : centroids) {
    out->append(reinterpret_cast<const char*>(cs.center.data()), center_bytes);
    AppendPods(out, cs.count, cs.max_euclid_dist);
    out->append(reinterpret_cast<const char*>(cs.hist_bins.data()),
                sizeof(cs.hist_bins));
  }
  return Status::kSuccess;
}

StatusOr<VectorColumnStatistics> VectorColumnStatistics::Deserialize(
    std::string_view data) {
  uint32_t magic = 0, version = 0, ncentroids = 0;
  VectorColumnStatistics s;
  if (!ReadPods(&data, &magic, &version, &s.dim, &s.total_rows, &s.null_count,
                &s.zero_count, &s.sample_count, &ncentroids) ||
      magic != kFormatMagic || version != kFormatVersion || s.dim == 0 ||
      s.dim > kMaxVectorDimension) {
    return Corrupt("corrupt VectorColumnStatistics header");
  }
  if (s.null_count > s.total_rows ||
      s.zero_count > s.total_rows - s.null_count) {
    return Corrupt("inconsistent row counts in VectorColumnStatistics");
  }
  const uint64_t valid_rows = s.total_rows - s.null_count - s.zero_count;
  if (static_cast<uint64_t>(data.size()) !=
      static_cast<uint64_t>(ncentroids) * PerCentroidBytes(s.dim)) {
    return Corrupt("corrupt VectorColumnStatistics payload length");
  }
  s.centroids.resize(ncentroids);
  const size_t center_bytes = static_cast<size_t>(s.dim) * sizeof(float);
  uint64_t total_centroid_rows = 0;
  for (auto& cs : s.centroids) {
    cs.center.resize(s.dim);
    TakeBytes(&data, cs.center.data(), center_bytes);
    if (!std::ranges::all_of(cs.center,
                             [](float x) { return std::isfinite(x); })) {
      return Corrupt("non-finite centroid");
    }
    TakeBytes(&data, &cs.count, sizeof(cs.count));
    TakeBytes(&data, &cs.max_euclid_dist, sizeof(cs.max_euclid_dist));
    if (!std::isfinite(cs.max_euclid_dist) || cs.max_euclid_dist < 0.0) {
      return Corrupt("invalid centroid radius");
    }
    if (cs.count > valid_rows - total_centroid_rows) {
      return Corrupt("centroid row counts exceed valid rows");
    }
    total_centroid_rows += cs.count;
    TakeBytes(&data, cs.hist_bins.data(), sizeof(cs.hist_bins));
    uint64_t hist_sum = 0;
    for (const uint64_t b : cs.hist_bins) {
      if (b > cs.count - hist_sum) {
        return Corrupt("histogram bin counts exceed centroid count");
      }
      hist_sum += b;
    }
    if (hist_sum != cs.count) {
      return Corrupt("histogram bin sum does not match centroid count");
    }
  }
  if (ncentroids > 0 && total_centroid_rows != valid_rows) {
    return Corrupt("centroid row count sum does not match valid rows");
  }
  return s;
}

}  // namespace tinylamb
