/**
 * Copyright 2023 KUMAZAKI Hiroki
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

#include "table/table_statistics.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/platform/random.hpp"
#include "common/sublime_sketch.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/unary_expression.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

// TLSTATS + v5. v5 appends LpBound degree_l2_norm_ and degree_linf_norm_ per
// column; v4 appends per-column optional VectorColumnStatistics; v3
// appends the table's row-layout generation (the clustering proof stamp); v2
// payloads are still readable and simply carry no proof, vector stats, or
// LpBound degree norms.
// The trailing 0x02 byte is a historical marker; the authoritative version
// is kStatisticsVersion (currently 5), carried as an explicit field.
constexpr uint64_t kStatisticsMagic = 0x544C535441545302ULL;
constexpr uint64_t kTlcsStatsNormsMagic = 0x544C4E4F524D5331ULL;
constexpr uint64_t kStatisticsVersion = 5;
constexpr uint64_t kStatisticsVersionV4 = 4;
constexpr uint64_t kStatisticsVersionV3 = 3;
constexpr uint64_t kStatisticsVersionWithoutProof = 2;
constexpr size_t kMaxSublimeSketchBytes = size_t{36} * 1024;
// Shared by encoder and decoder so a record we write can always be read back.
constexpr uint64_t kMaxStatisticsColumns = 4096;
constexpr size_t kStoredStringPrefixLength = 32;
// Reservoir size per column: a multiple of the histogram bucket count so
// every bucket rests on >=256 sampled values.  Populations up to this size
// are still collected exactly.
constexpr size_t kStatSampleSize = kHistogramBucketCount * 256;

size_t Utf8SafePrefixLength(std::string_view s, size_t max_bytes) noexcept {
  if (s.size() <= max_bytes) {
    return s.size();
  }
  size_t len = max_bytes;
  if ((static_cast<unsigned char>(s[len]) & 0xC0U) != 0x80U) {
    return len;
  }
  // Walk back at most 3 bytes to the lead byte of the split UTF-8 codepoint.
  size_t back = 0;
  while (len > 0 && back < 3 &&
         (static_cast<unsigned char>(s[len - 1]) & 0xC0U) == 0x80U) {
    --len;
    ++back;
  }
  if (len > 0) {
    const auto lead = static_cast<unsigned char>(s[len - 1]);
    if ((lead & 0xC0U) == 0xC0U) {
      return len - 1;
    }
  }
  return max_bytes;
}

uint64_t HashBytes64(std::string_view s) noexcept {
  constexpr uint64_t kMul = 0xc6a4a7935bd1e995ULL;
  uint64_t h = 0x9e3779b97f4a7c15ULL ^ (s.size() * kMul);
  const char* p = s.data();
  size_t n = s.size();
  while (n >= 8) {
    uint64_t w = 0;
    std::memcpy(&w, p, sizeof(w));
    w *= kMul;
    w ^= w >> 47;
    w *= kMul;
    h ^= w;
    h *= kMul;
    p += 8;
    n -= 8;
  }
  if (n > 0) {
    uint64_t tail = 0;
    std::memcpy(&tail, p, n);
    h ^= tail;
    h *= kMul;
  }
  return SplitMix64Finalizer(h);
}

uint64_t HashFullValue(const Value& value) {
  if (value.type == ValueType::kVarChar) {
    if (!value.IsInterval() && !value.IsJson() &&
        CollationOf(value) == Collation::kCaseInsensitive) {
      return SplitMix64Finalizer(static_cast<uint64_t>(
          HashFoldedForCollation(value.value.varchar_value)));
    }
    if (!value.IsInterval()) {
      return HashBytes64(value.value.varchar_value);
    }
  } else if (value.type == ValueType::kBytes) {
    const uint64_t h = HashBytes64(value.value.varchar_value);
    return value.IsVector() ? SplitMix64Finalizer(h ^ 0x564543544f525631ULL)
                            : h;
  }
  return SplitMix64Finalizer(std::hash<Value>{}(value));
}

// Sparse-to-dense HyperLogLog (p=12, 4096 registers = 4 KiB dense, ~1.6% RSE).
// Tracks exact hashes up to kSparseLimit so low-cardinality columns pay minimal
// memory and report exact NDV even when strings exceed the 32B stored prefix.
class HllSketch {
 public:
  static constexpr unsigned kPrecision = 12;
  static constexpr size_t kNumRegisters = size_t{1} << kPrecision;
  static constexpr size_t kSparseLimit = 256;

  void AddHash(uint64_t hash) {
    if (!dense_) {
      const auto it = std::lower_bound(sparse_.begin(), sparse_.end(), hash);
      if (it != sparse_.end() && *it == hash) {
        return;
      }
      if (sparse_.size() < kSparseLimit) {
        sparse_.insert(it, hash);
        return;
      }
      PromoteToDense();
    }
    AddDense(hash);
  }

  void Merge(const HllSketch& other) {
    if (!other.dense_) {
      for (uint64_t h : other.sparse_) {
        AddHash(h);
      }
      return;
    }
    if (!dense_) {
      PromoteToDense();
    }
    for (size_t i = 0; i < kNumRegisters; ++i) {
      (*dense_)[i] = std::max((*dense_)[i], (*other.dense_)[i]);
    }
  }

  [[nodiscard]] size_t Estimate() const {
    if (!dense_) {
      return sparse_.size();
    }
    static constexpr double kAlphaM =
        0.7213 / (1.0 + (1.079 / static_cast<double>(kNumRegisters)));
    static constexpr double kM = static_cast<double>(kNumRegisters);
    double sum = 0.0;
    size_t zeros = 0;
    for (uint8_t reg : *dense_) {
      if (reg == 0) {
        ++zeros;
        sum += 1.0;
      } else {
        sum += std::ldexp(1.0, -static_cast<int>(reg));
      }
    }
    const double raw = (kAlphaM * kM * kM) / sum;
    double estimate = raw;
    if (raw <= 2.5 * kM && zeros > 0) {
      estimate = kM * std::log(kM / static_cast<double>(zeros));
    }
    if (!std::isfinite(estimate) || estimate <= 0.0) {
      return 0;
    }
    if (estimate >=
        static_cast<double>(std::numeric_limits<long long>::max())) {
      return std::numeric_limits<size_t>::max();
    }
    return static_cast<size_t>(std::llround(estimate));
  }

 private:
  void PromoteToDense() {
    dense_ = std::make_unique<std::array<uint8_t, kNumRegisters>>();
    dense_->fill(0);
    for (uint64_t h : sparse_) {
      AddDense(h);
    }
    std::vector<uint64_t>().swap(sparse_);
  }

  void AddDense(uint64_t hash) noexcept {
    const auto idx = static_cast<size_t>(hash >> (64U - kPrecision));
    const uint64_t suffix =
        (hash << kPrecision) | (uint64_t{1} << (kPrecision - 1));
    const auto rho = static_cast<uint8_t>(std::countl_zero(suffix) + 1);
    if (rho > (*dense_)[idx]) {
      (*dense_)[idx] = rho;
    }
  }

  std::vector<uint64_t> sparse_;
  std::unique_ptr<std::array<uint8_t, kNumRegisters>> dense_;
};

template <typename T>
void MergeUniformReservoir(std::vector<T>* dst, size_t n1, std::vector<T>* src,
                           size_t n2, size_t cap, std::mt19937_64* rng) {
  if (n2 == 0) {
    return;
  }
  if (n1 == 0) {
    *dst = std::move(*src);
    return;
  }
  if (n1 + n2 <= cap) {
    const size_t merged_size = dst->size() + src->size();
    dst->reserve(merged_size);
    for (auto& item : *src) {
      dst->push_back(std::move(item));
    }
    return;
  }
  // Exact without-replacement hypergeometric split (k1, k2) with k1 + k2 = cap
  // preserves a uniform cap-element sample across merged worker shards.
  size_t r1 = n1;
  size_t r2 = n2;
  size_t k1 = 0;
  size_t k2 = 0;
  for (size_t d = 0; d < cap; ++d) {
    const uint64_t pick = platform::UniformInt<uint64_t>(*rng, 0, r1 + r2 - 1);
    if (pick < r1) {
      ++k1;
      --r1;
    } else {
      ++k2;
      --r2;
    }
  }
  k1 = std::min(k1, dst->size());
  k2 = std::min(k2, src->size());
  for (size_t i = 0; i < k1; ++i) {
    const auto j = static_cast<size_t>(
        platform::UniformInt<uint64_t>(*rng, i, dst->size() - 1));
    if (j != i) {
      std::swap((*dst)[i], (*dst)[j]);
    }
  }
  dst->resize(k1);
  dst->reserve(k1 + k2);
  for (size_t i = 0; i < k2; ++i) {
    const auto j = static_cast<size_t>(
        platform::UniformInt<uint64_t>(*rng, i, src->size() - 1));
    if (j != i) {
      std::swap((*src)[i], (*src)[j]);
    }
    dst->push_back(std::move((*src)[i]));
  }
}

Value CompactValue(const Value& value) {
  if (value.type == ValueType::kVarChar) {
    if (value.value.varchar_value.size() <= kStoredStringPrefixLength) {
      return value;
    }
    const size_t safe_len = Utf8SafePrefixLength(value.value.varchar_value,
                                                 kStoredStringPrefixLength);
    // Carry the collation/unsigned/INTERVAL tag across truncation: dropping
    // it made stored boundaries and MCVs bare VARCHARs, so comparisons with
    // tagged query values fell into the tag-mismatch arms of Value equality
    // instead of the ordinary prefix comparison the compaction implies.
    return Value(std::string(value.value.varchar_value.substr(0, safe_len)))
        .WithCollation(value.Collation());
  }
  if (value.type == ValueType::kBytes) {
    if (value.value.varchar_value.size() <= kStoredStringPrefixLength) {
      return value;
    }
    return Value::Bytes(
               value.value.varchar_value.substr(0, kStoredStringPrefixLength))
        .WithCollation(value.Collation());
  }
  return value;
}

void CompactFrequencies(std::vector<ValueFrequency>* frequencies) {
  for (ValueFrequency& frequency : *frequencies) {
    frequency.value = CompactValue(frequency.value);
  }
}

struct CollectedColumn {
  size_t non_null_count{0};
  size_t null_count{0};
  size_t distinct_count{0};
  std::vector<HistogramBucket> histogram;
  std::vector<ValueFrequency> lowest;
  std::vector<ValueFrequency> highest;
  std::vector<ValueFrequency> most_common;
  // Fraction of adjacent non-NULL pairs in scan (physical) order that are
  // non-decreasing. 1.0 for sorted input, ~0.5 for random input.
  double correlation{1.0};
  double degree_l2_norm{0.0};
  double degree_linf_norm{0.0};
};

bool SameValue(const Value& left, const Value& right) {
  return left.type == right.type && left == right;
}

size_t ScaleCount(size_t count, double multiplier) {
  if (count == 0 || multiplier <= 0) {
    return 0;
  }
  const long double scaled = static_cast<long double>(count) * multiplier;
  // llround() returns long long: feeding it a value above LLONG_MAX (which a
  // 64-bit size_t permits) is undefined behaviour.  Clamp to the same
  // saturating result before rounding, while still honouring a narrower
  // size_t limit on platforms where one exists.
  if (scaled >= static_cast<long double>(std::numeric_limits<size_t>::max()) ||
      scaled >=
          static_cast<long double>(std::numeric_limits<long long>::max())) {
    return std::numeric_limits<size_t>::max();
  }
  return static_cast<size_t>(std::llround(scaled));
}

class ColumnCollector {
 public:
  explicit ColumnCollector(ValueType type, uint64_t seed_salt = 0,
                           uint8_t collation = 0)
      : type_(type),
        collation_(type == ValueType::kVarChar
                       ? static_cast<uint8_t>(CollationOf(collation))
                       : uint8_t{0}),
        sketch_disabled_(
            platform::EnvTruthy("TINYLAMB_DISABLE_SUBLIME_SKETCH")),
        rng_(kStatisticsMagic ^ 0x9E3779B97F4A7C15ULL ^ seed_salt) {}

  void AddNull() { ++null_count_; }

  void Add(const Value& value) {
    if (value.IsNull()) {
      ++null_count_;
      return;
    }
    CHECK_MSG(value.type == type_, "column statistics type mismatch");
    ++non_null_count_;
    // Hash full untruncated values into HLL so long strings sharing a 32-byte
    // prefix still produce accurate NDV estimates.
    if (IsCaseInsensitiveVarChar() && !value.IsInterval() && !value.IsJson()) {
      hll_.AddHash(SplitMix64Finalizer(static_cast<uint64_t>(
          HashFoldedForCollation(value.value.varchar_value))));
    } else {
      hll_.AddHash(HashFullValue(value));
    }
    // Track physical order on the full untruncated Value: truncating VARCHARs
    // to kStoredStringPrefixLength before TrackOrder would compare long
    // strings sharing a 32-byte prefix as equal (<= 0), falsely certifying
    // Correlation() == 1.0 so FullScanPlan elides ORDER BY.
    TrackOrder(value);
    // Only oversized VARCHAR/BYTES cells need the truncating copy for boundary
    // and reservoir tracking; everything else is tracked by reference.
    Value compacted;
    const bool oversized =
        (value.type == ValueType::kVarChar ||
         value.type == ValueType::kBytes) &&
        value.value.varchar_value.size() > kStoredStringPrefixLength;
    if (oversized) {
      any_truncated_ = true;
      compacted = CompactValue(value);
    }
    const Value& tracked = oversized ? compacted : value;
    TrackLowest(tracked);
    TrackHighest(tracked);
    Sample(tracked);
  }

  void AddVarChar(std::string_view val) {
    if (type_ != ValueType::kVarChar && type_ != ValueType::kBytes) {
      LOG(FATAL) << "column statistics type mismatch";
    }
    ++non_null_count_;
    if (IsCaseInsensitiveVarChar()) {
      hll_.AddHash(SplitMix64Finalizer(
          static_cast<uint64_t>(HashFoldedForCollation(val))));
    } else {
      hll_.AddHash(HashBytes64(val));
    }
    TrackOrderVarChar(val);
    std::string_view prefix = val;
    if (val.size() > kStoredStringPrefixLength) {
      any_truncated_ = true;
      const size_t safe_len =
          type_ == ValueType::kVarChar
              ? Utf8SafePrefixLength(val, kStoredStringPrefixLength)
              : kStoredStringPrefixLength;
      prefix = val.substr(0, safe_len);
    }
    Value tracked;
    if (type_ == ValueType::kBytes) {
      tracked = Value::Bytes(std::string(prefix));
    } else {
      tracked.CopyFromStringView(prefix);
      if (collation_ != 0) {
        tracked.SetCollation(collation_);
      }
    }
    TrackLowest(tracked);
    TrackHighest(tracked);
    Sample(tracked);
  }

  // Merge `other` (strictly following `*this` in scan/physical order).
  void MergeOrdered(ColumnCollector&& other) {
    null_count_ += other.null_count_;
    if (other.non_null_count_ == 0) {
      return;
    }
    if (non_null_count_ == 0) {
      non_null_count_ = other.non_null_count_;
      any_truncated_ = other.any_truncated_;
      hll_ = std::move(other.hll_);
      sample_ = std::move(other.sample_);
      sketch_ = std::move(other.sketch_);
      extra_sketches_ = std::move(other.extra_sketches_);
      sketch_disabled_ = other.sketch_disabled_;
      lowest_ = std::move(other.lowest_);
      highest_ = std::move(other.highest_);
      first_ = std::move(other.first_);
      has_first_ = other.has_first_;
      prev_ = std::move(other.prev_);
      has_prev_ = other.has_prev_;
      ordered_pairs_ = other.ordered_pairs_;
      total_pairs_ = other.total_pairs_;
      return;
    }
    const size_t n1 = non_null_count_;
    const size_t n2 = other.non_null_count_;
    non_null_count_ = n1 + n2;
    any_truncated_ = any_truncated_ || other.any_truncated_;
    hll_.Merge(other.hll_);

    // Stitch physical-order adjacency exactly across the worker slice boundary.
    if (other.has_first_) {
      ++total_pairs_;
      if (CompareForOrderBy(prev_, other.first_) <= 0) {
        ++ordered_pairs_;
      }
      ordered_pairs_ += other.ordered_pairs_;
      total_pairs_ += other.total_pairs_;
      prev_ = std::move(other.prev_);
    }

    for (const ValueFrequency& vf : other.lowest_) {
      MergeLowestEntry(vf);
    }
    for (const ValueFrequency& vf : other.highest_) {
      MergeHighestEntry(vf);
    }

    if (type_ == ValueType::kInt64) {
      if (sketch_disabled_ || other.sketch_disabled_) {
        sketch_disabled_ = true;
        sketch_.reset();
        extra_sketches_.clear();
      } else if (non_null_count_ > kStatSampleSize) {
        if (!sketch_) {
          sketch_.emplace();
          for (const Value& v : sample_) {
            if (sketch_->MemoryBytes() >= kMaxSublimeSketchBytes) {
              sketch_disabled_ = true;
              sketch_.reset();
              extra_sketches_.clear();
              break;
            }
            sketch_->Update(static_cast<uint64_t>(v.value.int_value));
          }
        }
        if (!sketch_disabled_) {
          if (other.sketch_) {
            extra_sketches_.push_back(std::move(*other.sketch_));
            for (auto& s : other.extra_sketches_) {
              extra_sketches_.push_back(std::move(s));
            }
          } else if (sketch_) {
            for (const Value& v : other.sample_) {
              if (sketch_->MemoryBytes() >= kMaxSublimeSketchBytes) {
                sketch_disabled_ = true;
                sketch_.reset();
                extra_sketches_.clear();
                break;
              }
              sketch_->Update(static_cast<uint64_t>(v.value.int_value));
            }
          }
          if (!sketch_disabled_ && sketch_ &&
              sketch_->MemoryBytes() > kMaxSublimeSketchBytes) {
            sketch_disabled_ = true;
            sketch_.reset();
            extra_sketches_.clear();
          }
        }
      }
    }

    MergeUniformReservoir(&sample_, n1, &other.sample_, n2, kStatSampleSize,
                          &rng_);
  }

  [[nodiscard]] CollectedColumn Finish() const {
    CollectedColumn result;
    result.null_count = null_count_;
    result.non_null_count = non_null_count_;
    if (total_pairs_ > 0) {
      result.correlation = std::clamp(static_cast<double>(ordered_pairs_) /
                                          static_cast<double>(total_pairs_),
                                      0.0, 1.0);
    }

    // Aggregate the reservoir into sorted per-value runs.  When every value
    // fit into the sample the runs are the exact frequency table; otherwise
    // they are a uniform sample whose counts scale up to the population.
    std::vector<Value> sorted(sample_);
    std::ranges::sort(sorted, [this](const Value& left, const Value& right) {
      return CompareValue(left, right) < 0;
    });
    std::vector<ValueFrequency> values;
    values.reserve(sorted.size());
    for (const Value& value : sorted) {
      if (!values.empty() && ValuesEqual(values.back().value, value)) {
        ++values.back().count;
      } else {
        values.push_back(ValueFrequency{.value = value, .count = 1});
      }
    }

    result.distinct_count = values.size();
    std::vector<size_t> raw_counts;
    raw_counts.reserve(values.size());
    for (const ValueFrequency& vf : values) {
      raw_counts.push_back(vf.count);
    }
    double scale = 1.0;
    if (non_null_count_ > kStatSampleSize) {
      scale = static_cast<double>(non_null_count_) /
              static_cast<double>(sorted.size());
      for (ValueFrequency& frequency : values) {
        frequency.count = ScaleCount(frequency.count, scale);
      }
    }
    if (non_null_count_ > kStatSampleSize || any_truncated_) {
      const size_t floor_distinct = std::min(values.size(), non_null_count_);
      result.distinct_count =
          std::clamp(hll_.Estimate(), floor_distinct, non_null_count_);
    }

    // The trackers keep the true kBoundaryValueCount smallest/largest
    // distinct values with their exact occurrence counts, regardless of the
    // population size.
    result.lowest.assign(lowest_.begin(), lowest_.end());
    result.highest.assign(highest_.rbegin(), highest_.rend());

    // Refine only well-supported frequent values. The sketch's collision
    // floor would otherwise turn singletons into spurious heavy hitters.
    // Keep the original sample weights for the equi-depth histogram.
    result.most_common = values;
    std::vector<bool> refined(result.most_common.size(), false);
    if (!sketch_disabled_ &&
        (sketch_.has_value() || !extra_sketches_.empty())) {
      for (size_t i = 0; i < result.most_common.size(); ++i) {
        auto& vf = result.most_common[i];
        if (vf.count < non_null_count_ / 256 || raw_counts[i] < 2) {
          continue;
        }
        const auto key = static_cast<uint64_t>(vf.value.value.int_value);
        uint64_t estimated = sketch_ ? sketch_->Estimate(key) : 0;
        for (const auto& extra : extra_sketches_) {
          estimated += extra.Estimate(key);
        }
        vf.count = std::min<uint64_t>(estimated, non_null_count_);
        refined[i] = true;
      }
    }
    if (non_null_count_ <= kStatSampleSize) {
      double sum_sq = 0.0;
      double max_deg = 0.0;
      for (const ValueFrequency& vf : result.most_common) {
        const auto c = static_cast<double>(vf.count);
        sum_sq += c * c;
        max_deg = std::max(c, max_deg);
      }
      result.degree_l2_norm = std::sqrt(sum_sq);
      result.degree_linf_norm = max_deg;
    } else if (!result.most_common.empty()) {
      const auto n = static_cast<double>(non_null_count_);
      const auto s = static_cast<double>(sorted.size());
      const double pair_scale =
          (s > 1.0 && n > 1.0) ? ((n * (n - 1.0)) / (s * (s - 1.0))) : 0.0;
      const double avg_deg =
          result.distinct_count > 0
              ? std::clamp(n / static_cast<double>(result.distinct_count), 1.0,
                           n)
              : 1.0;
      // Avoid sample-inflation distortion: reservoir singletons (raw_count ==
      // 1) must not scale into a false scale-sized peak, and Horvitz-Thompson
      // keeps L2 unbiased across uniform and skewed sampled distributions.
      double max_deg =
          (result.distinct_count * 20 >= non_null_count_ * 19) ? 1.0 : avg_deg;
      double sum_sq = 0.0;
      for (size_t i = 0; i < result.most_common.size(); ++i) {
        if (refined[i]) {
          const auto c = static_cast<double>(result.most_common[i].count);
          sum_sq += c * c;
          max_deg = std::max(max_deg, c);
        } else {
          const size_t rc = raw_counts[i];
          const auto c_raw = static_cast<double>(rc);
          sum_sq += (c_raw * scale) +
                    (rc >= 2 ? c_raw * (c_raw - 1.0) * pair_scale : 0.0);
          if (rc >= 3) {
            max_deg = std::max(max_deg, std::min(c_raw * scale, n));
          }
        }
      }
      const double min_f2 =
          result.distinct_count > 0
              ? std::max(n,
                         (n * n) / static_cast<double>(result.distinct_count))
              : n;
      sum_sq = std::clamp(sum_sq, min_f2, n * n);
      result.degree_l2_norm = std::sqrt(sum_sq);
      result.degree_linf_norm = max_deg;
    }

    std::ranges::sort(result.most_common, [this](const ValueFrequency& left,
                                                 const ValueFrequency& right) {
      if (left.count != right.count) {
        return left.count > right.count;
      }
      return CompareValue(left.value, right.value) < 0;
    });
    if (result.most_common.size() > kMostCommonValueCount) {
      result.most_common.resize(kMostCommonValueCount);
    }
    CompactFrequencies(&result.lowest);
    CompactFrequencies(&result.highest);
    CompactFrequencies(&result.most_common);

    if (values.empty()) {
      return result;
    }
    const size_t bucket_target = std::max<size_t>(
        1, (result.non_null_count + kHistogramBucketCount - 1) /
               kHistogramBucketCount);
    HistogramBucket bucket;
    for (const ValueFrequency& frequency : values) {
      if (bucket.distinct > 0 && bucket.count >= bucket_target &&
          result.histogram.size() + 1 < kHistogramBucketCount) {
        result.histogram.push_back(std::move(bucket));
        bucket = HistogramBucket{};
      }
      if (bucket.distinct == 0) {
        bucket.lower = frequency.value;
      }
      bucket.upper = frequency.value;
      bucket.count += frequency.count;
      ++bucket.distinct;
    }
    result.histogram.push_back(std::move(bucket));
    for (HistogramBucket& histogram_bucket : result.histogram) {
      histogram_bucket.lower = CompactValue(histogram_bucket.lower);
      histogram_bucket.upper = CompactValue(histogram_bucket.upper);
    }
    return result;
  }

 private:
  [[nodiscard]] bool IsCaseInsensitiveVarChar() const noexcept {
    return type_ == ValueType::kVarChar &&
           CollationOf(collation_) == Collation::kCaseInsensitive;
  }

  // Canonical ORDER BY total order (with NaN ordered before every other value,
  // unlike IEEE Value::operator<), folded when the column is case-insensitive
  // so sample deduplication matches HllSketch hashing and SQL equality.
  [[nodiscard]] int CompareValue(const Value& left, const Value& right) const {
    return IsCaseInsensitiveVarChar()
               ? CompareUnderCollation(left, right, Collation::kCaseInsensitive)
               : CompareForOrderBy(left, right);
  }

  [[nodiscard]] bool ValuesEqual(const Value& left, const Value& right) const {
    return IsCaseInsensitiveVarChar() ? (CompareValue(left, right) == 0)
                                      : SameValue(left, right);
  }

  void TrackOrder(const Value& value) {
    if (!has_first_) {
      first_ = value;
      has_first_ = true;
    }
    if (has_prev_) {
      ++total_pairs_;
      // Correlation must certify the same total order ORDER BY elides a sort
      // on: CompareForOrderBy ranks NaN before every other value, while the
      // raw IEEE operator< makes every NaN-adjacent pair "ordered", so a
      // chain with a mid-scan NaN would still report correlation 1.0 and the
      // clustered-order proof would emit a wrong order (and a wrong row set
      // under LIMIT).
      if (CompareForOrderBy(prev_, value) <= 0) {
        ++ordered_pairs_;
      }
    }
    prev_ = value;
    has_prev_ = true;
  }

  void TrackOrderVarChar(std::string_view val) {
    if (!has_first_) {
      first_.CopyFromStringView(val);
      if (type_ == ValueType::kVarChar && collation_ != 0) {
        first_.SetCollation(collation_);
      }
      has_first_ = true;
    }
    if (has_prev_) {
      ++total_pairs_;
      if (prev_.type == ValueType::kVarChar && !prev_.IsInterval()) {
        if (CompareVarCharForOrderBy(prev_.value.varchar_value, val,
                                     /*case_insensitive=*/false) <= 0) {
          ++ordered_pairs_;
        }
      } else {
        Value tmp;
        tmp.CopyFromStringView(val);
        if (type_ == ValueType::kVarChar && collation_ != 0) {
          tmp.SetCollation(collation_);
        }
        if (CompareForOrderBy(prev_, tmp) <= 0) {
          ++ordered_pairs_;
        }
      }
    }
    prev_.CopyFromStringView(val);
    if (type_ == ValueType::kVarChar && collation_ != 0) {
      prev_.SetCollation(collation_);
    }
    has_prev_ = true;
  }

  void MergeLowestEntry(const ValueFrequency& entry) {
    for (size_t i = 0; i < lowest_.size(); ++i) {
      if (ValuesEqual(lowest_[i].value, entry.value)) {
        lowest_[i].count += entry.count;
        return;
      }
      if (CompareValue(entry.value, lowest_[i].value) < 0) {
        lowest_.insert(lowest_.begin() + static_cast<std::ptrdiff_t>(i), entry);
        if (lowest_.size() > kBoundaryValueCount) {
          lowest_.pop_back();
        }
        return;
      }
    }
    if (lowest_.size() < kBoundaryValueCount) {
      lowest_.push_back(entry);
    }
  }

  void MergeHighestEntry(const ValueFrequency& entry) {
    for (size_t i = 0; i < highest_.size(); ++i) {
      if (ValuesEqual(highest_[i].value, entry.value)) {
        highest_[i].count += entry.count;
        return;
      }
      if (CompareValue(highest_[i].value, entry.value) < 0) {
        highest_.insert(highest_.begin() + static_cast<std::ptrdiff_t>(i),
                        entry);
        if (highest_.size() > kBoundaryValueCount) {
          highest_.pop_back();
        }
        return;
      }
    }
    if (highest_.size() < kBoundaryValueCount) {
      highest_.push_back(entry);
    }
  }

  void TrackLowest(const Value& value) {
    // Fast reject for orderable scalars: with a full sorted window, a value
    // above the largest of the k lowest can neither displace them nor match
    // one (equality follows the same order).  Interval-shaped varchars can
    // compare unequal byte-wise yet be equal as intervals, so they keep the
    // linear scan.
    if (lowest_.size() == kBoundaryValueCount &&
        CompareValue(lowest_.back().value, value) < 0 &&
        (value.type == ValueType::kInt64 || value.type == ValueType::kDouble ||
         value.type == ValueType::kDate || value.type == ValueType::kNumeric)) {
      return;
    }
    for (size_t i = 0; i < lowest_.size(); ++i) {
      if (ValuesEqual(lowest_[i].value, value)) {
        ++lowest_[i].count;
        return;
      }
      if (CompareValue(value, lowest_[i].value) < 0) {
        lowest_.insert(lowest_.begin() + static_cast<std::ptrdiff_t>(i),
                       ValueFrequency{.value = value, .count = 1});
        if (lowest_.size() > kBoundaryValueCount) {
          lowest_.pop_back();
        }
        return;
      }
    }
    if (lowest_.size() < kBoundaryValueCount) {
      lowest_.push_back(ValueFrequency{.value = value, .count = 1});
    }
  }

  void TrackHighest(const Value& value) {
    if (highest_.size() == kBoundaryValueCount &&
        CompareValue(value, highest_.back().value) < 0 &&
        (value.type == ValueType::kInt64 || value.type == ValueType::kDouble ||
         value.type == ValueType::kDate || value.type == ValueType::kNumeric)) {
      return;
    }
    for (size_t i = 0; i < highest_.size(); ++i) {
      if (ValuesEqual(highest_[i].value, value)) {
        ++highest_[i].count;
        return;
      }
      if (CompareValue(highest_[i].value, value) < 0) {
        highest_.insert(highest_.begin() + static_cast<std::ptrdiff_t>(i),
                        ValueFrequency{.value = value, .count = 1});
        if (highest_.size() > kBoundaryValueCount) {
          highest_.pop_back();
        }
        return;
      }
    }
    if (highest_.size() < kBoundaryValueCount) {
      highest_.push_back(ValueFrequency{.value = value, .count = 1});
    }
  }

  // Reservoir sampling (Algorithm R): after the reservoir fills, the n-th
  // value replaces a uniformly chosen slot with probability S/n.
  void Sample(const Value& value) {
    if (type_ == ValueType::kInt64 && !sketch_disabled_ &&
        non_null_count_ > kStatSampleSize) {
      // Seed once from the still-exact reservoir before its first eviction.
      if (non_null_count_ == kStatSampleSize + 1) {
        sketch_.emplace();
        for (const auto& v : sample_) {
          if (sketch_->MemoryBytes() >= kMaxSublimeSketchBytes) {
            sketch_disabled_ = true;
            sketch_.reset();
            break;
          }
          sketch_->Update(static_cast<uint64_t>(v.value.int_value));
        }
      }
      if (!sketch_disabled_ && sketch_) {
        if (sketch_->MemoryBytes() >= kMaxSublimeSketchBytes) {
          sketch_disabled_ = true;
          sketch_.reset();
        } else {
          sketch_->Update(static_cast<uint64_t>(value.value.int_value));
          // Saturated 16-bit tail counters spill into a per-key map. Bound
          // that spill on huge columns by reverting to the reservoir.
          if (sketch_->MemoryBytes() > kMaxSublimeSketchBytes) {
            sketch_disabled_ = true;
            sketch_.reset();
          }
        }
      }
    }
    if (sample_.size() < kStatSampleSize) {
      if (sample_.capacity() == 0) {
        sample_.reserve(kStatSampleSize);
      }
      sample_.push_back(value);
      return;
    }
    // Portable draw: statistics (and thus plans) must not depend on the
    // standard library's distribution algorithm.
    const auto slot =
        platform::UniformInt<uint64_t>(rng_, 0, non_null_count_ - 1);
    if (slot < kStatSampleSize) {
      sample_[slot] = value;
    }
  }

  ValueType type_;
  uint8_t collation_{0};
  size_t null_count_{0};
  size_t non_null_count_{0};
  bool any_truncated_{false};
  HllSketch hll_;
  std::vector<Value> sample_;
  std::optional<SublimeSketch> sketch_;
  std::vector<SublimeSketch> extra_sketches_;
  bool sketch_disabled_{false};
  std::vector<ValueFrequency> lowest_;
  std::vector<ValueFrequency> highest_;
  // Physical-order adjacency tracking for the clustering correlation.
  // NULLs neither start nor break a run: they are skipped
  // so the fraction still reflects the order of stored values.
  Value first_;
  bool has_first_{false};
  Value prev_;
  bool has_prev_{false};
  size_t ordered_pairs_{0};
  size_t total_pairs_{0};
  // Deterministic on purpose: reproducible samples keep query plans and
  // statistics tests stable across runs. Not used for any security purpose.
  std::mt19937_64 rng_{// NOLINT(cert-msc32-c,cert-msc51-cpp)
                       kStatisticsMagic ^ 0x9E3779B97F4A7C15ULL};
};

long double Position(const Value& value) {
  switch (value.type) {
    case ValueType::kInt64:
    case ValueType::kDate:
      return static_cast<long double>(value.value.int_value);
    case ValueType::kDouble:
      return static_cast<long double>(value.value.double_value);
    case ValueType::kNumeric:
      return static_cast<long double>(value.AsNumeric().ToDouble());
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      long double position = 0;
      for (size_t i = 0; i < 8; ++i) {
        position *= 257;
        if (i < value.value.varchar_value.size()) {
          position +=
              static_cast<unsigned char>(value.value.varchar_value[i]) + 1;
        }
      }
      return position;
    }
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNull:
      return 0;
  }
  return 0;
}

std::optional<Value> CoerceValue(const Value& value, ValueType type) {
  if (value.IsNull()) {
    return std::nullopt;
  }
  if (value.type == type) {
    return value;
  }
  if (type == ValueType::kDouble && value.type == ValueType::kInt64) {
    return Value(static_cast<double>(value.value.int_value));
  }
  if (type == ValueType::kInt64 && value.type == ValueType::kDouble) {
    const double integer = std::trunc(value.value.double_value);
    if (integer == value.value.double_value &&
        // (double)INT64_MAX rounds up to 2^63, so the old `<= INT64_MAX`
        // upper bound accepted exactly 9223372036854775808.0 and the cast
        // was UB (typically wrapping to INT64_MIN).
        integer >= -9223372036854775808.0 && integer < 9223372036854775808.0) {
      return Value(static_cast<int64_t>(integer));
    }
  }
  if (type == ValueType::kNumeric && value.type == ValueType::kInt64) {
    return Value::Numeric(value.IsUnsigned()
                              ? Numeric128::FromUint64(static_cast<uint64_t>(
                                    value.value.int_value))
                              : Numeric128::FromInt64(value.value.int_value));
  }
  if (type == ValueType::kNumeric && value.type == ValueType::kDouble) {
    if (auto num = Numeric128::FromDouble(value.value.double_value);
        num.HasValue()) {
      return Value::Numeric(num.Value());
    }
  }
  return std::nullopt;
}

BinaryOperation ReverseComparison(BinaryOperation operation) {
  switch (operation) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return operation;
  }
}

int ResolveColumn(const Schema& schema, const ColumnName& column) {
  const int exact = schema.Offset(column);
  if (exact >= 0) {
    return exact;
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& candidate = schema.GetColumn(i).Name();
    if (candidate.name == column.name &&
        (column.schema.empty() || candidate.schema == column.schema)) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

// ResolveColumn for a statistics lookup: an offset past the statistics'
// column vector (a derived plan whose stats are narrower than its schema)
// is treated as unresolved instead of indexing out of range.
int ResolveStatsColumn(const TableStatistics& table, const Schema& schema,
                       const ColumnName& column) {
  const int offset = ResolveColumn(schema, column);
  if (offset < 0 || static_cast<size_t>(offset) >= table.Columns()) {
    return -1;
  }
  return offset;
}

double ClampProbability(double probability) {
  if (!std::isfinite(probability)) {
    return 0;
  }
  return std::clamp(probability, 0.0, 1.0);
}

double ColumnConstantSelectivity(const ColumnStats& stats, size_t rows,
                                 BinaryOperation operation,
                                 const Value& raw_value) {
  if (rows == 0 || raw_value.IsNull()) {
    return 0;
  }
  const std::optional<Value> value = CoerceValue(raw_value, stats.Type());
  if (!value) {
    return 0;
  }

  // An unmeasured column knows nothing: not that the value is absent, not
  // that half the column matches a range. Neutral defaults keep the plan's
  // row estimates alive instead of collapsing them to a proven-empty zero.
  if (stats.Unmeasured()) {
    switch (operation) {
      case BinaryOperation::kEquals:
      case BinaryOperation::kNotEquals: {
        const double equal =
            std::min(0.25, 1.0 / std::sqrt(static_cast<double>(rows)));
        return operation == BinaryOperation::kEquals ? equal : 1 - equal;
      }
      case BinaryOperation::kLessThan:
      case BinaryOperation::kLessThanEquals:
      case BinaryOperation::kGreaterThan:
      case BinaryOperation::kGreaterThanEquals:
        return 1.0 / 3.0;
      case BinaryOperation::kLike:
      case BinaryOperation::kNotLike: {
        const double matching =
            std::min(0.25, 1.0 / std::sqrt(static_cast<double>(rows)));
        return operation == BinaryOperation::kLike ? matching : 1 - matching;
      }
      default:
        return 1;
    }
  }

  double count = 0;
  switch (operation) {
    case BinaryOperation::kEquals:
      count = stats.EstimateEqual(*value);
      break;
    case BinaryOperation::kNotEquals:
      count = static_cast<double>(stats.NonNullCount()) -
              stats.EstimateEqual(*value);
      break;
    case BinaryOperation::kLessThan:
      count = stats.EstimateRange(std::nullopt, false, value, false);
      break;
    case BinaryOperation::kLessThanEquals:
      count = stats.EstimateRange(std::nullopt, false, value, true);
      break;
    case BinaryOperation::kGreaterThan:
      count = stats.EstimateRange(value, false, std::nullopt, false);
      break;
    case BinaryOperation::kGreaterThanEquals:
      count = stats.EstimateRange(value, true, std::nullopt, false);
      break;
    case BinaryOperation::kLike:
    case BinaryOperation::kNotLike: {
      const double base =
          stats.Distinct() == 0
              ? 0
              : 1.0 / std::sqrt(static_cast<double>(stats.Distinct()));
      const double matching =
          static_cast<double>(stats.NonNullCount()) * std::min(0.25, base);
      count = operation == BinaryOperation::kLike
                  ? matching
                  : static_cast<double>(stats.NonNullCount()) - matching;
      break;
    }
    default:
      return 1;
  }
  return ClampProbability(count / static_cast<double>(rows));
}

struct AtomicColumnPredicate {
  int column{-1};
  BinaryOperation operation{BinaryOperation::kEquals};
  Value value;
};

std::optional<AtomicColumnPredicate> ExtractAtomicPredicate(
    const Schema& schema, const Expression& expression) {
  if (!expression || expression->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& binary = expression->AsBinaryExpression();
  if (binary.Left()->Type() == TypeTag::kColumnValue &&
      binary.Right()->Type() == TypeTag::kConstantValue) {
    return AtomicColumnPredicate{
        .column = ResolveColumn(schema,
                                binary.Left()->AsColumnValue().GetColumnName()),
        .operation = binary.Op(),
        .value = binary.Right()->AsConstantValue().GetValue()};
  }
  if (binary.Left()->Type() == TypeTag::kConstantValue &&
      binary.Right()->Type() == TypeTag::kColumnValue) {
    return AtomicColumnPredicate{
        .column = ResolveColumn(
            schema, binary.Right()->AsColumnValue().GetColumnName()),
        .operation = ReverseComparison(binary.Op()),
        .value = binary.Left()->AsConstantValue().GetValue()};
  }
  return std::nullopt;
}

bool ValueSatisfies(const Value& value, BinaryOperation operation,
                    const Value& boundary) {
  if (value.IsNull() || boundary.IsNull()) {
    return false;
  }
  if (value.type != boundary.type) {
    const bool numeric_value =
        value.type == ValueType::kInt64 || value.type == ValueType::kDouble;
    const bool numeric_boundary = boundary.type == ValueType::kInt64 ||
                                  boundary.type == ValueType::kDouble;
    if (!numeric_value || !numeric_boundary) {
      return false;
    }
    const double left = value.type == ValueType::kDouble
                            ? value.value.double_value
                            : static_cast<double>(value.value.int_value);
    const double right = boundary.type == ValueType::kDouble
                             ? boundary.value.double_value
                             : static_cast<double>(boundary.value.int_value);
    switch (operation) {
      case BinaryOperation::kEquals:
        return left == right;
      case BinaryOperation::kNotEquals:
        return left != right;
      case BinaryOperation::kLessThan:
        return left < right;
      case BinaryOperation::kLessThanEquals:
        return left <= right;
      case BinaryOperation::kGreaterThan:
        return left > right;
      case BinaryOperation::kGreaterThanEquals:
        return left >= right;
      default:
        return false;
    }
  }
  switch (operation) {
    case BinaryOperation::kEquals:
      return value == boundary;
    case BinaryOperation::kNotEquals:
      return value != boundary;
    case BinaryOperation::kLessThan:
      return value < boundary;
    case BinaryOperation::kLessThanEquals:
      return value <= boundary;
    case BinaryOperation::kGreaterThan:
      return value > boundary;
    case BinaryOperation::kGreaterThanEquals:
      return value >= boundary;
    default:
      return false;
  }
}

std::optional<double> ExtractNumericConstant(const Expression& expr) {
  if (!expr || !expr->TouchedColumns().empty()) {
    return std::nullopt;
  }
  StatusOr<Value> val_or = expr->TryEvaluate(Row(), Schema());
  if (!val_or.HasValue()) {
    return std::nullopt;
  }
  const Value& val = val_or.Value();
  if (val.IsNull()) {
    return std::nullopt;
  }
  if (val.type == ValueType::kDouble) {
    if (std::isnan(val.value.double_value)) {
      return std::nullopt;
    }
    return val.value.double_value;
  }
  if (val.type == ValueType::kInt64) {
    return val.IsUnsigned()
               ? static_cast<double>(static_cast<uint64_t>(val.value.int_value))
               : static_cast<double>(val.value.int_value);
  }
  if (val.type == ValueType::kNumeric) {
    return val.AsNumeric().ToDouble();
  }
  return std::nullopt;
}

std::string_view TrimAsciiWhitespace(std::string_view sv) {
  while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t' ||
                         sv.front() == '\n' || sv.front() == '\r')) {
    sv.remove_prefix(1);
  }
  while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t' ||
                         sv.back() == '\n' || sv.back() == '\r')) {
    sv.remove_suffix(1);
  }
  return sv;
}

std::vector<std::string_view> SplitTopLevelArgs(std::string_view text) {
  std::vector<std::string_view> args;
  int paren_depth = 0;
  int bracket_depth = 0;
  bool in_quotes = false;
  bool escaped = false;
  size_t start = 0;
  for (size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (in_quotes) {
      if (escaped) {
        escaped = false;
      } else if (c == '\\') {
        escaped = true;
      } else if (c == '"') {
        in_quotes = false;
      }
      continue;
    }
    if (c == '"') {
      in_quotes = true;
    } else if (c == '(') {
      ++paren_depth;
    } else if (c == ')') {
      if (paren_depth == 0) {
        return {};
      }
      --paren_depth;
    } else if (c == '[') {
      ++bracket_depth;
    } else if (c == ']') {
      if (bracket_depth == 0) {
        return {};
      }
      --bracket_depth;
    } else if (c == ',' && paren_depth == 0 && bracket_depth == 0) {
      args.push_back(TrimAsciiWhitespace(text.substr(start, i - start)));
      start = i + 1;
    }
  }
  if (in_quotes || paren_depth != 0 || bracket_depth != 0) {
    return {};
  }
  args.push_back(TrimAsciiWhitespace(text.substr(start)));
  return args;
}

bool ParseQueryVectorArg(std::string_view arg, uint16_t expected_dim,
                         std::vector<float>* out_vec) {
  auto parse_bracket_text = [&](std::string_view bracket_text) -> bool {
    std::string payload;
    if (ParseVectorText(bracket_text, expected_dim, &payload) !=
        Status::kSuccess) {
      return false;
    }
    uint16_t decoded_dim = 0;
    return DecodeVectorPayload(payload, &decoded_dim, out_vec) ==
               Status::kSuccess &&
           decoded_dim == expected_dim;
  };

  arg = TrimAsciiWhitespace(arg);
  if (arg.size() >= 2 && arg.front() == '[' && arg.back() == ']') {
    return parse_bracket_text(arg);
  }
  constexpr std::string_view kCastPrefix = "__cast_vector(";
  constexpr std::string_view kSafeCastPrefix = "__safe_cast_vector(";
  std::string_view matched_prefix;
  if (arg.starts_with(kCastPrefix)) {
    matched_prefix = kCastPrefix;
  } else if (arg.starts_with(kSafeCastPrefix)) {
    matched_prefix = kSafeCastPrefix;
  }
  if (!matched_prefix.empty() && arg.ends_with(")")) {
    std::string_view inner = arg;
    inner.remove_prefix(matched_prefix.size());
    inner.remove_suffix(1);
    const std::vector<std::string_view> cast_args = SplitTopLevelArgs(inner);
    if (cast_args.size() != 2) {
      return false;
    }
    uint64_t parsed_dim = 0;
    const auto [ptr, ec] =
        std::from_chars(cast_args[1].data(),
                        cast_args[1].data() + cast_args[1].size(), parsed_dim);
    if (ec != std::errc() || ptr != cast_args[1].data() + cast_args[1].size() ||
        parsed_dim != expected_dim) {
      return false;
    }
    const std::string_view val_arg = cast_args[0];
    if (val_arg.size() >= 2 && val_arg.front() == '[' &&
        val_arg.back() == ']') {
      return parse_bracket_text(val_arg);
    }
    if (val_arg.size() >= 2 && val_arg.front() == '"' &&
        val_arg.back() == '"') {
      std::string unquoted;
      unquoted.reserve(val_arg.size() - 2);
      bool escaped = false;
      for (size_t i = 1; i + 1 < val_arg.size(); ++i) {
        const char c = val_arg[i];
        if (escaped) {
          unquoted.push_back(c);
          escaped = false;
        } else if (c == '\\') {
          escaped = true;
        } else {
          unquoted.push_back(c);
        }
      }
      if (escaped) {
        return false;
      }
      return parse_bracket_text(unquoted);
    }
  }
  return false;
}

struct CosineDistanceBound {
  const VectorColumnStatistics* stats{nullptr};
  int column{-1};
  std::vector<float> query;
  bool is_upper_bound{false};
  bool is_strict{false};
  double threshold{0.0};
};

std::optional<CosineDistanceBound> ExtractCosineDistanceBoundImpl(
    const TableStatistics& table, const Schema& schema,
    const Expression& fn_expr, BinaryOperation op,
    const Expression& threshold_expr) {
  const bool is_upper_bound = op == BinaryOperation::kLessThan ||
                              op == BinaryOperation::kLessThanEquals;
  const bool is_lower_bound = op == BinaryOperation::kGreaterThan ||
                              op == BinaryOperation::kGreaterThanEquals;
  if (!is_upper_bound && !is_lower_bound) {
    return std::nullopt;
  }
  if (!fn_expr || fn_expr->Type() != TypeTag::kFunctionCallExp) {
    return std::nullopt;
  }
  const std::optional<double> threshold =
      ExtractNumericConstant(threshold_expr);
  if (!threshold.has_value()) {
    return std::nullopt;
  }
  const auto touched = fn_expr->TouchedColumns();
  if (touched.size() != 1) {
    return std::nullopt;
  }
  const ColumnName& col_name = *touched.begin();
  const int offset = ResolveStatsColumn(table, schema, col_name);
  if (offset < 0) {
    return std::nullopt;
  }
  const ColumnStats& col_stats = table.Column(static_cast<size_t>(offset));
  if (!col_stats.VectorStats().has_value()) {
    return std::nullopt;
  }
  const VectorColumnStatistics& vs = *col_stats.VectorStats();
  const std::string printed = fn_expr->ToString();
  constexpr std::string_view kCosinePrefix = "cosine_distance(";
  if (!printed.starts_with(kCosinePrefix) || !printed.ends_with(")")) {
    return std::nullopt;
  }
  std::string_view inner(printed);
  inner.remove_prefix(kCosinePrefix.size());
  inner.remove_suffix(1);
  const std::vector<std::string_view> args = SplitTopLevelArgs(inner);
  if (args.size() != 2) {
    return std::nullopt;
  }
  const std::string col_str = col_name.ToString();
  std::string_view vec_arg;
  if (args[0] == col_str) {
    vec_arg = args[1];
  } else if (args[1] == col_str) {
    vec_arg = args[0];
  } else {
    return std::nullopt;
  }
  std::vector<float> q_vec;
  if (!ParseQueryVectorArg(vec_arg, vs.dim, &q_vec)) {
    return std::nullopt;
  }
  const bool is_strict =
      op == BinaryOperation::kLessThan || op == BinaryOperation::kGreaterThan;
  return CosineDistanceBound{
      .stats = &vs,
      .column = offset,
      .query = std::move(q_vec),
      .is_upper_bound = is_upper_bound,
      .is_strict = is_strict,
      .threshold = *threshold,
  };
}

std::optional<CosineDistanceBound> ExtractCosineDistanceBound(
    const TableStatistics& table, const Schema& schema,
    const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& binary = expr->AsBinaryExpression();
  if (auto bound = ExtractCosineDistanceBoundImpl(table, schema, binary.Left(),
                                                  binary.Op(), binary.Right());
      bound.has_value()) {
    return bound;
  }
  return ExtractCosineDistanceBoundImpl(table, schema, binary.Right(),
                                        ReverseComparison(binary.Op()),
                                        binary.Left());
}

std::optional<double> EstimateCosineDistanceBound(
    const CosineDistanceBound& bound) {
  if (std::isnan(bound.threshold)) {
    return 0.0;
  }
  if (bound.is_upper_bound) {
    if (bound.is_strict && bound.threshold <= 0.0) {
      return 0.0;
    }
    const double est = bound.stats->EstimateCosineRangeSelectivity(
        bound.query, bound.threshold);
    if (!std::isfinite(est)) {
      return std::nullopt;
    }
    return std::clamp(est, 0.0, 1.0);
  }
  if (bound.is_strict && bound.threshold >= 2.0) {
    return 0.0;
  }
  // Exclude NULL and zero-vector rows symmetrically with upper-bound estimates.
  // EstimateCosineRangeSelectivity(query, 2.0) yields the valid non-null,
  // non-zero row fraction (and 0.0 for zero/invalid query vectors).
  const double valid_frac =
      bound.stats->EstimateCosineRangeSelectivity(bound.query, 2.0);
  const double est =
      bound.stats->EstimateCosineRangeSelectivity(bound.query, bound.threshold);
  if (!std::isfinite(valid_frac) || !std::isfinite(est)) {
    return std::nullopt;
  }
  return std::clamp(valid_frac - est, 0.0, 1.0);
}

// Recursion mirrors the expression tree structure by design: each node type
// combines the selectivity estimates of its children.
double EstimatePredicate(const TableStatistics& table,
                         const Schema& schema,  // NOLINT(misc-no-recursion)
                         const Expression& predicate) {
  if (!predicate) {
    return 1;
  }
  if (predicate->TouchedColumns().empty()) {
    StatusOr<Value> value = predicate->TryEvaluate(Row(), Schema());
    if (!value.HasValue()) {
      return 1;
    }
    if (value.Value().IsNull()) {
      return 0;
    }
    return value.Value().Truthy() ? 1 : 0;
  }

  if (predicate->Type() == TypeTag::kUnaryExp) {
    const auto& unary = predicate->AsUnaryExpression();
    if (unary.Op() == UnaryOperation::kNot) {
      return 1 - EstimatePredicate(table, schema, unary.Child());
    }
    if ((unary.Op() == UnaryOperation::kIsNull ||
         unary.Op() == UnaryOperation::kIsNotNull) &&
        unary.Child()->Type() == TypeTag::kColumnValue) {
      const int offset = ResolveStatsColumn(
          table, schema, unary.Child()->AsColumnValue().GetColumnName());
      if (offset < 0 || table.Rows() == 0) {
        return 0;
      }
      const ColumnStats& stats = table.Column(static_cast<size_t>(offset));
      // An unmeasured column has no null mass to report either way; the
      // neutral 0.1 keeps a NULL-filtering join rewriter from "proving" the
      // predicate eliminates everything.
      if (stats.Unmeasured()) {
        return unary.Op() == UnaryOperation::kIsNull ? 0.1 : 0.9;
      }
      const double null_fraction = static_cast<double>(stats.NullCount()) /
                                   static_cast<double>(table.Rows());
      return unary.Op() == UnaryOperation::kIsNull ? null_fraction
                                                   : 1 - null_fraction;
    }
  }

  if (predicate->Type() == TypeTag::kInExp) {
    const auto& in = predicate->AsInExpression();
    if (in.child_->Type() != TypeTag::kColumnValue) {
      return 0.25;
    }
    const int offset = ResolveStatsColumn(
        table, schema, in.child_->AsColumnValue().GetColumnName());
    if (offset < 0) {
      return 0.25;
    }
    double selectivity = 0;
    for (const Expression& item : in.list_) {
      if (item->Type() != TypeTag::kConstantValue) {
        return 0.25;
      }
      selectivity += ColumnConstantSelectivity(
          table.Column(static_cast<size_t>(offset)), table.Rows(),
          BinaryOperation::kEquals, item->AsConstantValue().GetValue());
    }
    return ClampProbability(selectivity);
  }

  if (predicate->Type() != TypeTag::kBinaryExp) {
    return 0.25;
  }
  const auto& binary = predicate->AsBinaryExpression();
  if (binary.Op() == BinaryOperation::kAnd) {
    // Flatten nested AND conjuncts so single-column BETWEEN / range bounds
    // separated by left-associative parsing (e.g. `a >= 1 AND b = 2 AND a <=
    // 5`) are combined via ColumnStats::EstimateRange instead of min(left,
    // right) or naive independence.
    std::vector<Expression> conjuncts;
    std::vector<Expression> stack;
    stack.push_back(binary.Right());
    stack.push_back(binary.Left());
    while (!stack.empty()) {
      Expression cur = std::move(stack.back());
      stack.pop_back();
      if (cur && cur->Type() == TypeTag::kBinaryExp &&
          cur->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
        const auto& b = cur->AsBinaryExpression();
        stack.push_back(b.Right());
        stack.push_back(b.Left());
      } else {
        conjuncts.push_back(std::move(cur));
      }
    }

    // Deduplicate identical conjuncts by textual representation.
    std::vector<Expression> unique_conjuncts;
    unique_conjuncts.reserve(conjuncts.size());
    std::vector<std::string> seen_text;
    seen_text.reserve(conjuncts.size());
    for (auto& c : conjuncts) {
      std::string text = c ? c->ToString() : std::string{};
      if (std::ranges::find(seen_text, text) == seen_text.end()) {
        seen_text.push_back(std::move(text));
        unique_conjuncts.push_back(std::move(c));
      }
    }
    if (unique_conjuncts.size() == 1) {
      return EstimatePredicate(table, schema, unique_conjuncts.front());
    }

    struct GroupedAtom {
      AtomicColumnPredicate atom;
      Expression expr;
    };
    std::vector<std::pair<int, std::vector<GroupedAtom>>> col_groups;
    std::vector<std::pair<CosineDistanceBound, Expression>> cosine_conjuncts;
    std::vector<Expression> other_conjuncts;

    for (const Expression& conj : unique_conjuncts) {
      if (auto atom = ExtractAtomicPredicate(schema, conj);
          atom.has_value() && atom->column >= 0 &&
          static_cast<size_t>(atom->column) < table.Columns()) {
        auto it = std::ranges::find_if(
            col_groups, [&](const auto& g) { return g.first == atom->column; });
        if (it == col_groups.end()) {
          col_groups.emplace_back(atom->column, std::vector<GroupedAtom>{});
          it = std::prev(col_groups.end());
        }
        it->second.push_back(
            GroupedAtom{.atom = std::move(*atom), .expr = conj});
        continue;
      }
      if (auto cos = ExtractCosineDistanceBound(table, schema, conj);
          cos.has_value()) {
        cosine_conjuncts.emplace_back(std::move(*cos), conj);
        continue;
      }
      other_conjuncts.push_back(conj);
    }

    double total = 1.0;

    for (const auto& [col, atoms] : col_groups) {
      if (atoms.size() == 1) {
        total *= EstimatePredicate(table, schema, atoms[0].expr);
        continue;
      }
      // If any conjunct is equality on this column, check consistency against
      // every other conjunct on the same column.
      const auto eq_it = std::ranges::find_if(atoms, [](const GroupedAtom& a) {
        return a.atom.operation == BinaryOperation::kEquals;
      });
      if (eq_it != atoms.end()) {
        bool consistent = true;
        for (const GroupedAtom& other : atoms) {
          if (&other == &(*eq_it)) {
            continue;
          }
          if (!ValueSatisfies(eq_it->atom.value, other.atom.operation,
                              other.atom.value)) {
            consistent = false;
            break;
          }
        }
        if (!consistent) {
          return 0.0;
        }
        total *= EstimatePredicate(table, schema, eq_it->expr);
        continue;
      }

      const ColumnStats& stats = table.Column(static_cast<size_t>(col));
      std::optional<Value> lower;
      bool lower_inc = true;
      std::optional<Value> upper;
      bool upper_inc = true;
      bool any_range = false;
      bool range_impossible = false;
      std::vector<const GroupedAtom*> non_range_atoms;

      for (const GroupedAtom& a : atoms) {
        const BinaryOperation op = a.atom.operation;
        const bool is_lower = op == BinaryOperation::kGreaterThan ||
                              op == BinaryOperation::kGreaterThanEquals;
        const bool is_upper = op == BinaryOperation::kLessThan ||
                              op == BinaryOperation::kLessThanEquals;
        if (!is_lower && !is_upper) {
          non_range_atoms.push_back(&a);
          continue;
        }
        any_range = true;
        if (a.atom.value.IsNull()) {
          return 0.0;
        }
        const std::optional<Value> coerced =
            CoerceValue(a.atom.value, stats.Type());
        if (!coerced) {
          return 0.0;
        }
        if (is_lower) {
          const bool inc = (op == BinaryOperation::kGreaterThanEquals);
          if (!lower) {
            lower = *coerced;
            lower_inc = inc;
          } else {
            const int cmp = CompareForOrderBy(*coerced, *lower);
            if (cmp > 0 || (cmp == 0 && !inc)) {
              lower = *coerced;
              lower_inc = inc;
            }
          }
        } else {
          const bool inc = (op == BinaryOperation::kLessThanEquals);
          if (!upper) {
            upper = *coerced;
            upper_inc = inc;
          } else {
            const int cmp = CompareForOrderBy(*coerced, *upper);
            if (cmp < 0 || (cmp == 0 && !inc)) {
              upper = *coerced;
              upper_inc = inc;
            }
          }
        }
      }

      double col_sel = 1.0;
      if (any_range) {
        if (lower && upper) {
          const int cmp = CompareForOrderBy(*upper, *lower);
          if (cmp < 0 || (cmp == 0 && (!lower_inc || !upper_inc))) {
            range_impossible = true;
          }
        }
        if (range_impossible || table.Rows() == 0) {
          return 0.0;
        }
        if (stats.Unmeasured()) {
          col_sel = 1.0 / 3.0;
        } else {
          const double count =
              stats.EstimateRange(lower, lower_inc, upper, upper_inc);
          col_sel = ClampProbability(count / static_cast<double>(table.Rows()));
        }
      }
      for (const GroupedAtom* other : non_range_atoms) {
        col_sel =
            std::min(col_sel, EstimatePredicate(table, schema, other->expr));
      }
      total *= col_sel;
    }

    // Group cosine distance bounds on the same (column, query).
    std::vector<bool> cos_used(cosine_conjuncts.size(), false);
    for (size_t i = 0; i < cosine_conjuncts.size(); ++i) {
      if (cos_used[i]) {
        continue;
      }
      cos_used[i] = true;
      const auto& [first_cos, first_expr] = cosine_conjuncts[i];
      if (std::isnan(first_cos.threshold)) {
        return 0.0;
      }
      std::optional<CosineDistanceBound> lo_cos;
      std::optional<CosineDistanceBound> hi_cos;
      if (first_cos.is_upper_bound) {
        hi_cos = first_cos;
      } else {
        lo_cos = first_cos;
      }
      size_t group_count = 1;
      for (size_t j = i + 1; j < cosine_conjuncts.size(); ++j) {
        if (cos_used[j]) {
          continue;
        }
        const auto& other_cos = cosine_conjuncts[j].first;
        if (other_cos.column == first_cos.column &&
            other_cos.query == first_cos.query) {
          cos_used[j] = true;
          ++group_count;
          if (std::isnan(other_cos.threshold)) {
            return 0.0;
          }
          if (other_cos.is_upper_bound) {
            if (!hi_cos || other_cos.threshold < hi_cos->threshold ||
                (other_cos.threshold == hi_cos->threshold &&
                 other_cos.is_strict)) {
              hi_cos = other_cos;
            }
          } else {
            if (!lo_cos || other_cos.threshold > lo_cos->threshold ||
                (other_cos.threshold == lo_cos->threshold &&
                 other_cos.is_strict)) {
              lo_cos = other_cos;
            }
          }
        }
      }
      if (group_count == 1) {
        total *= EstimatePredicate(table, schema, first_expr);
      } else if (lo_cos && hi_cos) {
        if (hi_cos->threshold < lo_cos->threshold ||
            (hi_cos->threshold == lo_cos->threshold &&
             (hi_cos->is_strict || lo_cos->is_strict)) ||
            (hi_cos->is_strict && hi_cos->threshold <= 0.0) ||
            (lo_cos->is_strict && lo_cos->threshold >= 2.0)) {
          return 0.0;
        }
        const double f_hi = hi_cos->stats->EstimateCosineRangeSelectivity(
            hi_cos->query, hi_cos->threshold);
        const double f_lo = lo_cos->stats->EstimateCosineRangeSelectivity(
            lo_cos->query, lo_cos->threshold);
        if (std::isfinite(f_hi) && std::isfinite(f_lo)) {
          total *= std::clamp(f_hi - f_lo, 0.0, 1.0);
        } else {
          total *= EstimatePredicate(table, schema, first_expr);
        }
      } else {
        double best = 1.0;
        for (size_t j = i; j < cosine_conjuncts.size(); ++j) {
          if (cosine_conjuncts[j].first.column == first_cos.column &&
              cosine_conjuncts[j].first.query == first_cos.query) {
            best = std::min(
                best,
                EstimatePredicate(table, schema, cosine_conjuncts[j].second));
          }
        }
        total *= best;
      }
    }

    for (const Expression& other : other_conjuncts) {
      total *= EstimatePredicate(table, schema, other);
    }
    return ClampProbability(total);
  }
  if (binary.Op() == BinaryOperation::kOr) {
    const double left = EstimatePredicate(table, schema, binary.Left());
    const double right = EstimatePredicate(table, schema, binary.Right());
    const auto left_atom = ExtractAtomicPredicate(schema, binary.Left());
    const auto right_atom = ExtractAtomicPredicate(schema, binary.Right());
    if (left_atom && right_atom && left_atom->column >= 0 &&
        left_atom->column == right_atom->column) {
      if (left_atom->operation == BinaryOperation::kEquals) {
        return ValueSatisfies(left_atom->value, right_atom->operation,
                              right_atom->value)
                   ? right
                   : ClampProbability(left + right);
      }
      if (right_atom->operation == BinaryOperation::kEquals) {
        return ValueSatisfies(right_atom->value, left_atom->operation,
                              left_atom->value)
                   ? left
                   : ClampProbability(left + right);
      }
      return std::max(left, right);
    }
    return ClampProbability(left + right - (left * right));
  }
  if (binary.Op() == BinaryOperation::kXor) {
    const double left = EstimatePredicate(table, schema, binary.Left());
    const double right = EstimatePredicate(table, schema, binary.Right());
    return ClampProbability((left * (1 - right)) + (right * (1 - left)));
  }

  const bool left_column = binary.Left()->Type() == TypeTag::kColumnValue;
  const bool right_column = binary.Right()->Type() == TypeTag::kColumnValue;
  const bool left_constant = binary.Left()->Type() == TypeTag::kConstantValue;
  const bool right_constant = binary.Right()->Type() == TypeTag::kConstantValue;
  if (left_column && right_constant) {
    const int offset = ResolveStatsColumn(
        table, schema, binary.Left()->AsColumnValue().GetColumnName());
    if (offset < 0) {
      return 0.25;
    }
    return ColumnConstantSelectivity(
        table.Column(static_cast<size_t>(offset)), table.Rows(), binary.Op(),
        binary.Right()->AsConstantValue().GetValue());
  }
  if (left_constant && right_column) {
    const int offset = ResolveStatsColumn(
        table, schema, binary.Right()->AsColumnValue().GetColumnName());
    if (offset < 0) {
      return 0.25;
    }
    return ColumnConstantSelectivity(
        table.Column(static_cast<size_t>(offset)), table.Rows(),
        ReverseComparison(binary.Op()),
        binary.Left()->AsConstantValue().GetValue());
  }
  if (left_column && right_column && binary.Op() == BinaryOperation::kEquals) {
    const int left_offset = ResolveStatsColumn(
        table, schema, binary.Left()->AsColumnValue().GetColumnName());
    const int right_offset = ResolveStatsColumn(
        table, schema, binary.Right()->AsColumnValue().GetColumnName());
    if (left_offset < 0 || right_offset < 0 || table.Rows() == 0) {
      return 0.1;
    }
    const ColumnStats& left = table.Column(static_cast<size_t>(left_offset));
    const ColumnStats& right = table.Column(static_cast<size_t>(right_offset));
    if (left_offset == right_offset) {
      return static_cast<double>(left.NonNullCount()) /
             static_cast<double>(table.Rows());
    }
    const size_t max_distinct = std::max(left.Distinct(), right.Distinct());
    if (max_distinct == 0) {
      // Unmeasured columns (a computed projection column, a stats-less
      // schema): unknown distribution, not a proven non-match.
      if (left.Unmeasured() || right.Unmeasured()) {
        return 0.1;
      }
      return 0;
    }
    const double both_non_null = (static_cast<double>(left.NonNullCount()) /
                                  static_cast<double>(table.Rows())) *
                                 (static_cast<double>(right.NonNullCount()) /
                                  static_cast<double>(table.Rows()));
    return ClampProbability(both_non_null / static_cast<double>(max_distinct));
  }
  if (const auto cosine_bound =
          ExtractCosineDistanceBound(table, schema, predicate);
      cosine_bound.has_value()) {
    if (const std::optional<double> cosine_sel =
            EstimateCosineDistanceBound(*cosine_bound);
        cosine_sel.has_value()) {
      return *cosine_sel;
    }
  }
  return 0.25;
}

}  // namespace

double ColumnStats::EstimateEqual(const Value& raw_value) const {
  std::optional<Value> value = CoerceValue(raw_value, type_);
  if (!value || non_null_count_ == 0 || distinct_count_ == 0) {
    return 0;
  }
  *value = CompactValue(*value);
  for (const ValueFrequency& frequency : most_common_values_) {
    if (SameValue(frequency.value, *value)) {
      return static_cast<double>(frequency.count);
    }
  }
  for (const ValueFrequency& frequency : lowest_values_) {
    if (SameValue(frequency.value, *value)) {
      return static_cast<double>(frequency.count);
    }
  }
  for (const ValueFrequency& frequency : highest_values_) {
    if (SameValue(frequency.value, *value)) {
      return static_cast<double>(frequency.count);
    }
  }
  for (const HistogramBucket& bucket : histogram_) {
    if (CompareForOrderBy(*value, bucket.lower) < 0 ||
        CompareForOrderBy(bucket.upper, *value) < 0) {
      continue;
    }
    if (bucket.distinct == 0) {
      return 0;
    }
    return static_cast<double>(bucket.count) /
           static_cast<double>(bucket.distinct);
  }
  // Legacy varchar statistics do not have persisted boundaries.
  if (histogram_.empty()) {
    return static_cast<double>(non_null_count_) /
           static_cast<double>(distinct_count_);
  }
  return 0;
}

double ColumnStats::ClusteringStrength() const {
  if (!std::isfinite(correlation_)) {
    return 0.0;
  }
  return std::clamp(std::abs((2.0 * correlation_) - 1.0), 0.0, 1.0);
}

ColumnStats ColumnStats::UntransformedPrior() const {
  ColumnStats prior(*this);
  prior.histogram_.clear();
  prior.lowest_values_.clear();
  prior.highest_values_.clear();
  prior.most_common_values_.clear();
  prior.vector_stats_.reset();
  return prior;
}

bool ColumnStats::operator==(const ColumnStats& other) const {
  if (type_ != other.type_ || non_null_count_ != other.non_null_count_ ||
      null_count_ != other.null_count_ ||
      distinct_count_ != other.distinct_count_ ||
      histogram_ != other.histogram_ ||
      lowest_values_ != other.lowest_values_ ||
      highest_values_ != other.highest_values_ ||
      most_common_values_ != other.most_common_values_ ||
      correlation_ != other.correlation_ ||
      degree_l2_norm_ != other.degree_l2_norm_ ||
      degree_linf_norm_ != other.degree_linf_norm_ ||
      vector_stats_.has_value() != other.vector_stats_.has_value()) {
    return false;
  }
  if (!vector_stats_.has_value()) {
    return true;
  }
  const VectorColumnStatistics& a = *vector_stats_;
  const VectorColumnStatistics& b = *other.vector_stats_;
  if (a.dim != b.dim || a.total_rows != b.total_rows ||
      a.null_count != b.null_count || a.zero_count != b.zero_count ||
      a.sample_count != b.sample_count ||
      a.centroids.size() != b.centroids.size()) {
    return false;
  }
  for (size_t i = 0; i < a.centroids.size(); ++i) {
    const VectorCentroidStats& ca = a.centroids[i];
    const VectorCentroidStats& cb = b.centroids[i];
    if (ca.center != cb.center || ca.count != cb.count ||
        ca.max_euclid_dist != cb.max_euclid_dist ||
        ca.hist_bins != cb.hist_bins) {
      return false;
    }
  }
  return true;
}

double ColumnStats::EstimateJoinMatches(const ColumnStats& other,
                                        bool null_safe) const {
  const double cross = static_cast<double>(non_null_count_) *
                       static_cast<double>(other.non_null_count_);
  const double null_pairs = null_safe
                                ? static_cast<double>(null_count_) *
                                      static_cast<double>(other.null_count_)
                                : 0.0;
  if (cross == 0.0) {
    return null_pairs;
  }
  // Different domains need coercion-aware costing; retain the NDV fallback.
  if (type_ != other.type_) {
    const auto widest = static_cast<double>(
        std::max<size_t>({1, distinct_count_, other.distinct_count_}));
    return (cross / widest) + null_pairs;
  }
  if (!histogram_.empty() && !other.histogram_.empty() &&
      (CompareForOrderBy(histogram_.back().upper,
                         other.histogram_.front().lower) < 0 ||
       CompareForOrderBy(other.histogram_.back().upper,
                         histogram_.front().lower) < 0)) {
    return null_pairs;
  }
  std::vector<Value> tracked;
  const auto collect = [&](const std::vector<ValueFrequency>& values) {
    for (const auto& entry : values) {
      if (std::ranges::none_of(tracked, [&](const Value& value) {
            return SameValue(value, entry.value);
          })) {
        tracked.push_back(entry.value);
      }
    }
  };
  collect(most_common_values_);
  collect(other.most_common_values_);
  auto left_mass = static_cast<double>(non_null_count_);
  auto right_mass = static_cast<double>(other.non_null_count_);
  auto left_ndv = static_cast<double>(distinct_count_);
  auto right_ndv = static_cast<double>(other.distinct_count_);
  double pairs = 0.0;
  for (const Value& value : tracked) {
    const double l = std::min(left_mass, EstimateEqual(value));
    const double r = std::min(right_mass, other.EstimateEqual(value));
    pairs += l * r;
    left_mass -= l;
    right_mass -= r;
    left_ndv -= l > 0.0 ? 1.0 : 0.0;
    right_ndv -= r > 0.0 ? 1.0 : 0.0;
  }
  pairs += left_mass * right_mass / std::max({1.0, left_ndv, right_ndv});
  return std::clamp(pairs, 0.0, cross) + null_pairs;
}

double ColumnStats::DegreeL2Norm() const {
  // Never synthesize a Cauchy-Schwarz lower bound from MCVs and uniform tail
  // mass when the direct Lp measurement is absent or invalidated.
  return degree_l2_norm_ > 0.0 ? degree_l2_norm_ : 0.0;
}

double ColumnStats::DegreeLinfNorm() const {
  if (degree_linf_norm_ > 0.0) {
    return degree_linf_norm_;
  }
  if (!most_common_values_.empty()) {
    const auto most_frequent = std::ranges::max_element(most_common_values_, {},
                                                        &ValueFrequency::count);
    return static_cast<double>(most_frequent->count);
  }
  if (non_null_count_ > 0 && distinct_count_ >= non_null_count_) {
    return 1.0;
  }
  return 0.0;
}

double ColumnStats::EstimateLpJoinUpperBound(const ColumnStats& other,
                                             bool null_safe) const {
  const auto l1_l = static_cast<double>(non_null_count_);
  const auto l1_r = static_cast<double>(other.non_null_count_);
  const double null_pairs = null_safe
                                ? static_cast<double>(null_count_) *
                                      static_cast<double>(other.null_count_)
                                : 0.0;
  if (l1_l == 0.0 || l1_r == 0.0) {
    return null_pairs;
  }
  double bound = l1_l * l1_r;
  const double linf_l = DegreeLinfNorm();
  const double linf_r = other.DegreeLinfNorm();
  const double l2_l = DegreeL2Norm();
  const double l2_r = other.DegreeL2Norm();
  if (linf_r > 0.0) {
    bound = std::min(bound, l1_l * linf_r);
  }
  if (linf_l > 0.0) {
    bound = std::min(bound, linf_l * l1_r);
  }
  if (l2_l > 0.0 && l2_r > 0.0) {
    bound = std::min(bound, l2_l * l2_r);
  }
  return bound + null_pairs;
}

double TableStatistics::EstimateDistinctRows(
    const std::vector<size_t>& columns) const {
  if (row_count_ == 0) {
    return 0.0;
  }
  if (columns.empty()) {
    return 1.0;
  }
  std::vector<size_t> seen;
  seen.reserve(columns.size());
  std::vector<double> counts;
  const auto rows = static_cast<double>(row_count_);
  for (size_t column : columns) {
    if (column >= stats_->size()) {
      return rows;
    }
    if (std::ranges::find(seen, column) != seen.end()) {
      continue;
    }
    seen.push_back(column);
    const auto& stats = (*stats_)[column];
    const double ndv = static_cast<double>(stats.Distinct()) +
                       (stats.NullCount() > 0 ? 1.0 : 0.0);
    if (ndv == 0.0) {
      return rows;
    }
    counts.push_back(std::clamp(ndv, 1.0, rows));
  }
  std::ranges::sort(counts, std::greater<>());
  double estimate = 1.0, weight = 1.0;
  for (double ndv : counts) {
    estimate *= std::pow(ndv, weight);
    if (estimate >= rows) {
      return rows;
    }
    weight *= 0.5;
  }
  return estimate;
}

double ColumnStats::EstimateLessThan(const Value& raw_value) const {
  std::optional<Value> value = CoerceValue(raw_value, type_);
  if (!value || non_null_count_ == 0) {
    return 0;
  }
  *value = CompactValue(*value);
  // When the tracked value lists account for every non-NULL row (the
  // small-relation case: ANALYZE sampled the whole table, or a low-cardinality
  // column whose MCV list is uncapped), their exact counts answer range
  // questions precisely; interpolating a histogram bucket instead can
  // over- or under-estimate by whole rows and flip an index-vs-full-scan
  // decision. Partial coverage (large relations) falls through to the
  // histogram below. MCV, lowest and highest overlap on small tables, so
  // the union is deduplicated before the totals are compared.
  std::vector<const ValueFrequency*> tracked;
  tracked.reserve(most_common_values_.size() + lowest_values_.size() +
                  highest_values_.size());
  auto track = [&](const std::vector<ValueFrequency>& list) {
    for (const ValueFrequency& frequency : list) {
      bool seen = false;
      for (const ValueFrequency* kept : tracked) {
        if (SameValue(kept->value, frequency.value)) {
          seen = true;
          break;
        }
      }
      if (!seen) {
        tracked.push_back(&frequency);
      }
    }
  };
  track(most_common_values_);
  track(lowest_values_);
  track(highest_values_);
  double tracked_total = 0;
  for (const ValueFrequency* frequency : tracked) {
    tracked_total += static_cast<double>(frequency->count);
  }
  if (!tracked.empty() &&
      tracked_total >= static_cast<double>(non_null_count_)) {
    double exact = 0;
    for (const ValueFrequency* frequency : tracked) {
      if (CompareForOrderBy(frequency->value, *value) < 0) {
        exact += static_cast<double>(frequency->count);
      }
    }
    return std::clamp(exact, 0.0, static_cast<double>(non_null_count_));
  }
  if (histogram_.empty()) {
    return static_cast<double>(non_null_count_) * 0.5;
  }

  double result = 0;
  for (const HistogramBucket& bucket : histogram_) {
    if (CompareForOrderBy(*value, bucket.lower) <= 0) {
      break;
    }
    if (CompareForOrderBy(bucket.upper, *value) < 0) {
      result += static_cast<double>(bucket.count);
      continue;
    }
    if (CompareForOrderBy(*value, bucket.upper) == 0) {
      result += std::max(
          0.0, static_cast<double>(bucket.count) - EstimateEqual(*value));
      break;
    }
    const long double lower = Position(bucket.lower);
    const long double upper = Position(bucket.upper);
    const long double target = Position(*value);
    double fraction = 0.0;
    if (std::isfinite(lower) && std::isfinite(upper) && std::isfinite(target) &&
        upper > lower) {
      const auto raw_fraction =
          static_cast<double>((target - lower) / (upper - lower));
      if (std::isfinite(raw_fraction)) {
        fraction = std::clamp(raw_fraction, 0.0, 1.0);
      }
    } else if (bucket.distinct > 1) {
      fraction = 0.5;
    }
    result += static_cast<double>(bucket.count) * fraction;
    break;
  }
  return std::clamp(result, 0.0, static_cast<double>(non_null_count_));
}

double ColumnStats::EstimateRange(const std::optional<Value>& raw_lower,
                                  bool lower_inclusive,
                                  const std::optional<Value>& raw_upper,
                                  bool upper_inclusive) const {
  std::optional<Value> lower;
  std::optional<Value> upper;
  if (raw_lower) {
    lower = CoerceValue(*raw_lower, type_);
  }
  if (raw_upper) {
    upper = CoerceValue(*raw_upper, type_);
  }
  if ((raw_lower && !lower) || (raw_upper && !upper)) {
    return 0;
  }
  if (lower) {
    *lower = CompactValue(*lower);
  }
  if (upper) {
    *upper = CompactValue(*upper);
  }
  if (lower && upper && CompareForOrderBy(*upper, *lower) < 0) {
    return 0;
  }
  if (lower && upper && CompareForOrderBy(*lower, *upper) == 0) {
    return lower_inclusive && upper_inclusive ? EstimateEqual(*lower) : 0;
  }

  auto before_upper = static_cast<double>(non_null_count_);
  if (upper) {
    before_upper = EstimateLessThan(*upper);
    if (upper_inclusive) {
      before_upper += EstimateEqual(*upper);
    }
  }
  double before_lower = 0;
  if (lower) {
    before_lower = EstimateLessThan(*lower);
    if (!lower_inclusive) {
      before_lower += EstimateEqual(*lower);
    }
  }
  return std::clamp(before_upper - before_lower, 0.0,
                    static_cast<double>(non_null_count_));
}

ColumnStats& ColumnStats::operator*=(double multiplier) {
  non_null_count_ = ScaleCount(non_null_count_, multiplier);
  null_count_ = ScaleCount(null_count_, multiplier);
  const double distinct_multiplier =
      multiplier < 1 ? std::sqrt(std::max(0.0, multiplier)) : 1;
  distinct_count_ = std::min(non_null_count_,
                             ScaleCount(distinct_count_, distinct_multiplier));
  for (HistogramBucket& bucket : histogram_) {
    bucket.count = ScaleCount(bucket.count, multiplier);
    bucket.distinct = std::min(
        bucket.count, ScaleCount(bucket.distinct, distinct_multiplier));
  }
  const auto scale_frequencies = [&](std::vector<ValueFrequency>& values) {
    for (ValueFrequency& value : values) {
      value.count = ScaleCount(value.count, multiplier);
    }
  };
  scale_frequencies(lowest_values_);
  scale_frequencies(highest_values_);
  scale_frequencies(most_common_values_);
  if (non_null_count_ == 0) {
    degree_l2_norm_ = 0.0;
    degree_linf_norm_ = 0.0;
  } else {
    const auto nn = static_cast<double>(non_null_count_);
    if (degree_linf_norm_ > 0.0) {
      degree_linf_norm_ =
          std::clamp(degree_linf_norm_ * std::max(1.0, multiplier), 1.0, nn);
    }
    if (degree_l2_norm_ > 0.0) {
      if (multiplier >= 1.0) {
        degree_l2_norm_ =
            std::clamp(degree_l2_norm_ * multiplier, std::sqrt(nn), nn);
      } else {
        // Scaling down cannot shrink ||d||_2 linearly without risking an
        // unsound lower bound when a correlated filter preserves a hot key.
        degree_l2_norm_ = 0.0;
      }
    }
  }
  return *this;
}

void ColumnStats::Duplicate(size_t multiplier) {
  non_null_count_ =
      ScaleCount(non_null_count_, static_cast<double>(multiplier));
  null_count_ = ScaleCount(null_count_, static_cast<double>(multiplier));
  for (HistogramBucket& bucket : histogram_) {
    bucket.count = ScaleCount(bucket.count, static_cast<double>(multiplier));
  }
  const auto multiply_frequencies = [&](std::vector<ValueFrequency>& values) {
    for (ValueFrequency& value : values) {
      value.count = ScaleCount(value.count, static_cast<double>(multiplier));
    }
  };
  multiply_frequencies(lowest_values_);
  multiply_frequencies(highest_values_);
  multiply_frequencies(most_common_values_);
  const auto mult_d = static_cast<double>(multiplier);
  degree_l2_norm_ *= mult_d;
  degree_linf_norm_ *= mult_d;
}

ColumnStats ColumnStats::FromRawParts(
    ValueType type, size_t non_null_count, size_t null_count,
    size_t distinct_count, std::vector<HistogramBucket> histogram,
    std::vector<ValueFrequency> lowest_values,
    std::vector<ValueFrequency> highest_values,
    std::vector<ValueFrequency> most_common_values, double correlation) {
  ColumnStats stats(type);
  stats.non_null_count_ = non_null_count;
  stats.null_count_ = null_count;
  stats.distinct_count_ = distinct_count;
  stats.histogram_ = std::move(histogram);
  stats.lowest_values_ = std::move(lowest_values);
  stats.highest_values_ = std::move(highest_values);
  stats.most_common_values_ = std::move(most_common_values);
  stats.correlation_ =
      std::isfinite(correlation) ? std::clamp(correlation, 0.0, 1.0) : 0.0;
  CompactFrequencies(&stats.lowest_values_);
  CompactFrequencies(&stats.highest_values_);
  CompactFrequencies(&stats.most_common_values_);
  for (HistogramBucket& b : stats.histogram_) {
    b.lower = CompactValue(b.lower);
    b.upper = CompactValue(b.upper);
  }
  return stats;
}

TableStatistics::TableStatistics(const Schema& schema) {
  stats_->reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    stats_->emplace_back(schema.GetColumn(i).Type());
  }
}

namespace {
// T4493: istream window over borrowed bytes. The Decoder only pulls
// characters through the streambuf, so decoding a persisted stats blob no
// longer needs (a) the owned std::string copy nor (b) the stringstream's
// second internal copy of the payload.
class ViewStreambuf : public std::streambuf {
 public:
  explicit ViewStreambuf(std::string_view view) {
    char* begin = const_cast<char*>(view.data());  // NOLINT(readability)
    setg(begin, begin, begin + view.size());
  }
};
}  // namespace

std::optional<std::vector<ColumnStats>> DecodeTlcsColumnStats(
    std::string_view encoded, size_t column_count) {
  if (encoded.empty()) {
    return std::nullopt;
  }
  ViewStreambuf buffer(encoded);
  std::istream stream(&buffer);
  Decoder decoder(stream);
  uint64_t count = 0;
  decoder >> count;
  if (decoder.Failed() || count != column_count ||
      count > kMaxStatisticsColumns) {
    return std::nullopt;
  }
  std::vector<ColumnStats> columns(static_cast<size_t>(count));
  for (ColumnStats& column : columns) {
    column.DecodeFixedFields(decoder);
    double correlation = 1.0;
    decoder >> correlation;
    if (decoder.Failed() || !std::isfinite(correlation)) {
      return std::nullopt;
    }
    column.correlation_ = std::clamp(correlation, 0.0, 1.0);
    column.degree_l2_norm_ = 0.0;
    column.degree_linf_norm_ = 0.0;
  }
  if (decoder.Failed()) {
    return std::nullopt;
  }
  if (!decoder.AtEnd()) {
    uint64_t magic = 0;
    decoder >> magic;
    if (decoder.Failed() || magic != kTlcsStatsNormsMagic) {
      return std::nullopt;
    }
    for (ColumnStats& column : columns) {
      double l2 = 0.0;
      double linf = 0.0;
      decoder >> l2 >> linf;
      if (decoder.Failed() || !std::isfinite(l2) || l2 < 0.0 ||
          !std::isfinite(linf) || linf < 0.0) {
        return std::nullopt;
      }
      column.degree_l2_norm_ = l2;
      column.degree_linf_norm_ = linf;
    }
    if (decoder.Failed() || !decoder.AtEnd()) {
      return std::nullopt;
    }
  }
  return columns;
}

Status TableStatistics::Update(Transaction& txn, const Table& target) {
  const Schema& schema = target.GetSchema();
  // The generation window brackets the whole scan: a writer that enters or
  // leaves Table::Insert/Update/Delete while this loop runs moves the counter
  // away from `generation`, and a row that committed after the scan's snapshot
  // would be visible to a later reader without having been measured here.
  const uint64_t generation = target.LayoutGeneration();
  auto try_load_tlcs_stats = [&](std::string_view encoded,
                                 uint64_t total_rows) -> bool {
    if (encoded.empty() || generation == 0 || target.RowsRewrittenInPlace()) {
      return false;
    }
    auto decoded = DecodeTlcsColumnStats(encoded, schema.ColumnCount());
    if (decoded && target.LayoutGeneration() == generation) {
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        if (schema.GetColumn(i).IsVector() && total_rows > 0 &&
            !(*decoded)[i].VectorStats().has_value()) {
          return false;
        }
      }
      row_count_ = static_cast<size_t>(total_rows);
      stats_ = std::make_shared<std::vector<ColumnStats>>(std::move(*decoded));
      layout_generation_ = generation;
      return true;
    }
    return false;
  };
  if (std::shared_ptr<const LSTableStore> tlcs = target.GetLSTableStore();
      tlcs != nullptr && tlcs->is_persistent_tlcs &&
      tlcs->layout_generation == generation &&
      tlcs->first_pid == target.FirstPageId() &&
      try_load_tlcs_stats(tlcs->serialized_column_stats, tlcs->total_rows)) {
    return Status::kSuccess;
  }
  if (std::shared_ptr<const TlcsFile> tlcs_file = target.GetBackingTlcsStore();
      tlcs_file != nullptr && tlcs_file->LayoutGeneration() == generation &&
      tlcs_file->FirstPageId() == target.FirstPageId() &&
      try_load_tlcs_stats(tlcs_file->SerializedColumnStats(),
                          tlcs_file->TotalRows())) {
    return Status::kSuccess;
  }
  constexpr size_t kMaxVectorSampleRows = 4096;
  constexpr size_t kMaxVectorSampleTotalBytes = 4ULL * 1024 * 1024;
  struct VectorReservoir {
    explicit VectorReservoir(uint64_t seed_salt = 0)
        : rng(kStatisticsMagic ^ 0x9E3779B97F4A7C15ULL ^ seed_salt) {}
    std::vector<std::string> samples;
    uint64_t non_null_seen{0};
    uint64_t null_seen{0};
    bool overflowed{false};
    std::mt19937_64 rng;  // NOLINT(cert-msc32-c,cert-msc51-cpp)
  };

  const size_t col_count = schema.ColumnCount();
  std::vector<bool> is_vector_col(col_count, false);
  size_t total_vector_row_bytes = 0;
  for (size_t i = 0; i < col_count; ++i) {
    if (schema.GetColumn(i).IsVector()) {
      is_vector_col[i] = true;
      total_vector_row_bytes +=
          VectorPayloadBytes(schema.GetColumn(i).VectorDimension());
    }
  }
  size_t vector_sample_cap = kMaxVectorSampleRows;
  if (total_vector_row_bytes > 0) {
    vector_sample_cap = std::min(
        kMaxVectorSampleRows, std::max<size_t>(1, kMaxVectorSampleTotalBytes /
                                                      total_vector_row_bytes));
  }

  auto ingest_row =
      [&](const Row& row, std::vector<ColumnCollector>* target_collectors,
          std::vector<std::unique_ptr<VectorReservoir>>* target_reservoirs,
          size_t* target_rows) -> Status {
    if (row.Count() != col_count) {
      return StatusError(StatusCode::kCorrupt,
                         "row column count does not match table schema");
    }
    for (size_t i = 0; i < col_count; ++i) {
      if (!row[i].IsNull() && row[i].type != schema.GetColumn(i).Type()) {
        return StatusError(StatusCode::kCorrupt,
                           "row value type does not match table schema");
      }
    }
    ++(*target_rows);
    for (size_t i = 0; i < col_count; ++i) {
      (*target_collectors)[i].Add(row[i]);
      if (is_vector_col[i]) {
        VectorReservoir& res = *(*target_reservoirs)[i];
        if (row[i].IsNull()) {
          ++res.null_seen;
        } else {
          ++res.non_null_seen;
          if (res.samples.size() < vector_sample_cap) {
            res.samples.emplace_back(row[i].value.varchar_value);
          } else {
            res.overflowed = true;
            const auto slot = platform::UniformInt<uint64_t>(
                res.rng, 0, res.non_null_seen - 1);
            if (slot < vector_sample_cap) {
              res.samples[slot] = row[i].value.varchar_value;
            }
          }
        }
      }
    }
    return Status::kSuccess;
  };

  // Hold an outer table lease across BuildScanMorsels and all worker scans so
  // a concurrent DROP cannot commit between morsels.
  StatusOr<TableLease> scan_lease_or = target.AcquireLease(txn.ID());
  RETURN_IF_FAIL(scan_lease_or.GetStatus());
  std::optional<TableLease> scan_lease(scan_lease_or.MoveValue());
  Status morsel_status = Status::kSuccess;
  const std::vector<Table::ScanMorsel> morsels =
      target.BuildScanMorsels(txn, /*pages_per_morsel=*/8, &morsel_status);
  RETURN_IF_FAIL(morsel_status);

  const size_t nworkers =
      morsels.size() >= 2 ? ParallelWorkerCount(morsels.size()) : 1;

  // Collect into locals first so any malformed row leaves the previous
  // statistics intact instead of publishing a partial rebuild.
  std::vector<ColumnCollector> collectors;
  std::vector<std::unique_ptr<VectorReservoir>> vector_reservoirs(col_count);
  size_t scanned_rows = 0;

  if (nworkers <= 1) {
    collectors.reserve(col_count);
    for (size_t i = 0; i < col_count; ++i) {
      const tinylamb::Column& col = schema.GetColumn(i);
      collectors.emplace_back(col.Type(), /*seed_salt=*/0, col.GetCollation());
      if (is_vector_col[i]) {
        vector_reservoirs[i] = std::make_unique<VectorReservoir>();
      }
    }
    Iterator iterator = target.BeginFullScan(txn);
    for (; iterator.IsValid(); ++iterator) {
      RETURN_IF_FAIL(ingest_row(*iterator, &collectors, &vector_reservoirs,
                                &scanned_rows));
    }
    RETURN_IF_FAIL(iterator.GetStatus());
  } else {
    struct alignas(64) WorkerState {
      std::vector<ColumnCollector> collectors;
      std::vector<std::unique_ptr<VectorReservoir>> vector_reservoirs;
      size_t scanned_rows{0};
      Status status{Status::kSuccess};
    };
    std::vector<WorkerState> workers(nworkers);
    for (size_t w = 0; w < nworkers; ++w) {
      const uint64_t salt = static_cast<uint64_t>(w) * 0xBF58476D1CE4E5B9ULL;
      workers[w].collectors.reserve(col_count);
      workers[w].vector_reservoirs.resize(col_count);
      for (size_t i = 0; i < col_count; ++i) {
        const tinylamb::Column& col = schema.GetColumn(i);
        workers[w].collectors.emplace_back(col.Type(), salt,
                                           col.GetCollation());
        if (is_vector_col[i]) {
          workers[w].vector_reservoirs[i] =
              std::make_unique<VectorReservoir>(salt);
        }
      }
    }
    std::atomic<bool> failed{false};
    RETURN_IF_FAIL(RunParallelTasks(nworkers, [&](size_t w) {
      const size_t m_begin = (w * morsels.size()) / nworkers;
      const size_t m_end = ((w + 1) * morsels.size()) / nworkers;
      WorkerState& ws = workers[w];
      for (size_t m = m_begin;
           m < m_end && !failed.load(std::memory_order_relaxed); ++m) {
        Iterator iterator = target.BeginMorselScan(txn, morsels[m]);
        for (; iterator.IsValid() && !failed.load(std::memory_order_relaxed);
             ++iterator) {
          const Status st = ingest_row(*iterator, &ws.collectors,
                                       &ws.vector_reservoirs, &ws.scanned_rows);
          if (st != Status::kSuccess) {
            ws.status = st;
            failed.store(true, std::memory_order_relaxed);
            return;
          }
        }
        if (failed.load(std::memory_order_relaxed)) {
          return;
        }
        const Status it_st = iterator.GetStatus();
        if (it_st != Status::kSuccess) {
          ws.status = it_st;
          failed.store(true, std::memory_order_relaxed);
          return;
        }
      }
    }));
    for (const WorkerState& ws : workers) {
      RETURN_IF_FAIL(ws.status);
    }
    collectors = std::move(workers[0].collectors);
    vector_reservoirs = std::move(workers[0].vector_reservoirs);
    scanned_rows = workers[0].scanned_rows;
    for (size_t w = 1; w < nworkers; ++w) {
      scanned_rows += workers[w].scanned_rows;
      for (size_t i = 0; i < col_count; ++i) {
        collectors[i].MergeOrdered(std::move(workers[w].collectors[i]));
        if (is_vector_col[i]) {
          VectorReservoir& dst = *vector_reservoirs[i];
          VectorReservoir& src = *workers[w].vector_reservoirs[i];
          const uint64_t n1 = dst.non_null_seen;
          const uint64_t n2 = src.non_null_seen;
          dst.null_seen += src.null_seen;
          dst.non_null_seen = n1 + n2;
          if (dst.non_null_seen > vector_sample_cap) {
            dst.overflowed = true;
          } else {
            dst.overflowed = dst.overflowed || src.overflowed;
          }
          MergeUniformReservoir(&dst.samples, static_cast<size_t>(n1),
                                &src.samples, static_cast<size_t>(n2),
                                vector_sample_cap, &dst.rng);
        }
      }
    }
  }

  std::vector<ColumnStats> rebuilt;
  rebuilt.reserve(col_count);
  std::vector<size_t> streaming_cols;
  std::vector<std::optional<VectorColumnStatistics>> streaming_stats(col_count);
  for (size_t i = 0; i < col_count; ++i) {
    CollectedColumn collected = collectors[i].Finish();
    ColumnStats stats(schema.GetColumn(i).Type());
    stats.non_null_count_ = collected.non_null_count;
    stats.null_count_ = collected.null_count;
    stats.distinct_count_ = collected.distinct_count;
    stats.histogram_ = std::move(collected.histogram);
    stats.lowest_values_ = std::move(collected.lowest);
    stats.highest_values_ = std::move(collected.highest);
    stats.most_common_values_ = std::move(collected.most_common);
    stats.correlation_ = collected.correlation;
    stats.degree_l2_norm_ = collected.degree_l2_norm;
    stats.degree_linf_norm_ = collected.degree_linf_norm;
    if (is_vector_col[i] && scanned_rows > 0) {
      VectorReservoir& res = *vector_reservoirs[i];
      StatusOr<VectorColumnStatistics> vs_or =
          VectorColumnStatistics::BuildCentroidsFromSample(
              schema.GetColumn(i).VectorDimension(), res.samples,
              VectorColumnStatistics::kDefaultByteBudget);
      if (vs_or.HasValue()) {
        if (!res.overflowed) {
          VectorColumnStatistics vs = vs_or.MoveValue();
          vs.total_rows = res.null_seen;
          vs.null_count = res.null_seen;
          bool ok = true;
          for (const std::string& payload : res.samples) {
            if (vs.AccumulateRow(std::string_view(payload)) !=
                Status::kSuccess) {
              ok = false;
              break;
            }
          }
          if (ok && !vs.centroids.empty()) {
            for (const std::string& payload : res.samples) {
              if (vs.AccumulateHistogramRow(std::string_view(payload)) !=
                  Status::kSuccess) {
                ok = false;
                break;
              }
            }
          }
          if (ok) {
            stats.vector_stats_ = std::move(vs);
          }
        } else {
          streaming_stats[i] = vs_or.MoveValue();
          streaming_cols.push_back(i);
        }
      }
      // Free reservoir sample memory before any streaming pass.
      std::vector<std::string>().swap(res.samples);
    }
    rebuilt.push_back(std::move(stats));
  }
  if (!streaming_cols.empty()) {
    if (nworkers <= 1) {
      Iterator pass1 = target.BeginFullScan(txn);
      for (; pass1.IsValid(); ++pass1) {
        const Row& row = *pass1;
        if (row.Count() != col_count) {
          return StatusError(StatusCode::kCorrupt,
                             "row column count does not match table schema");
        }
        for (const size_t col_idx : streaming_cols) {
          if (!streaming_stats[col_idx].has_value()) {
            continue;
          }
          const std::optional<std::string_view> payload =
              row[col_idx].IsNull() ? std::nullopt
                                    : std::optional<std::string_view>(
                                          row[col_idx].value.varchar_value);
          if (streaming_stats[col_idx]->AccumulateRow(payload) !=
              Status::kSuccess) {
            streaming_stats[col_idx].reset();
          }
        }
      }
      RETURN_IF_FAIL(pass1.GetStatus());
    } else {
      struct alignas(64) VecPassState {
        std::vector<std::optional<VectorColumnStatistics>> stats;
        Status status{Status::kSuccess};
      };
      std::vector<VecPassState> pass_states(nworkers);
      for (size_t w = 0; w < nworkers; ++w) {
        pass_states[w].stats = streaming_stats;
      }
      std::atomic<bool> failed{false};
      RETURN_IF_FAIL(RunParallelTasks(nworkers, [&](size_t w) {
        const size_t m_begin = (w * morsels.size()) / nworkers;
        const size_t m_end = ((w + 1) * morsels.size()) / nworkers;
        VecPassState& ps = pass_states[w];
        for (size_t m = m_begin;
             m < m_end && !failed.load(std::memory_order_relaxed); ++m) {
          Iterator it = target.BeginMorselScan(txn, morsels[m]);
          for (; it.IsValid() && !failed.load(std::memory_order_relaxed);
               ++it) {
            const Row& row = *it;
            if (row.Count() != col_count) {
              ps.status =
                  StatusError(StatusCode::kCorrupt,
                              "row column count does not match table schema");
              failed.store(true, std::memory_order_relaxed);
              return;
            }
            for (const size_t col_idx : streaming_cols) {
              if (!ps.stats[col_idx].has_value()) {
                continue;
              }
              const std::optional<std::string_view> payload =
                  row[col_idx].IsNull() ? std::nullopt
                                        : std::optional<std::string_view>(
                                              row[col_idx].value.varchar_value);
              if (ps.stats[col_idx]->AccumulateRow(payload) !=
                  Status::kSuccess) {
                ps.stats[col_idx].reset();
              }
            }
          }
          if (failed.load(std::memory_order_relaxed)) {
            return;
          }
          const Status it_st = it.GetStatus();
          if (it_st != Status::kSuccess) {
            ps.status = it_st;
            failed.store(true, std::memory_order_relaxed);
            return;
          }
        }
      }));
      for (const VecPassState& ps : pass_states) {
        RETURN_IF_FAIL(ps.status);
      }
      for (const size_t col_idx : streaming_cols) {
        bool ok = true;
        for (size_t w = 0; w < nworkers; ++w) {
          if (!pass_states[w].stats[col_idx].has_value()) {
            ok = false;
            break;
          }
        }
        if (!ok) {
          streaming_stats[col_idx].reset();
          continue;
        }
        VectorColumnStatistics merged =
            std::move(*pass_states[0].stats[col_idx]);
        for (size_t w = 1; w < nworkers; ++w) {
          const VectorColumnStatistics& src = *pass_states[w].stats[col_idx];
          merged.total_rows += src.total_rows;
          merged.null_count += src.null_count;
          merged.zero_count += src.zero_count;
          for (size_t c = 0; c < merged.centroids.size(); ++c) {
            merged.centroids[c].count += src.centroids[c].count;
            merged.centroids[c].max_euclid_dist =
                std::max(merged.centroids[c].max_euclid_dist,
                         src.centroids[c].max_euclid_dist);
          }
        }
        streaming_stats[col_idx] = std::move(merged);
      }
    }

    bool need_hist_pass = false;
    for (const size_t col_idx : streaming_cols) {
      if (streaming_stats[col_idx].has_value() &&
          !streaming_stats[col_idx]->centroids.empty()) {
        need_hist_pass = true;
        break;
      }
    }
    if (need_hist_pass) {
      if (nworkers <= 1) {
        Iterator pass2 = target.BeginFullScan(txn);
        for (; pass2.IsValid(); ++pass2) {
          const Row& row = *pass2;
          if (row.Count() != col_count) {
            return StatusError(StatusCode::kCorrupt,
                               "row column count does not match table schema");
          }
          for (const size_t col_idx : streaming_cols) {
            if (!streaming_stats[col_idx].has_value() ||
                streaming_stats[col_idx]->centroids.empty()) {
              continue;
            }
            const std::optional<std::string_view> payload =
                row[col_idx].IsNull() ? std::nullopt
                                      : std::optional<std::string_view>(
                                            row[col_idx].value.varchar_value);
            if (streaming_stats[col_idx]->AccumulateHistogramRow(payload) !=
                Status::kSuccess) {
              streaming_stats[col_idx].reset();
            }
          }
        }
        RETURN_IF_FAIL(pass2.GetStatus());
      } else {
        struct alignas(64) VecHistState {
          std::vector<std::optional<VectorColumnStatistics>> stats;
          Status status{Status::kSuccess};
        };
        std::vector<VecHistState> hist_states(nworkers);
        for (size_t w = 0; w < nworkers; ++w) {
          hist_states[w].stats = streaming_stats;
        }
        std::atomic<bool> failed{false};
        RETURN_IF_FAIL(RunParallelTasks(nworkers, [&](size_t w) {
          const size_t m_begin = (w * morsels.size()) / nworkers;
          const size_t m_end = ((w + 1) * morsels.size()) / nworkers;
          VecHistState& hs = hist_states[w];
          for (size_t m = m_begin;
               m < m_end && !failed.load(std::memory_order_relaxed); ++m) {
            Iterator it = target.BeginMorselScan(txn, morsels[m]);
            for (; it.IsValid() && !failed.load(std::memory_order_relaxed);
                 ++it) {
              const Row& row = *it;
              if (row.Count() != col_count) {
                hs.status =
                    StatusError(StatusCode::kCorrupt,
                                "row column count does not match table schema");
                failed.store(true, std::memory_order_relaxed);
                return;
              }
              for (const size_t col_idx : streaming_cols) {
                if (!hs.stats[col_idx].has_value() ||
                    hs.stats[col_idx]->centroids.empty()) {
                  continue;
                }
                const std::optional<std::string_view> payload =
                    row[col_idx].IsNull()
                        ? std::nullopt
                        : std::optional<std::string_view>(
                              row[col_idx].value.varchar_value);
                if (hs.stats[col_idx]->AccumulateHistogramRow(payload) !=
                    Status::kSuccess) {
                  hs.stats[col_idx].reset();
                }
              }
            }
            if (failed.load(std::memory_order_relaxed)) {
              return;
            }
            const Status it_st = it.GetStatus();
            if (it_st != Status::kSuccess) {
              hs.status = it_st;
              failed.store(true, std::memory_order_relaxed);
              return;
            }
          }
        }));
        for (const VecHistState& hs : hist_states) {
          RETURN_IF_FAIL(hs.status);
        }
        for (const size_t col_idx : streaming_cols) {
          if (!streaming_stats[col_idx].has_value() ||
              streaming_stats[col_idx]->centroids.empty()) {
            continue;
          }
          bool ok = true;
          for (size_t w = 0; w < nworkers; ++w) {
            if (!hist_states[w].stats[col_idx].has_value()) {
              ok = false;
              break;
            }
          }
          if (!ok) {
            streaming_stats[col_idx].reset();
            continue;
          }
          VectorColumnStatistics& dst = *streaming_stats[col_idx];
          for (size_t w = 0; w < nworkers; ++w) {
            const VectorColumnStatistics& src = *hist_states[w].stats[col_idx];
            for (size_t c = 0; c < dst.centroids.size(); ++c) {
              for (size_t b = 0; b < VectorCentroidStats::kHistogramBins; ++b) {
                dst.centroids[c].hist_bins[b] += src.centroids[c].hist_bins[b];
              }
            }
          }
        }
      }
    }
    for (const size_t col_idx : streaming_cols) {
      if (streaming_stats[col_idx].has_value()) {
        rebuilt[col_idx].vector_stats_ = std::move(*streaming_stats[col_idx]);
      }
    }
  }
  scan_lease.reset();
  const bool stable =
      generation != 0 && target.LayoutGeneration() == generation;
  row_count_ = scanned_rows;
  stats_ = std::make_shared<std::vector<ColumnStats>>(std::move(rebuilt));
  layout_generation_ = stable ? generation : 0;
  if (stable && !target.RowsRewrittenInPlace()) {
    const auto existing = target.GetLSTableStore();
    if (existing == nullptr || !existing->is_persistent_tlcs ||
        existing->layout_generation != generation) {
      std::ignore = target.RebuildLSTableStore(txn);
    }
  }
  return Status::kSuccess;
}

double TableStatistics::EstimateSelectivity(const Schema& schema,
                                            const Expression& predicate) const {
  if (row_count_ == 0) {
    return 0;
  }
  return ClampProbability(EstimatePredicate(*this, schema, predicate));
}

double TableStatistics::ReductionFactor(const Schema& schema,
                                        const Expression& predicate) const {
  const double selectivity = EstimateSelectivity(schema, predicate);
  if (selectivity <= 0) {
    return std::numeric_limits<double>::max();
  }
  return std::max(1.0, 1.0 / selectivity);
}

double TableStatistics::EstimateCount(int column_index, const Value& from,
                                      const Value& to) const {
  const bool index_valid =
      column_index >= 0 && static_cast<size_t>(column_index) < stats_->size();
  CHECK_MSG(index_valid, "statistics column index");
  if (!index_valid) {
    return 0;
  }
  const ColumnStats& column_stats =
      (*stats_)[static_cast<size_t>(column_index)];
  std::optional<Value> lower;
  std::optional<Value> upper;
  if (!from.IsNull()) {
    lower = CoerceValue(from, column_stats.Type());
    if (!lower) {
      return 0;
    }
  }
  if (!to.IsNull()) {
    upper = CoerceValue(to, column_stats.Type());
    if (!upper) {
      return 0;
    }
  }
  if (!lower && !upper) {
    return static_cast<double>(row_count_);
  }
  if (lower && upper && *upper < *lower) {
    // An inverted range (e.g. BETWEEN 9 AND 3) is legitimately empty: report
    // zero instead of swapping, matching ColumnStats::EstimateRange and the
    // scan iterators (which yield no rows for such bounds).
    return 0;
  }
  if (column_stats.Unmeasured()) {
    // No measured distribution: a neutral third of the table instead of a
    // "proven empty" zero that would make every range access look free.
    return static_cast<double>(row_count_) / 3.0;
  }
  return column_stats.EstimateRange(lower, true, upper, true);
}

TableStatistics TableStatistics::TransformBy(int column_index,
                                             const Value& from,
                                             const Value& to) const {
  TableStatistics result(*this);
  const double estimated = EstimateCount(column_index, from, to);
  const double multiplier =
      row_count_ == 0 ? 0 : estimated / static_cast<double>(row_count_);
  result.row_count_ = ScaleCount(row_count_, multiplier);
  for (ColumnStats& stats : result.MutableColumns()) {
    stats *= multiplier;
  }
  // A rewritten column no longer describes the stored values, so the physical
  // clustering proof cannot travel with it.
  result.layout_generation_ = 0;
  return result;
}

namespace {

enum class NullConstraint : uint8_t {
  kNone,
  kMustBeNull,
  kMustBeNonNull,
  kContradiction,
};

void MergeNullConstraint(NullConstraint* dst, NullConstraint incoming) {
  if (incoming == NullConstraint::kNone ||
      *dst == NullConstraint::kContradiction) {
    return;
  }
  if (*dst == NullConstraint::kNone) {
    *dst = incoming;
    return;
  }
  if (*dst != incoming) {
    *dst = NullConstraint::kContradiction;
  }
}

bool IsStrictNullRejectingComparison(BinaryOperation op) {
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

// NOLINTNEXTLINE(misc-no-recursion)
void CollectNullConstraints(const TableStatistics& table, const Schema& schema,
                            const Expression& predicate,
                            std::vector<NullConstraint>* out) {
  if (!predicate) {
    return;
  }
  if (predicate->Type() == TypeTag::kUnaryExp) {
    const auto& unary = predicate->AsUnaryExpression();
    if (unary.Op() == UnaryOperation::kIsNull ||
        unary.Op() == UnaryOperation::kIsNotNull) {
      if (unary.Child() && unary.Child()->Type() == TypeTag::kColumnValue) {
        const int offset = ResolveStatsColumn(
            table, schema, unary.Child()->AsColumnValue().GetColumnName());
        if (offset >= 0 && static_cast<size_t>(offset) < out->size()) {
          MergeNullConstraint(&(*out)[static_cast<size_t>(offset)],
                              unary.Op() == UnaryOperation::kIsNull
                                  ? NullConstraint::kMustBeNull
                                  : NullConstraint::kMustBeNonNull);
        }
      }
      return;
    }
    if (unary.Op() == UnaryOperation::kNot && unary.Child() &&
        unary.Child()->Type() == TypeTag::kUnaryExp) {
      const auto& inner = unary.Child()->AsUnaryExpression();
      if ((inner.Op() == UnaryOperation::kIsNull ||
           inner.Op() == UnaryOperation::kIsNotNull) &&
          inner.Child() && inner.Child()->Type() == TypeTag::kColumnValue) {
        const int offset = ResolveStatsColumn(
            table, schema, inner.Child()->AsColumnValue().GetColumnName());
        if (offset >= 0 && static_cast<size_t>(offset) < out->size()) {
          MergeNullConstraint(&(*out)[static_cast<size_t>(offset)],
                              inner.Op() == UnaryOperation::kIsNull
                                  ? NullConstraint::kMustBeNonNull
                                  : NullConstraint::kMustBeNull);
        }
      }
    }
    return;
  }
  if (predicate->Type() == TypeTag::kInExp) {
    const auto& in = predicate->AsInExpression();
    if (in.child_ && in.child_->Type() == TypeTag::kColumnValue) {
      const int offset = ResolveStatsColumn(
          table, schema, in.child_->AsColumnValue().GetColumnName());
      if (offset >= 0 && static_cast<size_t>(offset) < out->size()) {
        MergeNullConstraint(&(*out)[static_cast<size_t>(offset)],
                            NullConstraint::kMustBeNonNull);
      }
    }
    return;
  }
  if (predicate->Type() != TypeTag::kBinaryExp) {
    return;
  }
  const auto& binary = predicate->AsBinaryExpression();
  if (binary.Op() == BinaryOperation::kAnd) {
    CollectNullConstraints(table, schema, binary.Left(), out);
    CollectNullConstraints(table, schema, binary.Right(), out);
    return;
  }
  if (IsStrictNullRejectingComparison(binary.Op())) {
    if (binary.Left() && binary.Left()->Type() == TypeTag::kColumnValue) {
      const int offset = ResolveStatsColumn(
          table, schema, binary.Left()->AsColumnValue().GetColumnName());
      if (offset >= 0 && static_cast<size_t>(offset) < out->size()) {
        MergeNullConstraint(&(*out)[static_cast<size_t>(offset)],
                            NullConstraint::kMustBeNonNull);
      }
    }
    if (binary.Right() && binary.Right()->Type() == TypeTag::kColumnValue) {
      const int offset = ResolveStatsColumn(
          table, schema, binary.Right()->AsColumnValue().GetColumnName());
      if (offset >= 0 && static_cast<size_t>(offset) < out->size()) {
        MergeNullConstraint(&(*out)[static_cast<size_t>(offset)],
                            NullConstraint::kMustBeNonNull);
      }
    }
  }
}

}  // namespace

TableStatistics TableStatistics::Filter(const Schema& schema,
                                        const Expression& predicate) const {
  TableStatistics result(*this);
  std::vector<NullConstraint> null_constraints(stats_->size(),
                                               NullConstraint::kNone);
  CollectNullConstraints(*this, schema, predicate, &null_constraints);
  const bool has_contradiction = std::any_of(
      null_constraints.begin(), null_constraints.end(),
      [](NullConstraint c) { return c == NullConstraint::kContradiction; });
  const double multiplier =
      has_contradiction ? 0.0 : EstimateSelectivity(schema, predicate);
  result.row_count_ = ScaleCount(row_count_, multiplier);
  auto& mutable_cols = result.MutableColumns();
  for (size_t i = 0; i < mutable_cols.size(); ++i) {
    ColumnStats& stats = mutable_cols[i];
    const ColumnStats& orig = (*stats_)[i];
    switch (null_constraints[i]) {
      case NullConstraint::kNone:
        stats *= multiplier;
        break;
      case NullConstraint::kContradiction:
        stats *= 0.0;
        stats.histogram_.clear();
        stats.lowest_values_.clear();
        stats.highest_values_.clear();
        stats.most_common_values_.clear();
        stats.vector_stats_.reset();
        break;
      case NullConstraint::kMustBeNull:
        // Every surviving row is NULL in this column.
        stats.non_null_count_ = 0;
        stats.null_count_ = result.row_count_;
        stats.distinct_count_ = 0;
        stats.histogram_.clear();
        stats.lowest_values_.clear();
        stats.highest_values_.clear();
        stats.most_common_values_.clear();
        stats.vector_stats_.reset();
        break;
      case NullConstraint::kMustBeNonNull:
        // Every surviving row is non-NULL in this column; renormalize the
        // non-NULL distribution directly instead of shrinking it by the
        // table-wide selectivity (which would leave ghost NULL mass behind).
        if (orig.Unmeasured()) {
          stats *= multiplier;
        } else if (orig.non_null_count_ == 0 || result.row_count_ == 0) {
          stats.non_null_count_ = 0;
          stats.null_count_ = 0;
          stats.distinct_count_ = 0;
          stats.histogram_.clear();
          stats.lowest_values_.clear();
          stats.highest_values_.clear();
          stats.most_common_values_.clear();
          stats.vector_stats_.reset();
        } else {
          const double non_null_scale =
              std::min(1.0, static_cast<double>(result.row_count_) /
                                static_cast<double>(orig.non_null_count_));
          stats *= non_null_scale;
          stats.non_null_count_ = result.row_count_;
          stats.null_count_ = 0;
          stats.distinct_count_ =
              std::min(stats.distinct_count_, stats.non_null_count_);
        }
        break;
    }
  }
  // The estimate is a projection of this table, not the table itself: a
  // clustering claim must be re-derived from a fresh measurement.
  result.layout_generation_ = 0;
  return result;
}

TableStatistics TableStatistics::ScaleToRows(size_t rows) const {
  TableStatistics result(*this);
  const double multiplier =
      row_count_ == 0
          ? 0
          : static_cast<double>(rows) / static_cast<double>(row_count_);
  result.row_count_ = rows;
  for (ColumnStats& stats : result.MutableColumns()) {
    stats *= multiplier;
  }
  result.layout_generation_ = 0;
  return result;
}

TableStatistics TableStatistics::ScaleCardinality(size_t rows) const {
  TableStatistics result(Schema("", {}));
  result.row_count_ = rows;
  const double multiplier =
      row_count_ == 0
          ? 0
          : static_cast<double>(rows) / static_cast<double>(row_count_);
  const double distinct_multiplier =
      multiplier < 1 ? std::sqrt(std::max(0.0, multiplier)) : 1;
  result.stats_->reserve(stats_->size());
  for (const ColumnStats& stats : *stats_) {
    ColumnStats scaled;
    scaled.type_ = stats.type_;
    scaled.non_null_count_ = ScaleCount(stats.non_null_count_, multiplier);
    scaled.null_count_ = ScaleCount(stats.null_count_, multiplier);
    scaled.distinct_count_ =
        std::min(scaled.non_null_count_,
                 ScaleCount(stats.distinct_count_, distinct_multiplier));
    scaled.correlation_ = stats.correlation_;
    if (scaled.non_null_count_ > 0) {
      const auto nn = static_cast<double>(scaled.non_null_count_);
      const double orig_linf = stats.DegreeLinfNorm();
      if (orig_linf > 0.0) {
        scaled.degree_linf_norm_ =
            std::clamp(orig_linf * std::max(1.0, multiplier), 1.0, nn);
      }
      const double orig_l2 = stats.DegreeL2Norm();
      if (orig_l2 > 0.0 && multiplier >= 1.0) {
        scaled.degree_l2_norm_ =
            std::clamp(orig_l2 * multiplier, std::sqrt(nn), nn);
      }
    }
    result.stats_->push_back(std::move(scaled));
  }
  return result;
}

void TableStatistics::Concat(const TableStatistics& rhs) {
  if (stats_->empty()) {
    row_count_ = rhs.row_count_;
  }
  auto source = rhs.stats_;
  auto& columns = MutableColumns();
  columns.insert(columns.end(), source->begin(), source->end());
  // Two row sources are not one table's chain: no clustering proof survives.
  layout_generation_ = 0;
}

void TableStatistics::Assign(size_t rows, std::vector<ColumnStats> columns,
                             uint64_t layout_generation) {
  row_count_ = rows;
  stats_ = std::make_shared<std::vector<ColumnStats>>(std::move(columns));
  layout_generation_ = layout_generation;
}

TableStatistics TableStatistics::operator*(size_t multiplier) const {
  TableStatistics result(*this);
  result.row_count_ =
      ScaleCount(result.row_count_, static_cast<double>(multiplier));
  for (ColumnStats& stats : result.MutableColumns()) {
    stats.Duplicate(multiplier);
  }
  result.layout_generation_ = 0;
  return result;
}

Encoder& operator<<(Encoder& encoder, const ValueFrequency& frequency) {
  encoder << frequency.value << static_cast<uint64_t>(frequency.count);
  return encoder;
}

Decoder& operator>>(Decoder& decoder, ValueFrequency& frequency) {
  uint64_t count = 0;
  decoder >> frequency.value >> count;
  frequency.count = count;
  return decoder;
}

Encoder& operator<<(Encoder& encoder, const HistogramBucket& bucket) {
  encoder << bucket.lower << bucket.upper << static_cast<uint64_t>(bucket.count)
          << static_cast<uint64_t>(bucket.distinct);
  return encoder;
}

Decoder& operator>>(Decoder& decoder, HistogramBucket& bucket) {
  uint64_t count = 0;
  uint64_t distinct = 0;
  decoder >> bucket.lower >> bucket.upper >> count >> distinct;
  bucket.count = count;
  bucket.distinct = distinct;
  return decoder;
}

void ColumnStats::EncodeFixedFieldsAndCorrelation(Encoder& encoder) const {
  encoder << type_ << static_cast<uint64_t>(non_null_count_)
          << static_cast<uint64_t>(null_count_)
          << static_cast<uint64_t>(distinct_count_) << histogram_
          << lowest_values_ << highest_values_ << most_common_values_
          << correlation_;
}

Encoder& operator<<(Encoder& encoder, const ColumnStats& stats) {
  stats.EncodeFixedFieldsAndCorrelation(encoder);
  std::string blob;
  if (stats.vector_stats_.has_value()) {
    if (stats.vector_stats_->Serialize(&blob) != Status::kSuccess) {
      blob.clear();
    }
  }
  encoder << blob << stats.degree_l2_norm_ << stats.degree_linf_norm_;
  return encoder;
}

void ColumnStats::DecodeFixedFields(Decoder& decoder) {
  uint64_t non_null = 0;
  uint64_t nulls = 0;
  uint64_t distinct = 0;
  decoder >> type_ >> non_null >> nulls >> distinct >> histogram_ >>
      lowest_values_ >> highest_values_ >> most_common_values_;
  non_null_count_ = non_null;
  null_count_ = nulls;
  distinct_count_ = distinct;
}

Decoder& operator>>(Decoder& decoder, ColumnStats& stats) {
  stats.DecodeFixedFields(decoder);
  // Payloads written before the correlation field carry no trailing bytes;
  // keep them readable with the neutral (fully clustered) default.  AtEnd
  // is the right probe here because the ColumnStats IS the whole payload.
  stats.correlation_ = 1.0;
  stats.degree_l2_norm_ = 0.0;
  stats.degree_linf_norm_ = 0.0;
  stats.vector_stats_.reset();
  if (!decoder.AtEnd()) {
    double correlation = 1.0;
    decoder >> correlation;
    if (!decoder.Failed()) {
      if (!std::isfinite(correlation)) {
        decoder.Fail();
        stats.correlation_ = 0.0;
      } else {
        stats.correlation_ = std::clamp(correlation, 0.0, 1.0);
      }
    }
    if (!decoder.Failed() && !decoder.AtEnd()) {
      std::string blob;
      decoder >> blob;
      if (!decoder.Failed() && !blob.empty()) {
        StatusOr<VectorColumnStatistics> vs_or =
            VectorColumnStatistics::Deserialize(blob);
        if (!vs_or.HasValue()) {
          decoder.Fail();
        } else {
          stats.vector_stats_ = vs_or.MoveValue();
        }
      }
    }
    if (!decoder.Failed() && !decoder.AtEnd()) {
      double l2 = 0.0;
      double linf = 0.0;
      decoder >> l2 >> linf;
      if (!decoder.Failed()) {
        if (!std::isfinite(l2) || l2 < 0.0 || !std::isfinite(linf) ||
            linf < 0.0) {
          decoder.Fail();
        } else {
          stats.degree_l2_norm_ = l2;
          stats.degree_linf_norm_ = linf;
        }
      }
    }
  }
  return decoder;
}

Encoder& operator<<(Encoder& encoder, const TableStatistics& stats) {
  // Callers must keep stats_->size() <= kMaxStatisticsColumns: the decoder
  // enforces that bound on readback and Encoder has no failure channel.
  encoder << kStatisticsMagic << kStatisticsVersion
          << static_cast<uint64_t>(stats.row_count_)
          << static_cast<uint64_t>(stats.stats_->size());
  for (const ColumnStats& column : *stats.stats_) {
    column.EncodeFixedFieldsAndCorrelation(encoder);
    if (column.vector_stats_.has_value()) {
      std::string blob;
      if (column.vector_stats_->Serialize(&blob) == Status::kSuccess) {
        encoder << true << blob;
      } else {
        encoder << false;
      }
    } else {
      encoder << false;
    }
    encoder << column.degree_l2_norm_ << column.degree_linf_norm_;
  }
  encoder << stats.layout_generation_;
  return encoder;
}

Decoder& operator>>(Decoder& decoder, TableStatistics& stats) {
  uint64_t marker = 0;
  decoder >> marker;
  if (marker == kStatisticsMagic) {
    uint64_t version = 0;
    uint64_t rows = 0;
    decoder >> version;
    if (version != kStatisticsVersion && version != kStatisticsVersionV4 &&
        version != kStatisticsVersionV3 &&
        version != kStatisticsVersionWithoutProof) {
      decoder.Fail();
      return decoder;
    }
    decoder >> rows;
    stats.row_count_ = rows;
    // stats_ is a vector<ColumnStats>, but whether each element carries the
    // correlation tail, optional VectorColumnStatistics, and LpBound degree
    // norms depends on the record version.
    uint64_t column_count = 0;
    decoder >> column_count;
    if (column_count > kMaxStatisticsColumns) {
      decoder.Fail();
      return decoder;
    }
    stats.stats_ = std::make_shared<std::vector<ColumnStats>>();
    stats.stats_->resize(static_cast<size_t>(column_count));
    const bool has_correlation = version >= kStatisticsVersionV3;
    const bool has_vector_stats = version >= kStatisticsVersionV4;
    const bool has_degree_norms = version >= kStatisticsVersion;
    for (ColumnStats& column : *stats.stats_) {
      column.DecodeFixedFields(decoder);
      column.correlation_ = 1.0;
      column.degree_l2_norm_ = 0.0;
      column.degree_linf_norm_ = 0.0;
      column.vector_stats_.reset();
      if (has_correlation) {
        double correlation = 1.0;
        decoder >> correlation;
        if (!decoder.Failed()) {
          if (!std::isfinite(correlation)) {
            decoder.Fail();
            column.correlation_ = 0.0;
          } else {
            column.correlation_ = std::clamp(correlation, 0.0, 1.0);
          }
        }
      }
      if (has_vector_stats && !decoder.Failed()) {
        bool present = false;
        decoder >> present;
        if (!decoder.Failed() && present) {
          std::string blob;
          decoder >> blob;
          if (!decoder.Failed()) {
            StatusOr<VectorColumnStatistics> vs_or =
                VectorColumnStatistics::Deserialize(blob);
            if (!vs_or.HasValue()) {
              decoder.Fail();
            } else {
              column.vector_stats_ = vs_or.MoveValue();
            }
          }
        }
      }
      if (has_degree_norms && !decoder.Failed()) {
        double l2 = 0.0;
        double linf = 0.0;
        decoder >> l2 >> linf;
        if (!decoder.Failed()) {
          if (!std::isfinite(l2) || l2 < 0.0 || !std::isfinite(linf) ||
              linf < 0.0) {
            decoder.Fail();
          } else {
            column.degree_l2_norm_ = l2;
            column.degree_linf_norm_ = linf;
          }
        }
      }
    }
    // A v2 record predates the proof stamp; it describes whatever the chain
    // looked like in an earlier process, so it certifies nothing.
    stats.layout_generation_ = 0;
    if (version >= kStatisticsVersionV3 && !decoder.Failed()) {
      uint64_t generation = 0;
      decoder >> generation;
      if (!decoder.Failed()) {
        stats.layout_generation_ = generation;
      }
    }
    return decoder;
  }

  // Legacy format started directly with vector<ColumnStats>::size().
  constexpr uint64_t kMaxLegacyColumnCount = 4096;
  if (marker > kMaxLegacyColumnCount) {
    // Corrupt/fuzzed input must not turn the marker into an allocation bomb.
    decoder.Fail();
    return decoder;
  }
  stats.stats_ = std::make_shared<std::vector<ColumnStats>>();
  stats.stats_->resize(marker);
  stats.row_count_ = 0;
  stats.layout_generation_ = 0;
  for (ColumnStats& column : *stats.stats_) {
    decoder >> column.type_;
    uint64_t count = 0;
    uint64_t distinct = 0;
    switch (column.type_) {
      case ValueType::kInt64: {
        int64_t maximum = 0;
        int64_t minimum = 0;
        decoder >> maximum >> minimum >> count >> distinct;
        if (count > 0) {
          column.histogram_.push_back(
              HistogramBucket{.lower = Value(minimum),
                              .upper = Value(maximum),
                              .count = static_cast<size_t>(count),
                              .distinct = static_cast<size_t>(distinct)});
        }
        break;
      }
      case ValueType::kDate: {
        int64_t maximum = 0;
        int64_t minimum = 0;
        decoder >> maximum >> minimum >> count >> distinct;
        if (count > 0) {
          column.histogram_.push_back(
              HistogramBucket{.lower = Value::DateFromDays(minimum),
                              .upper = Value::DateFromDays(maximum),
                              .count = static_cast<size_t>(count),
                              .distinct = static_cast<size_t>(distinct)});
        }
        break;
      }
      case ValueType::kDouble: {
        double maximum = 0;
        double minimum = 0;
        decoder >> maximum >> minimum >> count >> distinct;
        if (count > 0) {
          column.histogram_.push_back(
              HistogramBucket{.lower = Value(minimum),
                              .upper = Value(maximum),
                              .count = static_cast<size_t>(count),
                              .distinct = static_cast<size_t>(distinct)});
        }
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes:
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kNumeric:
        decoder >> count >> distinct;
        break;
      case ValueType::kNull:
        decoder.Fail();
        return decoder;
    }
    column.non_null_count_ = count;
    column.distinct_count_ = distinct;
    stats.row_count_ = std::max(stats.row_count_, column.non_null_count_);
  }
  return decoder;
}

std::ostream& operator<<(std::ostream& out, const ColumnStats& stats) {
  // T2112: the old render printed the raw ValueType integer and three
  // counters, dropping exactly the fields the optimizer judges with:
  // Unmeasured() (both counters zero means "never measured"; an all-NULL
  // column has a nonzero null count and is measured),
  // correlation / clustering, and the boundary / most-common value lists.
  out << "Type: " << ValueTypeToString(stats.type_);
  if (stats.Unmeasured()) {
    out << " UNMEASURED";
  }
  out << " NonNull: " << stats.non_null_count_ << " Null: " << stats.null_count_
      << " Distinct: " << stats.distinct_count_
      << " Correlation: " << stats.correlation_
      << " Clustering: " << stats.ClusteringStrength() << " Histogram: [";
  for (size_t i = 0; i < stats.histogram_.size(); ++i) {
    if (i > 0) {
      out << ", ";
    }
    const HistogramBucket& bucket = stats.histogram_[i];
    out << bucket.lower << ".." << bucket.upper << ":" << bucket.count << "/"
        << bucket.distinct;
  }
  out << "]";
  auto render_values = [&out](std::string_view label,
                              const std::vector<ValueFrequency>& values) {
    if (values.empty()) {
      return;
    }
    out << " " << label << ": [";
    for (size_t i = 0; i < values.size(); ++i) {
      if (i > 0) {
        out << ", ";
      }
      out << values[i].value << ":" << values[i].count;
    }
    out << "]";
  };
  render_values("Lowest", stats.lowest_values_);
  render_values("Highest", stats.highest_values_);
  render_values("MostCommon", stats.most_common_values_);
  return out;
}

std::ostream& operator<<(std::ostream& out, const TableStatistics& stats) {
  out << "Rows: " << stats.row_count_ << "\n";
  // T2112: ColumnStats carries no column identity (no Schema here), so at
  // least label each line with its ordinal -- previously a 20-column dump
  // could only be read by counting lines against a catalog.
  for (size_t i = 0; i < stats.stats_->size(); ++i) {
    out << "col" << i << ": " << (*stats.stats_)[i] << "\n";
  }
  return out;
}

struct StreamingStatsCollector::Impl {
  explicit Impl(const Schema& schema) {
    types.reserve(schema.ColumnCount());
    collectors.reserve(schema.ColumnCount());
    for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
      const tinylamb::Column& col = schema.GetColumn(i);
      const ValueType t = col.Type();
      types.push_back(t);
      collectors.emplace_back(t, /*seed_salt=*/0, col.GetCollation());
    }
  }
  std::vector<ValueType> types;
  std::vector<ColumnCollector> collectors;
  uint64_t row_count{0};
};

StreamingStatsCollector::StreamingStatsCollector(const Schema& schema)
    : impl_(std::make_unique<Impl>(schema)) {}

StreamingStatsCollector::~StreamingStatsCollector() = default;
StreamingStatsCollector::StreamingStatsCollector(
    StreamingStatsCollector&&) noexcept = default;
StreamingStatsCollector& StreamingStatsCollector::operator=(
    StreamingStatsCollector&&) noexcept = default;

void StreamingStatsCollector::AddRow(const Row& row) {
  if (!impl_) {
    return;
  }
  ++impl_->row_count;
  const size_t n = std::min(row.Count(), impl_->collectors.size());
  for (size_t i = 0; i < n; ++i) {
    impl_->collectors[i].Add(row[i]);
  }
}

void StreamingStatsCollector::BeginRow() {
  if (impl_) {
    ++impl_->row_count;
  }
}

void StreamingStatsCollector::AddNull(slot_t col) {
  if (impl_ && col < impl_->collectors.size()) {
    impl_->collectors[col].AddNull();
  }
}

void StreamingStatsCollector::AddInt(slot_t col, int64_t val,
                                     bool is_unsigned) {
  if (impl_ && col < impl_->collectors.size()) {
    Value v(val);
    v.type = impl_->types[col];
    if (is_unsigned && v.type == ValueType::kInt64) {
      v.SetUnsigned();
    }
    impl_->collectors[col].Add(v);
  }
}

void StreamingStatsCollector::AddDouble(slot_t col, double val) {
  if (impl_ && col < impl_->collectors.size()) {
    impl_->collectors[col].Add(Value(val));
  }
}

void StreamingStatsCollector::AddVarChar(slot_t col, std::string_view val) {
  if (impl_ && col < impl_->collectors.size()) {
    // ColumnCollector carries the column's schema collation so AddVarChar
    // hashes folded strings for case-insensitive columns and preserves the
    // collation tag on tracked boundaries, MCVs, and samples. Pass the full
    // view so HLL and TrackOrder observe differences beyond
    // kStoredStringPrefixLength.
    impl_->collectors[col].AddVarChar(val);
  }
}

uint64_t StreamingStatsCollector::RowCount() const noexcept {
  return impl_ ? impl_->row_count : 0;
}

std::vector<ColumnStats> StreamingStatsCollector::FinishStats() const {
  std::vector<ColumnStats> out;
  if (!impl_) {
    return out;
  }
  out.reserve(impl_->collectors.size());
  for (size_t i = 0; i < impl_->collectors.size(); ++i) {
    CollectedColumn collected = impl_->collectors[i].Finish();
    ColumnStats cs = ColumnStats::FromRawParts(
        impl_->types[i], collected.non_null_count, collected.null_count,
        collected.distinct_count, std::move(collected.histogram),
        std::move(collected.lowest), std::move(collected.highest),
        std::move(collected.most_common), collected.correlation);
    cs.degree_l2_norm_ = collected.degree_l2_norm;
    cs.degree_linf_norm_ = collected.degree_linf_norm;
    out.push_back(std::move(cs));
  }
  return out;
}

std::string StreamingStatsCollector::FinishEncoded() const {
  const std::vector<ColumnStats> cols = FinishStats();
  std::string out;
  Encoder encoder(out);
  encoder << static_cast<uint64_t>(cols.size());
  for (const ColumnStats& cs : cols) {
    cs.EncodeFixedFieldsAndCorrelation(encoder);
  }
  encoder << kTlcsStatsNormsMagic;
  for (const ColumnStats& cs : cols) {
    encoder << cs.degree_l2_norm_ << cs.degree_linf_norm_;
  }
  return out;
}

}  // namespace tinylamb
