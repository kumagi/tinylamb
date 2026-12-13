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
#include <bit>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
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
#include "common/platform/random.hpp"
#include "common/sublime_sketch.hpp"
#include "common/ultraloglog.hpp"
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

// TLSTATS + v5. v5 appends per-column degree_l2_norm_ and degree_linf_norm_;
// v4 appends per-column optional VectorColumnStatistics; v3 appends the
// table's row-layout generation (the clustering proof stamp); v2 payloads are
// still readable and simply carry no proof, vector stats, or degree norms.
// The trailing 0x02 byte is a historical marker; the authoritative version
// is kStatisticsVersion (currently 5), carried as an explicit field.
constexpr uint64_t kStatisticsMagic = 0x544C535441545302ULL;
constexpr uint64_t kStatisticsVersion = 6;
constexpr uint64_t kStatisticsVersionV5 = 5;
constexpr uint64_t kStatisticsVersionV4 = 4;
constexpr uint64_t kStatisticsVersionV3 = 3;
constexpr uint64_t kStatisticsVersionWithoutProof = 2;
// Shared by encoder and decoder so a record we write can always be read back.
constexpr uint64_t kMaxStatisticsColumns = 4096;
constexpr size_t kStoredStringPrefixLength = 32;
// Reservoir size per column: a multiple of the histogram bucket count so
// every bucket rests on >=256 sampled values.  Populations up to this size
// are still collected exactly.
constexpr size_t kStatSampleSize = kHistogramBucketCount * 256;

Value CompactValue(const Value& value) {
  if (value.type == ValueType::kVarChar) {
    if (value.value.varchar_value.size() <= kStoredStringPrefixLength) {
      return value;
    }
    // Carry the collation/unsigned/INTERVAL tag across truncation: dropping
    // it made stored boundaries and MCVs bare VARCHARs, so comparisons with
    // tagged query values fell into the tag-mismatch arms of Value equality
    // instead of the ordinary prefix comparison the compaction implies.
    return Value(std::string(value.value.varchar_value.substr(
                     0, kStoredStringPrefixLength)))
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

struct ValueLess {
  bool operator()(const Value& left, const Value& right) const {
    // The canonical ORDER BY total order: NaN has a fixed position and every
    // comparison is defined, unlike IEEE `Value::operator<` where NaN is
    // unordered — a non-strict-weak-order comparator would scatter NaN
    // samples through `sorted` and break the sorted-list invariants below.
    return CompareForOrderBy(left, right) < 0;
  }
};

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
  explicit ColumnCollector(ValueType type) : type_(type) {}

  void AddNull() { ++null_count_; }

  void Add(const Value& value) {
    if (value.IsNull()) {
      ++null_count_;
      return;
    }
    CHECK_MSG(value.type == type_, "column statistics type mismatch");
    ++non_null_count_;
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
    TrackOrderVarChar(val);
    const std::string_view prefix =
        val.size() > kStoredStringPrefixLength
            ? val.substr(0, kStoredStringPrefixLength)
            : val;
    Value tracked;
    if (type_ == ValueType::kBytes) {
      tracked = Value::Bytes(std::string(prefix));
    } else {
      tracked.CopyFromStringView(prefix);
    }
    TrackLowest(tracked);
    TrackHighest(tracked);
    Sample(tracked);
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
    std::ranges::sort(sorted, ValueLess{});
    std::vector<ValueFrequency> values;
    values.reserve(sorted.size());
    for (const Value& value : sorted) {
      if (!values.empty() && SameValue(values.back().value, value)) {
        ++values.back().count;
      } else {
        values.push_back(ValueFrequency{.value = value, .count = 1});
      }
    }

    result.distinct_count = values.size();
    const bool sampled = non_null_count_ > kStatSampleSize;
    double raw_sample_pair_sum = 0.0;
    size_t raw_sample_max_count = 0;
    std::vector<size_t> raw_counts;
    if (sampled) {
      raw_counts.reserve(values.size());
      for (const ValueFrequency& frequency : values) {
        raw_counts.push_back(frequency.count);
        raw_sample_max_count = std::max(raw_sample_max_count, frequency.count);
        if (frequency.count > 1) {
          const auto m = static_cast<double>(frequency.count);
          raw_sample_pair_sum += m * (m - 1.0);
        }
      }
    }
    double scale = 1.0;
    if (sampled) {
      scale = static_cast<double>(non_null_count_) /
              static_cast<double>(sorted.size());
      if (ull_.has_value()) {
        const long double capped = std::clamp(
            static_cast<long double>(ull_->Estimate()),
            static_cast<long double>(values.size()),
            static_cast<long double>(non_null_count_));
        const auto llround_max =
            static_cast<size_t>(std::numeric_limits<long long>::max());
        result.distinct_count =
            capped >= static_cast<long double>(
                          std::numeric_limits<long long>::max())
                ? std::min(non_null_count_, llround_max)
                : static_cast<size_t>(std::llround(capped));
        UltraLogLog::RecordNdvEstimate();
      } else {
        result.distinct_count = EstimateDistinct(values, sorted.size());
      }
      for (ValueFrequency& frequency : values) {
        frequency.count = ScaleCount(frequency.count, scale);
      }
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
    if (sketch_) {
      for (auto& vf : result.most_common) {
        if (vf.count < non_null_count_ / 256) {
          continue;
        }
        const auto estimated =
            sketch_->Estimate(static_cast<uint64_t>(vf.value.value.int_value));
        vf.count = std::min<uint64_t>(estimated, non_null_count_);
      }
    }
    if (!sampled) {
      double sum_sq = 0.0;
      double max_deg = 0.0;
      for (const ValueFrequency& vf : result.most_common) {
        const auto c = static_cast<double>(vf.count);
        sum_sq += c * c;
        max_deg = std::max(c, max_deg);
      }
      result.degree_l2_norm = std::sqrt(sum_sq);
      result.degree_linf_norm = max_deg;
    } else if (non_null_count_ > 0 && !sorted.empty()) {
      const auto n_d = static_cast<double>(non_null_count_);
      const auto s_d = static_cast<double>(sorted.size());
      const double d_est =
          std::clamp(static_cast<double>(result.distinct_count), 1.0, n_d);
      const double avg_deg = n_d / d_est;
      double max_deg = avg_deg;
      for (const ValueFrequency& vf : result.lowest) {
        max_deg = std::max(max_deg, static_cast<double>(vf.count));
      }
      for (const ValueFrequency& vf : result.highest) {
        max_deg = std::max(max_deg, static_cast<double>(vf.count));
      }
      if (raw_sample_max_count >= 2) {
        for (size_t i = 0; i < result.most_common.size(); ++i) {
          if (raw_counts[i] >= 2) {
            max_deg = std::max(
                max_deg, static_cast<double>(result.most_common[i].count));
          }
        }
      }
      max_deg = std::clamp(max_deg, 1.0, n_d);
      // Unbiased without-replacement Horvitz-Thompson F2 estimator:
      // E[sum m_i(m_i - 1)] = (s(s-1) / (N(N-1))) * (F2 - N).
      double f2 = n_d;
      if (s_d > 1.0 && raw_sample_pair_sum > 0.0) {
        f2 += (n_d * (n_d - 1.0) / (s_d * (s_d - 1.0))) * raw_sample_pair_sum;
      }
      const double f2_min =
          std::max({n_d, (n_d * n_d) / d_est, max_deg * max_deg});
      f2 = std::clamp(f2, f2_min, n_d * n_d);
      result.degree_l2_norm = std::sqrt(f2);
      result.degree_linf_norm = max_deg;
    }

    std::ranges::sort(result.most_common, [](const ValueFrequency& left,
                                             const ValueFrequency& right) {
      if (left.count != right.count) {
        return left.count > right.count;
      }
      return CompareForOrderBy(left.value, right.value) < 0;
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
  // Good-Turing style distinct estimate from the uniform sample: shrink by
  // the fraction of singleton observations that suggests unseen values.
  [[nodiscard]] size_t EstimateDistinct(const std::vector<ValueFrequency>& runs,
                                        size_t sampled) const {
    size_t singletons = 0;
    size_t doubletons = 0;
    for (const ValueFrequency& frequency : runs) {
      if (frequency.count == 1) {
        ++singletons;
      } else if (frequency.count == 2) {
        ++doubletons;
      }
    }
    auto estimate = static_cast<double>(runs.size());
    if (singletons > 0 && sampled > 0) {
      const double coverage = 1.0 - (static_cast<double>(singletons) /
                                     static_cast<double>(sampled));
      if (coverage >= 0.05) {
        estimate = static_cast<double>(runs.size()) / coverage;
      } else {
        // High-distinctness columns leave the sample nearly all singletons
        // (a 4096-row sample over 200k distinct values sees ~98% of them
        // once), so the coverage ratio degenerates.  Claiming the full
        // population here fabricated NDV = row count for exactly the FK
        // columns join costing multiplies together, collapsing composite-key
        // estimates by orders of magnitude.  Chao1 (S_obs + f1^2 / 2·f2,
        // bias-corrected without doubletons) tracks those populations from
        // the singleton/doubleton shape; cap at the observed count so a
        // degenerate sample can never exceed the population.
        const auto observed = static_cast<double>(runs.size());
        const auto f1 = static_cast<double>(singletons);
        estimate = doubletons > 0
                       ? observed + ((f1 * f1) /
                                     (2.0 * static_cast<double>(doubletons)))
                       : observed + ((f1 * (f1 - 1.0)) / 2.0);
      }
    }
    const long double capped =
        std::clamp(static_cast<long double>(estimate),
                   static_cast<long double>(runs.size()),
                   static_cast<long double>(non_null_count_));
    const auto llround_max =
        static_cast<size_t>(std::numeric_limits<long long>::max());
    if (capped >=
        static_cast<long double>(std::numeric_limits<long long>::max())) {
      return std::min(non_null_count_, llround_max);
    }
    return static_cast<size_t>(std::llround(capped));
  }

  void TrackOrder(const Value& value) {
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
        if (CompareForOrderBy(prev_, tmp) <= 0) {
          ++ordered_pairs_;
        }
      }
    }
    prev_.CopyFromStringView(val);
    has_prev_ = true;
  }

  void TrackLowest(const Value& value) {
    // Fast reject for orderable scalars: with a full sorted window, a value
    // above the largest of the k lowest can neither displace them nor match
    // one (equality follows the same order).  Interval-shaped varchars can
    // compare unequal byte-wise yet be equal as intervals, so they keep the
    // linear scan.
    if (lowest_.size() == kBoundaryValueCount &&
        CompareForOrderBy(lowest_.back().value, value) < 0 &&
        (value.type == ValueType::kInt64 || value.type == ValueType::kDouble ||
         value.type == ValueType::kDate || value.type == ValueType::kNumeric)) {
      return;
    }
    for (size_t i = 0; i < lowest_.size(); ++i) {
      if (SameValue(lowest_[i].value, value)) {
        ++lowest_[i].count;
        return;
      }
      if (CompareForOrderBy(value, lowest_[i].value) < 0) {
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
        CompareForOrderBy(value, highest_.back().value) < 0 &&
        (value.type == ValueType::kInt64 || value.type == ValueType::kDouble ||
         value.type == ValueType::kDate || value.type == ValueType::kNumeric)) {
      return;
    }
    for (size_t i = 0; i < highest_.size(); ++i) {
      if (SameValue(highest_[i].value, value)) {
        ++highest_[i].count;
        return;
      }
      if (CompareForOrderBy(highest_[i].value, value) < 0) {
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

  static bool SupportsUltraLogLog(ValueType type) noexcept {
    switch (type) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kDouble:
      case ValueType::kVarChar:
      case ValueType::kBytes:
        return true;
      default:
        return false;
    }
  }

  static void FeedUltraLogLog(UltraLogLog& ull, const Value& value) noexcept {
    switch (value.type) {
      case ValueType::kInt64:
      case ValueType::kDate:
        ull.AddU64(static_cast<uint64_t>(value.value.int_value));
        break;
      case ValueType::kDouble: {
        double d = value.value.double_value;
        if (std::isnan(d)) {
          ull.AddU64(0x7FF8000000000000ULL);
        } else {
          if (d == 0.0) d = 0.0;  // canonicalize -0.0
          ull.AddU64(std::bit_cast<uint64_t>(d));
        }
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes:
        ull.AddBytes(value.value.varchar_value);
        break;
      default:
        break;
    }
  }

  // Reservoir sampling (Algorithm R): after the reservoir fills, the n-th
  // value replaces a uniformly chosen slot with probability S/n.
  void Sample(const Value& value) {
    if (non_null_count_ > kStatSampleSize) {
      if (non_null_count_ == kStatSampleSize + 1 && SupportsUltraLogLog(type_) &&
          UltraLogLog::NdvEnabled()) {
        // Seed UltraLogLog once from the still-exact reservoir before its
        // first eviction (PVLDB'24 Ertl UltraLogLog: 1 KiB fixed budget,
        // ~2.4% RSE across all cardinalities).
        ull_.emplace(UltraLogLog::kDefaultPrecision);
        for (const auto& v : sample_) {
          FeedUltraLogLog(*ull_, v);
        }
      }
      if (ull_.has_value()) {
        FeedUltraLogLog(*ull_, value);
      }
    }
    if (type_ == ValueType::kInt64 && non_null_count_ > kStatSampleSize) {
      // Seed once from the still-exact reservoir before its first eviction.
      if (non_null_count_ == kStatSampleSize + 1) {
        sketch_.emplace();
        for (const auto& v : sample_) {
          sketch_->Update(static_cast<uint64_t>(v.value.int_value));
        }
      }
      if (sketch_) {
        sketch_->Update(static_cast<uint64_t>(value.value.int_value));
        // Saturated 16-bit tail counters spill into a per-key map. Bound
        // that spill on huge columns by reverting to the reservoir.
        if (sketch_->MemoryBytes() > size_t{36} * 1024) {
          sketch_.reset();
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
  size_t null_count_{0};
  size_t non_null_count_{0};
  std::vector<Value> sample_;
  std::optional<SublimeSketch> sketch_;
  std::optional<UltraLogLog> ull_;
  std::vector<ValueFrequency> lowest_;
  std::vector<ValueFrequency> highest_;
  // Physical-order adjacency tracking for the clustering correlation
  // NULLs neither start nor break a run: they are skipped
  // so the fraction still reflects the order of stored values.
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
    if (binary.Left()->ToString() == binary.Right()->ToString()) {
      return EstimatePredicate(table, schema, binary.Left());
    }
    const double left = EstimatePredicate(table, schema, binary.Left());
    const double right = EstimatePredicate(table, schema, binary.Right());
    const auto left_atom = ExtractAtomicPredicate(schema, binary.Left());
    const auto right_atom = ExtractAtomicPredicate(schema, binary.Right());
    if (left_atom && right_atom && left_atom->column >= 0 &&
        left_atom->column == right_atom->column) {
      if (left_atom->operation == BinaryOperation::kEquals) {
        return ValueSatisfies(left_atom->value, right_atom->operation,
                              right_atom->value)
                   ? left
                   : 0;
      }
      if (right_atom->operation == BinaryOperation::kEquals) {
        return ValueSatisfies(right_atom->value, left_atom->operation,
                              left_atom->value)
                   ? right
                   : 0;
      }
      // Predicates over one ordered column are correlated. The tighter bound
      // is safer than pretending they are independent.
      return std::min(left, right);
    }
    const auto left_cos =
        ExtractCosineDistanceBound(table, schema, binary.Left());
    const auto right_cos =
        ExtractCosineDistanceBound(table, schema, binary.Right());
    if (left_cos && right_cos && left_cos->column == right_cos->column &&
        left_cos->query == right_cos->query) {
      if (std::isnan(left_cos->threshold) || std::isnan(right_cos->threshold)) {
        return 0.0;
      }
      if (left_cos->is_upper_bound != right_cos->is_upper_bound) {
        const CosineDistanceBound& hi =
            left_cos->is_upper_bound ? *left_cos : *right_cos;
        const CosineDistanceBound& lo =
            left_cos->is_upper_bound ? *right_cos : *left_cos;
        if (hi.threshold < lo.threshold ||
            (hi.threshold == lo.threshold && (hi.is_strict || lo.is_strict)) ||
            (hi.is_strict && hi.threshold <= 0.0) ||
            (lo.is_strict && lo.threshold >= 2.0)) {
          return 0.0;
        }
        const double f_hi =
            hi.stats->EstimateCosineRangeSelectivity(hi.query, hi.threshold);
        const double f_lo =
            lo.stats->EstimateCosineRangeSelectivity(lo.query, lo.threshold);
        if (std::isfinite(f_hi) && std::isfinite(f_lo)) {
          return std::clamp(f_hi - f_lo, 0.0, 1.0);
        }
      } else {
        return std::min(left, right);
      }
    }
    return ClampProbability(left * right);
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
  if (degree_l2_norm_ > 0.0) {
    return degree_l2_norm_;
  }
  if (non_null_count_ == 0 || distinct_count_ == 0) {
    return 0.0;
  }
  // Conservative upper-bound fallback from MCVs + remaining mass when
  // constructed without direct Lp measurement (e.g. legacy catalog decode).
  // Concentrating the remaining mass on one value (with the remaining distinct
  // values each taking count 1) maximizes sum(f_i^2) by convexity so Holder's
  // L2_L * L2_R never underestimates the true join size.
  double sum_sq = 0.0;
  auto rem_mass = static_cast<double>(non_null_count_);
  auto rem_ndv = static_cast<double>(distinct_count_);
  for (const ValueFrequency& vf : most_common_values_) {
    const double c = std::min(rem_mass, static_cast<double>(vf.count));
    sum_sq += c * c;
    rem_mass -= c;
    if (c > 0.0 && rem_ndv > 0.0) {
      rem_ndv -= 1.0;
    }
  }
  if (rem_mass > 0.0) {
    if (rem_ndv > 1.0 && rem_mass >= rem_ndv) {
      const double peak = rem_mass - (rem_ndv - 1.0);
      sum_sq += (peak * peak) + (rem_ndv - 1.0);
    } else {
      sum_sq += rem_mass * rem_mass;
    }
  }
  return std::sqrt(sum_sq);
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
  if (seen.size() == 2) {
    if (const CompositeColumnStats* comp =
            FindCompositeStats(seen[0], seen[1])) {
      const double joint = static_cast<double>(comp->distinct_pairs) +
                           (comp->null_pairs > 0 ? 1.0 : 0.0);
      if (joint > 0.0) {
        return std::clamp(joint, 1.0, rows);
      }
    }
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
      // Filtering (multiplier < 1) can concentrate surviving rows on heavy
      // hitters: true post-filter L2 stays bounded by min(orig_L2,
      // sqrt(Linf' * nn), nn), never orig_L2 * selectivity.
      const double max_l2 =
          degree_linf_norm_ > 0.0
              ? std::min(nn, std::sqrt(degree_linf_norm_ * nn))
              : nn;
      const double scaled_l2 = degree_l2_norm_ * std::max(1.0, multiplier);
      degree_l2_norm_ = std::clamp(scaled_l2, std::sqrt(nn), max_l2);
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

namespace {
constexpr uint64_t kTlcsColumnStatsMagic = 0x544C435353544154ULL;
constexpr uint64_t kTlcsColumnStatsVersion = 1ULL;
}  // namespace

std::string EncodeTlcsColumnStats(const std::vector<ColumnStats>& columns) {
  std::ostringstream stream;
  Encoder encoder(stream);
  encoder << kTlcsColumnStatsMagic << kTlcsColumnStatsVersion
          << static_cast<uint64_t>(columns.size());
  for (const ColumnStats& column : columns) {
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
  return stream.str();
}

std::optional<std::vector<ColumnStats>> DecodeTlcsColumnStats(
    std::string_view encoded, size_t column_count) {
  if (encoded.empty()) {
    return std::nullopt;
  }
  ViewStreambuf buffer(encoded);
  std::istream stream(&buffer);
  Decoder decoder(stream);
  uint64_t first = 0;
  decoder >> first;
  if (decoder.Failed()) {
    return std::nullopt;
  }
  const bool versioned = (first == kTlcsColumnStatsMagic);
  uint64_t count = first;
  if (versioned) {
    uint64_t version = 0;
    decoder >> version >> count;
    if (decoder.Failed() || version != kTlcsColumnStatsVersion) {
      return std::nullopt;
    }
  }
  if (count != column_count || count > kMaxStatisticsColumns) {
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
    if (versioned) {
      bool has_vector_stats = false;
      decoder >> has_vector_stats;
      if (decoder.Failed()) {
        return std::nullopt;
      }
      if (has_vector_stats) {
        std::string blob;
        decoder >> blob;
        if (decoder.Failed()) {
          return std::nullopt;
        }
        StatusOr<VectorColumnStatistics> vs_or =
            VectorColumnStatistics::Deserialize(blob);
        if (!vs_or.HasValue()) {
          return std::nullopt;
        }
        column.vector_stats_ = vs_or.MoveValue();
      }
      double l2 = 0.0;
      double linf = 0.0;
      decoder >> l2 >> linf;
      if (decoder.Failed() || !std::isfinite(l2) || !std::isfinite(linf) ||
          l2 < 0.0 || linf < 0.0) {
        return std::nullopt;
      }
      column.degree_l2_norm_ = l2;
      column.degree_linf_norm_ = linf;
    }
  }
  if (decoder.Failed() || !decoder.AtEnd()) {
    return std::nullopt;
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
    // Small multi-column tables scan directly so bounded composite column-pair
    // statistics are populated during ANALYZE alongside single-column stats.
    if (encoded.empty() || generation == 0 || target.RowsRewrittenInPlace() ||
        (schema.ColumnCount() >= 2 && total_rows <= 65536)) {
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
      composite_stats_ = std::make_shared<std::vector<CompositeColumnStats>>();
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
    std::vector<std::string> samples;
    uint64_t non_null_seen{0};
    uint64_t null_seen{0};
    bool overflowed{false};
    std::mt19937_64 rng{// NOLINT(cert-msc32-c,cert-msc51-cpp)
                        kStatisticsMagic ^ 0x9E3779B97F4A7C15ULL};
  };

  std::vector<ColumnCollector> collectors;
  collectors.reserve(schema.ColumnCount());
  std::vector<bool> is_vector_col(schema.ColumnCount(), false);
  std::vector<VectorReservoir> vector_reservoirs(schema.ColumnCount());
  size_t total_vector_row_bytes = 0;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    collectors.emplace_back(schema.GetColumn(i).Type());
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

  constexpr size_t kExactPairCap = 16384;
  constexpr size_t kHllBits = 10;
  constexpr size_t kHllRegisters = size_t{1} << kHllBits;

  struct CompositePairCollector {
    size_t col_a{0};
    size_t col_b{0};
    size_t non_null_pairs{0};
    size_t null_pairs{0};
    bool exact_overflowed{false};
    std::unordered_set<uint64_t> exact_hashes;
    std::array<uint8_t, kHllRegisters> hll{};
    std::vector<std::pair<Value, Value>> sample;
    std::mt19937_64 rng{// NOLINT(cert-msc32-c,cert-msc51-cpp)
                        kStatisticsMagic ^ 0x517CC1B727220A95ULL};

    static uint64_t Mix64(uint64_t x) noexcept {
      x ^= x >> 30U;
      x *= 0xbf58476d1ce4e5b9ULL;
      x ^= x >> 27U;
      x *= 0x94d049bb133111ebULL;
      x ^= x >> 31U;
      return x;
    }

    static uint64_t HashPair(const Value& a, const Value& b) {
      const uint64_t ha = Mix64(std::hash<Value>{}(a) ^ 0x9e3779b97f4a7c15ULL);
      const uint64_t hb = Mix64(std::hash<Value>{}(b) ^ 0xc2b2ae3d27d4eb4fULL);
      return Mix64(ha ^ (hb + 0x9e3779b97f4a7c15ULL + (ha << 6U) + (ha >> 2U)));
    }

    void Observe(const Value& raw_a, const Value& raw_b) {
      if (raw_a.IsNull() || raw_b.IsNull()) {
        ++null_pairs;
        return;
      }
      ++non_null_pairs;
      const Value a = CompactValue(raw_a);
      const Value b = CompactValue(raw_b);
      const uint64_t h = HashPair(a, b);
      if (!exact_overflowed) {
        exact_hashes.insert(h);
        if (exact_hashes.size() > kExactPairCap) {
          exact_overflowed = true;
          std::unordered_set<uint64_t>().swap(exact_hashes);
        }
      }
      const size_t idx = static_cast<size_t>(h >> (64U - kHllBits));
      const uint64_t rem = (h << kHllBits) | (uint64_t{1} << (kHllBits - 1U));
      const auto rho = static_cast<uint8_t>(__builtin_clzll(rem) + 1);
      if (rho > hll[idx]) {
        hll[idx] = rho;
      }
      if (sample.size() < kStatSampleSize) {
        sample.emplace_back(a, b);
      } else {
        const auto slot =
            platform::UniformInt<uint64_t>(rng, 0, non_null_pairs - 1);
        if (slot < kStatSampleSize) {
          sample[static_cast<size_t>(slot)] = std::make_pair(a, b);
        }
      }
    }

    [[nodiscard]] CompositeColumnStats Finish() const {
      CompositeColumnStats out;
      out.first_column = col_a;
      out.second_column = col_b;
      out.non_null_pairs = non_null_pairs;
      out.null_pairs = null_pairs;
      if (non_null_pairs == 0) {
        return out;
      }
      if (!exact_overflowed) {
        out.distinct_pairs = std::max<size_t>(1, exact_hashes.size());
      } else {
        constexpr double kAlphaM = 0.7213 / (1.0 + 1.079 / kHllRegisters);
        double sum = 0.0;
        size_t zeros = 0;
        for (uint8_t r : hll) {
          sum += std::ldexp(1.0, -static_cast<int>(r));
          if (r == 0) {
            ++zeros;
          }
        }
        const auto m = static_cast<double>(kHllRegisters);
        double est = kAlphaM * m * m / sum;
        if (est <= 2.5 * m && zeros > 0) {
          est = m * std::log(m / static_cast<double>(zeros));
        }
        out.distinct_pairs = std::clamp<size_t>(
            static_cast<size_t>(std::llround(est)), 1, non_null_pairs);
      }

      std::vector<std::pair<Value, Value>> sorted = sample;
      std::ranges::sort(sorted, [](const auto& lhs, const auto& rhs) {
        if (ValueLess{}(lhs.first, rhs.first)) {
          return true;
        }
        if (ValueLess{}(rhs.first, lhs.first)) {
          return false;
        }
        return ValueLess{}(lhs.second, rhs.second);
      });
      std::vector<CompositeTupleFrequency> runs;
      runs.reserve(sorted.size());
      for (const auto& [va, vb] : sorted) {
        if (!runs.empty() && SameValue(runs.back().first, va) &&
            SameValue(runs.back().second, vb)) {
          ++runs.back().count;
        } else {
          runs.push_back(
              CompositeTupleFrequency{.first = va, .second = vb, .count = 1});
        }
      }
      if (non_null_pairs > sorted.size() && !sorted.empty()) {
        const double scale = static_cast<double>(non_null_pairs) /
                             static_cast<double>(sorted.size());
        for (CompositeTupleFrequency& f : runs) {
          f.count = ScaleCount(f.count, scale);
        }
      }
      std::ranges::sort(runs, [](const CompositeTupleFrequency& lhs,
                                 const CompositeTupleFrequency& rhs) {
        return lhs.count > rhs.count;
      });
      if (runs.size() > kMostCommonValueCount) {
        runs.resize(kMostCommonValueCount);
      }
      out.most_common_tuples = std::move(runs);
      return out;
    }
  };

  std::vector<CompositePairCollector> pair_collectors;
  if (schema.ColumnCount() >= 2) {
    const auto eligible_col = [&](size_t col) {
      if (col >= schema.ColumnCount() || schema.GetColumn(col).IsVector()) {
        return false;
      }
      const ValueType t = schema.GetColumn(col).Type();
      return t == ValueType::kInt64 || t == ValueType::kDate ||
             t == ValueType::kVarChar || t == ValueType::kDouble ||
             t == ValueType::kNumeric;
    };
    const auto add_pair = [&](size_t a, size_t b) {
      if (pair_collectors.size() >= kMaxCompositeStatPairs || a == b ||
          !eligible_col(a) || !eligible_col(b)) {
        return;
      }
      if (a > b) {
        std::swap(a, b);
      }
      for (const auto& existing : pair_collectors) {
        if (existing.col_a == a && existing.col_b == b) {
          return;
        }
      }
      CompositePairCollector pc;
      pc.col_a = a;
      pc.col_b = b;
      pair_collectors.push_back(std::move(pc));
    };
    // Priority 1: adjacent leading key pairs of multi-column secondary indexes.
    for (size_t idx = 0; idx < target.IndexCount(); ++idx) {
      const auto& keys = target.GetIndex(idx).sc_.key_;
      for (size_t k = 0; k + 1 < keys.size(); ++k) {
        add_pair(keys[k], keys[k + 1]);
      }
    }
    // Priority 2: pairs among the leading scalar columns (bounded by 4 cols).
    const size_t pair_scan_cols = std::min<size_t>(schema.ColumnCount(), 4);
    for (size_t a = 0; a < pair_scan_cols; ++a) {
      for (size_t b = a + 1; b < pair_scan_cols; ++b) {
        add_pair(a, b);
      }
    }
  }

  // Collect into locals first so any malformed row leaves the previous
  // statistics intact instead of publishing a partial rebuild.
  size_t scanned_rows = 0;
  Iterator iterator = target.BeginFullScan(txn);
  for (; iterator.IsValid(); ++iterator) {
    const Row& row = *iterator;
    if (row.Count() != collectors.size()) {
      // Collectors are locals; nothing is committed to stats_/row_count_
      // until every row has been scanned successfully below, so this early
      // return leaves the previous statistics completely intact.
      return StatusError(StatusCode::kCorrupt,
                         "row column count does not match table schema");
    }
    for (size_t i = 0; i < collectors.size(); ++i) {
      if (!row[i].IsNull() && row[i].type != schema.GetColumn(i).Type()) {
        return StatusError(StatusCode::kCorrupt,
                           "row value type does not match table schema");
      }
    }
    ++scanned_rows;
    for (size_t i = 0; i < collectors.size(); ++i) {
      collectors[i].Add(row[i]);
      if (is_vector_col[i]) {
        VectorReservoir& res = vector_reservoirs[i];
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
    for (CompositePairCollector& pc : pair_collectors) {
      pc.Observe(row[pc.col_a], row[pc.col_b]);
    }
  }
  // A scan that stopped on an error would otherwise persist partial counts
  // as if they were complete.
  RETURN_IF_FAIL(iterator.GetStatus());

  std::vector<ColumnStats> rebuilt;
  rebuilt.reserve(collectors.size());
  std::vector<size_t> streaming_cols;
  std::vector<std::optional<VectorColumnStatistics>> streaming_stats(
      collectors.size());
  for (size_t i = 0; i < collectors.size(); ++i) {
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
      VectorReservoir& res = vector_reservoirs[i];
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
    Iterator pass1 = target.BeginFullScan(txn);
    for (; pass1.IsValid(); ++pass1) {
      const Row& row = *pass1;
      if (row.Count() != collectors.size()) {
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

    bool need_hist_pass = false;
    for (const size_t col_idx : streaming_cols) {
      if (streaming_stats[col_idx].has_value() &&
          !streaming_stats[col_idx]->centroids.empty()) {
        need_hist_pass = true;
        break;
      }
    }
    if (need_hist_pass) {
      Iterator pass2 = target.BeginFullScan(txn);
      for (; pass2.IsValid(); ++pass2) {
        const Row& row = *pass2;
        if (row.Count() != collectors.size()) {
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
    }
    for (const size_t col_idx : streaming_cols) {
      if (streaming_stats[col_idx].has_value()) {
        rebuilt[col_idx].vector_stats_ = std::move(*streaming_stats[col_idx]);
      }
    }
  }
  std::vector<CompositeColumnStats> rebuilt_composite;
  rebuilt_composite.reserve(pair_collectors.size());
  for (const CompositePairCollector& pc : pair_collectors) {
    rebuilt_composite.push_back(pc.Finish());
  }
  const bool stable =
      generation != 0 && target.LayoutGeneration() == generation;
  row_count_ = scanned_rows;
  stats_ = std::make_shared<std::vector<ColumnStats>>(std::move(rebuilt));
  composite_stats_ = std::make_shared<std::vector<CompositeColumnStats>>(
      std::move(rebuilt_composite));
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
        stats.degree_l2_norm_ = 0.0;
        stats.degree_linf_norm_ = 0.0;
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
          stats.degree_l2_norm_ = 0.0;
          stats.degree_linf_norm_ = 0.0;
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
  if (!result.composite_stats_->empty()) {
    const double comp_mult = row_count_ == 0
                                 ? 0.0
                                 : static_cast<double>(result.row_count_) /
                                       static_cast<double>(row_count_);
    const double comp_ndv_mult =
        comp_mult < 1.0 ? std::sqrt(std::max(0.0, comp_mult)) : 1.0;
    auto scaled_comp = std::make_shared<std::vector<CompositeColumnStats>>(
        *result.composite_stats_);
    for (CompositeColumnStats& cs : *scaled_comp) {
      cs.non_null_pairs = ScaleCount(cs.non_null_pairs, comp_mult);
      cs.null_pairs = ScaleCount(cs.null_pairs, comp_mult);
      cs.distinct_pairs = std::min(
          cs.non_null_pairs, ScaleCount(cs.distinct_pairs, comp_ndv_mult));
      for (CompositeTupleFrequency& f : cs.most_common_tuples) {
        f.count = ScaleCount(f.count, comp_mult);
      }
    }
    result.composite_stats_ = std::move(scaled_comp);
  }
  result.layout_generation_ = 0;
  return result;
}

TableStatistics TableStatistics::ScaleToRows(size_t rows) const {
  TableStatistics result(*this);
  const double multiplier =
      row_count_ == 0
          ? 0
          : static_cast<double>(rows) / static_cast<double>(row_count_);
  const double distinct_multiplier =
      multiplier < 1.0 ? std::sqrt(std::max(0.0, multiplier)) : 1.0;
  result.row_count_ = rows;
  for (ColumnStats& stats : result.MutableColumns()) {
    stats *= multiplier;
  }
  if (!result.composite_stats_->empty()) {
    auto scaled_comp = std::make_shared<std::vector<CompositeColumnStats>>(
        *result.composite_stats_);
    for (CompositeColumnStats& cs : *scaled_comp) {
      cs.non_null_pairs = ScaleCount(cs.non_null_pairs, multiplier);
      cs.null_pairs = ScaleCount(cs.null_pairs, multiplier);
      cs.distinct_pairs =
          std::min(cs.non_null_pairs,
                   ScaleCount(cs.distinct_pairs, distinct_multiplier));
      for (CompositeTupleFrequency& f : cs.most_common_tuples) {
        f.count = ScaleCount(f.count, multiplier);
      }
    }
    result.composite_stats_ = std::move(scaled_comp);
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
      if (orig_l2 > 0.0) {
        const double max_l2 =
            scaled.degree_linf_norm_ > 0.0
                ? std::min(nn, std::sqrt(scaled.degree_linf_norm_ * nn))
                : nn;
        const double scaled_l2 = orig_l2 * std::max(1.0, multiplier);
        scaled.degree_l2_norm_ = std::clamp(scaled_l2, std::sqrt(nn), max_l2);
      }
    }
    result.stats_->push_back(std::move(scaled));
  }
  if (!composite_stats_->empty()) {
    result.composite_stats_->reserve(composite_stats_->size());
    for (const CompositeColumnStats& cs : *composite_stats_) {
      CompositeColumnStats sc;
      sc.first_column = cs.first_column;
      sc.second_column = cs.second_column;
      sc.non_null_pairs = ScaleCount(cs.non_null_pairs, multiplier);
      sc.null_pairs = ScaleCount(cs.null_pairs, multiplier);
      sc.distinct_pairs =
          std::min(sc.non_null_pairs,
                   ScaleCount(cs.distinct_pairs, distinct_multiplier));
      sc.most_common_tuples = cs.most_common_tuples;
      for (CompositeTupleFrequency& f : sc.most_common_tuples) {
        f.count = ScaleCount(f.count, multiplier);
      }
      result.composite_stats_->push_back(std::move(sc));
    }
  }
  return result;
}

void TableStatistics::Concat(const TableStatistics& rhs) {
  const size_t left_width = stats_->size();
  if (stats_->empty()) {
    row_count_ = rhs.row_count_;
  }
  auto source = rhs.stats_;
  auto& columns = MutableColumns();
  columns.insert(columns.end(), source->begin(), source->end());
  if (!rhs.composite_stats_->empty()) {
    if (composite_stats_.use_count() != 1) {
      composite_stats_ = std::make_shared<std::vector<CompositeColumnStats>>(
          *composite_stats_);
    }
    for (const CompositeColumnStats& cs : *rhs.composite_stats_) {
      CompositeColumnStats shifted = cs;
      shifted.first_column += left_width;
      shifted.second_column += left_width;
      composite_stats_->push_back(std::move(shifted));
    }
  }
  // Two row sources are not one table's chain: no clustering proof survives.
  layout_generation_ = 0;
}

void TableStatistics::Assign(size_t rows, std::vector<ColumnStats> columns,
                             uint64_t layout_generation) {
  row_count_ = rows;
  stats_ = std::make_shared<std::vector<ColumnStats>>(std::move(columns));
  composite_stats_ = std::make_shared<std::vector<CompositeColumnStats>>();
  layout_generation_ = layout_generation;
}

const CompositeColumnStats* TableStatistics::FindCompositeStats(
    size_t col_a, size_t col_b, bool* swapped) const noexcept {
  if (col_a == col_b || composite_stats_ == nullptr) {
    return nullptr;
  }
  const bool rev = col_a > col_b;
  const size_t first = rev ? col_b : col_a;
  const size_t second = rev ? col_a : col_b;
  for (const CompositeColumnStats& cs : *composite_stats_) {
    if (cs.first_column == first && cs.second_column == second) {
      if (swapped != nullptr) {
        *swapped = rev;
      }
      return &cs;
    }
  }
  return nullptr;
}

void TableStatistics::AssignCompositeStats(
    std::vector<CompositeColumnStats> pairs) {
  for (CompositeColumnStats& p : pairs) {
    if (p.first_column > p.second_column) {
      std::swap(p.first_column, p.second_column);
      for (CompositeTupleFrequency& f : p.most_common_tuples) {
        std::swap(f.first, f.second);
      }
    }
  }
  composite_stats_ =
      std::make_shared<std::vector<CompositeColumnStats>>(std::move(pairs));
}

double CompositeColumnStats::EstimateJoinMatches(
    const CompositeColumnStats& other, bool swap_other) const {
  if (non_null_pairs == 0 || other.non_null_pairs == 0) {
    return 0.0;
  }
  double rem_rows_a = static_cast<double>(non_null_pairs);
  size_t rem_ndv_a = std::max<size_t>(1, distinct_pairs);
  size_t min_mcv_a = non_null_pairs;
  for (const CompositeTupleFrequency& fa : most_common_tuples) {
    rem_rows_a = std::max(0.0, rem_rows_a - static_cast<double>(fa.count));
    if (rem_ndv_a > 0) {
      --rem_ndv_a;
    }
    min_mcv_a = std::min(min_mcv_a, fa.count);
  }

  double rem_rows_b = static_cast<double>(other.non_null_pairs);
  size_t rem_ndv_b = std::max<size_t>(1, other.distinct_pairs);
  size_t min_mcv_b = other.non_null_pairs;
  for (const CompositeTupleFrequency& fb : other.most_common_tuples) {
    rem_rows_b = std::max(0.0, rem_rows_b - static_cast<double>(fb.count));
    if (rem_ndv_b > 0) {
      --rem_ndv_b;
    }
    min_mcv_b = std::min(min_mcv_b, fb.count);
  }

  const double avg_rem_a =
      rem_ndv_a > 0 ? (rem_rows_a / static_cast<double>(rem_ndv_a)) : 0.0;
  const double avg_rem_b =
      rem_ndv_b > 0 ? (rem_rows_b / static_cast<double>(rem_ndv_b)) : 0.0;
  const double fallback_a =
      other.most_common_tuples.empty()
          ? avg_rem_b
          : std::min(avg_rem_b, static_cast<double>(min_mcv_b));
  const double fallback_b =
      most_common_tuples.empty()
          ? avg_rem_a
          : std::min(avg_rem_a, static_cast<double>(min_mcv_a));

  const auto same_tuple = [&](const CompositeTupleFrequency& ta,
                              const CompositeTupleFrequency& tb) {
    const Value& b1 = swap_other ? tb.second : tb.first;
    const Value& b2 = swap_other ? tb.first : tb.second;
    return SameValue(ta.first, b1) && SameValue(ta.second, b2);
  };

  double matches = 0.0;
  std::vector<bool> b_matched(other.most_common_tuples.size(), false);
  for (const CompositeTupleFrequency& ta : most_common_tuples) {
    bool hit = false;
    for (size_t j = 0; j < other.most_common_tuples.size(); ++j) {
      if (!b_matched[j] && same_tuple(ta, other.most_common_tuples[j])) {
        b_matched[j] = true;
        hit = true;
        matches += static_cast<double>(ta.count) *
                   static_cast<double>(other.most_common_tuples[j].count);
        break;
      }
    }
    if (!hit) {
      matches += static_cast<double>(ta.count) * fallback_a;
    }
  }
  for (size_t j = 0; j < other.most_common_tuples.size(); ++j) {
    if (!b_matched[j]) {
      matches +=
          static_cast<double>(other.most_common_tuples[j].count) * fallback_b;
    }
  }
  const size_t max_rem_ndv = std::max(rem_ndv_a, rem_ndv_b);
  if (rem_rows_a > 0.0 && rem_rows_b > 0.0 && max_rem_ndv > 0) {
    matches += (rem_rows_a * rem_rows_b) / static_cast<double>(max_rem_ndv);
  }
  return matches;
}

TableStatistics TableStatistics::operator*(size_t multiplier) const {
  TableStatistics result(*this);
  result.row_count_ =
      ScaleCount(result.row_count_, static_cast<double>(multiplier));
  for (ColumnStats& stats : result.MutableColumns()) {
    stats.Duplicate(multiplier);
  }
  if (!result.composite_stats_->empty()) {
    auto scaled_comp = std::make_shared<std::vector<CompositeColumnStats>>(
        *result.composite_stats_);
    for (CompositeColumnStats& cs : *scaled_comp) {
      cs.non_null_pairs =
          ScaleCount(cs.non_null_pairs, static_cast<double>(multiplier));
      cs.null_pairs =
          ScaleCount(cs.null_pairs, static_cast<double>(multiplier));
      if (multiplier == 0) {
        cs.distinct_pairs = 0;
        cs.most_common_tuples.clear();
      } else {
        for (CompositeTupleFrequency& f : cs.most_common_tuples) {
          f.count = ScaleCount(f.count, static_cast<double>(multiplier));
        }
      }
    }
    result.composite_stats_ = std::move(scaled_comp);
  }
  result.layout_generation_ = 0;
  return result;
}

Encoder& operator<<(Encoder& encoder,
                    const CompositeTupleFrequency& frequency) {
  encoder << frequency.first << frequency.second
          << static_cast<uint64_t>(frequency.count);
  return encoder;
}

Decoder& operator>>(Decoder& decoder, CompositeTupleFrequency& frequency) {
  uint64_t count = 0;
  decoder >> frequency.first >> frequency.second >> count;
  frequency.count = static_cast<size_t>(count);
  return decoder;
}

Encoder& operator<<(Encoder& encoder, const CompositeColumnStats& stats) {
  encoder << static_cast<uint64_t>(stats.first_column)
          << static_cast<uint64_t>(stats.second_column)
          << static_cast<uint64_t>(stats.non_null_pairs)
          << static_cast<uint64_t>(stats.null_pairs)
          << static_cast<uint64_t>(stats.distinct_pairs)
          << stats.most_common_tuples;
  return encoder;
}

Decoder& operator>>(Decoder& decoder, CompositeColumnStats& stats) {
  uint64_t c0 = 0;
  uint64_t c1 = 0;
  uint64_t nn = 0;
  uint64_t nulls = 0;
  uint64_t ndv = 0;
  decoder >> c0 >> c1 >> nn >> nulls >> ndv >> stats.most_common_tuples;
  if (c0 >= kMaxStatisticsColumns || c1 >= kMaxStatisticsColumns || c0 >= c1 ||
      stats.most_common_tuples.size() > kMostCommonValueCount) {
    decoder.Fail();
    return decoder;
  }
  stats.first_column = static_cast<size_t>(c0);
  stats.second_column = static_cast<size_t>(c1);
  stats.non_null_pairs = static_cast<size_t>(nn);
  stats.null_pairs = static_cast<size_t>(nulls);
  stats.distinct_pairs = static_cast<size_t>(ndv);
  return decoder;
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
  if (stats.vector_stats_.has_value()) {
    std::string blob;
    if (stats.vector_stats_->Serialize(&blob) == Status::kSuccess) {
      encoder << blob;
    }
  }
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
      if (!decoder.Failed()) {
        StatusOr<VectorColumnStatistics> vs_or =
            VectorColumnStatistics::Deserialize(blob);
        if (!vs_or.HasValue()) {
          decoder.Fail();
        } else {
          stats.vector_stats_ = vs_or.MoveValue();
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
  const std::vector<CompositeColumnStats> empty_comp;
  const auto& comps =
      stats.composite_stats_ != nullptr ? *stats.composite_stats_ : empty_comp;
  encoder << comps;
  return encoder;
}

Decoder& operator>>(Decoder& decoder, TableStatistics& stats) {
  uint64_t marker = 0;
  decoder >> marker;
  if (marker == kStatisticsMagic) {
    uint64_t version = 0;
    uint64_t rows = 0;
    decoder >> version;
    if (version != kStatisticsVersion && version != kStatisticsVersionV5 &&
        version != kStatisticsVersionV4 && version != kStatisticsVersionV3 &&
        version != kStatisticsVersionWithoutProof) {
      decoder.Fail();
      return decoder;
    }
    decoder >> rows;
    stats.row_count_ = rows;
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
    const bool has_degree_norms = version >= kStatisticsVersionV5;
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
    stats.composite_stats_ =
        std::make_shared<std::vector<CompositeColumnStats>>();
    if (version >= kStatisticsVersion && !decoder.Failed()) {
      std::vector<CompositeColumnStats> comps;
      decoder >> comps;
      if (!decoder.Failed()) {
        stats.AssignCompositeStats(std::move(comps));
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
  stats.composite_stats_ =
      std::make_shared<std::vector<CompositeColumnStats>>();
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
      const ValueType t = schema.GetColumn(i).Type();
      types.push_back(t);
      collectors.emplace_back(t);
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
    // The streaming path sees raw TLCS bytes with no Value tag, unlike
    // AddRow()->ColumnCollector::Add(), which calls CompactValue and may carry
    // an existing collation over the truncation.  There is no column-level
    // collation in Schema to recover here, so a binary VARCHAR is the only
    // faithful representation of these bytes.  Pass the full view so
    // TrackOrder observes differences beyond kStoredStringPrefixLength.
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
  return EncodeTlcsColumnStats(FinishStats());
}

}  // namespace tinylamb
