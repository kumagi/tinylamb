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

#ifndef TINYLAMB_TABLE_STATISTICS_HPP
#define TINYLAMB_TABLE_STATISTICS_HPP

#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "expression/expression.hpp"
#include "table/vector_statistics.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
struct Row;
class Table;
class Transaction;
class Encoder;
class Decoder;
class TableStatistics;

inline constexpr size_t kHistogramBucketCount = 16;
inline constexpr size_t kBoundaryValueCount = 5;
inline constexpr size_t kMostCommonValueCount = 5;
inline constexpr size_t kMaxCompositeStatPairs = 6;

struct ValueFrequency {
  Value value;
  size_t count{0};

  bool operator==(const ValueFrequency&) const = default;
  friend Encoder& operator<<(Encoder& encoder, const ValueFrequency& frequency);
  friend Decoder& operator>>(Decoder& decoder, ValueFrequency& frequency);
};

struct CompositeTupleFrequency {
  Value first;
  Value second;
  size_t count{0};

  bool operator==(const CompositeTupleFrequency&) const = default;
  friend Encoder& operator<<(Encoder& encoder,
                             const CompositeTupleFrequency& frequency);
  friend Decoder& operator>>(Decoder& decoder,
                             CompositeTupleFrequency& frequency);
};

struct CompositeColumnStats {
  size_t first_column{0};
  size_t second_column{0};
  size_t non_null_pairs{0};
  size_t null_pairs{0};
  size_t distinct_pairs{0};
  std::vector<CompositeTupleFrequency> most_common_tuples;

  [[nodiscard]] double EstimateJoinMatches(const CompositeColumnStats& other,
                                           bool swap_other = false) const;

  bool operator==(const CompositeColumnStats&) const = default;
  friend Encoder& operator<<(Encoder& encoder,
                             const CompositeColumnStats& stats);
  friend Decoder& operator>>(Decoder& decoder, CompositeColumnStats& stats);
};

// Equi-depth histogram bucket. Values are inclusive at both boundaries.
struct HistogramBucket {
  Value lower;
  Value upper;
  size_t count{0};
  size_t distinct{0};

  bool operator==(const HistogramBucket&) const = default;
  friend Encoder& operator<<(Encoder& encoder, const HistogramBucket& bucket);
  friend Decoder& operator>>(Decoder& decoder, HistogramBucket& bucket);
};

class ColumnStats {
 public:
  ColumnStats() = default;
  explicit ColumnStats(ValueType type) : type_(type) {}
  static ColumnStats FromRawParts(
      ValueType type, size_t non_null_count, size_t null_count,
      size_t distinct_count, std::vector<HistogramBucket> histogram,
      std::vector<ValueFrequency> lowest_values,
      std::vector<ValueFrequency> highest_values,
      std::vector<ValueFrequency> most_common_values, double correlation);

  [[nodiscard]] ValueType Type() const { return type_; }
  [[nodiscard]] size_t Count() const { return non_null_count_; }
  [[nodiscard]] size_t NonNullCount() const { return non_null_count_; }
  [[nodiscard]] size_t NullCount() const { return null_count_; }
  [[nodiscard]] size_t Distinct() const { return distinct_count_; }
  [[nodiscard]] const std::vector<HistogramBucket>& Histogram() const {
    return histogram_;
  }
  [[nodiscard]] const std::vector<ValueFrequency>& LowestValues() const {
    return lowest_values_;
  }
  [[nodiscard]] const std::vector<ValueFrequency>& HighestValues() const {
    return highest_values_;
  }
  [[nodiscard]] const std::vector<ValueFrequency>& MostCommonValues() const {
    return most_common_values_;
  }
  [[nodiscard]] const std::optional<VectorColumnStatistics>& VectorStats()
      const {
    return vector_stats_;
  }
  void SetVectorStats(std::optional<VectorColumnStatistics> vector_stats) {
    vector_stats_ = std::move(vector_stats);
  }
  // Physical-order correlation in [0,1]: the fraction of adjacent non-NULL
  // pairs observed in scan order that are non-decreasing. 1.0 means the
  // column is stored in sorted order (range scans over an index on this
  // column are mostly sequential heap reads); ~0.5 means random order.
  // Used by the optimizer both to cost range scans and — when paired with a
  // matching TableStatistics::LayoutGeneration() and NOT NULL catalog checks —
  // to certify clustered ascending order (Correlation() >= 1.0) for sort
  // elision and LIMIT folding. Derived statistics must drop LayoutGeneration()
  // rather than carrying a stale correlation proof.
  [[nodiscard]] double Correlation() const { return correlation_; }
  // Direction-independent locality for range I/O costing. Ascending and
  // descending runs both have sequential locality; random adjacency is weak.
  // Unlike Correlation(), this must never certify ascending output order.
  [[nodiscard]] double ClusteringStrength() const;
  // True when ANALYZE (or a stats-preserving derivation) never measured this
  // column: neither non-NULL nor NULL rows were ever counted. A measured
  // all-NULL column has NullCount() > 0, so only an unmeasured column can
  // have both counters at zero. Estimation must treat such a column as
  // unknown (neutral defaults), never as proof of an empty result: a computed
  // projection column that lost its stats would otherwise zero out every
  // selectivity above it and collapse the whole plan's row estimates.
  [[nodiscard]] bool Unmeasured() const {
    return non_null_count_ == 0 && null_count_ == 0;
  }
  // A prior for a column produced by a type-preserving transform of this
  // column (e.g. UPPER(x)): row mass and NDV carry over as an upper-bound
  // prior (a transform can only merge distinct values), while per-value
  // payloads (histogram, MCV, boundary values) are dropped because they
  // describe the pre-transform domain.
  [[nodiscard]] ColumnStats UntransformedPrior() const;

  [[nodiscard]] double EstimateEqual(const Value& value) const;
  // Matching pairs, including skew and NULL mass (only for null-safe equality).
  // Estimates never establish a semantic uniqueness or emptiness proof.
  [[nodiscard]] double EstimateJoinMatches(const ColumnStats& other,
                                           bool null_safe = false) const;
  // LpBound (SIGMOD 2025) degree-sequence norms (0.0 when unmeasured) and
  // Holder-inequality pessimistic upper bound on equijoin output cardinality:
  //   min(||d_L||_1 * ||d_R||_inf, ||d_L||_inf * ||d_R||_1, ||d_L||_2 *
  //   ||d_R||_2).
  [[nodiscard]] double DegreeL2Norm() const;
  [[nodiscard]] double DegreeLinfNorm() const;
  [[nodiscard]] double EstimateLpJoinUpperBound(const ColumnStats& other,
                                                bool null_safe = false) const;
  [[nodiscard]] double EstimateRange(const std::optional<Value>& lower,
                                     bool lower_inclusive,
                                     const std::optional<Value>& upper,
                                     bool upper_inclusive) const;

  ColumnStats& operator*=(double multiplier);
  bool operator==(const ColumnStats& other) const;

  friend Encoder& operator<<(Encoder& encoder, const ColumnStats& stats);
  friend Decoder& operator>>(Decoder& decoder, ColumnStats& stats);
  friend Encoder& operator<<(Encoder& encoder, const TableStatistics& stats);
  friend Decoder& operator>>(Decoder& decoder, TableStatistics& stats);
  friend std::string EncodeTlcsColumnStats(
      const std::vector<ColumnStats>& columns);
  friend std::optional<std::vector<ColumnStats>> DecodeTlcsColumnStats(
      std::string_view encoded, size_t column_count);
  friend std::ostream& operator<<(std::ostream& out, const ColumnStats& stats);

 private:
  friend class TableStatistics;
  friend class StreamingStatsCollector;

  [[nodiscard]] double EstimateLessThan(const Value& value) const;
  void Duplicate(size_t multiplier);
  void EncodeFixedFieldsAndCorrelation(Encoder& encoder) const;
  // Reads everything through most_common_values_.  The correlation tail is
  // the caller's job: a standalone payload probes Decoder::AtEnd(), while
  // the TableStatistics vector decode knows the record version.
  void DecodeFixedFields(Decoder& decoder);

  ValueType type_{ValueType::kNull};
  size_t non_null_count_{0};
  size_t null_count_{0};
  size_t distinct_count_{0};
  std::vector<HistogramBucket> histogram_;
  std::vector<ValueFrequency> lowest_values_;
  std::vector<ValueFrequency> highest_values_;
  std::vector<ValueFrequency> most_common_values_;
  double correlation_{1.0};
  double degree_l2_norm_{0.0};
  double degree_linf_norm_{0.0};
  std::optional<VectorColumnStatistics> vector_stats_;
};

class TableStatistics {
 public:
  explicit TableStatistics(const Schema& schema);
  TableStatistics(const TableStatistics&) = default;
  TableStatistics(TableStatistics&&) = default;
  TableStatistics& operator=(const TableStatistics&) = default;
  TableStatistics& operator=(TableStatistics&&) = default;
  bool operator==(const TableStatistics& other) const {
    // layout_generation_ is only a freshness handle, not statistical content:
    // the same ANALYZE result read in another incarnation must compare equal.
    return row_count_ == other.row_count_ && *stats_ == *other.stats_ &&
           *composite_stats_ == *other.composite_stats_;
  }
  ~TableStatistics() = default;

  Status Update(Transaction& txn, const Table& target);

  // Inverse selectivity kept for the existing Plan API. A return value of 10
  // means that approximately one tenth of the input rows survive.
  [[nodiscard]] double ReductionFactor(const Schema& schema,
                                       const Expression& predicate) const;
  [[nodiscard]] double EstimateSelectivity(const Schema& schema,
                                           const Expression& predicate) const;

  [[nodiscard]] size_t Rows() const { return row_count_; }
  [[nodiscard]] size_t Columns() const { return stats_->size(); }
  // Group cardinality with duplicate keys removed and exponential backoff
  // when no joint distribution has been measured. NULL is one group.
  [[nodiscard]] double EstimateDistinctRows(
      const std::vector<size_t>& columns) const;
  [[nodiscard]] const ColumnStats& Column(size_t index) const {
    return stats_->at(index);
  }
  [[nodiscard]] const std::vector<CompositeColumnStats>& CompositeStats()
      const noexcept {
    return *composite_stats_;
  }
  // Looks up measured joint statistics for (col_a, col_b). Sets `*swapped =
  // true` when the stored pair order is (col_b, col_a).
  [[nodiscard]] const CompositeColumnStats* FindCompositeStats(
      size_t col_a, size_t col_b, bool* swapped = nullptr) const noexcept;
  void AssignCompositeStats(std::vector<CompositeColumnStats> pairs);

  // Table::LayoutGeneration() at the moment these statistics were measured
  // (0 = never measured in this process, or measured across a row mutation).
  //
  // This is the only staleness handle a physical-order claim gets: a full scan
  // reports the clustered order of a column only while the generation recorded
  // here still equals the table's, which means no INSERT/UPDATE/DELETE has
  // touched the row pages since ANALYZE walked them -- so the per-column
  // Correlation() values describe the chain the scan will walk. Derived
  // statistics (Filter/TransformBy/ScaleToRows/ScaleCardinality/Concat/*) drop
  // the generation: they describe a hypothetical row set, not this table.
  [[nodiscard]] uint64_t LayoutGeneration() const { return layout_generation_; }

  [[nodiscard]] double EstimateCount(int column_index, const Value& from,
                                     const Value& to) const;
  [[nodiscard]] TableStatistics TransformBy(int column_index, const Value& from,
                                            const Value& to) const;
  [[nodiscard]] TableStatistics Filter(const Schema& schema,
                                       const Expression& predicate) const;
  [[nodiscard]] TableStatistics ScaleToRows(size_t rows) const;
  // Same row-count and NDV scaling as ScaleToRows, without copying histogram
  // or MCV payloads. Join costing only reads row counts and distinct counts;
  // the histogram vectors were the dominant allocation in join costing.
  [[nodiscard]] TableStatistics ScaleCardinality(size_t rows) const;

  void Concat(const TableStatistics& rhs);
  TableStatistics operator*(size_t multiplier) const;

  // Rebuild from per-column catalog entries. Missing columns stay default.
  // |layout_generation| is the table's row-layout generation the columns were
  // measured at; 0 (the default) means "no clustering proof".
  void Assign(size_t rows, std::vector<ColumnStats> columns,
              uint64_t layout_generation = 0);

  friend Encoder& operator<<(Encoder& encoder, const TableStatistics& stats);
  friend Decoder& operator>>(Decoder& decoder, TableStatistics& stats);
  friend std::ostream& operator<<(std::ostream& out,
                                  const TableStatistics& stats);

 private:
  size_t row_count_{0};
  std::vector<ColumnStats>& MutableColumns() {
    if (stats_.use_count() != 1) {
      stats_ = std::make_shared<std::vector<ColumnStats>>(*stats_);
    }
    return *stats_;
  }
  std::shared_ptr<std::vector<ColumnStats>> stats_ =
      std::make_shared<std::vector<ColumnStats>>();
  std::shared_ptr<std::vector<CompositeColumnStats>> composite_stats_ =
      std::make_shared<std::vector<CompositeColumnStats>>();
  uint64_t layout_generation_{0};
};

// Incremental row-at-a-time statistics builder using the same collector and
// reservoir logic as TableStatistics::Update.
class StreamingStatsCollector {
 public:
  explicit StreamingStatsCollector(const Schema& schema);
  ~StreamingStatsCollector();
  StreamingStatsCollector(const StreamingStatsCollector&) = delete;
  StreamingStatsCollector& operator=(const StreamingStatsCollector&) = delete;
  StreamingStatsCollector(StreamingStatsCollector&&) noexcept;
  StreamingStatsCollector& operator=(StreamingStatsCollector&&) noexcept;

  void AddRow(const Row& row);
  void BeginRow();
  void AddNull(slot_t col);
  void AddInt(slot_t col, int64_t val, bool is_unsigned = false);
  void AddDouble(slot_t col, double val);
  void AddVarChar(slot_t col, std::string_view val);
  [[nodiscard]] uint64_t RowCount() const noexcept;
  [[nodiscard]] std::vector<ColumnStats> FinishStats() const;
  [[nodiscard]] std::string FinishEncoded() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// Encode / decode the stats blob written in the checked TLCS directory.
// Derivations from optimizer statistics must not use its exact boundary-count
// contract.
[[nodiscard]] std::string EncodeTlcsColumnStats(
    const std::vector<ColumnStats>& columns);
[[nodiscard]] std::optional<std::vector<ColumnStats>> DecodeTlcsColumnStats(
    std::string_view encoded, size_t column_count);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_STATISTICS_HPP
