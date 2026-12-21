/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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
#include "table/stats/extended_stats.hpp"
#include "table/stats/xbound_sketch.hpp"
#include "table/vector_statistics.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
struct Row;
class Table;
class Transaction;
class Encoder;
class Decoder;
class TableStatistics;

inline constexpr size_t kHistogramBucketCount = 64;
inline constexpr size_t kBoundaryValueCount = 5;
inline constexpr size_t kMostCommonValueCount = 16;

struct ValueFrequency {
  Value value;
  size_t count{0};

  bool operator==(const ValueFrequency&) const = default;
  friend Encoder& operator<<(Encoder& encoder, const ValueFrequency& frequency);
  friend Decoder& operator>>(Decoder& decoder, ValueFrequency& frequency);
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
      std::vector<ValueFrequency> most_common_values, double correlation,
      double degree_l2_norm = 0.0, double degree_linf_norm = 0.0,
      double avg_width_bytes = 0.0, uint8_t collation = 0,
      bool norms_exact_upper = false);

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
  // Fraction of adjacent non-NULL scan-order pairs that are non-decreasing.
  // Correlation() >= 1.0 paired with LayoutGeneration() certifies clustered
  // order; derived statistics must clear LayoutGeneration().
  [[nodiscard]] double Correlation() const { return correlation_; }
  // Direction-independent locality for I/O costing (never certifies order).
  [[nodiscard]] double ClusteringStrength() const;
  // True only when ANALYZE never observed this column (distinct from all-NULL).
  [[nodiscard]] bool Unmeasured() const {
    return non_null_count_ == 0 && null_count_ == 0;
  }
  // Preserves row mass and NDV upper bound across transforms, dropping values.
  [[nodiscard]] ColumnStats UntransformedPrior() const;

  [[nodiscard]] double EstimateEqual(const Value& value) const;
  [[nodiscard]] double EstimateJoinMatches(const ColumnStats& other,
                                           bool null_safe = false) const;
  // LpBound (SIGMOD 2025) degree norms.
  [[nodiscard]] double DegreeL2Norm() const;
  [[nodiscard]] double DegreeLinfNorm() const;
  [[nodiscard]] bool NormsExactUpper() const { return norms_exact_upper_; }
  [[nodiscard]] const std::optional<stats::ThetaSketch>& GetThetaSketch()
      const noexcept {
    return theta_sketch_;
  }
  void SetThetaSketch(stats::ThetaSketch sketch) {
    theta_sketch_ = std::move(sketch);
  }
  [[nodiscard]] double AvgWidthBytes() const { return avg_width_bytes_; }
  [[nodiscard]] uint8_t CollationId() const { return collation_; }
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
  void DecodeTail(Decoder& decoder, bool has_correlation, bool has_vector_stats,
                  bool vector_has_presence_flag, bool has_degree_norms,
                  bool has_width_and_collation = false);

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
  double avg_width_bytes_{0.0};
  uint8_t collation_{0};
  bool norms_exact_upper_{false};
  std::optional<stats::ThetaSketch> theta_sketch_;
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
    return row_count_ == other.row_count_ && *stats_ == *other.stats_;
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

  // Table::LayoutGeneration() at ANALYZE time (0 = unmeasured / invalidated).
  // Derived statistics must clear this field.
  [[nodiscard]] uint64_t LayoutGeneration() const { return layout_generation_; }
  [[nodiscard]] int64_t AnalyzedAtMs() const { return analyzed_at_ms_; }
  [[nodiscard]] uint64_t ModificationCount() const {
    return modification_count_;
  }
  void SetAnalyzedAtMs(int64_t ms) { analyzed_at_ms_ = ms; }
  void SetModificationCount(uint64_t mods) { modification_count_ = mods; }
  [[nodiscard]] const std::vector<Row>* RowSample() const noexcept {
    return row_sample_ ? row_sample_.get() : nullptr;
  }
  void SetRowSampleForTesting(std::vector<Row> sample) {
    row_sample_ = std::make_shared<std::vector<Row>>(std::move(sample));
  }
  [[nodiscard]] const std::vector<stats::FunctionalDependencyStat>*
  FunctionalDeps() const noexcept {
    return functional_deps_ ? functional_deps_.get() : nullptr;
  }
  void SetFunctionalDepsForTesting(
      std::vector<stats::FunctionalDependencyStat> fds) {
    functional_deps_ =
        std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
            std::move(fds));
  }
  [[nodiscard]] static uint64_t FullScanCountForTesting() noexcept;

  [[nodiscard]] double EstimateCount(int column_index, const Value& from,
                                     const Value& to) const;
  [[nodiscard]] TableStatistics TransformBy(int column_index, const Value& from,
                                            const Value& to) const;
  [[nodiscard]] TableStatistics Filter(const Schema& schema,
                                       const Expression& predicate) const;
  [[nodiscard]] TableStatistics ScaleToRows(size_t rows) const;
  // Scales row count and NDV without copying histogram or MCV vectors.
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
  std::shared_ptr<std::vector<Row>> row_sample_;
  std::shared_ptr<std::vector<stats::FunctionalDependencyStat>>
      functional_deps_;
  uint64_t layout_generation_{0};
  int64_t analyzed_at_ms_{0};
  uint64_t modification_count_{0};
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
  [[nodiscard]] bool BudgetExceeded() const noexcept;
  [[nodiscard]] bool HasVectorColumns() const noexcept;
  [[nodiscard]] std::vector<ColumnStats> FinishStats() const;
  [[nodiscard]] std::string FinishEncoded() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// Decode the stats blob written in the checked TLCS directory. Derivations
// from optimizer statistics must not use its exact boundary-count contract.
[[nodiscard]] std::optional<std::vector<ColumnStats>> DecodeTlcsColumnStats(
    std::string_view encoded, size_t column_count);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_STATISTICS_HPP
