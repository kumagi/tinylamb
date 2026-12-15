/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_PAX_JIT_HPP
#define TINYLAMB_EXPRESSION_PAX_JIT_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "table/pax_chunk/pax_chunk.hpp"

namespace tinylamb {

// Execution statistics for compressed-domain PaxChunk LLVM ORC JIT kernels.
struct PaxJitStats {
  uint64_t rgs_total{0};
  uint64_t rgs_pruned_empty{0};
  uint64_t rgs_pruned_full{0};
  uint64_t rgs_jit_executed{0};
  uint64_t rgs_jit_direct_compressed{0};
  uint64_t rgs_jit_decompressed{0};
  uint64_t rgs_fallback{0};
  uint64_t decompressed_rows{0};
  uint64_t decompressed_bytes{0};
  double compile_ms{0.0};

  void Merge(const PaxJitStats& other) noexcept {
    rgs_total += other.rgs_total;
    rgs_pruned_empty += other.rgs_pruned_empty;
    rgs_pruned_full += other.rgs_pruned_full;
    rgs_jit_executed += other.rgs_jit_executed;
    rgs_jit_direct_compressed += other.rgs_jit_direct_compressed;
    rgs_jit_decompressed += other.rgs_jit_decompressed;
    rgs_fallback += other.rgs_fallback;
    decompressed_rows += other.decompressed_rows;
    decompressed_bytes += other.decompressed_bytes;
    compile_ms += other.compile_ms;
  }

  [[nodiscard]] std::string FormatSummary() const {
    return "rgs_total=" + std::to_string(rgs_total) +
           " direct_compressed=" + std::to_string(rgs_jit_direct_compressed) +
           " decompressed_jit=" + std::to_string(rgs_jit_decompressed) +
           " pruned_empty=" + std::to_string(rgs_pruned_empty) +
           " pruned_full=" + std::to_string(rgs_pruned_full) +
           " fallback=" + std::to_string(rgs_fallback) +
           " decompressed_rows=" + std::to_string(decompressed_rows) +
           " decompressed_bytes=" + std::to_string(decompressed_bytes);
  }
};

// Lightweight thread-local scope (mirroring OocQueryScope) that aggregates
// PaxJitStats across PaxCompressedJit calls within a query (e.g. EXPLAIN
// ANALYZE).
class PaxJitQueryScope {
 public:
  explicit PaxJitQueryScope(PaxJitStats* stats) noexcept;
  PaxJitQueryScope(const PaxJitQueryScope&) = delete;
  PaxJitQueryScope& operator=(const PaxJitQueryScope&) = delete;
  PaxJitQueryScope(PaxJitQueryScope&&) = delete;
  PaxJitQueryScope& operator=(PaxJitQueryScope&&) = delete;
  ~PaxJitQueryScope();

  [[nodiscard]] static PaxJitStats* Current() noexcept;
  [[nodiscard]] static PaxJitQueryScope* CurrentScope() noexcept;
  static void Record(const PaxJitStats& stats) noexcept;

  [[nodiscard]] PaxJitStats* Stats() const noexcept { return stats_; }
  [[nodiscard]] PaxJitQueryScope* PrevScope() const noexcept {
    return prev_scope_;
  }

 private:
  PaxJitStats* stats_{nullptr};
  PaxJitQueryScope* prev_scope_{nullptr};
};

enum class PaxJitOpKind : uint8_t {
  kFilterIntMask = 0,
  kFilterDoubleMask = 1,
  kFilterVarcharInMask = 2,
  kFilterCountSumInt = 3,
  kFilterCountSumDouble = 4,
  kFusedDoubleAgg = 5,
  kCount = 6,
};

struct PaxJitSchemeOpCounters {
  uint64_t direct_compressed_rgs{0};
  uint64_t decompressed_jit_rgs{0};
  uint64_t fallback_rgs{0};
  uint64_t decompressed_rows{0};
  uint64_t decompressed_bytes{0};
};

struct PaxJitDecompressionTelemetry {
  std::array<std::array<PaxJitSchemeOpCounters,
                        static_cast<size_t>(PaxJitOpKind::kCount)>,
             kPaxSchemeCount>
      by_scheme_op{};
  PaxJitSchemeOpCounters totals{};
};

// Range predicate on an INT64 column:
//   has_lo: col >= lo (if lo_inclusive) or col > lo
//   has_hi: col <= hi (if hi_inclusive) or col < hi
// Can represent any single comparison (=, <, <=, >, >=) or closed/half-open
// range in one compressed-domain pass.
struct PaxIntRangePred {
  slot_t col{0};
  bool has_lo{false};
  bool lo_inclusive{true};
  int64_t lo{0};
  bool has_hi{false};
  bool hi_inclusive{true};
  int64_t hi{0};
};

// Equality / IN-list predicate on a VARCHAR column (evaluated in the
// compressed OpDict/Dict code domain with zero string decoding per row).
struct PaxVarcharInPred {
  slot_t col{0};
  std::vector<std::string> values;
};

// Range predicate on a DOUBLE column (evaluated directly in the compressed
// integer mantissa domain when encoded with ALP + BitWeave/Dict/Const).
struct PaxDoubleRangePred {
  slot_t col{0};
  bool has_lo{false};
  bool lo_inclusive{true};
  double lo{0.0};
  bool has_hi{false};
  bool hi_inclusive{true};
  double hi{0.0};
};

enum class PaxDoubleAggShape : uint8_t {
  kCountStar = 0,
  kSingleCol = 1,                        // SUM(c0)
  kMulTwoCols = 2,                       // SUM(c0 * c1)
  kMulConstMinusCol = 3,                 // SUM(c0 * (k0 - c1))
  kMulConstMinusColMulConstPlusCol = 4,  // SUM(c0 * (k0 - c1) * (k1 + c2))
};

struct PaxDoubleAggSpec {
  PaxDoubleAggShape shape{PaxDoubleAggShape::kCountStar};
  slot_t col0{0};
  slot_t col1{0};
  slot_t col2{0};
  double k0{1.0};
  double k1{1.0};
};

struct PaxJitDoubleAggResult {
  uint64_t count{0};
  double sum{0.0};
  PaxJitStats stats;
  Status status{Status::kSuccess};
};

struct PaxJitFilterRowsResult {
  std::vector<uint32_t> row_indices;
  PaxJitStats stats;
  Status status{Status::kSuccess};
};

// Zero-copy view of one compressed column block from `.tlcs` mmap
// (`raw_bytes`) or an in-memory `LSTableStore` (`owned_block`).
struct PaxNativeColBlockRef {
  std::span<const uint8_t> raw_bytes;
  const PaxNativeBlock* owned_block{nullptr};
  bool has_null{false};
  bool has_min_max{false};
  bool has_double_min_max{false};
  int64_t min_int{0};
  int64_t max_int{0};
  double min_double{0.0};
  double max_double{0.0};
};

// Multi-block, multi-column grid of compressed `kPaxNative*` blocks allowing
// PaxCompressedJit to execute directly on `.tlcs` mmap bytes or in-memory
// `LSTableStore` blocks without rebuilding a `PaxChunk`.
struct PaxNativeGrid {
  uint32_t block_count{0};
  uint32_t col_count{0};
  const uint32_t* block_rows{nullptr};
  const PaxNativeColBlockRef* cols{nullptr};
};

// Result row for TPC-H Q1 compressed-domain fused GROUP BY aggregation.
struct PaxJitQ1Group {
  std::string returnflag;
  std::string linestatus;
  __extension__ __int128 sum_qty{0};
  __extension__ __int128 sum_base_price{0};
  __extension__ __int128 sum_disc_price{0};  // SUM(ext * (100 - disc))
  __extension__ __int128 sum_charge{
      0};  // SUM(ext * (100 - disc) * (100 + tax))
  __extension__ __int128 sum_disc{0};
  uint64_t count_order{0};
};

struct PaxJitQ1Result {
  std::vector<PaxJitQ1Group> groups;
  PaxJitStats stats;
};

// Compressed-domain LLVM ORC JIT engine over PaxChunk's native encodings.
//
// Unlike JitInt64Kernels (which require materialized `const int64_t*` arrays),
// PaxCompressedJit compiles scheme- and bit-width-specialized LLVM IR kernels
// that operate directly on PaxChunk's compressed byte streams:
//   - BitWeave  (width-specialized compressed offset comparison & unpack)
//   - ForBp     (byte-width-specialized SIMD offset comparison & sparse gather)
//   - Dict / OpDict (code-width-specialized bitmask filtering & direct lookup)
//   - DeltaFp   (sorted delta compression)
//   - Rle       (run-length encoding)
//   - Const     (O(1) zero-loop fold)
//   - Plain     (SIMD bswap64 comparison & sum)
//   - Alp / Chimp128 (DOUBLE encoding + compressed mantissa domain)
//   - Fsst      (VARCHAR symbol-table compression)
//   - OpDict VARCHAR (zero-decode code-domain IN/EQ filter & direct GROUP BY)
//
// Nullable cells apply the column's non-null validity bitmap after compressed
// mask evaluation; any unsupported scheme or truncated bitmap safely falls back
// to PaxChunk's verified decoder so results are always exact across all 11
// retained schemes.
class PaxCompressedJit {
 public:
  // Returns true if LLVM ORC JIT is compiled in and available.
  [[nodiscard]] static bool IsAvailable() noexcept;

  // Returns true if PaxCompressedJit supports accelerated compressed-domain
  // execution on columns of `type` (`kInt64`, `kDate`, `kDouble`, `kVarChar`,
  // `kBytes`); `kStruct`, `kArray`, `kNumeric`, and `kNull` safely fall back.
  [[nodiscard]] static bool SupportsColumnType(ValueType type) noexcept;

  // TPC-H Q1 compressed-domain fused filter + OpDict code-domain GROUP BY
  // + 6-aggregate accumulation in a single pass per row group.
  [[nodiscard]] static PaxJitQ1Result FusedTpchQ1(
      const PaxChunk& chunk, slot_t col_shipdate, int64_t shipdate_le,
      slot_t col_returnflag, slot_t col_linestatus, slot_t col_quantity,
      slot_t col_extendedprice, slot_t col_discount, slot_t col_tax);

  // Compressed-domain parallel row-index prefilter for general table scans.
  // Evaluates INT64/DATE, DOUBLE (ALP), and VARCHAR (OpDict/Dict) predicates
  // directly on compressed encodings and returns sorted ascending global row
  // indices of surviving rows.
  [[nodiscard]] static PaxJitFilterRowsResult FilterRowIndices(
      const PaxChunk& chunk, std::span<const PaxIntRangePred> int_preds,
      std::span<const PaxDoubleRangePred> dbl_preds,
      std::span<const PaxVarcharInPred> str_preds, int threads = 1);

  // Direct multi-column compressed-domain JIT over `.tlcs` mmap / in-memory
  // `PaxNativeGrid` blocks (zero `PaxChunk` rebuild, zero full decompression).
  [[nodiscard]] static PaxJitDoubleAggResult
  FusedDoubleFilterAggregateNativeGrid(
      const PaxNativeGrid& grid, std::span<const PaxIntRangePred> int_preds,
      std::span<const PaxDoubleRangePred> dbl_preds,
      std::span<const PaxVarcharInPred> str_preds, const PaxDoubleAggSpec& agg,
      int threads = 1);

  [[nodiscard]] static PaxJitDecompressionTelemetry
  GetDecompressionTelemetry() noexcept;
  static void ResetDecompressionTelemetry() noexcept;

  // Test-only failure injection for parallel PAX JIT workers (Status::kSuccess
  // clears injection).
  static void SetInjectParallelFailureForTest(StatusCode code) noexcept;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_PAX_JIT_HPP
