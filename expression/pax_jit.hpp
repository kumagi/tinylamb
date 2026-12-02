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
#include "table/pax_chunk/pax_chunk.hpp"

namespace tinylamb {

// Execution statistics for compressed-domain PaxChunk LLVM ORC JIT kernels.
struct PaxJitStats {
  uint64_t rgs_total{0};
  uint64_t rgs_pruned_empty{0};
  uint64_t rgs_pruned_full{0};
  uint64_t rgs_jit_executed{0};
  uint64_t rgs_fallback{0};
  double compile_ms{0.0};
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
};

struct PaxJitQ1DoubleGroup {
  std::string returnflag;
  std::string linestatus;
  double sum_qty{0.0};
  double sum_base_price{0.0};
  double sum_disc_price{0.0};  // SUM(ext * (1.0 - disc))
  double sum_charge{0.0};      // SUM(ext * (1.0 - disc) * (1.0 + tax))
  double sum_disc{0.0};
  uint64_t count_order{0};
};

struct PaxJitQ1DoubleResult {
  std::vector<PaxJitQ1DoubleGroup> groups;
  PaxJitStats stats;
};

struct PaxJitFilterRowsResult {
  std::vector<uint32_t> row_indices;
  PaxJitStats stats;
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

// Result of a compressed-domain filter + count/sum scan over a single INT64
// column.
struct PaxJitColumnAggResult {
  uint64_t count{0};
  __extension__ __int128 sum{0};
  PaxJitStats stats;
};

// Result of a compressed-domain multi-column filter + monomial SUM scan
// (e.g. TPC-H Q6, Q12, Q14).
struct PaxJitAggResult {
  uint64_t count{0};
  __extension__ __int128 sum{0};
  PaxJitStats stats;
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
//   - BitWeave (width-specialized compressed offset comparison & unpack)
//   - ForBp    (byte-width-specialized SIMD offset comparison & sparse gather)
//   - Dict / OpDict (code-width-specialized bitmask filtering & direct lookup)
//   - EliasFano (low-bit-width-specialized ctlz walk with monotone early exit)
//   - Lane     (lane-count-specialized register arithmetic, zero payload reads)
//   - Arith    (O(1) closed-form range & arithmetic series fold)
//   - Const    (O(1) zero-loop fold)
//   - Plain    (SIMD bswap64 comparison & sum)
//   - OpDict VARCHAR (zero-decode code-domain IN/EQ filter & direct GROUP BY)
//
// Any unsupported scheme or nullable cell safely falls back to PaxChunk's
// verified decoder so results are always exact across all 68 schemes.
class PaxCompressedJit {
 public:
  // Returns true if LLVM ORC JIT is compiled in and available.
  [[nodiscard]] static bool IsAvailable() noexcept;

  // Single-column compressed-domain range filter + COUNT + SUM.
  // Evaluates `pred` directly on the compressed encoding of `pred.col`.
  [[nodiscard]] static PaxJitColumnAggResult FilterCountSumColumn(
      const PaxChunk& chunk, const PaxIntRangePred& pred);

  // Single-column compressed-domain VARCHAR IN/EQ filter COUNT.
  [[nodiscard]] static PaxJitColumnAggResult FilterCountVarcharIn(
      const PaxChunk& chunk, const PaxVarcharInPred& pred);

  // Multi-column compressed-domain filter (INT64 ranges + VARCHAR IN) fused
  // with monomial SUM (`terms`: sum_t coeff_t * prod_{c in cols_t} val(c)).
  // Covers TPC-H Q6, Q12-scan, Q14-scan, etc.
  [[nodiscard]] static PaxJitAggResult FusedFilterAggregate(
      const PaxChunk& chunk, std::span<const PaxIntRangePred> int_preds,
      std::span<const PaxVarcharInPred> str_preds,
      std::span<const AggTerm> terms);

  // TPC-H Q1 compressed-domain fused filter + OpDict code-domain GROUP BY
  // + 6-aggregate accumulation in a single pass per row group.
  [[nodiscard]] static PaxJitQ1Result FusedTpchQ1(
      const PaxChunk& chunk, slot_t col_shipdate, int64_t shipdate_le,
      slot_t col_returnflag, slot_t col_linestatus, slot_t col_quantity,
      slot_t col_extendedprice, slot_t col_discount, slot_t col_tax);

  // Production SQL DOUBLE-domain fused filter + scalar aggregate (supports
  // INT64/DATE, DOUBLE (ALP compressed mantissa), and VARCHAR OpDict preds,
  // with multi-threaded row-group parallelism).
  [[nodiscard]] static PaxJitDoubleAggResult FusedDoubleFilterAggregate(
      const PaxChunk& chunk, std::span<const PaxIntRangePred> int_preds,
      std::span<const PaxDoubleRangePred> dbl_preds,
      std::span<const PaxVarcharInPred> str_preds, const PaxDoubleAggSpec& agg,
      int threads = 1);

  // Production SQL DOUBLE-domain TPC-H Q1 fused filter + OpDict GROUP BY +
  // ALP compressed-domain 6-aggregate accumulation (multi-threaded).
  [[nodiscard]] static PaxJitQ1DoubleResult FusedTpchQ1Double(
      const PaxChunk& chunk, slot_t col_shipdate, int64_t shipdate_le,
      slot_t col_returnflag, slot_t col_linestatus, slot_t col_quantity,
      slot_t col_extendedprice, slot_t col_discount, slot_t col_tax,
      int threads = 1);

  // Compressed-domain parallel row-index prefilter for JOIN probe / general
  // table scans. Evaluates INT64/DATE, DOUBLE (ALP), and VARCHAR (OpDict/Dict)
  // predicates directly on compressed encodings and returns sorted ascending
  // global row indices of surviving rows.
  [[nodiscard]] static PaxJitFilterRowsResult FilterRowIndices(
      const PaxChunk& chunk, std::span<const PaxIntRangePred> int_preds,
      std::span<const PaxDoubleRangePred> dbl_preds,
      std::span<const PaxVarcharInPred> str_preds, int threads = 1);

  // --- Direct PaxNativeBlock compressed-domain LLVM ORC JIT entry points ---
  // Works on ALL 68 PaxChunk::Scheme encodings (INT64/DATE, DOUBLE, VARCHAR)
  // directly from LSTableStore / TlcsFile PaxNativeBlock compressed buffers.
  [[nodiscard]] static PaxJitColumnAggResult FilterCountSumBlock(
      const PaxNativeBlock& block, const PaxIntRangePred& pred);

  [[nodiscard]] static PaxJitDoubleAggResult FilterCountSumDoubleBlock(
      const PaxNativeBlock& block, const PaxDoubleRangePred& pred);

  [[nodiscard]] static PaxJitColumnAggResult FilterCountVarcharInBlock(
      const PaxNativeBlock& block, const PaxVarcharInPred& pred);

  [[nodiscard]] static uint32_t FilterMaskSubRegion(
      const PaxNativeSubRegion& sub, const PaxIntRangePred& pred, bool and_mode,
      uint64_t* mask_words, PaxJitStats* stats = nullptr);

  [[nodiscard]] static uint32_t FilterMaskDoubleSubRegion(
      const PaxNativeSubRegion& sub, const PaxDoubleRangePred& pred,
      bool and_mode, uint64_t* mask_words, PaxJitStats* stats = nullptr);

  [[nodiscard]] static uint32_t FilterMaskVarcharSubRegion(
      const PaxNativeSubRegion& sub, const PaxVarcharInPred& pred,
      bool and_mode, uint64_t* mask_words, PaxJitStats* stats = nullptr);

  // Direct multi-column compressed-domain JIT over `.tlcs` mmap / in-memory
  // `PaxNativeGrid` blocks (zero `PaxChunk` rebuild, zero full decompression).
  [[nodiscard]] static PaxJitDoubleAggResult
  FusedDoubleFilterAggregateNativeGrid(
      const PaxNativeGrid& grid, std::span<const PaxIntRangePred> int_preds,
      std::span<const PaxDoubleRangePred> dbl_preds,
      std::span<const PaxVarcharInPred> str_preds, const PaxDoubleAggSpec& agg,
      int threads = 1);

  [[nodiscard]] static PaxJitFilterRowsResult FilterRowIndicesNativeGrid(
      const PaxNativeGrid& grid, std::span<const PaxIntRangePred> int_preds,
      std::span<const PaxDoubleRangePred> dbl_preds,
      std::span<const PaxVarcharInPred> str_preds, int threads = 1);
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_PAX_JIT_HPP
