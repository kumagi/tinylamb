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

// Dense bitset membership predicate (e.g. join RuntimeFilterGroup):
// value `v` matches iff `(uint64_t)(v - lo) < span` and bit `v - lo` is set
// in `bits`.
struct PaxDenseBitsetPred {
  int64_t lo{0};
  uint64_t span{0};
  const uint64_t* bits{nullptr};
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
class FsstLikePattern;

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

  // Direct compressed-domain evaluation over a single serialized
  // `kPaxNativeNumeric` block (e.g. `.tlcs` mmap bytes), writing/ANDing the
  // per-row bitmask into `mask_words` (`(row_count + 63) / 64` words) without
  // full column decompression. Returns false only if `raw_bytes` is malformed.
  [[nodiscard]] static bool FilterDenseBitsetNativeBlock(
      std::span<const uint8_t> raw_bytes, uint32_t row_count,
      const PaxDenseBitsetPred& pred, bool and_mode, uint64_t* mask_words,
      uint32_t* alive_out, PaxJitStats* stats = nullptr);

  [[nodiscard]] static bool FilterRangeNativeBlock(
      std::span<const uint8_t> raw_bytes, uint32_t row_count,
      const PaxIntRangePred& pred, bool and_mode, uint64_t* mask_words,
      uint32_t* alive_out, PaxJitStats* stats = nullptr);

  // Evaluates a byte-exact IN/EQ membership predicate over a serialized
  // `kBytes` or `kVarChar` native block, failing closed (`false`) on
  // unsupported types
  // (`kStruct`, `kArray`, integers, doubles) or malformed inputs.
  [[nodiscard]] static bool FilterBytesInNativeBlock(
      std::span<const uint8_t> raw_bytes, uint32_t row_count,
      const PaxVarcharInPred& pred, bool and_mode, uint64_t* mask_words,
      uint32_t* alive_out, PaxJitStats* stats = nullptr);

  // Precomputed bit-parallel Shift-And automaton for compressed-domain
  // substring / LIKE `%...%` search (literals + optional `_` single-char
  // wildcards, 1 <= len <= 63) directly over `kPaxNativeVarChar` blocks
  // (`kFsst`, `kDict`, `kOpDict`, `kConst`).
  struct CompiledContainsDfa {
    std::string pattern;
    uint32_t len{0};
    bool has_wildcard{false};
    uint64_t win_bit{0};
    // `char_mask[byte]` has bit `i` set iff `pattern[i] == byte` or
    // (`has_wildcard && pattern[i] == '_'`).
    std::array<uint64_t, 256> char_mask{};

    // Compiles a plain substring (`allow_underscore_wildcard=false`) or an
    // unescaped LIKE body from `%body%` (`allow_underscore_wildcard=true`,
    // rejecting patterns containing `%` or `\`).
    [[nodiscard]] static std::optional<CompiledContainsDfa> Compile(
        std::string_view body, bool allow_underscore_wildcard = false);
  };

  using VarCharGroupEmitFn = void (*)(void* ctx, std::string_view key,
                                      uint64_t count);

  // Evaluates `WHERE col LIKE '%needle%'` + `GROUP BY col, COUNT(*)` directly
  // on a `kPaxNativeVarChar` block without decompressing non-matching rows.
  // Returns false if an unsupported scheme or malformed block requires
  // fallback.
  [[nodiscard]] static bool GroupedVarCharContainsCountBlock(
      std::span<const uint8_t> raw_bytes, std::span<const uint8_t> nulls_bytes,
      bool has_null, uint32_t row_count, const CompiledContainsDfa& dfa,
      void* emit_ctx, VarCharGroupEmitFn emit_fn);

  // Zero-copy descriptor for one OR-branch dictionary predicate evaluated
  // directly in the dictionary code domain (`uint8_t`, `uint16_t`, or
  // `uint32_t` codes).
  //
  // Row `i` matches this branch iff:
  //   - not NULL (`nulls == nullptr || nulls[i] == 0`) and
  //     (`!has_null_code || code != null_code`), AND
  //   - for `kEqCode`: `code == eq_code`,
  //   - for `kBitset`: `code < dict_size` and bit `code` of `bits` is 1.
  // NULL rows evaluate this branch to `false` (SQL 3-valued logic for `=`,
  // `IN`, `LIKE`, `NOT LIKE`; OR combines branches with logical OR).
  struct DictDisjBranchRef {
    enum class MatchKind : uint8_t { kEqCode = 0, kBitset = 1 };
    MatchKind match_kind{MatchKind::kEqCode};
    uint8_t code_bytes{1};  // 1, 2, or 4
    bool has_null_code{false};
    uint32_t null_code{0};
    uint32_t eq_code{0};
    uint32_t dict_size{0};
    const uint8_t* codes{nullptr};
    const uint8_t* nulls{nullptr};  // optional byte-per-row (non-zero = NULL)
    const uint64_t* bits{nullptr};  // for kBitset: ceil(dict_size / 64) words
  };

  struct DictDisjScalarAggSpec {
    static constexpr size_t kMaxBranches = 4;
    enum class ValEncoding : uint8_t {
      kNone = 0,           // COUNT(*) only
      kFlatI64 = 1,        // int64_t[row_count]
      kForU8 = 2,          // val_base + uint8_t[row_count]
      kForU16 = 3,         // val_base + uint16_t[row_count]
      kForU32 = 4,         // val_base + uint32_t[row_count]
      kConstI64 = 5,       // constant val_base for all rows
      kNarrowDictI64 = 6,  // val_dict[uint8_t[row_count]]
    };

    uint32_t num_branches{0};
    std::array<DictDisjBranchRef, kMaxBranches> branches{};
    ValEncoding val_encoding{ValEncoding::kNone};
    int64_t val_base{0};
    const uint8_t* val_ptr{
        nullptr};  // flat i64, FoR u8/u16/u32, or narrow dict codes
    const uint8_t* val_nulls{
        nullptr};  // optional byte-per-row (non-zero = NULL)
    const int64_t* val_dict{nullptr};  // for kNarrowDictI64
    uint32_t val_dict_size{0};         // for kNarrowDictI64
    bool sum_needs_i128{false};        // true if sum may overflow signed int64
  };

  struct DictDisjScalarAggResult {
    uint64_t matched_rows{0};       // COUNT(*)
    uint64_t non_null_values{0};    // COUNT(val); 0 means SUM(val) is NULL
    __extension__ __int128 sum{0};  // SUM(val)
  };

  // Evaluates `OR` of 1..4 dictionary-encoded branch predicates fused with
  // scalar `COUNT(*)` and optional `SUM(INT64)` in a single branchless
  // LLVM-JIT pass. Returns false if `spec` is invalid or JIT is unavailable.
  [[nodiscard]] static bool FusedDictDisjScalarAggChunk(
      uint32_t row_count, const DictDisjScalarAggSpec& spec,
      DictDisjScalarAggResult* out);

  // Evaluates a VARCHAR predicate directly over a serialized
  // `kPaxNativeVarChar` block (`kConst`, `kDict`, `kOpDict`, `kPlain`, `kFsst`)
  // without materializing full-block row strings, writing 0/1 per row into
  // `mask_out` (sized to `row_count`).
  using VarCharMatchFn = bool (*)(const void* ctx, std::string_view sv);
  [[nodiscard]] static bool MatchPaxNativeVarCharBlock(
      std::span<const uint8_t> raw_bytes, uint32_t row_count,
      const void* match_ctx, VarCharMatchFn match_fn,
      const CompiledContainsDfa* contains_dfa, std::vector<uint8_t>* mask_out,
      const FsstLikePattern* fsst_like = nullptr);

  [[nodiscard]] static PaxJitDecompressionTelemetry
  GetDecompressionTelemetry() noexcept;
  static void ResetDecompressionTelemetry() noexcept;

  // Test-only failure injection for parallel PAX JIT workers (Status::kSuccess
  // clears injection).
  static void SetInjectParallelFailureForTest(StatusCode code) noexcept;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_PAX_JIT_HPP
