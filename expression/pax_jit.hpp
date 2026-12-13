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
// Nullable cells apply the column's non-null validity bitmap after compressed
// mask evaluation; any unsupported scheme or truncated bitmap safely falls back
// to PaxChunk's verified decoder so results are always exact across all 68
// schemes.
class FsstLikePattern;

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

  // Zero-copy reference to a single compressed numeric column block
  // (`kPaxNativeNumeric`, `kFor`, or `kNarrowDict`) for compressed-domain
  // star-join + grouped aggregation without full-table materialization.
  struct CompressedColRef {
    enum class Kind : uint8_t {
      kPaxNative = 0,
      kFor = 1,
      kNarrowDict = 2,
      kFlatI64 = 3,
    };
    Kind kind{Kind::kPaxNative};
    std::span<const uint8_t> raw_bytes;
    std::span<const uint8_t> nulls_bytes;
    const int64_t* dict_entries{nullptr};
    size_t dict_size{0};
    int64_t for_base{0};
    uint8_t for_width{0};
    uint8_t const_code{0};
    bool is_const_code{false};
    bool has_null{false};
  };

  struct Star2DimAggSpec {
    static constexpr uint32_t kAbsentSlot = 0xFFFFFFFFU;
    static constexpr size_t kMaxAggs = 4;
    static constexpr size_t kMaxExtraDims = 3;

    struct ExtraDimRef {
      CompressedColRef fk;
      int64_t min_pk{0};
      uint64_t span{0};
      // Exactly one of `lut` (when dimension contributes group keys) or
      // `bits` (semi-filter-only dimension, 1 bit/PK) is non-null.
      const uint32_t* lut{nullptr};
      const uint64_t* bits{nullptr};
    };

    // Dimension 0: `lut0[fk0 - min0]` holds pre-scaled group offset or
    // kAbsentSlot; or if `lut0 == nullptr`, `bits0` is a dense bitset (hit ->
    // group offset 0).
    CompressedColRef fk0;
    int64_t min0{0};
    uint64_t span0{0};
    const uint32_t* lut0{nullptr};
    const uint64_t* bits0{nullptr};
    // Dimension 1: `lut1` or `bits1`. When `has_dim1` is false, executes a
    // 1-dimension star join (`fk0` only; `num_extra_dims` must be 0).
    bool has_dim1{true};
    CompressedColRef fk1;
    int64_t min1{0};
    uint64_t span1{0};
    const uint32_t* lut1{nullptr};
    const uint64_t* bits1{nullptr};
    // Optional extra dimensions (2..4, total up to 5 dims = 6-table star).
    uint32_t num_extra_dims{0};
    std::array<ExtraDimRef, kMaxExtraDims> extra_dims{};
    // Optional local closed-range predicate on an INT64 column.
    bool has_local_range{false};
    bool local_range_same_as_agg0{false};
    CompressedColRef local_range_col;
    int64_t local_lo{0};
    int64_t local_hi{0};
    // Optional dense INT64/DATE fact-column GROUP BY key: contributes
    // `(val - fact_gkey_min) * fact_gkey_stride` to the group ID. When
    // `fact_gkey_same_as_local_range` is true, `local_range_col` / `[local_lo,
    // local_hi]` serves as both local range filter and fact group key.
    bool has_fact_gkey{false};
    bool fact_gkey_same_as_local_range{false};
    CompressedColRef fact_gkey_col;
    int64_t fact_gkey_min{0};
    uint64_t fact_gkey_span{0};
    uint32_t fact_gkey_stride{1};
    // 1..4 aggregates: 0=COUNT(*), 1=COUNT(col), 2=SUM/AVG(INT64),
    // 3=SUM/AVG(DOUBLE).
    uint32_t num_aggs{0};
    std::array<uint8_t, kMaxAggs> agg_kind{0, 0, 0, 0};
    std::array<CompressedColRef, kMaxAggs> agg_cols{};
    uint32_t dense_groups{0};
    bool sum_needs_i128{false};
  };

  struct Star2DimAggState {
    __extension__ using Int128 = __int128;
    struct CntSumI64 {
      uint64_t cnt{0};
      int64_t sum{0};
    };
    uint8_t* seen{nullptr};
    std::array<uint64_t*, Star2DimAggSpec::kMaxAggs> cnt{};
    std::array<Int128*, Star2DimAggSpec::kMaxAggs> sum_i{};
    std::array<Int128*, Star2DimAggSpec::kMaxAggs> pos_i{};
    std::array<Int128*, Star2DimAggSpec::kMaxAggs> neg_i{};
    // Optional AoS 64-bit fast-path accumulator for SUM/AVG(INT64) when the
    // caller proves total sum fits in int64_t (or [-2^53, 2^53] for AVG) so
    // pos_i/neg_i and i128 arithmetic can be omitted. When non-null for agg
    // `a`, takes precedence over `cnt[a]`/`sum_i[a]`/`pos_i[a]`/`neg_i[a]`.
    std::array<CntSumI64*, Star2DimAggSpec::kMaxAggs> cnt_sum_i64{};
    std::array<double*, Star2DimAggSpec::kMaxAggs> sum_d{};
    uint64_t matched_rows{0};
  };

  // Fuses 2..5-dim dense LUT/bitset star-join + optional local INT64 range
  // filter + 1..4 COUNT/SUM/AVG (including ALP compressed-mantissa DOUBLE)
  // directly over compressed TLCS column blocks. Returns false if non-finite
  // DOUBLE or malformed input requires fallback.
  [[nodiscard]] static bool FusedStar2DimAggBlock(uint32_t row_count,
                                                  const Star2DimAggSpec& spec,
                                                  Star2DimAggState* state);

  // Precomputed bit-parallel Shift-And automaton for compressed-domain
  // substring / LIKE `%...%` search (literals + optional `_` single-char
  // wildcards, 1 <= len <= 63) directly over `kPaxNativeVarChar` blocks
  // (`kDStream`, `kDict`, `kOpDict`, `kConst`).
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

  // Peeks the `PaxChunk::Scheme` of the first sub-region in a serialized
  // `kPaxNativeNumeric` / `kPaxNativeVarChar` block (returns `kPlain` if empty
  // or malformed).
  [[nodiscard]] static PaxChunk::Scheme PeekFirstSubRegionScheme(
      std::span<const uint8_t> raw_bytes, uint32_t row_count);

  // Spec & state for compressed-domain 2-key grouped DOUBLE SUM/AVG where:
  //   - Key 0 is a low-cardinality VARCHAR column (`kNarrowDict` or
  //     `kPaxNativeVarChar` with `kDict`/`kOpDict`/`kDictX`/`kConst`)
  //   - Key 1 is a `kPaxNativeVarChar` `kTemplate` (scheme 64) column with 1
  //     fixed-width digit plane (`nseg == 1`, `nexc == 0`, `width <= 4`)
  //   - Optional closed-range INT64/DATE filter (`kArith` O(1) slice or
  //     general compressed fallback)
  //   - Aggregate is `SUM(DOUBLE)` / `AVG(DOUBLE)` (`kAlp` compressed-mantissa
  //     integer accumulation directly into dense `gid = k0 * sym_span + k1`!)
  struct TemplateTwoKeyAggSpec {
    // Key 0: either `kNarrowDict` (`k0_is_pax_native == false`) or
    // `kPaxNativeVarChar` (`k0_is_pax_native == true`).
    std::span<const uint8_t> k0_bytes;
    std::span<const uint8_t> k0_nulls;
    uint8_t k0_const_code{0};
    bool k0_is_const{false};
    bool k0_is_pax_native{false};
    bool k0_has_null{false};
    uint32_t k0_dict_size{0};
    // Key 1: kPaxNativeVarChar (`kTemplate`, 1 digit segment).
    std::span<const uint8_t> k1_bytes;
    std::span<const uint8_t> k1_nulls;
    bool k1_has_null{false};
    // Optional INT64/DATE closed-range filter.
    bool has_filter{false};
    CompressedColRef filter_col;
    int64_t filter_lo{0};
    int64_t filter_hi{0};
    // DOUBLE aggregate column (`kPaxNativeNumeric`, e.g. `kAlp`).
    CompressedColRef agg_col;
  };

  struct TemplateTwoKeyAggState {
    bool skeleton_initialized{false};
    std::string lit0;
    std::string lit1;
    uint32_t width{0};
    uint32_t sym_span{0};  // 10^width (<= 10000)
    uint32_t dict0_size{0};
    std::vector<std::string> dict0_strings;
    std::vector<uint64_t> cnt;
    std::vector<double> sum_d;
    uint64_t matched_rows{0};
  };

  [[nodiscard]] static bool FusedTemplateTwoKeyDoubleAggBlock(
      uint32_t row_count, const TemplateTwoKeyAggSpec& spec,
      TemplateTwoKeyAggState* state);

  // Spec & state for compressed-domain single-key grouped aggregation where:
  //   - Key 0 is a `kPaxNativeVarChar` `kTemplate` (scheme 64) column with 1
  //     digit plane (`nseg == 1`, `nexc == 0`, fixed width `1..6` or variable
  //     width `width == 0`, integer values in `0..262143`).
  //   - Optional INT64/DATE closed-range filter.
  //   - Aggregate is `COUNT(*)`, `SUM(INT64)`, `SUM(DOUBLE)`, or `AVG(DOUBLE)`.
  struct TemplateSingleKeyAggSpec {
    enum class AggKind : uint8_t {
      kCountStar = 0,
      kSumInt64 = 1,
      kSumDouble = 2,
      kAvgDouble = 3,
    };
    std::span<const uint8_t> k0_bytes;
    std::span<const uint8_t> k0_nulls;
    bool k0_has_null{false};
    bool has_filter{false};
    CompressedColRef filter_col;
    int64_t filter_lo{0};
    int64_t filter_hi{0};
    AggKind agg_kind{AggKind::kCountStar};
    CompressedColRef agg_col;
  };

  struct TemplateSingleKeyAggState {
    bool skeleton_initialized{false};
    std::string lit0;
    std::string lit1;
    uint32_t width{0};
    std::vector<uint64_t> cnt;
    std::vector<int64_t> sum_i64;
    std::vector<double> sum_d;
    uint64_t matched_rows{0};
  };

  [[nodiscard]] static bool FusedTemplateSingleKeyAggBlock(
      uint32_t row_count, const TemplateSingleKeyAggSpec& spec,
      TemplateSingleKeyAggState* state);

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
  // `kPaxNativeVarChar` block (`kConst`, `kDict`, `kOpDict`, `kPlain`,
  // `kDStream`) without materializing full-block row strings, writing 0/1 per
  // row into `mask_out` (sized to `row_count`). If `contains_dfa != nullptr`,
  // `kDStream` sub-regions use the lifted compressed-domain Shift-And DFA
  // without expanding strings.
  using VarCharMatchFn = bool (*)(const void* ctx, std::string_view sv);
  [[nodiscard]] static bool MatchPaxNativeVarCharBlock(
      std::span<const uint8_t> raw_bytes, uint32_t row_count,
      const void* match_ctx, VarCharMatchFn match_fn,
      const CompiledContainsDfa* contains_dfa, std::vector<uint8_t>* mask_out,
      const FsstLikePattern* fsst_like = nullptr);

  // AoS 16-byte accumulator slot for dictionary-encoded GROUP BY aggregation
  // (keeps `sum` and `count` in the same cache line to halve random L3/TLB
  // misses on large dictionary domains).
  struct DictGroupAggSlot {
    int64_t sum{0};
    uint64_t count{0};
  };
  static_assert(sizeof(DictGroupAggSlot) == 16);

  struct DictGroupAggSpec {
    uint8_t code_bytes{4};  // 1, 2, or 4 bytes per input dictionary code
    bool has_val{true};  // true = COUNT(*) + SUM(int64), false = COUNT(*) only
    bool has_allowed{false};   // true = check `allowed[code] != 0`
    bool emit_prefetch{true};  // true = emit llvm.prefetch 16 rows ahead
    uint32_t null_code{0};     // codes >= null_code clamp to null_code
    uint32_t partition_bits{
        0};  // 0 for direct agg; 1..8 (P = 1 << bits) for radix
    uint32_t partition_shift{
        0};  // part = code >> shift; local = code & ((1<<shift)-1)
    uint8_t local_code_bytes{
        2};  // 2 (uint16_t) or 4 (uint32_t) for radix scatter/part
  };

  // Non-atomic AoS LLVM-JIT dictionary GROUP BY aggregation over `row_count`
  // rows. `slots` must have length >= `spec.null_code + 1`.
  [[nodiscard]] static bool DictGroupAggDirectChunk(
      uint32_t row_count, const DictGroupAggSpec& spec, const uint8_t* codes,
      const int64_t* vals, const uint8_t* allowed, DictGroupAggSlot* slots);

  // Radix Partitioning Pass 1a (Count): counts rows per partition
  // `p = min(code, null_code) >> spec.partition_shift` into `counts[P]`.
  [[nodiscard]] static bool DictRadixCountChunk(uint32_t row_count,
                                                const DictGroupAggSpec& spec,
                                                const uint8_t* codes,
                                                const uint8_t* allowed,
                                                uint32_t* counts);

  // Radix Partitioning Pass 1b (Scatter): scatters `(local_code, val)` into
  // partition buffers using `offsets[P]` (incremented in place).
  [[nodiscard]] static bool DictRadixScatterChunk(
      uint32_t row_count, const DictGroupAggSpec& spec, const uint8_t* codes,
      const int64_t* vals, const uint8_t* allowed, uint32_t* offsets,
      uint8_t* dst_local_codes, int64_t* dst_vals);

  // Radix Partitioning Pass 2 (L2-resident non-atomic partition aggregation):
  // aggregates `row_count` scattered `(local_code, val)` pairs into
  // `local_slots` (AoS, non-atomic, with software prefetch).
  [[nodiscard]] static bool DictGroupAggPartitionChunk(
      uint32_t row_count, const DictGroupAggSpec& spec,
      const uint8_t* local_codes, const int64_t* part_vals,
      DictGroupAggSlot* local_slots);

  // 64-byte cache-line-aligned accumulator slot for P4 collapsed probe-side
  // factorized join + GROUP BY aggregation (e.g. BigBench B2).
  // `neg_i128` accumulates signed negative products (<= 0), matching
  // `AggSlotState` / `FinishAggSlot` overflow-soundness checks.
  struct alignas(16) CollapsedProbeAggSlot {
    uint64_t count_star{0};
    uint64_t agg_count{0};
    __extension__ __int128 sum_i128{0};
    __extension__ __int128 pos_i128{0};
    __extension__ __int128 neg_i128{0};
  };
  static_assert(sizeof(CollapsedProbeAggSlot) == 64);
  static_assert(offsetof(CollapsedProbeAggSlot, count_star) == 0);
  static_assert(offsetof(CollapsedProbeAggSlot, agg_count) == 8);
  static_assert(offsetof(CollapsedProbeAggSlot, sum_i128) == 16);
  static_assert(offsetof(CollapsedProbeAggSlot, pos_i128) == 32);
  static_assert(offsetof(CollapsedProbeAggSlot, neg_i128) == 48);

  // 32-byte fast-path accumulator slot when caller proves SUM cannot overflow
  // int64 across the entire query (`sum_needs_i128 == false`).
  // `count_star` and `sum_i64` sit adjacent in the first 16 bytes so ARM64
  // can fuse loads/stores into a single `ldp`/`stp` pair.
  struct alignas(16) CollapsedProbeAggSlot64 {
    uint64_t count_star{0};
    int64_t sum_i64{0};
    uint64_t agg_count{0};
    uint64_t reserved{0};
  };
  static_assert(sizeof(CollapsedProbeAggSlot64) == 32);
  static_assert(offsetof(CollapsedProbeAggSlot64, count_star) == 0);
  static_assert(offsetof(CollapsedProbeAggSlot64, sum_i64) == 8);
  static_assert(offsetof(CollapsedProbeAggSlot64, agg_count) == 16);

  struct CollapsedProbeAggSpec {
    enum class CodeEncoding : uint8_t {
      kU8Borrowed = 0,
      kU32Vec = 1,
    };
    enum class ValEncoding : uint8_t {
      kNone = 0,
      kFlatI64 = 1,
      kForI64 = 2,
      kDictI64U8 = 3,
      kDictI64U32 = 4,
      kConstI64 = 5,
    };

    CodeEncoding join_code_enc{CodeEncoding::kU32Vec};
    bool join_has_null{false};
    bool join_has_null_bitmap{false};
    bool assume_join_codes_in_bounds{false};

    CodeEncoding group_code_enc{CodeEncoding::kU8Borrowed};
    bool group_has_null{false};
    bool group_has_null_bitmap{false};
    bool group_has_remap{false};
    bool assume_group_codes_in_bounds{false};

    ValEncoding val_enc{ValEncoding::kNone};
    uint8_t val_for_width{0};  // 0, 1, 2, 4, or 8 when val_enc == kForI64
    bool val_has_null{false};
    bool val_has_null_bitmap{false};

    bool has_count_star{true};
    bool has_sum{false};
    bool track_agg_count{false};
    bool sum_needs_i128{true};  // false -> use 64-bit `slots64` fast path
    // When `has_sum && !sum_needs_i128`, guard each matched non-null value
    // against `|v| <= sum_abs_lim` (`(uint64_t)v + lim <= 2 * lim`) in-loop
    // without a separate pre-scan; sets `*out_overflow = 1` and returns early
    // if any value exceeds the bound.
    bool sum_check_bound{false};

    uint32_t prefetch_dist{16};  // 0 disables llvm.prefetch

    bool operator==(const CollapsedProbeAggSpec&) const noexcept = default;
  };

  struct CollapsedProbeAggArgs {
    const void* join_codes{nullptr};
    const uint8_t* join_nulls{nullptr};
    const uint64_t* dict_weights{nullptr};
    uint32_t join_dict_n{0};

    const void* group_codes{nullptr};
    const uint8_t* group_nulls{nullptr};
    const uint32_t* group_remap{nullptr};
    uint32_t group_dict_n{0};
    uint32_t null_gid{0};

    const void* val_data{nullptr};
    const uint8_t* val_nulls{nullptr};
    const int64_t* val_dict_ints{nullptr};
    int64_t val_for_base_or_const{0};
    uint32_t val_dict_n{0};

    size_t row_count{0};
    CollapsedProbeAggSlot* slots{nullptr};
    CollapsedProbeAggSlot64* slots64{nullptr};
    uint64_t sum_abs_lim{0};
    uint8_t* out_overflow{nullptr};
  };

  using CollapsedProbeAggFn = void (*)(const CollapsedProbeAggArgs*);

  // Compiles (or returns cached) LLVM ORC JIT kernel for fused collapsed
  // probe-side weight lookup (`dict_weights[join_code]`), low-cardinality
  // GROUP BY direct-array indexing, and exact i128 SUM/COUNT accumulation.
  [[nodiscard]] static CollapsedProbeAggFn GetCollapsedProbeAggKernel(
      const CollapsedProbeAggSpec& spec);

  // Validates `args` against `spec` and executes `GetCollapsedProbeAggKernel`.
  [[nodiscard]] static bool CollapsedProbeAggChunk(
      const CollapsedProbeAggSpec& spec, const CollapsedProbeAggArgs& args);

  [[nodiscard]] static PaxJitDecompressionTelemetry
  GetDecompressionTelemetry() noexcept;
  static void ResetDecompressionTelemetry() noexcept;

  // Test-only failure injection for parallel PAX JIT workers (Status::kSuccess
  // clears injection).
  static void SetInjectParallelFailureForTest(StatusCode code) noexcept;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_PAX_JIT_HPP
