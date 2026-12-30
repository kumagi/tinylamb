/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_JIT_HPP
#define TINYLAMB_EXPRESSION_JIT_HPP

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/platform/int128_conversion.hpp"
#include "expression/expression.hpp"
#include "expression/lamb_scalar.hpp"
#include "expression/stage_program.hpp"
#include "expression/state_ir.hpp"
#include "expression/tier_c0.hpp"

namespace tinylamb {

class ColumnVector;
class LambStageArena;
class ExactF64Sum;
struct StageInputGuards;

[[nodiscard]] size_t JitDefaultThresholdRows() noexcept;
[[nodiscard]] size_t JitEarlyPromotionRows() noexcept;

// One unsigned FOR delta or dictionary index per row. Zero bits means
// code zero for all rows and requires no packed data.
struct JitPackedLayout {
  // DATE shares the signed word representation. LambScalar keeps its
  // distinct domain through decoding and comparison.
  static constexpr bool Supports(ValueType type) noexcept {
    return type == ValueType::kInt64 || type == ValueType::kDate;
  }
  static constexpr bool SupportsSelection(ValueType type) noexcept {
    return Supports(type) || type == ValueType::kDouble;
  }
  uint8_t bits{};
  bool msb_first{};
  bool dictionary{};
  // A raw IEEE word can accompany encoded keys. No integer reconstruction.
  bool raw_double{};
  // VLDB'25 FastLanes 1024-value transposed little-endian bit-packing (128 *
  // bits bytes/tile; bits in [1, 64], !msb_first, !dictionary, !raw_double).
  bool fastlanes{};
  bool operator==(const JitPackedLayout&) const = default;
};

// Flat and packed stages share a physical input budget. Both the cache
// layout count and the input ordinal mapping occupy one byte each.
inline constexpr size_t kMaxJitCols = 32;
static_assert(kMaxJitCols <= UINT8_MAX);

struct JitPackedInput {
  std::span<const uint8_t> codes;
  uint32_t first_row{};
  // Optional LSB-first NULL bitmap: bit `null_offset + i` is 1 iff row `i` is
  // NULL. Caller owns at least `ceil((null_offset + count) / 64)` 64-bit words.
  // `nullptr` means all rows in the slice are non-NULL.
  const uint64_t* nulls{};
  int64_t base{};
  std::span<const uint8_t> dictionary{};
  uint32_t null_offset{};
};

// Populates all kDerivedFrame 2-word descriptors in `words` (at
// [num_frame_slots, num_frame_slots + 2 * num_derived)) once per query-frame
// bind (C8). Never raises SQL errors eagerly: invalid LIKE patterns, zero
// kDivMagicI64 divisors, and unavailable/disabled IN sets record a deferred
// err_tag in word 1 that is observed only on active non-NULL lanes. Returns
// false only if `words` is too short, a referenced slice body offset/length is
// out of bounds, or a kSliceHeader8 literal exceeds UINT32_MAX bytes.
[[nodiscard]] bool PopulateLambDerivedFrame(const LambScalar& program,
                                            std::span<int64_t> words) noexcept;

// The handle pins the ORC module across cache eviction.
class JitInt64Kernels {
 public:
  JitInt64Kernels(const JitInt64Kernels&) = delete;
  JitInt64Kernels& operator=(const JitInt64Kernels&) = delete;
  struct Impl;
  [[nodiscard]] static bool Available() noexcept;
  // Optional `decimal_inputs` specializes kNumeric kInput slots for packed
  // uniform-scale kDec64 (int64_t[]) or kDec128 (Decimal128Bits[]) buffers,
  // avoiding per-row Value boxing and arena leaf allocation. Layout and scale
  // are part of the cache key; all-kNone specs share the default empty key.
  // An all-NULL kNumeric column may pass values == nullptr with a set bitmap.
  // `CompileSelection`/`CompileStage` validate and snapshot only a lazy
  // `StageRecipe` (L18); each per-batch specialization (`kHot` dense non-null,
  // `kWarm` dense nullable, `kGen` selected-row) compiles into its own module
  // on the first matching JIT-eligible `RunSelection`/`RunStage` call.
  static std::optional<JitInt64Kernels> CompileSelection(
      const LambScalar& filter,
      std::span<const LambScalar::DecimalInput> decimal_inputs = {},
      const StageProgram* stage = nullptr,
      const StageInputGuards* guards = nullptr);
  // Map each signed INT64 or DATE input occurrence to one physical column.
  static std::optional<JitInt64Kernels> CompilePackedSelection(
      const LambScalar& predicate, std::span<const JitPackedLayout> layouts,
      std::span<const uint8_t> input_columns);
  // Optional `guards` (ZoneMap / NOT NULL / bool_canonical, single-frame
  // only) enables E2b guarded `unchecked` / `date_clamp_redundant` lowering;
  // callers MUST ensure runtime batches satisfy `guards` before invoking.
  static std::optional<JitInt64Kernels> CompileStage(
      const LambScalar& program, const LambScalar* filter = nullptr,
      LambScalar::DecimalInputs decimal_inputs = {},
      const StageProgram* stage = nullptr,
      const StageInputGuards* guards = nullptr,
      std::span<const LambScalar::DecimalInput> decimal_outputs = {});
  static std::optional<JitInt64Kernels> CompileStage(
      std::span<const LambScalar* const> programs,
      const LambScalar* filter = nullptr, LambScalar::Columns columns = {},
      LambScalar::DecimalInputs decimal_inputs = {},
      const StageProgram* stage = nullptr,
      const StageInputGuards* guards = nullptr,
      std::span<const StageInputGuards> frame_guards = {},
      std::span<const LambScalar::DecimalInput> decimal_outputs = {});
  // Non-compiling, non-blocking cache-hit lookups (R4b). Return a pinned
  // handle and refresh LRU only if a matching kernel is already resident;
  // never start or wait on LLVM compilation.
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupSelection(
      const LambScalar& filter,
      std::span<const LambScalar::DecimalInput> decimal_inputs = {},
      const StageProgram* stage = nullptr,
      const StageInputGuards* guards = nullptr);
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupPackedSelection(
      const LambScalar& predicate, std::span<const JitPackedLayout> layouts,
      std::span<const uint8_t> input_columns);
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupStage(
      const LambScalar& program, const LambScalar* filter = nullptr,
      LambScalar::DecimalInputs decimal_inputs = {},
      const StageProgram* stage = nullptr,
      std::span<const LambScalar::DecimalInput> decimal_outputs = {});
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupStage(
      std::span<const LambScalar* const> programs,
      const LambScalar* filter = nullptr, LambScalar::Columns columns = {},
      LambScalar::DecimalInputs decimal_inputs = {},
      const StageProgram* stage = nullptr,
      const StageInputGuards* guards = nullptr,
      std::span<const StageInputGuards> frame_guards = {},
      std::span<const LambScalar::DecimalInput> decimal_outputs = {});
  // E10: infers the exact uniform output scale (<= kDecimal64MaxPrecision) of a
  // kNumeric root when it can be evaluated directly as packed kDec64 under
  // `decimal_inputs` and `literals`, or std::nullopt otherwise.
  [[nodiscard]] static std::optional<uint8_t> InferDec64OutputScale(
      const LambScalar& program, size_t root_id,
      std::span<const LambScalar::DecimalInput> decimal_inputs,
      std::span<const int64_t> literals) noexcept;
  // Bind one Output per compiled projection in program order. A single
  // multi-root program binds one Output per root in declared order and
  // takes its row and literal inputs only from the first descriptor.
  // All entry points require valid input/literal bindings and selection
  // indices. DOUBLE literals and outputs use bit_cast<int64_t> storage.
  // Stages that allocate slices require a fresh arena. Non-NULL slice
  // outputs are StringSlice pointers encoded in the output words. Consume
  // or copy their contents before resetting or destroying that arena.
  // Inputs may alias. Output buffers are disjoint and hold count
  // elements. A filter writes the input logical ordinals of true lanes
  // (count <= UINT32_MAX), preserving order and multiplicity. Return the
  // output count or UINT64_MAX on error, discarding all output for replay.
  [[nodiscard]] uint64_t RunSelection(const LambScalar::Input* inputs,
                                      const int64_t* literals,
                                      const uint32_t* selection, uint64_t count,
                                      uint32_t* logical_rows,
                                      LambStageArena* arena = nullptr,
                                      bool* ran_llvm = nullptr) const noexcept;
  // Codes start at row zero of the packed region, even for a slice.
  // The optional LSB-first uint64_t null bitmap (offset by `null_offset`) and
  // returned ordinals are slice-relative.
  // Dictionary mode ignores base and takes unaligned INT64 entries
  // in big-endian order for MSB-first codes and native order otherwise.
  [[nodiscard]] uint64_t RunPackedSelection(
      std::span<const JitPackedInput> columns, uint64_t count,
      const int64_t* literals, uint32_t* logical) const noexcept;
  // DI-07 / DI-09: process-cached narrow i8 SIMD (AVX-512BW <64 x i8> /
  // AVX2 <32 x i8> / SSSE3 & NEON <16 x i8>) u8 dictionary-code filter using
  // vpshufb/tbl1 over a 256-bit code_ok bitset (32 bytes LE), served by the
  // shared `JitEncodedCodecStage::Kernel::kDictFilterU8` kernel. Returns
  // surviving row count in [0, count], or nullopt when LLVM is unavailable,
  // compilation fails, or the async M12 compile is still in flight (caller
  // falls back to scalar).
  [[nodiscard]] static std::optional<uint64_t> FilterDictCodesU8(
      const uint8_t* codes, const uint64_t* null_bm, const uint8_t* bitset32,
      uint64_t count, uint32_t* out_rows) noexcept;
  [[nodiscard]] uint64_t RunStage(
      const LambScalar::Input* inputs, const int64_t* literals,
      const uint32_t* selection, uint64_t count, int64_t* output,
      uint64_t* output_nulls, const LambScalar::Input* filter_inputs = nullptr,
      const int64_t* filter_literals = nullptr,
      uint32_t* logical_rows = nullptr, LambStageArena* arena = nullptr,
      bool* ran_llvm = nullptr) const noexcept;
  [[nodiscard]] uint64_t RunStage(
      std::span<const LambScalar::Output> outputs, const uint32_t* selection,
      uint64_t count, const LambScalar::Input* filter_inputs = nullptr,
      const int64_t* filter_literals = nullptr,
      uint32_t* logical_rows = nullptr, LambStageArena* arena = nullptr,
      bool* ran_llvm = nullptr) const noexcept;

  // Arguments for `RunReduceStage` (96 bytes; passed via `const&` as 1 GPR).
  struct ReduceStageArgs {
    const LambScalar::Input* const* expr_inputs{nullptr};  // [exprs.size()]
    const int64_t* const* expr_literals{nullptr};          // [exprs.size()]
    // Direct column value/null arrays indexed by aggregate ordinal [0, na).
    // `direct_vals[i]` may be nullptr for `kCountStar` and `kCountExpr` (so
    // e.g. `COUNT(varchar)` inspects only `direct_nulls[i]`).
    const int64_t* const* direct_vals{nullptr};
    const uint64_t* const* direct_nulls{nullptr};
    const LambScalar::Input* filter_inputs{nullptr};
    const int64_t* filter_literals{nullptr};
    const uint32_t* selection{nullptr};  // optional logical row selection
    // Optional single `AggStateLayout` record. May be nullptr only when every
    // aggregate is `kSumDouble` and `exact_sums` is supplied for all of them.
    // When non-null, `non_empty_bit` / `count` are updated for `kSumDouble`
    // even when `exact_sums[i]` is supplied (without overwriting the pointer
    // stored at `value_offset`).
    uint8_t* state_buf{nullptr};
    ExactF64Sum* const* exact_sums{nullptr};  // optional [na] override
    K5bWindowHint* window_hints{nullptr};     // optional [na] adaptive state
    // Optional K5b OOW/special-lane buffer. If any OOW lane occurs when
    // `miss_buf == nullptr` or `miss_buf->count == miss_buf->capacity`,
    // `RunReduceStage` resets `miss_buf->count = 0` and returns `UINT64_MAX`
    // without committing so the caller can replay cleanly.
    ExactF64MissBuf* miss_buf{nullptr};
    uint64_t count{0};
  };

  // Compiles / looks up a unified ungrouped (`ng == 0`) `StageProgram` kernel:
  // optional `filter` -> optional `exprs[0..M)` -> `aggs[0..N)` mixed updates
  // (`1 <= N <= kMaxReduceStageAggs`) using `L9` SSA register promotion,
  // `Word64MaskSkip`, `ctpop` `COUNT`, adaptive `w0` 2/3-limb `K5b` with OOW
  // `ExactF64MissBuf`, and `L20` `<= 1024`-row tile batching.
  [[nodiscard]] static std::optional<JitInt64Kernels> CompileReduceStage(
      std::span<const StageAggBinding> aggs,
      std::span<const LambScalar* const> exprs = {},
      const LambScalar* filter = nullptr, const StageProgram* stage = nullptr,
      std::span<const StageInputGuards> frame_guards = {});
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupReduceStage(
      std::span<const StageAggBinding> aggs,
      std::span<const LambScalar* const> exprs = {},
      const LambScalar* filter = nullptr, const StageProgram* stage = nullptr,
      std::span<const StageInputGuards> frame_guards = {});
  // Sentinel returned by `RunReduceStage` while an async M12 compile is in
  // flight or queued (distinct from `UINT64_MAX` runtime bailout).
  static constexpr uint64_t kReducePending =
      std::numeric_limits<uint64_t>::max() - 1;
  // Returns matched row count (`== args.count` when `filter == nullptr`),
  // `kReducePending` while async M12 Tier-up compiles (leaving `state_buf` and
  // all `*exact_sums[i]` untouched), or `UINT64_MAX` on SQL error, `NaN` in
  // `MIN`/`MAX(DOUBLE)`, count overflow, `miss_buf` exhaustion, or
  // `ExactF64Sum` Wide OOM while leaving `state_buf` and all `*exact_sums[i]`
  // intact on every `UINT64_MAX` failure (assuming distinct `ExactF64Sum*` per
  // `kSumDouble` slot). Already-wide destinations commit without a second Wide
  // allocation on single-segment calls.
  [[nodiscard]] uint64_t RunReduceStage(
      const ReduceStageArgs& args) const noexcept;

  enum class GroupedAggEncoding : uint8_t { kExpanded, kRepresentatives };

  // Descriptor passed to `RunGroupedAggStage` over packed `AggStateLayout`
  // records in `state_buf` (stride `AggLayout().record_bytes`; when
  // `count > 0`, `state_buf` must be non-null and hold at least one record).
  // Two mutually exclusive routing modes:
  //   1. Pre-resolved `gids` (`dense_keys == nullptr`): `gids[0..count)`
  //      selects the group (`gids == nullptr` => group 0, with SSA-PHI / K5a /
  //      K5b promotion when `multiplicities == nullptr`). Optional
  //      `multiplicities` + `encoding` give positive run lengths.
  //   2. 1-pass K2 `DenseArray` (`dense_keys != nullptr`, `gids == nullptr`,
  //      `multiplicities == nullptr`): reads `dense_keys` (and optional
  //      `dense_key_nulls`; `nullptr` = all non-null) at physical row
  //      `mapping ? mapping[offset + i] : offset + i`, probing
  //      `[dense_base, dense_base + dense_span)` in `dense_gids` (clamped at
  //      `INT64_MAX` so `INT64_MIN` never wraps; `UINT32_MAX` = miss) and
  //      `dense_null_gid` for NULL keys. On a miss (L11), records 0-based `i`
  //      into `miss_rows[(*miss_count)++]` and continues applying hits in the
  //      same pass; stops at `ret = i` (without recording `i`) when
  //      `miss_rows == nullptr`, `miss_count == nullptr`,
  //      `*miss_count == miss_cap`, or `i > UINT16_MAX`.
  //      With > 4 specs, `miss_rows` may also hold rows of existing groups
  //      that need scalar fallback (e.g. promotion), so callers must look the
  //      group up again rather than assume a new key.
  // In both modes, returns `ret` in `[0, count]` (`< count` means row `ret`
  // needs scalar fallback — e.g. count overflow, `TwoSum` promotion, `NaN`, or
  // full `miss_rows` — with hits in `[0, ret)` applied and `[ret, count)`
  // untouched), or `SIZE_MAX` on `ExactF64Sum` allocation failure. When
  // `alloc_exact_sums` is non-null, lazy `SUM(DOUBLE)` promotions (inexact
  // TwoSum or non-finite inputs) are allocated via that callback and committed
  // in place so execution continues through the batch without bouncing to
  // scalar replay on every promoted group (returning `false` leaves the row
  // untouched and stops at `ret = i` for caller fallback/spill).
  struct GroupedAggStageArgs {
    const uint32_t* gids{nullptr};
    const int64_t* dense_keys{nullptr};
    const uint64_t* dense_key_nulls{nullptr};
    const uint32_t* dense_gids{nullptr};
    int64_t dense_base{0};
    uint64_t dense_span{0};
    uint32_t dense_null_gid{UINT32_MAX};
    uint16_t* miss_rows{nullptr};
    uint32_t miss_cap{0};
    uint32_t* miss_count{nullptr};
    const int64_t* const* col_vals{nullptr};
    const uint64_t* const* col_nulls{nullptr};
    const uint8_t* col_scales{nullptr};
    uint8_t* state_buf{nullptr};
    const uint32_t* mapping{nullptr};
    size_t offset{0};
    const uint32_t* multiplicities{nullptr};
    GroupedAggEncoding encoding{GroupedAggEncoding::kExpanded};
    size_t state_bytes{0};
    size_t count{0};
    // Optional all-or-nothing grant-billed allocator for caller-owned
    // `ExactF64Sum` storage (matching `FusedGroupedAggArgs::alloc_exact_sums`).
    bool (*alloc_exact_sums)(void* ctx, size_t count,
                             ExactF64Sum** out) noexcept {nullptr};
    void* alloc_exact_sums_ctx{nullptr};
  };

  // Compiles / looks up a unified grouped (`ng > 0`) `StageProgram` kernel
  // (`kHtUpsertHit` + `kAggUpdate`, `1 <= specs.size() <= 32`) over packed
  // `AggStateLayout` records.
  [[nodiscard]] static std::optional<JitInt64Kernels> CompileGroupedAggStage(
      std::span<const JitGroupAggSpec> specs);
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupGroupedAggStage(
      std::span<const JitGroupAggSpec> specs);
  [[nodiscard]] size_t RunGroupedAggStage(
      const GroupedAggStageArgs& args) const noexcept;
  [[nodiscard]] const AggStateLayout& AggLayout() const noexcept;

  static constexpr size_t kMaxFusedGroupKeys = 16;
  static constexpr size_t kMaxFusedStarSteps = 8;

  // Binding of one GROUP BY key in a P1-2(b)/(c) fused (StarProbe ->) Map ->
  // Hash/Dense -> GroupAgg stage.
  struct StageGroupKeyBinding {
    static constexpr uint32_t kDirectInput = UINT32_MAX;

    uint32_t expr_index{kDirectInput};
    uint32_t root_index{0};
    bool nullable{false};
    bool is_double{false};
    uint8_t row_source{0};  // 0 = fact leaf physical row, 1..K = dim build row
    bool operator==(const StageGroupKeyBinding&) const = default;
  };

  struct StarProbeStepSpec {
    StageProgram::HtLayout layout{StageProgram::HtLayout::kFlatAoS16};
    uint8_t key_source{0};
    bool is_semi{false};
    bool is_anti{false};
    bool key_nullable{false};
    bool operator==(const StarProbeStepSpec&) const = default;
  };

  struct StarProbeStepRuntime {
    const void* table_ptr{nullptr};
    uint64_t param0{0};
    uint64_t param1{0};
    const LowProbe::Entry* entries{nullptr};
    const int64_t* keys{nullptr};
    const uint64_t* key_nulls{nullptr};
  };

  struct FusedGroupedAggArgs {
    const LambScalar::Input* const* expr_inputs{nullptr};
    const int64_t* const* expr_literals{nullptr};
    const int64_t* const* direct_key_vals{nullptr};
    const uint64_t* const* direct_key_nulls{nullptr};
    const int64_t* const* direct_agg_vals{nullptr};
    const uint64_t* const* direct_agg_nulls{nullptr};
    const uint8_t* agg_col_scales{nullptr};
    const uint32_t* selection{nullptr};
    const uint32_t* dense_gids{nullptr};
    int64_t dense_base{0};
    uint64_t dense_span{0};
    uint32_t dense_null_gid{UINT32_MAX};
    const void* buckets{nullptr};
    uint64_t bucket_mask{0};
    const int64_t* stored_keys{nullptr};
    const uint16_t* stored_key_nulls{nullptr};
    uint16_t* miss_rows{nullptr};
    uint32_t miss_cap{0};
    uint32_t* miss_count{nullptr};
    uint8_t* state_buf{nullptr};
    size_t num_groups{0};
    size_t count{0};
    bool is_dense{false};
    const StarProbeStepRuntime* star_steps{nullptr};
    size_t num_star_steps{0};
    uint64_t* out_step_hits{nullptr};
    uint64_t* out_step_null_rej{nullptr};
    // Optional all-or-nothing grant-billed allocator for caller-owned
    // `ExactF64Sum` storage (e.g. `CompactState::sums`). When non-null,
    // `RunFusedGroupedAggStage` accepts mixed inline/exact (and mask-mismatched
    // inline) lazy `SUM(DOUBLE)` states by running K5b and promoting only
    // groups with `rows > 0` before committing; returning `false` leaves
    // `state_buf` untouched and returns `0` so the caller can fall back/spill.
    bool (*alloc_exact_sums)(void* ctx, size_t count,
                             ExactF64Sum** out) noexcept {nullptr};
    void* alloc_exact_sums_ctx{nullptr};
    // Optional caller-owned 64B-aligned reusable scratch buffer of at least
    // `FusedGroupedAggTileWords(is_dense)` `uint32_t` words (avoids per-tile
    // heap allocation). Falls back to uninitialized stack/heap scratch when
    // null, undersized, or misaligned.
    uint32_t* tile_scratch{nullptr};
    size_t tile_scratch_words{0};
  };

  // P1-2(b)/(c): compiles / looks up a vertically fused grouped aggregation
  // stage (`[StarProbe ->] Map expr DAG -> KeyHash/DenseUpsert -> SoA
  // AggUpdate`) over packed `AggStateLayout` records (`1 <= keys.size() <=
  // kMaxFusedGroupKeys`, `1 <= aggs.size() <= kMaxReduceStageAggs`).
  // Tile-atomic before commit: returns `args.count` on full commit (with
  // unseen-key logical fact indices in `miss_rows`), `0` on bailout/SQL
  // error/overflow (leaving `state_buf` untouched and `*miss_count = 0`), or
  // `SIZE_MAX` on `ExactF64Sum` OOM.
  [[nodiscard]] static std::optional<JitInt64Kernels>
  CompileFusedGroupedAggStage(
      std::span<const StageGroupKeyBinding> keys,
      std::span<const StageAggBinding> aggs,
      std::span<const LambScalar* const> exprs = {},
      LambScalar::DecimalInputs decimal_inputs = {},
      std::span<const StageInputGuards> frame_guards = {},
      std::span<const StarProbeStepSpec> star_steps = {},
      std::span<const uint8_t> expr_col_sources = {},
      std::span<const uint8_t> direct_agg_sources = {});
  [[nodiscard]] static std::optional<JitInt64Kernels>
  LookupFusedGroupedAggStage(
      std::span<const StageGroupKeyBinding> keys,
      std::span<const StageAggBinding> aggs,
      std::span<const LambScalar* const> exprs = {},
      LambScalar::DecimalInputs decimal_inputs = {},
      std::span<const StageInputGuards> frame_guards = {},
      std::span<const StarProbeStepSpec> star_steps = {},
      std::span<const uint8_t> expr_col_sources = {},
      std::span<const uint8_t> direct_agg_sources = {});
  [[nodiscard]] size_t FusedGroupedAggTileWords(bool is_dense) const noexcept;
  [[nodiscard]] size_t RunFusedGroupedAggStage(
      const FusedGroupedAggArgs& args) const noexcept;

  // K15: compiles / looks up a unified sort & Top-N `StageProgram` kernel
  // (`kKeyNorm` + `kTopnFence`, `1 <= keys.size() <= kMaxSortStageKeys`) over
  // fixed-width normalized keys (`SortKeyLayout`) and `TupleRowLayout` rows.
  // Returns `std::nullopt` when LLVM is disabled or `keys` is invalid (use the
  // `*TierC0` helpers in `expression/tier_c0.hpp` as the LLVM-OFF fallback).
  [[nodiscard]] static std::optional<JitInt64Kernels> CompileSortStage(
      std::span<const JitSortKeySpec> keys);
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupSortStage(
      std::span<const JitSortKeySpec> keys);
  [[nodiscard]] const SortKeyLayout& SortLayout() const noexcept;
  [[nodiscard]] bool EncodeSortKeysColumns(
      const SortColumnArgs& args) const noexcept;
  [[nodiscard]] bool EncodeSortKeysRows(const SortRowArgs& args) const noexcept;
  // Returns surviving row count in `[0, args.count]`, or `SIZE_MAX` on invalid
  // arguments.
  [[nodiscard]] size_t FilterTopNFenceColumns(
      const SortFenceArgs& args) const noexcept;
  // Full `TupleRowLayout` tie-break comparator (`-1`, `0`, or `+1`).
  [[nodiscard]] int32_t CompareSortRows(const uint8_t* lhs,
                                        const uint8_t* rhs) const noexcept;

  JitInt64Kernels(JitInt64Kernels&&) noexcept;
  JitInt64Kernels& operator=(JitInt64Kernels&&) noexcept;
  ~JitInt64Kernels();

  [[nodiscard]] double CompileMilliseconds() const;
  // True when this handle was satisfied from the JIT cache (including via
  // `Lookup*` or waiting on another thread's in-flight singleflight compile);
  // false only for the caller that actually compiled the underlying module.
  [[nodiscard]] bool WasCacheHit() const noexcept { return cache_hit_; }
  // Compiles stage variant `variant` (0=hot, 1=warm, 2=gen) eagerly for
  // compile-only IR-dump and tier-counter tests. Returns false when LLVM is
  // disabled or compilation fails/is skipped.
  [[nodiscard]] bool WarmStageVariantForTest(
      uint8_t variant = 0) const noexcept;

 private:
  explicit JitInt64Kernels(std::shared_ptr<Impl> impl, bool cache_hit = false);
  std::shared_ptr<Impl> impl_;
  bool cache_hit_{false};
};

namespace jit_detail {
class CompiledModuleHandle;
}  // namespace jit_detail

// F1/L7/L15: compiled join probe. One process-cached module per M5 tier
// lowers the two `StageProgram::BuildHtProbe(kFlatAoS16, kHeads | kPairs)`
// stages through `EmitLoopRegion<W>`: inline K14 `HashInt64`, start buckets
// software-pipelined through loop-carried registers, linear probing over
// `FlatAoS16Slot`, a rolling `kPrefetchRows`-row L7 prefetch window (selected
// at run time when `mask >= kPrefetchMinMask`, i.e. tables beyond L2), and a
// schedule-late `entries[head].row` gather for pairs. Results are
// bit-identical to the Tier C0 references `ProbeFlatAoS16Batch` /
// `ProbeFlatAoS16PairsTierC0`, which also serve LLVM-OFF builds and the M12
// async tier-up window. 1:N chain expansion stays in the caller's
// continuation loop (L15 First-Hit Expand split).
class JitHtProbeStage {
 public:
  // Per-layout single-function kernels (lazy-compiled on demand so cold
  // processes only compile the exact probe/build layout actually invoked).
  enum class Kernel : uint8_t {
    kFlatHeads = 0,
    kFlatPairs = 1,
    kFlatFirstHit = 2,
    kDirectFirstHit = 3,
    kBitset = 4,
    kSingleton = 5,
    kSwiss16 = 6,
    kInsertBuildFlat16 = 7,
    kStarStepFlat16 = 8,
    kStarStepDirect = 9,
    kStarStepBitset = 10,
    kStarStepSingleton = 11,
    kTupleU128 = 12,
    kTupleMultiInt64 = 13,
    kTupleComposite = 14,
    kTupleSlice = 15,
    kCount = 16,
  };
  static constexpr size_t kKernelCount = static_cast<size_t>(Kernel::kCount);
  static constexpr size_t kMaxCompositeKeys = 16;
  // `ProbeTupleSlice` key cap (keeps pass C's unrolled-free key loop and the
  // G5 `ht_probe` compile budget bounded).
  static constexpr size_t kMaxSliceKeys = 8;

  enum class CompositeMode : uint8_t {
    kInner = 0,
    kSemi = 1,
    kAnti = 2,
    kNullAwareAnti = 3,
    kProbeOuter = 4,
  };
  // `code_bytes == 8` keys compare against packed inline record words (in key
  // order among `code_bytes == 8` keys); dictionary keys compare remapped codes
  // with `build_codes[rid]`.
  struct CompositeKeyCol {
    uint8_t code_bytes{8};
    const void* data{nullptr};
    const uint64_t* null_bm{nullptr};
    const uint32_t* remap{nullptr};
    uint32_t dict_size{0};
    const uint64_t* dict_hashes{nullptr};
    const uint32_t* build_codes{nullptr};
  };
  // P3-1b `ProbeTupleSlice` key: `is_slice == 0` reads `const int64_t*`
  // INT64/DATE/TIME values compared with record word `word`; `is_slice == 1`
  // reads 16 B zero-padded (`StringSlice::Equals` form) binary-collation
  // `const StringSlice*` values compared with the zero-padded slice at record
  // words `word, word + 1`.
  struct SliceKeyCol {
    const void* data{nullptr};
    const uint64_t* null_bm{nullptr};
    uint32_t word{0};
    uint32_t is_slice{0};
  };

  // K18a `ColocatedSaltedBlockTable` for composite-key tuple joins: a tagged
  // 64-bit directory plus one 64 B-aligned record slab indexed by build row.
  //  - `dir[bucket]` = `(salt16 << 48) | (mixed << 32) | head_rid`, where
  //    `head_rid == kTupleNil` marks an empty bucket (`kTupleDirEmpty`). When
  //    `mixed == 0`, every record on the chain carries `salt16`, so a salt
  //    mismatch is a miss without touching the slab.
  //  - record `rid` at `slab + rid * stride`: `[u32 next | u16 salt | u16 0 |
  //    u64 key[0 .. key_words) | slice words]`. Raw 8 B INT64/DATE/TIME keys
  //    are packed densely first (in key order), so the compiled probes compare
  //    inline keys without dereferencing the build tuple. P3-1a binary
  //    (`Collation::kNone`) VARCHAR keys then follow as 16 B zero-padded
  //    `StringSlice`s (2 words each, in key order; `len > 12` slices point
  //    into the build tuple arena). Other key types allocate no slab word and
  //    compare through the tuple row or `build_codes`.
  // `key_words` counts the leading INT64 words and `slice_words` the trailing
  // slice words; every probe requires
  // `stride == TupleRecordStride(key_words + slice_words)`, and the integer
  // kernels also require `key_words` to equal their `code_bytes == 8` keys.
  struct TupleTable {
    const uint64_t* dir{nullptr};
    const uint8_t* slab{nullptr};
    uint64_t mask{0};
    uint64_t stride{0};
    uint64_t key_words{0};
    uint64_t slice_words{0};
  };
  static constexpr uint32_t kTupleNil = UINT32_MAX;
  static constexpr uint64_t kTupleDirEmpty = kTupleNil;
  static constexpr uint64_t kTupleDirMixed = uint64_t{1} << 32;
  static constexpr unsigned kTupleDirTagShift = 48;
  static constexpr uint32_t kTupleRecNextOff = 0;
  static constexpr uint32_t kTupleRecSaltOff = 4;
  static constexpr uint32_t kTupleRecKeyOff = 8;
  // Exact 8 B-aligned record stride: `[next:4 | salt:2 | pad:2 | key[kw]*8]`.
  [[nodiscard]] static constexpr uint32_t TupleRecordStride(
      uint32_t key_words) noexcept {
    return kTupleRecKeyOff + 8U * key_words;
  }
  // Chain head of `entry` for a probe with `salt`, or `kTupleNil`.
  [[nodiscard]] static constexpr uint32_t TupleDirHead(uint64_t entry,
                                                       uint16_t salt) noexcept {
    const bool pass = (entry & kTupleDirMixed) != 0 ||
                      static_cast<uint16_t>(entry >> kTupleDirTagShift) == salt;
    return pass ? static_cast<uint32_t>(entry) : kTupleNil;
  }
  // Pushes record `rid` (already stamped with `salt`) onto `*slot`.
  static void TupleDirLink(uint64_t* slot, uint8_t* rec, uint16_t salt,
                           uint32_t rid) noexcept {
    const uint64_t entry = *slot;
    const auto head = static_cast<uint32_t>(entry);
    std::memcpy(rec + kTupleRecNextOff, &head, sizeof(head));
    uint64_t tag = salt;
    uint64_t mixed = 0;
    if (head != kTupleNil) {
      tag = entry >> kTupleDirTagShift;
      mixed = (entry & kTupleDirMixed) | (tag != salt ? kTupleDirMixed : 0U);
    }
    *slot = (tag << kTupleDirTagShift) | mixed | rid;
  }
  [[nodiscard]] static uint32_t TupleRecNext(const uint8_t* rec) noexcept {
    uint32_t v = 0;
    std::memcpy(&v, rec + kTupleRecNextOff, sizeof(v));
    return v;
  }
  [[nodiscard]] static uint16_t TupleRecSalt(const uint8_t* rec) noexcept {
    uint16_t v = 0;
    std::memcpy(&v, rec + kTupleRecSaltOff, sizeof(v));
    return v;
  }
  static constexpr size_t kPrefetchMinMask = 4095;  // 64 KiB of slots
  static constexpr size_t kPrefetchRows = 16;

  [[nodiscard]] static constexpr std::optional<Kernel> StarStepKernel(
      StageProgram::HtLayout layout) noexcept {
    switch (layout) {
      case StageProgram::HtLayout::kFlatAoS16:
        return Kernel::kStarStepFlat16;
      case StageProgram::HtLayout::kDirectArray:
        return Kernel::kStarStepDirect;
      case StageProgram::HtLayout::kBitset:
        return Kernel::kStarStepBitset;
      case StageProgram::HtLayout::kSingleton:
        return Kernel::kStarStepSingleton;
      case StageProgram::HtLayout::kSwiss16:
        return std::nullopt;
    }
    return std::nullopt;
  }

  // Non-compiling cache lookup for a single kernel layout.
  [[nodiscard]] static std::optional<JitHtProbeStage> Lookup(
      Kernel kernel) noexcept;
  // Returns a pinned compiled single-function kernel for `kernel`, or nullopt
  // when LLVM is unavailable, compilation failed, or an async M12 compile is
  // still in flight. When `allow_async_compile` is false, compiles only in
  // synchronous mode (otherwise returns a cache hit or nullopt).
  [[nodiscard]] static std::optional<JitHtProbeStage> Acquire(
      Kernel kernel, bool allow_async_compile = true) noexcept;
  // `out_heads[i]` = head entry of the slot whose key equals `keys[i]`, or
  // `SIZE_MAX` on a miss.
  void ProbeHeads(const FlatAoS16Slot* slots, size_t mask, const int64_t* keys,
                  size_t count, size_t* out_heads) const noexcept;
  // Same contract as `ProbeFlatAoS16PairsTierC0`.
  [[nodiscard]] size_t ProbePairs(const FlatAoS16Slot* slots, size_t mask,
                                  const int64_t* keys, size_t begin,
                                  size_t count, const LowProbe::Entry* entries,
                                  uint32_t* out_probe,
                                  uint32_t* out_build) const noexcept;
  // F1/L15 First-Hit Expand split (`BuildHtProbe(kFlatAoS16,
  // kFirstHitExpand)`): probes all lanes in the compiled rolling-prefetch loop,
  // emits first hit `(i, entries[head].row)` inline, and records only 1:N
  // chains (`entries[head].next != SIZE_MAX`) into `(out_cont_probe,
  // out_cont_next)`.
  [[nodiscard]] size_t ProbeFirstHitExpand(
      const FlatAoS16Slot* slots, size_t mask, const int64_t* keys,
      size_t begin, size_t count, const LowProbe::Entry* entries,
      uint32_t* out_probe, uint32_t* out_build, uint32_t* out_cont_probe,
      uint64_t* out_cont_next, size_t* out_cont_count) const noexcept;
  // F1/L15 DirectArrayJoin (`BuildHtProbe(kDirectArray, kPairs |
  // kFirstHitExpand)`).
  [[nodiscard]] size_t ProbeDirectArrayPairs(
      const uint32_t* heads, int64_t min_key, uint64_t span_minus_1,
      const int64_t* keys, size_t begin, size_t count,
      const LowProbe::Entry* entries, uint32_t* out_probe, uint32_t* out_build,
      uint32_t* out_cont_probe, uint64_t* out_cont_next,
      size_t* out_cont_count) const noexcept;
  // F1 Bitset (`BuildHtProbe(kBitset, kPairs)`): Semi/Anti existence probe.
  [[nodiscard]] size_t ProbeBitset(const uint64_t* bits, int64_t min_key,
                                   uint64_t span_minus_1, const int64_t* keys,
                                   size_t begin, size_t count, bool invert_anti,
                                   uint32_t* out_probe) const noexcept;
  // F1 Singleton (`BuildHtProbe(kSingleton, kPairs)`): explicit SIMD `<W x
  // i64>` equality compare + compaction.
  [[nodiscard]] size_t ProbeSingletonPairs(int64_t skey, uint32_t srow,
                                           const int64_t* keys, size_t begin,
                                           size_t count, uint32_t* out_probe,
                                           uint32_t* out_build) const noexcept;
  // F1/K12 Swiss16 (`BuildHtProbe(kSwiss16, kHeads)`): portable `<16 x i8>`
  // SIMD 16-way H2 tag-match + empty-slot probe with L7 prefetch.
  void ProbeSwiss16Heads(const uint8_t* ctrl, const FlatAoS16Slot* slots,
                         size_t mask, const int64_t* keys, size_t count,
                         size_t* out_heads) const noexcept;
  // F2 Join build (`BuildHtInsertBuild(kFlatAoS16)`): compiled batch link into
  // `FlatAoS16Slot` with L7 write-intent prefetch.
  void InsertBuildFlatAoS16(FlatAoS16Slot* slots, size_t mask,
                            LowProbe::Entry* entries, const int64_t* flat_keys,
                            size_t begin, size_t end, size_t limit, bool dedup,
                            size_t* out_occupied, bool* out_duplicate,
                            size_t* out_deferred_head) const noexcept;
  // F1/L15 Star-join step (`BuildHtProbe(layout, kStarStep)`): probes up to
  // 65536 active rows through an L1 `uint16_t` ROF boundary for `layout`
  // (`FlatAoS16`, `DirectArray`, `Bitset`, or `Singleton`) with optional
  // indirection (`active_in`, `key_row_map`) and `key_nulls`.
  [[nodiscard]] size_t ProbeStarStep(
      StageProgram::HtLayout layout, const void* table_ptr, uint64_t param0,
      uint64_t param1, const LowProbe::Entry* entries, const int64_t* keys,
      const uint64_t* key_nulls, const uint32_t* key_row_map,
      const uint16_t* active_in, size_t count, bool invert_anti,
      uint16_t* out_surv_pos, uint32_t* out_build_row) const noexcept;
  // P2-1/K18a composite-key probes over a `TupleTable`. Each emits the first
  // match per probe row and records 1:N continuations as
  // `(out_cont_probe, out_cont_next)` (next record of the matched chain):
  //  - `ProbeTupleU128`: 2-column 64-bit integer/date/time (`u128` packed)
  //  - `ProbeTupleMultiInt64`: 1..kMaxCompositeKeys integer/date/time columns
  //  - `ProbeTupleComposite`: mixed 8B integer + 1/2/4B dict-code columns
  // All return `SIZE_MAX` on a malformed table (`stride` mismatch) or an
  // out-of-range dict code.
  [[nodiscard]] size_t ProbeTupleU128(
      CompositeMode mode, const TupleTable& table, const int64_t* col0,
      const uint64_t* null0, const int64_t* col1, const uint64_t* null1,
      const uint32_t* sel, size_t begin, size_t count, uint32_t* out_probe,
      uint32_t* out_build, uint32_t* out_cont_probe, uint32_t* out_cont_next,
      size_t* out_cont_count) const noexcept;
  [[nodiscard]] size_t ProbeTupleMultiInt64(
      CompositeMode mode, const TupleTable& table, uint32_t num_keys,
      const int64_t* const* cols, const uint64_t* const* nulls,
      const uint32_t* sel, size_t begin, size_t count, uint32_t* out_probe,
      uint32_t* out_build, uint32_t* out_cont_probe, uint32_t* out_cont_next,
      size_t* out_cont_count) const noexcept;
  [[nodiscard]] size_t ProbeTupleComposite(
      CompositeMode mode, const TupleTable& table,
      const CompositeKeyCol* key_cols, uint32_t num_keys, const uint32_t* sel,
      size_t begin, size_t count, uint32_t* out_probe, uint32_t* out_build,
      uint32_t* out_cont_probe, uint32_t* out_cont_next,
      size_t* out_cont_count) const noexcept;
  //  - `ProbeTupleSlice` (P3-1b): 1..kMaxSliceKeys INT64/DATE/TIME and binary
  //    VARCHAR keys over a P3-1a table whose keys are all inline (every INT64
  //    word and slice word named exactly once). Hashes match
  //    `ooc::HashTupleKeys` (`HashInt64` / `HashBytes64`, `HashCombine64`).
  [[nodiscard]] size_t ProbeTupleSlice(
      CompositeMode mode, const TupleTable& table, const SliceKeyCol* key_cols,
      uint32_t num_keys, const uint32_t* sel, size_t begin, size_t count,
      uint32_t* out_probe, uint32_t* out_build, uint32_t* out_cont_probe,
      uint32_t* out_cont_next, size_t* out_cont_count) const noexcept;

  // 1-GPR descriptor ABI of the probe/build stages (zero stack args).
  using DescRetFn = uint64_t (*)(const void*);
  using DescVoidFn = void (*)(const void*);

 private:
  JitHtProbeStage(std::shared_ptr<const jit_detail::CompiledModuleHandle> pin,
                  Kernel kernel, void* fn) noexcept
      : pin_(std::move(pin)), fn_(fn), kernel_(kernel) {}
  std::shared_ptr<const jit_detail::CompiledModuleHandle> pin_;
  void* fn_{nullptr};
  Kernel kernel_{Kernel::kFlatHeads};
};

// C3/C4/C6: Process-cached compiled encoded-domain codec primitives lowered
// through `EmitLoopRegion<W>`, one lazily compiled single-function module per
// kernel (mirrors `JitHtProbeStage`, so a query only compiles the exact codec
// kernel it invokes):
//  - Dictionary-domain bitset filter (u8 narrow-lane SIMD `vpshufb`/`tbl`,
//    u16/u32 bitset test) with optional `null_bm` and `sel`.
//  - Dictionary-domain join probe (`codes -> optional remap -> heads[bcode]`).
//  - FastLanes 1024-value SIMD FOR unpack (`base + delta * stride`, bw 1..64).
//  - Schedule-late `kRowRef` gather (`u32`/`u64` refs -> flat 8B target).
// Each method runs the compiled kernel only when the handle was acquired for
// the matching `Kernel`; otherwise it serves the call through its Tier C0
// reference, so a handle's existence is exact LLVM-execution evidence.
class JitEncodedCodecStage {
 public:
  enum class Kernel : uint8_t {
    kDictFilterU8 = 0,
    kDictFilterU16U32 = 1,
    kDictProbe = 2,
    kForBpUnpackFl = 3,
    kRowRefGather = 4,
    kCount = 5,
  };
  static constexpr size_t kKernelCount = static_cast<size_t>(Kernel::kCount);
  [[nodiscard]] static constexpr Kernel DictFilterKernel(
      uint8_t code_bytes) noexcept {
    return code_bytes == 1U ? Kernel::kDictFilterU8 : Kernel::kDictFilterU16U32;
  }

  // Returns a pinned compiled kernel, or nullopt when LLVM is unavailable,
  // compilation failed, or an async M12 compile is still in flight.
  [[nodiscard]] static std::optional<JitEncodedCodecStage> Acquire(
      Kernel kernel) noexcept;

  [[nodiscard]] size_t FilterDictCodes(uint8_t code_bytes, const void* codes,
                                       const uint64_t* null_bm,
                                       const uint32_t* sel,
                                       const uint8_t* bitset,
                                       uint32_t dict_size, size_t count,
                                       uint32_t* out_rows) const noexcept;

  [[nodiscard]] size_t ProbeDictCodes(
      uint8_t code_bytes, const void* codes, const uint64_t* null_bm,
      const uint32_t* sel, const uint32_t* remap, uint32_t p_dict_size,
      const uint32_t* heads, uint32_t heads_size, size_t begin, size_t count,
      bool invert_anti, uint32_t* out_probe, uint32_t* out_head) const noexcept;

  void UnpackFastLanesForI64(const uint8_t* packed, uint8_t bit_width,
                             uint32_t first_row, uint64_t base_u,
                             uint64_t stride, size_t count,
                             int64_t* out_vals) const noexcept;

  void GatherRowRefFixed8(uint8_t ref_bytes, const void* refs,
                          const uint64_t* ref_null_bm,
                          const uint32_t* active_rows,
                          const uint64_t* target_data,
                          const uint64_t* target_null_bm, uint64_t target_rows,
                          size_t count, uint64_t* out_vals,
                          uint64_t* out_nulls) const noexcept;

  using DescRetFn = uint64_t (*)(const void*);
  using DescVoidFn = void (*)(const void*);

 private:
  JitEncodedCodecStage(
      std::shared_ptr<const jit_detail::CompiledModuleHandle> pin,
      Kernel kernel, void* fn) noexcept
      : pin_(std::move(pin)), fn_(fn), kernel_(kernel) {}
  [[nodiscard]] void* FnFor(Kernel k) const noexcept {
    return kernel_ == k ? fn_ : nullptr;
  }
  std::shared_ptr<const jit_detail::CompiledModuleHandle> pin_;
  void* fn_{nullptr};
  Kernel kernel_{Kernel::kDictFilterU8};
};

// C15b: Runtime descriptor for one encoded-domain single-column runtime
// filter (`StageProgram::EncodedRfSpec`). Bounds `[lo, hi]` apply when
// `spec.has_bounds` is true; `kBloomWord` probes the canonical 64-bit
// word-blocked Bloom filter (`HashInt64` + `BloomWordMask`); `kDenseBits`
// probes `(key - lo)` in the LSB-first dense bitmap. `NULL` keys are always
// rejected. `rejected_out` (optional) receives the count of otherwise-active,
// filter-surviving lanes rejected by this filter.
struct EncodedRfRuntime {
  const uint64_t* words{nullptr};  // Bloom blocks or dense bitmap words
  uint64_t word_mask{0};           // Bloom block mask or dense word count
  int64_t lo{0};
  int64_t hi{0};
  uint64_t* rejected_out{nullptr};
};

// C1-C12 / C15b / S1-S5: Per-expression compiled encoded-domain `LambLoop`
// stage specialized over all 6 canonical `EncodedReadKind`s (`Flat`, `Const`,
// `Dict`, `Rle`, `ForBp` incl. FastLanes 1024-value SIMD unpack, `RowRef`),
// optional single-column runtime filters (`EncodedRfSpec`), and an optional
// LSB-first physical-row `active_mask` (bit 1 = active/visible; indexed by
// `sel ? sel[i] : i`). Drives codegen from `PlanCodecStage`,
// `PlanConjunctOrder`, `PlanPredicateClusters`, `ChooseMaskRepr`,
// `ChooseBranchStrategy`, `ChooseLoadStrategy`, and
// `ComputeCacheAwareTileRows`.
class JitEncodedStage {
 public:
  [[nodiscard]] static std::optional<JitEncodedStage> Lookup(
      const LambScalar& program,
      std::span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
      const StageInputGuards* guards = nullptr,
      std::span<const StageProgram::EncodedRfSpec> rf_specs = {},
      bool has_active_mask = false) noexcept;

  [[nodiscard]] static std::optional<JitEncodedStage> Compile(
      const LambScalar& program,
      std::span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
      const StageInputGuards* guards = nullptr,
      std::span<const StageProgram::EncodedRfSpec> rf_specs = {},
      bool has_active_mask = false) noexcept;

  // Evaluates the compiled encoded stage. Returns `true` on success (storing
  // emitted row count into `*out_count`), or `false` on SQL error/corrupt input
  // so caller replays via Tier C0 / AST for exact diagnostics. When compiled
  // with `has_active_mask = true`, `active_mask` must be non-null (bit 1 =
  // active/visible, LSB-first, indexed by `sel ? sel[i] : i`); inactive rows
  // are neither decoded nor evaluated (in projection mode they emit `0`/NULL).
  [[nodiscard]] bool Run(
      std::span<const EncodedColRuntime> cols, const int64_t* literals,
      const uint32_t* sel, size_t count, uint32_t* out_rows, uint64_t* out_vals,
      uint64_t* out_nulls, size_t* out_count,
      const uint64_t* active_mask = nullptr,
      std::span<const EncodedRfRuntime> rfs = {}) const noexcept;

  using DescRetFn = uint64_t (*)(const void*);

 private:
  JitEncodedStage(std::shared_ptr<const jit_detail::CompiledModuleHandle> pin,
                  DescRetFn fn, size_t num_cols, size_t num_literals,
                  bool is_filter,
                  std::span<const StageProgram::EncodedRfSpec> rf_specs,
                  bool has_active_mask) noexcept
      : pin_(std::move(pin)),
        fn_(fn),
        num_cols_(num_cols),
        num_literals_(num_literals),
        rf_count_(static_cast<uint8_t>(rf_specs.size())),
        is_filter_(is_filter),
        has_active_mask_(has_active_mask) {
    for (size_t i = 0; i < rf_specs.size() && i < rf_kinds_.size(); ++i) {
      rf_kinds_[i] = rf_specs[i].kind;
      rf_has_bounds_[i] = rf_specs[i].has_bounds ? 1U : 0U;
    }
  }
  std::shared_ptr<const jit_detail::CompiledModuleHandle> pin_;
  DescRetFn fn_{nullptr};
  size_t num_cols_{0};
  size_t num_literals_{0};
  std::array<StageProgram::EncodedRfKind, StageProgram::kMaxEncodedRfs>
      rf_kinds_{};
  std::array<uint8_t, StageProgram::kMaxEncodedRfs> rf_has_bounds_{};
  uint8_t rf_count_{0};
  bool is_filter_{false};
  bool has_active_mask_{false};
};

// F5/K6: Process-cached compiled window kernels lowered through
// `EmitLoopRegion<W>`:
//  - SIMD partition/peer boundary mask generation
//  (`tinylamb_win_boundary_mask`)
//  - Branchless `ROW_NUMBER`/`RANK`/`DENSE_RANK`/whole `COUNT(*)`
//    (`tinylamb_win_rank`)
//  - Branchless `LAG`/`LEAD` over `TupleRowLayout` (`tinylamb_win_nav`)
//  - Fixed `ROWS` frame circular-buffer O(1) add/sub in exact `i128` for
//    invertible `COUNT`/`SUM(INT64)`/`AVG(INT64)`
//    (`tinylamb_win_rows_{count,sum,avg}[_null]`)
enum class WindowFrameMode : uint8_t {
  kRowsUnbounded = 0,
  kRangeUnbounded = 1,
  kWholePartition = 2,
  kRowsBounded = 3,
};

enum class WindowExtremumKind : uint8_t {
  kMinInt = 0,
  kMaxInt = 1,
  kMinDouble = 2,
  kMaxDouble = 3,
};

struct WindowDoubleState {
  uint64_t win_lo{0};
  uint64_t win_hi{0};
  uint64_t cnt{0};
  uint64_t sum_bits{0};
  uint64_t front_len{0};
  uint64_t back_len{0};
  uint64_t back_cnt{0};
  uint64_t back_sum_bits{0};
  uint64_t flags{1};  // bit 0: allow_twosum, bit 1: is_exact
  void* exact_sum{nullptr};
};

struct WindowDabaState {
  uint64_t win_lo{0};
  uint64_t win_hi{0};
  uint64_t has_val{0};
  uint64_t ext_bits{0};
  uint64_t front_len{0};
  uint64_t back_len{0};
  uint64_t has_back{0};
  uint64_t back_bits{0};
};

class JitWindowStage {
 public:
  // Per-kernel lazy single-module compilation under Tier A (mirrors
  // `JitHtProbeStage` so queries only compile the exact window kernel invoked).
  enum class Kernel : uint8_t {
    kBoundary = 0,
    kRank = 1,
    kNav = 2,
    kFixedRows = 3,
    kDoubleScan = 4,
    kDabaExtremum = 5,
    kCount = 6,
  };
  static constexpr size_t kKernelCount = static_cast<size_t>(Kernel::kCount);

  [[nodiscard]] static std::optional<JitWindowStage> Acquire() noexcept;

  void ComputeBoundaryMask(const uint8_t* keys, const uint32_t* order, size_t n,
                           size_t stride, size_t cmp_width,
                           uint64_t* out_mask) const noexcept;

  void EvalRank(WindowRankMode mode, const uint32_t* order,
                const uint64_t* part_mask, const uint64_t* peer_mask, size_t lo,
                size_t hi, bool first_preinit, WindowRankState* state,
                int64_t* out_ints) const noexcept;

  // `out_nulls` is a chunk-local Word64 bitmask indexed by `i - lo`
  // (`(hi - lo + 63) / 64` words), written sequentially without RMW.
  void EvalNav(const uint8_t* const* row_ptrs, const uint32_t* order,
               size_t col_off, size_t null_bit_idx, size_t base,
               size_t part_end, size_t lo, size_t hi, size_t nav_offset,
               bool is_lag, uint64_t default_bits, bool default_null,
               uint64_t* out_bits, uint64_t* out_nulls) const noexcept;

  // Columnar fixed-ROWS invertible O(1) add/sub in exact `i128` (`vals` may be
  // null for `kCountCol`, `nulls` may be null when no NULLs exist, `order_p`
  // may be null for dense output, `out_nulls` is chunk-local `rel - rel_lo`).
  [[nodiscard]] bool EvalFixedRowsInvertible(
      WindowFixedRowsKind kind, const uint64_t* vals, const uint64_t* nulls,
      const uint32_t* order_p, size_t m, int64_t start_delta, int64_t end_delta,
      size_t rel_lo, size_t rel_hi, WindowFixedRowsState* state,
      uint64_t* out_bits, uint64_t* out_nulls) const noexcept;

  // Compiled `SUM`/`AVG(DOUBLE)` window scan: Knuth `TwoSum` with lazy exact
  // promotion to `ExactF64Sum` (unbounded/whole-partition) and DABA Two-Stack
  // (`kRowsBounded`, bailing on inexact/non-finite `TwoSum` for exact
  // fallback). For `kWholePartition`, passing `out_bits == nullptr` accumulates
  // `[rel_lo, rel_hi)` into `*state` without emitting; a subsequent call emits.
  [[nodiscard]] bool EvalDoubleScan(
      WindowFrameMode frame, bool is_avg, const uint64_t* vals,
      const uint64_t* nulls, const uint32_t* order_p, const uint64_t* peer_mask,
      size_t peer_base, size_t m, int64_t start_delta, int64_t end_delta,
      size_t rel_lo, size_t rel_hi, WindowRingSlot* front, WindowRingSlot* back,
      WindowDoubleState* state, uint64_t* out_bits, uint64_t* out_nulls,
      bool* out_oom = nullptr) const noexcept;

  // Compiled `MIN`/`MAX` (`INT64`/`DOUBLE`) window scan across unbounded,
  // whole-partition, and fixed bounded ROWS (DABA Two-Stack) frames. Returns
  // `false` on `DOUBLE` `NaN` so caller falls back to the Row-level NaN path;
  // preserves leftmost `-0.0`/`+0.0` via strict ordered comparisons.
  [[nodiscard]] bool EvalDabaExtremum(
      WindowExtremumKind kind, WindowFrameMode frame, const uint64_t* vals,
      const uint64_t* nulls, const uint32_t* order_p, const uint64_t* peer_mask,
      size_t peer_base, size_t m, int64_t start_delta, int64_t end_delta,
      size_t rel_lo, size_t rel_hi, WindowRingSlot* front, WindowRingSlot* back,
      WindowDabaState* state, uint64_t* out_bits,
      uint64_t* out_nulls) const noexcept;

  using DescVoidFn = void (*)(const void*);
  using DescStateVoidFn = void (*)(const void*, void*);
  using DescStateRetFn = uint64_t (*)(const void*, void*);

 private:
  struct Tag {};
  explicit JitWindowStage(Tag) noexcept {}
};

// L8b/L23: Process-cached 64-byte Software Write Combining (SWC) two-pass
// radix scatter kernel lowered through `LambSSA` (4 lazy variants specialized
// on `{has_bloom} x {has_phys_rows}`, zero JIT allocas, zero volatile loads,
// zero FMF, caller-supplied 64B-aligned `swc_lines`). Shared by Grace Hash
// Join, `RecursivePartitioner`, and `OocGroupAggSink`.
class JitSwcScatterStage {
 public:
  enum class Kernel : uint8_t {
    kIdentity = 0,       // phys_rows == nullptr, bloom_words == nullptr
    kPhysRows = 1,       // phys_rows != nullptr, bloom_words == nullptr
    kBloomIdentity = 2,  // phys_rows == nullptr, bloom_words != nullptr
    kBloomPhysRows = 3,  // phys_rows != nullptr, bloom_words != nullptr
    kCount = 4,
  };
  static constexpr size_t kKernelCount = static_cast<size_t>(Kernel::kCount);

  [[nodiscard]] static constexpr Kernel SelectKernel(
      bool has_bloom, bool has_phys_rows) noexcept {
    return static_cast<Kernel>((has_bloom ? 2U : 0U) |
                               (has_phys_rows ? 1U : 0U));
  }

  // Non-compiling cache lookup for a single kernel variant.
  [[nodiscard]] static std::optional<JitSwcScatterStage> Lookup(
      Kernel kernel) noexcept;
  // Returns a pinned compiled single-function kernel for `kernel`, or nullopt
  // when LLVM is unavailable, compilation failed, or an async M12 compile is
  // still in flight. When `allow_async_compile` is false, compiles only in
  // synchronous mode (otherwise returns a cache hit or nullopt).
  [[nodiscard]] static std::optional<JitSwcScatterStage> Acquire(
      Kernel kernel, bool allow_async_compile = true) noexcept;

  // Same contract as `ScatterRowIndicesTierC0`. Executes the compiled kernel
  // only when `kernel_` matches `SelectKernel(desc.bloom_words != nullptr,
  // desc.phys_rows != nullptr)` and `desc.swc_lines` is 64B-aligned; otherwise
  // serves the call through `ScatterRowIndicesTierC0`.
  [[nodiscard]] size_t Scatter(const SwcScatterDesc& desc) const noexcept;

  using DescRetFn = uint64_t (*)(const void*);

 private:
  JitSwcScatterStage(
      std::shared_ptr<const jit_detail::CompiledModuleHandle> pin,
      Kernel kernel, void* fn) noexcept
      : pin_(std::move(pin)), fn_(fn), kernel_(kernel) {}
  std::shared_ptr<const jit_detail::CompiledModuleHandle> pin_;
  void* fn_{nullptr};
  Kernel kernel_{Kernel::kIdentity};
};

}  // namespace tinylamb
#endif
