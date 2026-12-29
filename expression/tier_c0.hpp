/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_TIER_C0_HPP
#define TINYLAMB_EXPRESSION_TIER_C0_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>

#include "common/constants.hpp"
#include "expression/lamb_scalar.hpp"
#include "expression/stage_opt.hpp"
#include "expression/stage_program.hpp"
#include "expression/state_ir.hpp"
#include "expression/tile_view.hpp"

namespace tinylamb {

class EvaluationContext;
class LambStageArena;

// Per-frame binding for ExecuteStageTierC0 (filter first when present, then
// each projection program in order). `input_slots[kInput.lhs]` names a column
// slot in the input TileView.
struct TierC0FrameBinding {
  std::span<const size_t> input_slots{};
  const int64_t* literals{nullptr};
};

struct TierC0Options {
  size_t l2_per_core_bytes{TileSizingOptions::kDefaultL2PerCoreBytes};
  size_t dop{1};
  size_t grant_bytes{0};
  EvaluationContext* eval_ctx{nullptr};
};

struct TierC0Result {
  TileView tile;
  // Passing logical row indices in [0, input.Size()), allocated in `out_arena`
  // when `filter != nullptr` and `selected_count > 0`; nullptr otherwise.
  const uint32_t* selected_rows{nullptr};
  uint32_t selected_count{0};
  // First failing logical row index in [0, input.Size()) on row-level error,
  // or UINT64_MAX on success / validation failure.
  uint64_t error_row{UINT64_MAX};
};

// U4d: LLVM-free vectorized C++ StageProgram executor (Tier C0) over TileView.
// Supports kFlat, kConst, kDict, kRle, and kForBp columns plus input
// selections (including kNullRowIndex). Rejects unresolved kRowRef, invalid
// stages/bindings, and CutReason::kExpand regions with kInvalidArgument.
// Rewinds `out_arena` to its entry watermark on any error.
// Pin contract: when `!input.Pins().empty()`, direct kInput slice passthroughs
// may forward `input.Pins()` zero-copy onto `out->tile`; chained callers must
// freeze `input`'s backing arena via `FreezeToPin()` (matching `ProjectOp`'s
// tile-level pin contract) before dropping it while keeping `out->tile`.
[[nodiscard]] Status ExecuteStageTierC0(
    const StageProgram& stage, const LambScalar* filter,
    std::span<const LambScalar* const> projections, const TileView& input,
    std::span<const TierC0FrameBinding> frames, TileArena& out_arena,
    TierC0Result* out, const TierC0Options& opts = {});

// Drop-in LambScalar::Input/Output shim matching JitInt64Kernels::RunStage ABI
// (for <64-row tails, replay, slab-exhaustion fallback, and LLVM-OFF builds).
// Processes logical rows [start_row, count) and writes outputs starting at
// `initial_out_count`, preserving existing low bits `< (initial_out_count &
// 63)` of `outputs[i].nulls[initial_out_count >> 6]` and clearing trailing bits
// `>= final_out_count` in the final word. Returns total output rows (including
// `initial_out_count`) on success, or UINT64_MAX on error (setting
// `*out_error_row` when known and recording fatal StatusCodes on `arena`).
[[nodiscard]] uint64_t RunStageTierC0(
    std::span<const LambScalar* const> projections, const LambScalar* filter,
    std::span<const LambScalar::Output> outputs, const uint32_t* selection,
    uint64_t start_row, uint64_t count, const LambScalar::Input* filter_inputs,
    const int64_t* filter_literals, uint32_t* logical_rows,
    LambStageArena* arena, LambScalar::DecimalInputs decimal_inputs = {},
    const StageProgram* stage = nullptr, uint64_t initial_out_count = 0,
    uint64_t* out_error_row = nullptr) noexcept;

// K15: LLVM-free Tier C0 reference implementations matching
// `JitInt64Kernels::CompileSortStage` byte-for-byte.
[[nodiscard]] bool EncodeSortKeysColumnsTierC0(
    std::span<const JitSortKeySpec> keys, const SortColumnArgs& args) noexcept;
[[nodiscard]] bool EncodeSortKeysRowsTierC0(
    std::span<const JitSortKeySpec> keys, const SortRowArgs& args) noexcept;
// Returns surviving row count in `[0, args.count]`, or `SIZE_MAX` on invalid
// arguments / layout.
[[nodiscard]] size_t FilterTopNFenceColumnsTierC0(
    std::span<const JitSortKeySpec> keys, const SortFenceArgs& args) noexcept;
// Returns `< 0` (`-1`), `0`, or `> 0` (`+1`) for full `TupleRowLayout` rows
// (including full >12B `StringSlice` tie-break comparison).
[[nodiscard]] int32_t CompareSortRowsTierC0(
    std::span<const JitSortKeySpec> keys, const uint8_t* lhs,
    const uint8_t* rhs) noexcept;

// K6: SIMD (AVX2 / NEON-symmetric with portable fallback) partition/peer
// boundary mask over `order[0..n)`. Compares the leading `cmp_width` bytes of
// row `order[i]` against row `order[i - 1]` at byte stride `stride` (e.g.
// `part_key_width` or `full_key_width` with `stride = sort_layout.key_width`).
// Writes `out_mask[0] = 1` when `n > 0`, and for `i > 0` writes `1` if key `i`
// differs from key `i - 1`, else `0`. `cmp_width == 0` marks only row 0 as a
// boundary. When `order == nullptr`, treats `order[i] == i`. Safe when
// `n == 0`, or when `keys == nullptr && cmp_width == 0`.
void ComputeIndexedKeyBoundaryMask(const uint8_t* keys, const uint32_t* order,
                                   size_t n, size_t stride, size_t cmp_width,
                                   uint8_t* out_mask) noexcept;

// F1/L15: Tier C0 reference for `StageProgram::BuildHtProbe(kFlatAoS16,
// kPairs)` (bit-identical to `JitHtProbeStage::ProbePairs`). Probes dense
// `keys[begin..begin + count)` and, for each hit lane `i` in order, writes
// `out_probe[n] = i` and `out_build[n] = entries[head].row`. `out_probe` /
// `out_build` hold `count` elements. Returns `n`.
[[nodiscard]] size_t ProbeFlatAoS16PairsTierC0(const FlatAoS16Slot* slots,
                                               size_t mask, const int64_t* keys,
                                               size_t begin, size_t count,
                                               const LowProbe::Entry* entries,
                                               uint32_t* out_probe,
                                               uint32_t* out_build) noexcept;

// F1/L15: Tier C0 reference for `StageProgram::BuildHtProbe(kFlatAoS16,
// kFirstHitExpand)`. Emits the first hit `(i, entries[head].row)` for every
// matching lane `i` in `[begin, begin + count)` and appends `(i, next)` to
// `(out_cont_probe, out_cont_next)` whenever `entries[head].next != SIZE_MAX`.
// Returns the number of first-hit pairs written; sets `*out_cont_count`.
[[nodiscard]] size_t ProbeFlatAoS16FirstHitTierC0(
    const FlatAoS16Slot* slots, size_t mask, const int64_t* keys, size_t begin,
    size_t count, const LowProbe::Entry* entries, uint32_t* out_probe,
    uint32_t* out_build, uint32_t* out_cont_probe, uint64_t* out_cont_next,
    size_t* out_cont_count) noexcept;

// F1/L15: Tier C0 reference for `StageProgram::BuildHtProbe(kDirectArray,
// kPairs | kFirstHitExpand)`. When `entries == nullptr`, `heads[off]` is the
// unique build row (`*out_cont_count = 0`); when `entries != nullptr`, emits
// `entries[h].row` and appends `(i, entries[h].next)` when non-empty.
[[nodiscard]] size_t ProbeDirectArrayPairsTierC0(
    const uint32_t* heads, int64_t min_key, uint64_t span_minus_1,
    const int64_t* keys, size_t begin, size_t count,
    const LowProbe::Entry* entries, uint32_t* out_probe, uint32_t* out_build,
    uint32_t* out_cont_probe, uint64_t* out_cont_next,
    size_t* out_cont_count) noexcept;

// F1: Tier C0 reference for `StageProgram::BuildHtProbe(kBitset, kPairs)`.
// Emits probe ordinals `i` in `[begin, begin + count)` whose bitset membership
// matches `!invert_anti` (false = Semi, true = Anti).
[[nodiscard]] size_t ProbeBitsetTierC0(const uint64_t* bits, int64_t min_key,
                                       uint64_t span_minus_1,
                                       const int64_t* keys, size_t begin,
                                       size_t count, bool invert_anti,
                                       uint32_t* out_probe) noexcept;

// F1: Tier C0 reference for `StageProgram::BuildHtProbe(kSingleton, kPairs)`.
[[nodiscard]] size_t ProbeSingletonPairsTierC0(int64_t skey, uint32_t srow,
                                               const int64_t* keys,
                                               size_t begin, size_t count,
                                               uint32_t* out_probe,
                                               uint32_t* out_build) noexcept;

// F1/K12: Tier C0 reference for `StageProgram::BuildHtProbe(kSwiss16, kHeads)`.
// 16-slot group probing over `SwissGroup16` `ctrl[0..mask]` + `FlatAoS16Slot`.
[[nodiscard]] size_t ProbeSwiss16OneTierC0(const uint8_t* ctrl,
                                           const FlatAoS16Slot* slots,
                                           size_t mask, uint64_t hash,
                                           int64_t needle) noexcept;
void ProbeSwiss16HeadsTierC0(const uint8_t* ctrl, const FlatAoS16Slot* slots,
                             size_t mask, const int64_t* keys, size_t count,
                             size_t* out_heads) noexcept;

// F2: Tier C0 reference for `StageProgram::BuildHtInsertBuild(kFlatAoS16)`.
// Links partition entries `[begin, end)` (whose row indices are stored in
// `entries[i].row`) from `flat_keys` into `slots` with bucket boundary `limit`
// (`0` = unbounded). Writes newly occupied slot count, duplicate flag, and
// singly-linked deferred overflow chain head (`SIZE_MAX` if none).
void InsertBuildFlatAoS16TierC0(FlatAoS16Slot* slots, size_t mask,
                                LowProbe::Entry* entries,
                                const int64_t* flat_keys, size_t begin,
                                size_t end, size_t limit, bool dedup,
                                size_t* out_occupied, bool* out_duplicate,
                                size_t* out_deferred_head) noexcept;

// F1/L15: Tier C0 reference for `StageProgram::BuildHtProbe(..., kStarStep)`.
// Probes up to 65536 active lanes over an L1 `uint16_t` selection boundary
// (optional `active_in`, `key_row_map`, and `key_nulls`) across kFlatAoS16,
// kDirectArray (unique), kBitset, and kSingleton layouts. Writes surviving
// input positions `p` in `[0, count)` to `out_surv_pos` and (when non-null)
// matched build rows to `out_build_row`. Returns the surviving count.
[[nodiscard]] size_t ProbeStarStepTierC0(
    StageProgram::HtLayout layout, const void* table_ptr, uint64_t param0,
    uint64_t param1, const LowProbe::Entry* entries, const int64_t* keys,
    const uint64_t* key_nulls, const uint32_t* key_row_map,
    const uint16_t* active_in, size_t count, bool invert_anti,
    uint16_t* out_surv_pos, uint32_t* out_build_row) noexcept;

// C1/C3: 1-GPR-friendly POD runtime descriptor for any of the 6 canonical
// `TileEncoding` read kinds (`Flat`, `Const`, `Dict`, `Rle`, `ForBp`,
// `RowRef`), shared between Tier C0 references and LLVM `JitEncodedStage`.
// All pointer fields carry typed pointers (zero `inttoptr` casts in LLVM).
struct EncodedColRuntime {
  const void* data{nullptr};         // Flat/Const/Dict codes/ForBp/Rle/RowRef
  const uint64_t* null_bm{nullptr};  // Row null bitmap or Rle run_null_bm
  const void* aux_ptr{nullptr};  // Dict values / Rle run_ends / RowRef target
  const uint64_t* aux_null_bm{nullptr};  // RowRef target null bitmap
  int64_t param0{0};                     // Const raw bits / ForBp base
  uint64_t param1{
      1};  // ForBp stride / Dict size / Rle runs / RowRef target_rows
  uint32_t first_row{0};  // ForBp first_row
  uint32_t phys_rows{0};  // Physical row count
};

// C3/C4: Tier C0 reference for compiled dictionary-code bitset filtering
// across u8 / u16 / u32 code widths with optional `null_bm` and `sel`.
// Returns matching logical row count, or `SIZE_MAX` on out-of-range code.
[[nodiscard]] size_t FilterDictCodesTierC0(
    uint8_t code_bytes, const void* codes, const uint64_t* null_bm,
    const uint32_t* sel, const uint8_t* bitset, uint32_t dict_size,
    size_t count, uint32_t* out_rows) noexcept;

// C3: Tier C0 reference for compiled dictionary-domain join probing
// (`codes[u8/u16/u32]` -> optional `remap` -> `heads[bcode]`) for unique-key
// Inner / Semi / Anti probes. Returns emitted count, or `SIZE_MAX` on corrupt
// code (`>= p_dict_size`).
[[nodiscard]] size_t ProbeDictCodesTierC0(
    uint8_t code_bytes, const void* codes, const uint64_t* null_bm,
    const uint32_t* sel, const uint32_t* remap, uint32_t p_dict_size,
    const uint32_t* heads, uint32_t heads_size, size_t begin, size_t count,
    bool invert_anti, uint32_t* out_probe, uint32_t* out_head) noexcept;

// C6: Tier C0 reference for schedule-late `kRowRef` gather of fixed-width 8B
// values (`u32`/`u64` refs) on surviving logical rows only.
void GatherRowRefFixed8TierC0(uint8_t ref_bytes, const void* refs,
                              const uint64_t* ref_null_bm,
                              const uint32_t* active_rows,
                              const uint64_t* target_data,
                              const uint64_t* target_null_bm,
                              uint64_t target_rows, size_t count,
                              uint64_t* out_vals, uint64_t* out_nulls) noexcept;

// C1-C7: Tier C0 reference for `JitEncodedStage` across all 6 canonical
// `EncodedReadKind`s (`Flat`, `Const`, `Dict`, `Rle`, `ForBp` incl. FastLanes,
// `RowRef`). Evaluates fixed-width INT64/DATE/TIME/DOUBLE filter or single-root
// projection stages. Returns true on success (setting `*out_count`), false on
// SQL error/corrupt input/unsupported opcode (caller replays via AST/Tier C0).
[[nodiscard]] bool ExecuteEncodedStageTierC0(
    const LambScalar& program,
    std::span<const StageProgram::EncodedReadSpec> specs,
    std::span<const EncodedColRuntime> cols, const int64_t* literals,
    const uint32_t* sel, size_t count, bool is_filter, uint32_t* out_rows,
    uint64_t* out_vals, uint64_t* out_nulls, size_t* out_count) noexcept;

// F5/K6: Branchless ordinal window modes (`ROW_NUMBER`, `RANK`, `DENSE_RANK`,
// and whole-partition `COUNT(*)`), shared between Tier C0 and `JitWindowStage`.
enum class WindowRankMode : uint8_t {
  kRowNumber = 0,
  kRank = 1,
  kDenseRank = 2,
  kWholeCountStar = 3,
};

struct WindowRankState {
  uint64_t base{0};
  uint64_t head{0};
  uint64_t dense{0};
  uint64_t whole_val{0};
};

// F5/K6: Tier C0 reference for branchless `ROW_NUMBER`/`RANK`/`DENSE_RANK`/
// whole-partition `COUNT(*)` over `[lo, hi)` (supporting multi-partition
// `part_mask`, `peer_mask`, and 4096-row chunking via `*state`).
void EvalWindowRankTierC0(WindowRankMode mode, const uint32_t* order,
                          const uint8_t* part_mask, const uint8_t* peer_mask,
                          size_t lo, size_t hi, bool first_preinit,
                          WindowRankState* state, int64_t* out_ints,
                          uint8_t* out_nulls) noexcept;

// F5/K6: Tier C0 reference for branchless `LAG`/`LEAD` over `TupleRowLayout`
// fixed-width 8-byte columns (`INT64`/`DATE`/`TIME`/`DOUBLE`).
void EvalWindowNavTierC0(const uint8_t* const* row_ptrs, const uint32_t* order,
                         size_t col_off, size_t null_bit_idx, size_t base,
                         size_t part_end, size_t lo, size_t hi,
                         size_t nav_offset, bool is_lag, uint64_t default_bits,
                         bool default_null, uint64_t* out_bits,
                         uint8_t* out_nulls) noexcept;

// F5/K6: Invertible fixed-ROWS sliding-frame aggregate kinds (circular-buffer
// O(1) add/sub in exact `i128`; non-invertible `MIN`/`MAX`/`ExactF64Sum` stay
// on DABA two-stack queues).
enum class WindowFixedRowsKind : uint8_t {
  kCountCol = 0,
  kSumInt = 1,
  kAvgInt = 2,
};

struct WindowFixedRowsState {
  uint64_t win_lo{0};
  uint64_t win_hi{0};
  int64_t cnt{0};
  uint64_t sum_lo{0};
  int64_t sum_hi{0};
};

struct WindowRingSlot {
  int64_t val{0};
  uint64_t nn{0};
};

// F5/K6: Tier C0 reference for fixed `ROWS BETWEEN start_delta AND end_delta`
// circular-buffer O(1) add/sub over `[rel_lo, rel_hi)` inside partition
// `[p_start, p_start + m)`. When `ring != nullptr`, `ring_mask + 1` must be a
// power of 2 >= `end_delta - start_delta + 1`; when `ring == nullptr`, reads
// exiting rows directly in O(1) RAM. Returns `false` on `kSumInt` INT64
// overflow or `kAvgInt` `|sum| > 2^53` (caller falls back to exact
// overflow/Int128-rounding path).
[[nodiscard]] bool EvalWindowFixedRowsInvertibleTierC0(
    WindowFixedRowsKind kind, const uint8_t* const* row_ptrs,
    const uint32_t* order, size_t p_start, size_t m, size_t col_off,
    size_t null_bit_idx, int64_t start_delta, int64_t end_delta, size_t rel_lo,
    size_t rel_hi, WindowRingSlot* ring, size_t ring_mask,
    WindowFixedRowsState* state, uint64_t* out_bits,
    uint8_t* out_nulls) noexcept;

// L8b/L23: 1-GPR POD descriptor for 64-byte Software Write Combining (SWC)
// two-pass radix scatter over caller-supplied staging buffers (zero JIT
// allocas). Shared by `ScatterRowIndicesTierC0` and `JitSwcScatterStage`.
// Bucket index is `(hashes[i] >> bit_offset) & ((1U << fanout_bits) - 1U)`
// (`fanout_bits` in [1, 6], `bit_offset <= 64 - fanout_bits`). When
// `bloom_words != nullptr`, applies the 64-bit word-blocked Bloom test
// `(bloom_words[(h >> 32) & bloom_mask] & WordMask(h)) == WordMask(h)`
// (matching `OocHashJoinContext::grace_bloom` / `BlockedBloomRuntimeFilter`),
// skipping rejected rows and writing the rejection count to `*out_rejected`
// when non-null.
struct SwcScatterDesc {
  static constexpr uint32_t kMinFanoutBits = 1U;
  static constexpr uint32_t kMaxFanoutBits = 6U;
  static constexpr uint32_t kMaxFanout = 1U << kMaxFanoutBits;
  static constexpr uint32_t kLineSlots = 16U;  // 16 * sizeof(uint32_t) == 64B

  const uint64_t* hashes{nullptr};
  const uint32_t* phys_rows{nullptr};    // Nullable -> identity index `i`.
  const uint64_t* bloom_words{nullptr};  // Nullable -> no Bloom filter.
  uint64_t bloom_mask{0};                // Power-of-two word count minus 1.
  uint32_t* counts{nullptr};             // Length `fanout + 1`.
  uint32_t* cursors{nullptr};            // Length `fanout`.
  uint32_t* scattered_out{nullptr};      // Length `count`.
  uint32_t* swc_lines{nullptr};          // 64B-aligned, length `fanout * 16`.
  uint32_t* swc_counts{nullptr};         // Length `fanout`.
  uint32_t* out_rejected{nullptr};       // Nullable; receives Bloom rejections.
  uint32_t count{0};
  uint32_t fanout_bits{0};
  uint32_t bit_offset{0};
};
static_assert(std::is_standard_layout_v<SwcScatterDesc>);
static_assert(offsetof(SwcScatterDesc, hashes) == 0);
static_assert(offsetof(SwcScatterDesc, phys_rows) == 8);
static_assert(offsetof(SwcScatterDesc, bloom_words) == 16);
static_assert(offsetof(SwcScatterDesc, bloom_mask) == 24);
static_assert(offsetof(SwcScatterDesc, counts) == 32);
static_assert(offsetof(SwcScatterDesc, cursors) == 40);
static_assert(offsetof(SwcScatterDesc, scattered_out) == 48);
static_assert(offsetof(SwcScatterDesc, swc_lines) == 56);
static_assert(offsetof(SwcScatterDesc, swc_counts) == 64);
static_assert(offsetof(SwcScatterDesc, out_rejected) == 72);
static_assert(offsetof(SwcScatterDesc, count) == 80);
static_assert(offsetof(SwcScatterDesc, fanout_bits) == 84);
static_assert(offsetof(SwcScatterDesc, bit_offset) == 88);
static_assert(sizeof(SwcScatterDesc) == 96);

// LLVM-free Tier C0 reference for `JitSwcScatterStage::Scatter`. Returns kept
// row count written into `desc.scattered_out`, or 0 on empty/all-rejected/
// invalid descriptor.
[[nodiscard]] size_t ScatterRowIndicesTierC0(
    const SwcScatterDesc& desc) noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_TIER_C0_HPP
