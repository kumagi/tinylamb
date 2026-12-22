/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_JIT_HPP
#define TINYLAMB_EXPRESSION_JIT_HPP

#include <cstddef>
#include <cstdint>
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
#include "expression/state_ir.hpp"

namespace tinylamb {

class ColumnVector;
class LambStageArena;
class ExactF64Sum;
struct StageInputGuards;
struct StageProgram;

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
  bool operator==(const JitPackedLayout&) const = default;
};

// Flat and packed stages share a physical input budget. Both the cache
// layout count and the input ordinal mapping occupy one byte each.
inline constexpr size_t kMaxJitCols = 32;
static_assert(kMaxJitCols <= UINT8_MAX);

struct JitPackedInput {
  std::span<const uint8_t> codes;
  uint32_t first_row{};
  const uint8_t* nulls{};
  int64_t base{};
  std::span<const uint8_t> dictionary{};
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
      const StageProgram* stage = nullptr);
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
      const StageInputGuards* guards = nullptr);
  static std::optional<JitInt64Kernels> CompileStage(
      std::span<const LambScalar* const> programs,
      const LambScalar* filter = nullptr, LambScalar::Columns columns = {},
      LambScalar::DecimalInputs decimal_inputs = {},
      const StageProgram* stage = nullptr,
      const StageInputGuards* guards = nullptr);
  // Non-compiling, non-blocking cache-hit lookups (R4b). Return a pinned
  // handle and refresh LRU only if a matching kernel is already resident;
  // never start or wait on LLVM compilation.
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupSelection(
      const LambScalar& filter,
      std::span<const LambScalar::DecimalInput> decimal_inputs = {},
      const StageProgram* stage = nullptr);
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupPackedSelection(
      const LambScalar& predicate, std::span<const JitPackedLayout> layouts,
      std::span<const uint8_t> input_columns);
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupStage(
      const LambScalar& program, const LambScalar* filter = nullptr,
      LambScalar::DecimalInputs decimal_inputs = {},
      const StageProgram* stage = nullptr);
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupStage(
      std::span<const LambScalar* const> programs,
      const LambScalar* filter = nullptr, LambScalar::Columns columns = {},
      LambScalar::DecimalInputs decimal_inputs = {},
      const StageProgram* stage = nullptr);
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
  [[nodiscard]] uint64_t RunSelection(
      const LambScalar::Input* inputs, const int64_t* literals,
      const uint32_t* selection, uint64_t count, uint32_t* logical_rows,
      LambStageArena* arena = nullptr) const noexcept;
  // Codes start at row zero of the packed region, even for a slice.
  // The optional byte null map and returned ordinals are slice-relative.
  // Dictionary mode ignores base and takes unaligned INT64 entries
  // in big-endian order for MSB-first codes and native order otherwise.
  [[nodiscard]] uint64_t RunPackedSelection(
      std::span<const JitPackedInput> columns, uint64_t count,
      const int64_t* literals, uint32_t* logical) const noexcept;
  [[nodiscard]] uint64_t RunStage(
      const LambScalar::Input* inputs, const int64_t* literals,
      const uint32_t* selection, uint64_t count, int64_t* output,
      uint64_t* output_nulls, const LambScalar::Input* filter_inputs = nullptr,
      const int64_t* filter_literals = nullptr,
      uint32_t* logical_rows = nullptr,
      LambStageArena* arena = nullptr) const noexcept;
  [[nodiscard]] uint64_t RunStage(
      std::span<const LambScalar::Output> outputs, const uint32_t* selection,
      uint64_t count, const LambScalar::Input* filter_inputs = nullptr,
      const int64_t* filter_literals = nullptr,
      uint32_t* logical_rows = nullptr,
      LambStageArena* arena = nullptr) const noexcept;

  // Compiles and executes a fused ungrouped (ng == 0) `filter -> expr ->
  // SUM(DOUBLE)` kernel using explicit <W x T> SIMD, L10 Word64MaskSkip,
  // Tier A, and K5b 3-limb ExactF64Sum register windows (flushed once per
  // <= 1024-row tile via ExactF64Sum::TryAddWindow3). Returns the matched row
  // count, or UINT64_MAX on SQL error or Wide OOM while leaving `*dst` intact.
  [[nodiscard]] static std::optional<JitInt64Kernels> CompileFusedSumDouble(
      const LambScalar& expr, const LambScalar* filter = nullptr,
      const StageProgram* stage = nullptr);
  // Non-compiling, non-blocking cache-hit lookup for CompileFusedSumDouble
  // (R4b). Refreshes LRU on hit; never starts or waits on LLVM compilation.
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupFusedSumDouble(
      const LambScalar& expr, const LambScalar* filter = nullptr,
      const StageProgram* stage = nullptr);
  [[nodiscard]] uint64_t RunFusedSumDouble(
      const LambScalar::Input* inputs, const int64_t* literals, uint64_t count,
      ExactF64Sum* dst, const LambScalar::Input* filter_inputs = nullptr,
      const int64_t* filter_literals = nullptr,
      int32_t window_base = 31) const noexcept;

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
      const StageInputGuards* guards = nullptr);
  [[nodiscard]] static std::optional<JitInt64Kernels> LookupReduceStage(
      std::span<const StageAggBinding> aggs,
      std::span<const LambScalar* const> exprs = {},
      const LambScalar* filter = nullptr, const StageProgram* stage = nullptr);
  // Returns matched row count (`== args.count` when `filter == nullptr`), or
  // `UINT64_MAX` on SQL error, `NaN` in `MIN`/`MAX(DOUBLE)`, count overflow,
  // `miss_buf` exhaustion, or `ExactF64Sum` Wide OOM while leaving `state_buf`
  // and all `*exact_sums[i]` intact on SQL error / count overflow / miss-buf
  // exhaustion (for `count > 1024`, accumulates into a local buffer and merges
  // only on full success).
  [[nodiscard]] uint64_t RunReduceStage(
      const ReduceStageArgs& args) const noexcept;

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

// Tier C0 AOT C++ batch probe for single-column inline INT64 open-addressed
// linear-probing join hash tables (`heads[0..mask]`, `keys[0..mask]`, empty
// sentinel `SIZE_MAX`, `mask + 1` a power of two). Uses an 8-slot prefetch
// ring when `mask >= 4095` (64 KiB, above L1) and runs identically with or
// without LLVM JIT (zero JIT compilation). Inputs may alias each other;
// `out[0..count)` must be disjoint from all inputs. Output for NULL rows is
// ignored by the consumer, which applies its own NULL policy.
void ProbeInlineInt64Batch(const size_t* heads, size_t mask,
                           const int64_t* keys, const int64_t* column,
                           const uint32_t* selection, size_t base, size_t begin,
                           size_t count, size_t* out) noexcept;

// Whole-Stage LLVM ORC JIT kernel that fuses all `specs.size()` grouped
// aggregate updates into a single pass over `gids[0..count)` over packed
// `AggStateLayout` per-group records in `state_buf` (8-byte aligned, stride
// `Layout().record_bytes`).
class JitGroupAggKernel {
 public:
  struct Impl;
  JitGroupAggKernel(const JitGroupAggKernel&) = default;
  JitGroupAggKernel& operator=(const JitGroupAggKernel&) = default;
  JitGroupAggKernel(JitGroupAggKernel&&) noexcept;
  JitGroupAggKernel& operator=(JitGroupAggKernel&&) noexcept;
  ~JitGroupAggKernel();

  [[nodiscard]] static std::optional<JitGroupAggKernel> Compile(
      std::span<const JitGroupAggSpec> specs);
  // Non-compiling, non-blocking cache-hit lookup (R4b). Refreshes LRU on hit;
  // never starts or waits on LLVM compilation.
  [[nodiscard]] static std::optional<JitGroupAggKernel> Lookup(
      std::span<const JitGroupAggSpec> specs);

  // Processes rows `[0, count)`. When `gids == nullptr`, all rows belong to
  // group 0 (single-group / ng == 0): `gids` is never dereferenced, and when
  // `multiplicities == nullptr` accumulators are promoted to SSA registers
  // with tile-level K5a INT64 accumulation and K = 2 interleaving (L9/L6).
  // Returns the number of rows cleanly applied;
  // `< count` means row `ret` requires scalar fallback (e.g. count overflow
  // or exact floating-point promotion) and was NOT applied. Integer SUM
  // accumulates in Int128 and only checks the INT64 range at finalization.
  // SIZE_MAX indicates allocation failure during commit. Abort the query.
  // multiplicities gives a positive run length at each run head relative
  // to gids (null means all ones). No run may straddle count. A rejected
  // run leaves every field untouched. With kRepresentatives, one input
  // position carries the entire weight. Return offsets always index input
  // positions, independently of how many logical rows they represent.
  enum class Encoding : uint8_t { kExpanded, kRepresentatives };
  // `state_bytes` (when > 0) gives the live `state_buf` footprint; software
  // prefetching is emitted only when `state_bytes` exceeds the default L2
  // per-core budget (256 KiB).
  [[nodiscard]] size_t Execute(const uint32_t* gids, size_t count,
                               const int64_t* const* col_vals,
                               const uint64_t* const* col_nulls,
                               uint8_t* state_buf,
                               const uint32_t* mapping = nullptr,
                               size_t offset = 0,
                               const uint32_t* multiplicities = nullptr,
                               Encoding encoding = Encoding::kExpanded,
                               size_t state_bytes = 0) const noexcept;

  [[nodiscard]] const AggStateLayout& Layout() const noexcept;
  [[nodiscard]] size_t RecordBytes() const noexcept;
  [[nodiscard]] size_t AggCount() const noexcept;
  [[nodiscard]] double CompileMilliseconds() const noexcept;
  // True when this handle was satisfied from the JIT cache (including via
  // `Lookup` or waiting on another thread's in-flight singleflight compile);
  // false only for the caller that actually compiled the underlying module.
  [[nodiscard]] bool WasCacheHit() const noexcept { return cache_hit_; }
  // Compiles stage variant `variant` (0=hot, 1=warm, 2=gen) eagerly for
  // compile-only IR-dump and tier-counter tests. Returns false when LLVM is
  // disabled or compilation fails/is skipped.
  [[nodiscard]] bool WarmStageVariantForTest(
      uint8_t variant = 0) const noexcept;

 private:
  explicit JitGroupAggKernel(std::shared_ptr<Impl> impl,
                             bool cache_hit = false);
  std::shared_ptr<Impl> impl_;
  bool cache_hit_{false};
};

}  // namespace tinylamb
#endif
