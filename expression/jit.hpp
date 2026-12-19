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
#include "expression/expression.hpp"
#include "expression/state_ir.hpp"

namespace tinylamb {

class BytecodeProgram;
class ColumnVector;
class DataChunk;
class Schema;

// Physical column encoding consumed directly in-register by
// `JitBranchlessProgram` without flat int64 materialization.
enum class JitColumnEncoding : uint8_t {
  kFlat = 0,
  kConstant = 1,
  kForBitPack = 2,
  kDictInt64 = 3,
};

// Compile-time column specialization descriptor for `JitBranchlessProgram`.
struct JitColumnEncodingSpec {
  JitColumnEncoding encoding{JitColumnEncoding::kFlat};
  uint8_t bit_width{64};
  bool has_nulls{true};

  [[nodiscard]] bool operator==(const JitColumnEncodingSpec&) const noexcept =
      default;
};

// Contiguous or compressed column view (`nulls` are 0/1 bytes when
// `has_nulls` is true).
struct JitColumnInput {
  const int64_t* values{nullptr};
  const uint8_t* nulls{nullptr};
  bool has_nulls{false};
  bool has_bounds{false};
  int64_t min_value{0};
  int64_t max_value{0};
  JitColumnEncoding encoding{JitColumnEncoding::kFlat};
  uint8_t bit_width{64};
  int64_t base_value{0};
  const uint8_t* packed_codes{nullptr};
  const int64_t* dict_values{nullptr};
  uint64_t dict_size{0};
};

// Unpacks bit-packed null bitmap into unit-stride 0/1 bytes for vector loads.
void UnpackNullBitmapToBytes(std::span<const uint64_t> bitmap, size_t count,
                             uint8_t* out_bytes) noexcept;

// Evaluates a compiled `JitBranchlessProgram` directly over a flat `DataChunk`,
// writing a typed `ColumnVector` (`kInt64`, `kDate`, or `kDouble`). Returns
// `false` if the chunk layout/types do not match or an arithmetic error occurs
// (caller should fall back to bytecode/AST for exact error reporting).
class JitBranchlessProgram;
[[nodiscard]] bool TryEvaluateChunkWithJit(const JitBranchlessProgram& jit,
                                           const DataChunk& input,
                                           ColumnVector* out);

[[nodiscard]] size_t JitDefaultThresholdRows() noexcept;
[[nodiscard]] size_t JitEarlyPromotionRows() noexcept;

class JitInt64Kernels {
 public:
  JitInt64Kernels(const JitInt64Kernels&) = delete;
  JitInt64Kernels& operator=(const JitInt64Kernels&) = delete;
  struct Impl;
  using SelectFn = uint64_t (*)(const int64_t*, const uint64_t*, uint32_t*,
                                uint64_t, int64_t, const uint32_t*);
  using FilterFn = void (*)(const int64_t*, uint8_t*, uint64_t, int64_t);
  using ProjectionFn = void (*)(const int64_t*, int64_t*, uint64_t, int64_t,
                                int64_t);
  // Overflow-checked variant: the trailing out-params report whether any
  // lane wrapped, so callers can throw exactly like the AST evaluator
  // instead of silently returning wrapped values.
  using ProjectionCheckedFn = void (*)(const int64_t*, int64_t*, uint64_t,
                                       int64_t, int64_t, uint8_t*, uint8_t*,
                                       const uint32_t*, const uint64_t*,
                                       uint8_t*);

  [[nodiscard]] static bool Available() noexcept;
  // Compact physical row IDs into a disjoint caller-owned buffer.
  // An optional incoming selection defines logical order and multiplicity. The
  // literal and column addresses are runtime inputs, never embedded in the ORC
  // module.
  static std::optional<JitInt64Kernels> CompileSelection(BinaryOperation op,
                                                         bool nullable);
  static std::optional<JitInt64Kernels> CompileSelectionProjection(
      BinaryOperation op);
  // Inputs may alias. Callers validate physical indices and provide three
  // disjoint buffers for count <= UINT32_MAX rows. logical_rows holds input
  // ordinals before applying selection. On UINT64_MAX (overflow) discard
  // scratch results and replay the untouched input.
  [[nodiscard]] uint64_t SelectProjectChecked(
      const int64_t* predicate, const uint64_t* predicate_nulls,
      const int64_t* values, const uint64_t* value_nulls,
      const uint32_t* selection, uint64_t count, int64_t literal,
      int64_t factor, int64_t offset, int64_t* output, uint8_t* output_nulls,
      uint32_t* logical_rows) const noexcept;
  [[nodiscard]] std::optional<size_t> Select(
      std::span<const int64_t> input, std::span<const uint64_t> nulls,
      int64_t literal, std::span<uint32_t> indices,
      std::optional<std::span<const uint32_t>> rows = std::nullopt) const;
  static std::optional<JitInt64Kernels> CompileFilter(BinaryOperation op);
  static std::optional<JitInt64Kernels> CompileProjection();
  static std::optional<JitInt64Kernels> CompileProjectionChecked();

  JitInt64Kernels(JitInt64Kernels&&) noexcept;
  JitInt64Kernels& operator=(JitInt64Kernels&&) noexcept;
  ~JitInt64Kernels();

  // The handle pins the ORC module across cache eviction.
  void Filter(const int64_t* input, uint8_t* output, size_t count,
              int64_t constant) const;
  void Project(const int64_t* input, int64_t* output, size_t count,
               int64_t multiplier, int64_t addend) const;
  // rows maps each of count logical lanes to a valid physical input row.
  // When present, the physical input bitmap and logical output validity
  // bytes must be supplied together. All output buffers are disjoint.
  void ProjectChecked(const int64_t* input, int64_t* output, size_t count,
                      int64_t multiplier, int64_t addend,
                      bool* multiply_overflowed, bool* add_overflowed,
                      const uint32_t* rows = nullptr,
                      const uint64_t* input_nulls = nullptr,
                      uint8_t* output_nulls = nullptr) const;
  [[nodiscard]] double CompileMilliseconds() const;

 private:
  explicit JitInt64Kernels(std::shared_ptr<Impl> impl);
  std::shared_ptr<Impl> impl_;
};

// Proof-backed general branchless INT64 bytecode JIT compiler.
//
// Lowers arbitrary forward-jumping signed-INT64 `BytecodeProgram` DAGs
// (including short-circuit `AND`/`OR`, `Searched CASE WHEN`, `COALESCE`,
// `IN (...)`, `IS [NOT] NULL/TRUE/FALSE`, `IS [NOT] DISTINCT FROM`,
// `ABS`, unary `-`/`~`/`NOT`, `+`, `-`, `*`, `%`, and all 6 comparisons)
// into a SINGLE straight-line loop-body basic block using predicated SSA
// `select` merges and trap-sanitized speculative arithmetic.
//
// Lean proofs: lean/TinylambOpt/BranchlessJitCodegen.lean
//   - `jit_3vl_lane_sound`
//   - `branchlessAbsBV_exact`
//   - `safeDivisorBV_never_traps_and_exact`
//   - `jitCheckedAdd_null_garbage_immune`
//   - `if_conversion_sound_and_complete`
//   - `zonemap_interval_mul_4corners_sound`
//   - `zonemap_interval_add_sub_abs_neg_sound`
class JitBranchlessProgram {
 public:
  struct Impl;
  JitBranchlessProgram(const JitBranchlessProgram&) = delete;
  JitBranchlessProgram& operator=(const JitBranchlessProgram&) = delete;
  JitBranchlessProgram(JitBranchlessProgram&&) noexcept;
  JitBranchlessProgram& operator=(JitBranchlessProgram&&) noexcept;
  ~JitBranchlessProgram();

  [[nodiscard]] static std::optional<JitBranchlessProgram> Compile(
      const BytecodeProgram& program, const Schema& schema);
  // Compiles a kernel that may also lower dictionary-encoded VARCHAR predicates
  // (`col op const_str`, including `LIKE`/`NOT LIKE`) into `kDictInt64` LUTs.
  // Execute via `TryEvaluateChunkWithJit`.
  [[nodiscard]] static std::optional<JitBranchlessProgram> CompileForChunk(
      const BytecodeProgram& program, const Schema& schema);
  // Compiles a specialized kernel whose referenced columns are consumed
  // directly in-register according to `column_encodings` (empty => all `kFlat`;
  // otherwise indexed by schema column index, i.e., size ==
  // `schema.ColumnCount()`).
  [[nodiscard]] static std::optional<JitBranchlessProgram> Compile(
      const BytecodeProgram& program, const Schema& schema,
      std::span<const JitColumnEncodingSpec> column_encodings);

  [[nodiscard]] static std::optional<JitBranchlessProgram> TryCompile(
      const Expression& expr, const Schema& schema);
  [[nodiscard]] static std::optional<JitBranchlessProgram> TryCompile(
      const Expression& expr, const Schema& schema,
      std::span<const JitColumnEncodingSpec> column_encodings);

  // Ordered, deduplicated schema column indices read by this program.
  // Callers pass `columns` of exact length `ReferencedColumns().size()` in
  // this order to `ProveOverflowFree` / `Evaluate` / `Filter`.
  [[nodiscard]] const std::vector<uint16_t>& ReferencedColumns() const noexcept;
  // Compile-time column encoding specs in `ReferencedColumns()` order.
  [[nodiscard]] const std::vector<JitColumnEncodingSpec>& ColumnEncodings()
      const noexcept;

  // Batch-level O(1) interval range check (ZoneMap -> pure `nsw` SIMD upgrade).
  [[nodiscard]] bool ProveOverflowFree(
      std::span<const JitColumnInput> columns) const;

  // Evaluates `count` rows branchlessly. Returns `true` iff no reachable
  // subexpression raised an arithmetic/domain error on any row; when `false`,
  // at least one row genuinely raises an error under sequential short-circuit
  // evaluation and the caller should re-run the cold per-row path to report
  // the exact first-row `Status`.
  [[nodiscard]] bool Evaluate(std::span<const JitColumnInput> columns,
                              size_t count, int64_t* out_values,
                              uint8_t* out_nulls, bool* out_has_any_null,
                              bool* out_used_unchecked = nullptr) const;

  // Predicate-specialized path (`WHERE` / `Selection`): writes `0/1` keep
  // bytes (`!is_null && bits != 0`) directly without materializing `i64`
  // output payloads or null bytes. Returns `false` iff at least one row
  // raised a non-short-circuited error.
  [[nodiscard]] bool Filter(std::span<const JitColumnInput> columns,
                            size_t count, uint8_t* out_keep,
                            bool* out_used_unchecked = nullptr) const;

  struct FastComposeStats {
    size_t stencil_hits{0};
    size_t stencil_misses{0};
  };

  [[nodiscard]] static bool IsFastComposeEnabled() noexcept;
  [[nodiscard]] static FastComposeStats GetFastComposeStats() noexcept;
  static void ResetFastComposeStats() noexcept;

  [[nodiscard]] double CompileMilliseconds() const noexcept;
  [[nodiscard]] size_t CompiledVariantCountForTest() const noexcept;
  [[nodiscard]] ValueType ResultType() const noexcept;
  [[nodiscard]] bool HasDictVarcharPreds() const noexcept;

  friend bool TryEvaluateChunkWithJit(const JitBranchlessProgram& jit,
                                      const DataChunk& input,
                                      ColumnVector* out);

 private:
  JitBranchlessProgram(std::shared_ptr<Impl> impl,
                       std::vector<uint16_t> referenced_columns,
                       std::vector<int64_t> bound_consts = {});
  std::shared_ptr<Impl> impl_;
  std::vector<uint16_t> referenced_columns_;
  std::vector<int64_t> bound_consts_;
};

// Compile-time specification of one scalar aggregate inside `JitStageProgram`.
struct JitStageAggSpec {
  JitStageAggKind kind{JitStageAggKind::kCountStar};
  // Required when `kind != JitStageAggKind::kCountStar`; ignored for
  // `kCountStar`.
  const BytecodeProgram* expr{nullptr};
};

// Per-aggregate accumulator state passed across chunks and merged across
// parallel workers for `JitStageProgram` scalar aggregate stages.
struct JitStageAggState {
  int64_t value{0};       // count, sum, min, or max
  uint64_t count{0};      // non-null count (0 => NULL result for SUM/MIN/MAX)
  uint8_t overflow{0};    // set on checked count or SUM overflow
  int64_t min_prefix{0};  // min running SUM prefix seen on this worker
  int64_t max_prefix{0};  // max running SUM prefix seen on this worker
};

// Stage-wide fused LLVM ORC JIT module (Mode 1: FilterProject, Mode 2:
// FilterAggregate) over `JitColumnInput` encodings.
class JitStageProgram {
 public:
  struct Impl;
  JitStageProgram(const JitStageProgram&) = default;
  JitStageProgram& operator=(const JitStageProgram&) = default;
  JitStageProgram(JitStageProgram&&) noexcept;
  JitStageProgram& operator=(JitStageProgram&&) noexcept;
  ~JitStageProgram();

  // Compiles Mode 1: optional `predicate` (nullable) + 1..N INT64 `outputs`.
  [[nodiscard]] static std::optional<JitStageProgram> CompileFilterProject(
      const BytecodeProgram* predicate,
      std::span<const BytecodeProgram> outputs, const Schema& schema,
      std::span<const JitColumnEncodingSpec> column_encodings = {});

  // Convenience wrapper compiling `Expression`s via `BytecodeCompiler`.
  [[nodiscard]] static std::optional<JitStageProgram> TryCompileFilterProject(
      const Expression& predicate, std::span<const Expression> outputs,
      const Schema& schema,
      std::span<const JitColumnEncodingSpec> column_encodings = {});

  // Compiles Mode 2: optional `predicate` (nullable) + 1..N scalar aggregates.
  [[nodiscard]] static std::optional<JitStageProgram> CompileFilterAggregate(
      const BytecodeProgram* predicate,
      std::span<const JitStageAggSpec> aggregates, const Schema& schema,
      std::span<const JitColumnEncodingSpec> column_encodings = {});

  // Merges `src` into `dst` for parallel worker finalization. Returns `false`
  // on a failed merge. Count and SUM overflow leave the value and count
  // unchanged and set `dst->overflow = 1`.
  [[nodiscard]] static bool MergeAggState(JitStageAggKind kind,
                                          JitStageAggState* dst,
                                          const JitStageAggState& src) noexcept;

  // Ordered, deduplicated schema column indices read across the whole stage.
  [[nodiscard]] const std::vector<uint16_t>& ReferencedColumns() const noexcept;
  // Compile-time column encoding specs in `ReferencedColumns()` order.
  [[nodiscard]] const std::vector<JitColumnEncodingSpec>& ColumnEncodings()
      const noexcept;
  [[nodiscard]] size_t OutputCount() const noexcept;
  [[nodiscard]] ValueType OutputType(size_t index) const noexcept;
  [[nodiscard]] bool HasPredicate() const noexcept;
  [[nodiscard]] double CompileMilliseconds() const noexcept;

  // Runs Mode 1 (Filter + Multi-Expression Project) over `count` rows.
  [[nodiscard]] bool ExecuteFilterProject(
      std::span<const JitColumnInput> columns, size_t count,
      std::span<int64_t* const> out_values, std::span<uint8_t* const> out_nulls,
      size_t* out_count, std::span<uint8_t> out_any_nulls = {},
      uint32_t* out_selected_indices = nullptr) const;

  // Runs Mode 2 (Filter + Scalar Aggregate), updating `states` in place.
  [[nodiscard]] bool ExecuteFilterAggregate(
      std::span<const JitColumnInput> columns, size_t count,
      std::span<JitStageAggState> states,
      uint64_t* out_selected_rows = nullptr) const;

 private:
  JitStageProgram(std::shared_ptr<Impl> impl,
                  std::vector<uint16_t> referenced_columns);
  std::shared_ptr<Impl> impl_;
  std::vector<uint16_t> referenced_columns_;
};

// 16-byte per-(group, agg) accumulator slot matching
// `OocGroupAggSink::CompactState::CompactAggSlot`.
struct JitGroupAggSlot {
  int64_t count{0};
  // SUM(double) and AVG hold a borrowed ExactF64Sum pointer, initialized
  // by the group owner. Other aggregates store their scalar bits here.
  int64_t value{0};
};
static_assert(sizeof(JitGroupAggSlot) == 16);

class JitProbe {
 public:
  JitProbe() = default;
  explicit JitProbe(LowProbe probe);
  [[nodiscard]] explicit operator bool() const noexcept {
    return fn_ != nullptr;
  }
  // Bucket lookups return SIZE_MAX after a full cycle without a match or
  // vacancy.
  [[nodiscard]] size_t Bucket(const void* heads, size_t mask, uint64_t hash,
                              const int64_t* keys, const int64_t* needle,
                              const uint64_t* hashes = nullptr,
                              const uint16_t* nulls = nullptr,
                              uint16_t null_mask = 0) const noexcept;

  [[nodiscard]] size_t PackedBucket(const uint32_t* heads, size_t mask,
                                    uint64_t hash, const int64_t* keys,
                                    const LowProbe::PackedKey& needle,
                                    const uint64_t* hashes,
                                    const uint16_t* nulls,
                                    uint16_t null_mask) const noexcept;

  // A nonzero limit is the exclusive end of a worker's partition.
  // Overflow leaves the table unchanged for the serial wraparound pass.
  [[nodiscard]] LowProbe::InsertResult Link(size_t* heads, size_t mask,
                                            int64_t* keys,
                                            LowProbe::Entry* entries,
                                            size_t entry, size_t row,
                                            uint64_t hash, int64_t key,
                                            size_t limit = 0) const noexcept;
  size_t ByteBucket(const size_t* heads, size_t mask, uint64_t hash,
                    const LowProbe::Slice* slices, const char* arena,
                    std::string_view key) const noexcept;
  // Output for NULL rows is ignored by the consumer, which applies its
  // own NULL policy. The input integers are the physical column storage.
  bool FindBatch(const size_t* heads, size_t mask, const int64_t* keys,
                 const int64_t* column, const uint32_t* selection, size_t base,
                 size_t begin, size_t count, size_t* out) const noexcept;

 private:
  using LinkFn = uint64_t (*)(size_t*, uint64_t, int64_t*, LowProbe::Entry*,
                              uint64_t, uint64_t, uint64_t, const int64_t*,
                              uint64_t);
  using BatchFn = void (*)(const size_t*, uint64_t, const int64_t*,
                           const int64_t*, const uint32_t*, uint64_t, uint64_t,
                           uint64_t, size_t*);
  struct Module;
  using Fn = uint64_t (*)(const void*, uint64_t, uint64_t, const void*,
                          const void*, const void*, const void*, uint64_t,
                          uint64_t);
  std::shared_ptr<const Module> module_;
  Fn fn_{};
};

// Whole-Stage LLVM ORC JIT kernel that fuses all `specs.size()` grouped
// aggregate updates into a single pass over `gids[0..count)` so each group's
// `JitGroupAggSlot` cache line is touched once per row.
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

  // Processes rows `[0, count)`. Returns the number of rows cleanly applied;
  // `< count` means row `ret` encountered int64/double overflow or non-finite
  // double and was NOT applied (caller resumes scalar fallback at `ret`).
  // SIZE_MAX indicates allocation failure during commit. Abort the query.
  // multiplicities gives a positive run length at each run head relative
  // to gids (null means all ones). No run may straddle count. A rejected
  // run leaves every slot untouched. With kRepresentatives, one input
  // position carries the entire weight. Return offsets always index input
  // positions, independently of how many logical rows they represent.
  enum class Encoding : uint8_t { kExpanded, kRepresentatives };
  [[nodiscard]] size_t Execute(
      const uint32_t* gids, size_t count, const int64_t* const* col_vals,
      const uint64_t* const* col_nulls, JitGroupAggSlot* slots, uint8_t* metas,
      const uint32_t* mapping = nullptr, size_t offset = 0,
      const uint32_t* multiplicities = nullptr,
      Encoding encoding = Encoding::kExpanded) const noexcept;

  [[nodiscard]] size_t AggCount() const noexcept;
  [[nodiscard]] double CompileMilliseconds() const noexcept;

 private:
  explicit JitGroupAggKernel(std::shared_ptr<Impl> impl);
  std::shared_ptr<Impl> impl_;
};

}  // namespace tinylamb
#endif
