/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_STAGE_OPT_HPP
#define TINYLAMB_EXPRESSION_STAGE_OPT_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <vector>

#include "common/platform/int128_conversion.hpp"
#include "common/status_or.hpp"
#include "expression/lamb_facts.hpp"
#include "expression/lamb_scalar.hpp"
#include "expression/op_traits.hpp"
#include "expression/stage_program.hpp"
#include "expression/zone_map.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/tlcs_file.hpp"
#include "type/collation.hpp"

namespace tinylamb {

// Configuration for scalar stage analysis and optimization passes
// (E1, E2a-b, E3, E4, E6). Compiled without LLVM so scalar execution and
// HighProgram planning share the exact same canonical IR and facts.
struct StageOptOptions {
  ErrorRegime regime{ErrorRegime::kStrict};
  uint32_t domain_id{0};
  Collation collation{Collation::kNone};
  // True for filter roots whose consumer only observes `!null && bits != 0`.
  bool root_true_only{false};
  // Optional map from `kInput` slot ordinal (`inst.lhs`) to physical column
  // ordinal, allowing E4 `InRange` to recognize `a >= lo && a <= hi` when a
  // single-root `Match` emitted separate input slots for the same column.
  std::span<const size_t> input_columns{};
};

// Optional static/runtime guards indexed by `kInput` slot ordinal (`inst.lhs`).
// Epistemic wrappers (`Proven`, `Guard`) statically prevent `Estimate` stats
// from entering soundness proofs.
struct StageInputGuards {
  std::span<const Guard<const ZoneMap*>> zone_maps{};
  std::span<const Proven<bool>> not_null{};
  std::span<const Proven<bool>> bool_canonical{};
  // Optional bound `LambLiteralFrame::words` (indexed by `kFrameSlot` slot)
  // used by C14 parameterized WP guards and `AnalyzeLambScalar`.
  std::span<const int64_t> frame_literals{};
};

// C13 finite ShapeClass tags for divisor magic words and slice byte lengths
// (never encodes exact values or [min, max]).
enum class DivClass : uint8_t {
  kZero = 0,
  kReplay = 1,
  kPosOne = 2,
  kNegOne = 3,
  kPow2Pos = 4,
  kPow2Neg = 5,
  kI32Magic = 6,
  kI64Magic = 7,
};

[[nodiscard]] constexpr DivClass ClassifyDivMagic(
    uint64_t shift_and_flags) noexcept {
  const uint64_t err = (shift_and_flags & LambScalar::kDivMagicErrMask) >>
                       LambScalar::kDivMagicErrShift;
  if (err != 0) {
    return err == static_cast<uint64_t>(LambScalar::kDerivedErrSql)
               ? DivClass::kZero
               : DivClass::kReplay;
  }
  if ((shift_and_flags & LambScalar::kDivMagicPosOne) != 0)
    return DivClass::kPosOne;
  if ((shift_and_flags & LambScalar::kDivMagicNegOne) != 0)
    return DivClass::kNegOne;
  if ((shift_and_flags & LambScalar::kDivMagicPow2) != 0)
    return DivClass::kPow2Pos;
  if ((shift_and_flags & LambScalar::kDivMagicNegPow2) != 0)
    return DivClass::kPow2Neg;
  if ((shift_and_flags & LambScalar::kDivMagicHasI32) != 0)
    return DivClass::kI32Magic;
  return DivClass::kI64Magic;
}

enum class SliceLenClass : uint8_t {
  kEmpty = 0,
  kTiny1To4 = 1,
  kInline5To12 = 2,
  kShort13To16 = 3,
  kLong = 4,
};

[[nodiscard]] constexpr SliceLenClass ClassifySliceLen(
    uint64_t byte_len) noexcept {
  if (byte_len == 0) return SliceLenClass::kEmpty;
  if (byte_len <= 4) return SliceLenClass::kTiny1To4;
  if (byte_len <= 12) return SliceLenClass::kInline5To12;
  if (byte_len <= 16) return SliceLenClass::kShort13To16;
  return SliceLenClass::kLong;
}

// C13 finite ShapeClass tags for LIKE patterns, IN physical views, and decimal
// scale buckets (never encodes exact literal values, bounding cache growth).
enum class LikeShape : uint8_t {
  kExact = 0,
  kPrefix = 1,
  kSuffix = 2,
  kContains = 3,
  kAffix = 4,
  kGeneral = 5,
  kInvalid = 6,
};

[[nodiscard]] constexpr LikeShape ClassifyLikeDesc(
    uint64_t w0, uint64_t w1, uint64_t pattern_byte_len) noexcept {
  if ((w1 & 3ULL) != 0ULL) return LikeShape::kInvalid;
  if (w0 == UINT64_MAX) return LikeShape::kGeneral;
  const uint64_t kind = (w1 >> 2U) & 3ULL;
  if (kind == 0ULL) {
    return w0 == pattern_byte_len ? LikeShape::kExact : LikeShape::kPrefix;
  }
  if (kind == 1ULL) return LikeShape::kSuffix;
  if (kind == 2ULL) return LikeShape::kContains;
  return LikeShape::kAffix;
}

enum class InTier : uint8_t {
  kEmpty = 0,
  kInline1To8 = 1,
  kMask64 = 2,
  kBitset = 3,
  kSmallStr = 4,
  kHash = 5,
  kReplay = 6,
};

[[nodiscard]] constexpr InTier ClassifyInTier(uint64_t phys_view_kind,
                                              bool is_str,
                                              bool valid) noexcept {
  if (!valid) return InTier::kReplay;
  if (is_str) {
    return phys_view_kind == 5ULL ? InTier::kSmallStr : InTier::kReplay;
  }
  switch (phys_view_kind) {
    case 1ULL:
      return InTier::kInline1To8;
    case 2ULL:
      return InTier::kMask64;
    case 3ULL:
      return InTier::kBitset;
    case 4ULL:
      return InTier::kHash;
    default:
      return InTier::kReplay;
  }
}

enum class DecScaleClass : uint8_t {
  kZero = 0,
  kSmall1To2 = 1,
  kMid3To6 = 2,
  kHigh7To18 = 3,
  kWide = 4,
};

[[nodiscard]] constexpr DecScaleClass ClassifyDecScale(uint8_t scale) noexcept {
  if (scale == 0U) return DecScaleClass::kZero;
  if (scale <= 2U) return DecScaleClass::kSmall1To2;
  if (scale <= 6U) return DecScaleClass::kMid3To6;
  if (scale <= 18U) return DecScaleClass::kHigh7To18;
  return DecScaleClass::kWide;
}

// E7b proven-non-overflowing affine integer aggregate factor:
// SUM(scale_a * x + offset_c) -> scale_a * SUM(x) + offset_c * COUNT(x).
struct AffineAggFactor {
  uint32_t x_input_slot{};
  int64_t scale_a{1};
  int64_t offset_c{0};
  FactStrength proof_strength{FactStrength::kNone};
  bool operator==(const AffineAggFactor&) const = default;
};

// K9 aggregate kind passed to `TryExtractConditionalAggMask` so bare
// predicates are only accepted for `COUNTIF(p)` (never `COUNT(p)`, which also
// counts FALSE, or `SUM(p)`, whose empty-group result is NULL).
enum class ConditionalAggKind : uint8_t {
  kSum = 0,
  kCount = 1,
  kCountIf = 2,
};

// K9 unified conditional aggregate mask descriptor:
// zero_on_false == true  for ELSE 0 / COUNT / COUNTIF (all-false group -> 0)
// zero_on_false == false for FILTER / SUM ELSE NULL (all-false group -> NULL).
// empty_is_zero == true  for COUNT / COUNTIF (group_rows == 0 -> 0); false for
// SUM (group_rows == 0 -> NULL).
struct ConditionalAggMask {
  uint32_t pred_id{};
  uint32_t value_id{};
  bool has_value_expr{false};
  bool is_count_one{false};
  bool zero_on_false{false};
  bool empty_is_zero{false};
  bool operator==(const ConditionalAggMask&) const = default;
};

// Per-instruction G2/G4 facts (1:1 with `LambScalar::code`) computed without
// modifying `LambScalar::InstMeta` layout.
struct ScalarInstFacts {
  static constexpr uint8_t kNoPow2Shift = 0xFF;

  // E2a (`kProven`) / E2b (`kGuarded`) overflow/domain-error-free strength for
  // this instruction's own check (excluding errors carried by its operands).
  FactStrength unchecked{FactStrength::kNone};
  // E1: non-NULL INT64 payload is known to lie in {0, 1}.
  FactStrength bool_canonical{FactStrength::kNone};
  // E2a-b: DATE add/sub/cast is known to fit in [kDateMinDays, kDateMaxDays]
  // without i64 overflow; the `outside` error check may only be skipped when
  // this is non-`kNone`.
  FactStrength date_range_check_free{FactStrength::kNone};
  // E2a-b: trailing DATE clamping to [kDateMinDays, kDateMaxDays] is redundant.
  FactStrength date_clamp_redundant{FactStrength::kNone};
  // E3: three-point nullability and error summaries on active lanes, each
  // paired with its own provenance strength so `kGuarded` facts (e.g. ZoneMap)
  // can never be laundered into `kProven` across COALESCE/IFERROR/NULLIFERROR.
  NullState null_state{NullState::kMayNull};
  FactStrength null_strength{FactStrength::kNone};
  ErrorState error_state{ErrorState::kMayFatal};
  FactStrength error_strength{FactStrength::kNone};
  // Provenance strength of `int_range` / `double_range` (`Full()` is trivially
  // `kProven`; any tightening derived from a ZoneMap or guarded branch is
  // `kGuarded`).
  FactStrength range_strength{FactStrength::kProven};
  // E4: smallest signed bit-width (8, 16, 32, 64; 0 if always-NULL) for
  // INT64/DATE/TIME values.
  uint8_t narrow_signed_bits{64};
  // E4: positive power-of-two shift (1..62) for INT64 `*`, `/`, `%`, or
  // `kNoPow2Shift`. (General `kDivMagicI64` belongs to jit codegen.)
  uint8_t pow2_shift{kNoPow2Shift};
  // E4: for INT64 `*`, true when the power-of-two factor is the LHS operand
  // (codegen then shifts the RHS); `/` and `%` always take it from the RHS.
  // The factor may be a `kImm` or any operand whose guarded/proven range is a
  // singleton (e.g. a C14-guarded `kFrameSlot` literal).
  bool pow2_from_lhs{false};
  // E1: every live consumer observes only `!null && bits != 0`.
  bool true_only{false};
  // E3: this operator catches/converts a catchable SQL error (never fatal).
  bool error_suppressed{false};
  IntRange int_range{IntRange::Full()};
  DoubleRange double_range{DoubleRange::Full()};

  bool operator==(const ScalarInstFacts&) const = default;
};

struct StageOptStats {
  size_t commuted{};
  size_t true_only_marked{};
  size_t bool_canonical_marked{};
  size_t unchecked_proven{};
  size_t unchecked_guarded{};
  size_t date_clamps_redundant{};
  size_t errors_suppressed{};
  size_t in_range_detected{};
  size_t case_luts_detected{};
  size_t narrowed_ints{};
  size_t pow2_hints{};
  size_t gvn_eliminated{};
  size_t dce_eliminated{};
  // E16: duplicates merged into one definition across sibling mask arms.
  size_t masks_hoisted{};
};

struct StageOptResult {
  std::vector<ScalarInstFacts> facts;
  StageOptStats stats;
  // True iff every live instruction has no fatal risk and every live
  // instruction that may raise a SQL error (or DATE out-of-range error) is
  // proven or guarded overflow-free.
  bool all_unchecked{false};
  // True iff at least one `kGuarded` fact was derived from a `ZoneMap`.
  bool used_zone_map_guard{false};
};

// Runs E1/E2a-b/E3/E4 analysis without modifying `program`.
[[nodiscard]] StageOptResult AnalyzeLambScalar(
    const LambScalar& program, const StageOptOptions& options = {},
    const StageInputGuards& guards = {});

// Runs E1 commutative canonicalization and E6 stage-wide masked GVN +
// effect-aware DCE without computing `ScalarInstFacts` (used by `Match`/`Merge`
// to avoid redundant analysis passes). Fails closed if `program` is invalid.
[[nodiscard]] StageOptStats RewriteLambScalar(
    LambScalar& program, const StageOptOptions& options = {});

// Execution-only lowering (E15 scalar algebra + direct `kInRange` for all four
// open/closed bounds, E7a direct `kCaseLut`, builtin-to-binary
// canonicalization, E6 masked GVN/DCE, and E16 sibling-mask hoisting). Called
// only inside `expression/` backends (JIT / Tier C0), never by
// `Match`/`Merge`/`RewriteLambScalar`, so `executor/` never observes `kInRange`
// or `kCaseLut`. Uses strictly `kProven` facts when `guards == nullptr` and
// `all_unchecked == false`; when callers pass C14 guards (or `all_unchecked`
// after proving `StageWpGuard::SatisfiedBy`), E16 may also hoist arithmetic
// proven overflow-free across uncovered sibling arms. Fails closed if `program`
// is invalid.
// `required_slot_eqs` is non-null, `eq_frame_literals` (defaulting to
// `guards->frame_literals` when empty) lets E16 merge identical-valued
// `kFrameSlot`s across sibling masks without exposing those literal values (or
// unkeyed ZoneMaps) to `range_in_mask` overflow proofs when `guards ==
// nullptr`.
[[nodiscard]] StageOptStats LowerLambScalarForExec(
    LambScalar& program, const StageOptOptions& options = {},
    const StageInputGuards* guards = nullptr, bool all_unchecked = false,
    std::vector<std::pair<uint32_t, uint32_t>>* required_slot_eqs = nullptr,
    std::span<const int64_t> eq_frame_literals = {});

// C14: per-input-slot sufficient weakest-precondition bound derived backward
// from every live checked instruction in a `LambScalar` DAG. Checked in O(1)
// per slot strictly against `Proven`/`Guard` summaries (never `Estimate`).
struct WpSlotGuard {
  uint32_t slot{};
  ValueType type{ValueType::kNull};
  IntRange int_bounds{IntRange::Full()};
  DoubleRange double_bounds{DoubleRange::Full()};
  bool require_finite_no_nan{false};
  bool require_bool_canonical{false};
  bool operator==(const WpSlotGuard&) const = default;
};

// C14: per-frame-slot sufficient weakest-precondition bound on bound literal
// words (`StageInputGuards::frame_literals`).
struct WpFrameSlotGuard {
  uint32_t frame_slot{};
  ValueType type{ValueType::kNull};
  IntRange int_bounds{IntRange::Full()};
  DoubleRange double_bounds{DoubleRange::Full()};
  bool require_nonzero{false};
  bool require_finite_no_nan{false};
  bool require_bool_canonical{false};
  bool operator==(const WpFrameSlotGuard&) const = default;
};

// C14: relational weakest-precondition constraint evaluated in O(1) at batch
// entry against ZoneMap(input_slot) x frame_literals[rhs_slot] (or ZoneMap x
// ZoneMap for `kDblMulSlots`).
enum class WpParamOp : uint8_t {
  kIntAdd = 0,
  kIntSubRhs = 1,
  kIntSubLhs = 2,
  kIntMul = 3,
  kIntDivMod = 4,
  kDblAddSub = 5,
  kDblMul = 6,
  kDblDiv = 7,
  kDblMulSlots = 8,
};

struct WpParamGuard {
  WpParamOp op{WpParamOp::kIntAdd};
  uint32_t input_slot{};
  uint32_t rhs_slot{};
  ValueType input_type{ValueType::kInt64};
  ValueType rhs_type{ValueType::kInt64};
  IntRange int_target{IntRange::Full()};
  double dbl_target{std::numeric_limits<double>::max()};
  bool operator==(const WpParamGuard&) const = default;
};

// C14: aggregated stage-entry weakest-precondition guard. When
// `covers_all_checks && SatisfiedBy(guards)` holds, every live checked
// instruction in the stage is guaranteed free of SQL/overflow/domain errors
// (and no live instruction has fatal risk).
struct StageWpGuard {
  std::vector<WpSlotGuard> slots;
  std::vector<WpFrameSlotGuard> frame_slots;
  std::vector<WpParamGuard> param_guards;
  bool covers_all_checks{false};

  [[nodiscard]] bool SatisfiedBy(const StageInputGuards& guards) const noexcept;
  bool operator==(const StageWpGuard&) const = default;
};

// C14: derives a sound sufficient `StageWpGuard` by backward propagation from
// all live fallible instructions in `program`. Fails closed
// (`covers_all_checks = false`) on invalid programs, fatal/arena ops, or
// non-invertible checked expressions.
[[nodiscard]] StageWpGuard ComputeStageWpGuard(const LambScalar& program);

// E7b: matches pure INT64 `a*x+c` (never DOUBLE) when every arithmetic step is
// proven/ZoneMap-guarded overflow-free.
[[nodiscard]] std::optional<AffineAggFactor> TryFactorAffineSum(
    const LambScalar& program, const StageInputGuards& guards = {});

// E7b: evaluates `scale_a * sum_x + offset_c * count_x` in Int128 with one
// final INT64 range check. Empty group (`count_x == 0`) returns std::nullopt.
[[nodiscard]] StatusOr<std::optional<int64_t>> FinalizeAffineSum(
    const AffineAggFactor& factor, platform::Int128 sum_x, uint64_t count_x);

// K9: matches INT64 error-free `CASE WHEN p THEN x ELSE 0/NULL END`
// (`kSum`), `COUNT(CASE WHEN p THEN 1 END)` (`kCount`), and bare predicate
// `COUNTIF(p)` (`kCountIf`). Rejects `COUNT(CASE WHEN p THEN 1 ELSE 0 END)`
// (counts 0s in SQL), bare predicates under `kSum`/`kCount`, and non-INT64 or
// potentially-erroring `then` branches.
[[nodiscard]] std::optional<ConditionalAggMask> TryExtractConditionalAggMask(
    const LambScalar& program,
    ConditionalAggKind agg_kind = ConditionalAggKind::kSum);

// K9: finalizes a conditional aggregate result (`group_rows == 0` -> 0 iff
// `empty_is_zero`, else NULL; `matched_rows == 0` -> 0 iff `zero_on_false`,
// else NULL; when `agg_val` is NULL for a nullable value expr, returns 0 iff
// `zero_on_false && matched_rows < group_rows`, else NULL).
[[nodiscard]] std::optional<int64_t> CombineConditionalAggResult(
    const ConditionalAggMask& mask, uint64_t group_rows, uint64_t matched_rows,
    std::optional<int64_t> agg_val) noexcept;

// E23: maximum mutually exclusive arms in one multi-way discriminant dispatch
// group so `int16_t` dictionary LUT entries remain in `[-1, 254]`.
inline constexpr size_t kMaxDiscriminantArms = 255;

// E23: single discrete constant matched by an arm (exact types only:
// INT64/UINT64, DATE, TIME, VARCHAR; DOUBLE is intentionally excluded).
struct DiscriminantDispatchKey {
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  int64_t int_val{0};
  std::string str_val{};
  bool operator==(const DiscriminantDispatchKey&) const = default;
};

// E23: one mutually exclusive conditional aggregate arm belonging to a
// `DiscriminantDispatchGroup`.
struct DiscriminantDispatchArm {
  size_t agg_index{0};
  ConditionalAggKind agg_kind{ConditionalAggKind::kSum};
  std::vector<DiscriminantDispatchKey> keys;
  uint32_t value_id{0};
  bool has_value_expr{false};
  bool is_count_one{false};
  bool zero_on_false{false};
  bool empty_is_zero{false};
  bool operator==(const DiscriminantDispatchArm&) const = default;
};

// E23: k >= 2 mutually exclusive conditional aggregate arms sharing one pure
// discrete discriminant column under a single `Collation` and signedness.
struct DiscriminantDispatchGroup {
  size_t disc_column{0};
  ValueType disc_type{ValueType::kNull};
  bool disc_is_unsigned{false};
  Collation collation{Collation::kNone};
  std::vector<DiscriminantDispatchArm> arms;
  bool operator==(const DiscriminantDispatchGroup&) const = default;
};

// E23: candidate aggregate child program supplied to
// `TryExtractDiscriminantDispatchGroups`.
struct DiscriminantArmCandidate {
  const LambScalar* program{nullptr};
  size_t agg_index{0};
  ConditionalAggKind agg_kind{ConditionalAggKind::kSum};
  std::span<const size_t> input_columns{};
  Collation collation{Collation::kNone};
  bool disc_is_unsigned{false};
  bool has_opaque_or_param{false};
  std::span<const int64_t> frame_literals{};
};

// E23: detects groups of k >= 2 mutually exclusive `CASE WHEN d = c_i THEN v_i
// [ELSE 0/NULL] END`, `d = c1 OR d = c2`, `COUNT(CASE WHEN ... THEN 1 END)`, or
// `COUNTIF(...)` arms sharing one pure discrete discriminant column. Fails
// closed on duplicate/colliding constants (under exact `Collation`, incl.
// `und:ci`), `d = NULL`, mixed types/signedness/collations, volatile/throwing
// discriminants, `kDerivedFrame`, or `> kMaxDiscriminantArms` arms.
[[nodiscard]] std::vector<DiscriminantDispatchGroup>
TryExtractDiscriminantDispatchGroups(
    std::span<const DiscriminantArmCandidate> candidates);

// E23 (FreqScope=Dict): fills `out_lut[i]` with the unique arm index in
// `[0, group.arms.size())` matching `dict_values[i]` under `group.collation`,
// or `-1` for NULL, type/signedness/collation mismatch, or non-matching values.
void BuildDiscriminantDictLut(const DiscriminantDispatchGroup& group,
                              std::span<const Value> dict_values,
                              std::span<int16_t> out_lut) noexcept;

// L5a cache-aware tile-sizing parameters. Returns a 64-row multiple in
// [64, 4096], clamped to <= 1024 (`kDefaultVectorSize` and
// `ExactF64Sum::Layout::carry`) whenever `has_k5b_window` is true or
// `allow_wide_tiles` is false (prior to L13 DPS).
struct TileSizingOptions {
  static constexpr size_t kDefaultL2PerCoreBytes = size_t{256} << 10;
  static constexpr uint32_t kTileAlignRows = 64;
  static constexpr uint32_t kMaxNarrowTileRows = 1024;
  static constexpr uint32_t kMaxWideTileRows = 4096;

  size_t bytes_per_row{16};
  size_t state_bytes{0};
  size_t l2_per_core_bytes{kDefaultL2PerCoreBytes};
  size_t dop{1};
  size_t grant_bytes{0};  // 0 means no additional grant cap.
  bool has_k5b_window{false};
  bool allow_wide_tiles{false};
};

[[nodiscard]] uint32_t ComputeCacheAwareTileRows(
    const TileSizingOptions& options) noexcept;

// Optional per-op metadata for L3 1-shot ROF splitting (indexed by `stage.ops`
// ordinal). Used for downstream random-access state, 1:N expansion,
// irreversible sinks, K5b accumulator windows, and the Wave D L11 hit/miss
// hook.
struct StageOpPlanHint {
  size_t random_state_bytes{0};
  size_t extra_input_cols{0};
  uint32_t extra_live_gprs{0};
  uint32_t extra_live_vecs{0};
  uint32_t extra_icache_bytes{0};
  bool heavy_compute{false};
  bool expands_rows{false};
  bool has_irreversible_state{false};
  bool splits_hit_miss{false};
  bool uses_k5b_window{false};
};

struct StagePlanOptions {
  static constexpr uint32_t kDefaultMaxLiveGprs =
#if defined(__aarch64__) || defined(_M_ARM64)
      24;
#else
      12;
#endif
  static constexpr uint32_t kDefaultMaxLiveVecs =
#if defined(__aarch64__) || defined(_M_ARM64) || defined(__AVX512F__)
      24;
#else
      12;
#endif
  static constexpr uint32_t kDefaultMaxIcacheBytes = 4096;
  static constexpr double kSelectivityCutHigh = 0.25;
  static constexpr double kSelectivityCutLow = 0.02;

  size_t l2_per_core_bytes{TileSizingOptions::kDefaultL2PerCoreBytes};
  // Bytes one row of a region touches. 0 derives it per region from the live
  // input columns, output roots, and selection vector of the region's frames.
  size_t bytes_per_row{0};
  size_t dop{1};
  size_t grant_bytes{0};
  uint32_t max_live_gprs{kDefaultMaxLiveGprs};
  uint32_t max_live_vecs{kDefaultMaxLiveVecs};
  uint32_t max_icache_bytes{kDefaultMaxIcacheBytes};
  // Cost-only selectivity estimate after a `kFilter` (never affects soundness).
  std::optional<Estimate<double>> filter_selectivity{};
  // Optional proven/guarded input bounds used to avoid spurious cut-4 splits
  // when a preceding frame is proven overflow-free.
  StageInputGuards guards{};
  // Optional precomputed per-frame analyses (indexed by `frames` ordinal) to
  // avoid re-running `AnalyzeLambScalar` inside cut-4 `may_error` checks.
  std::span<const StageOptResult> frame_analyses{};
  std::span<const StageOpPlanHint> op_hints{};
  bool allow_wide_tiles{false};
};

// L1+L2 maximal fusion followed by a **1-shot** L3 ROF split into contiguous
// `KernelRegion`s covering `[0, stage.ops.size())`, each sized via L5a
// `ComputeCacheAwareTileRows`. Calling on an already-planned `StageProgram`
// (`stage.rof_planned == true`) or an invalid `StageProgram` is a no-op so
// fusion and splitting never oscillate.
void PlanStageRegions(StageProgram& stage,
                      std::span<const LambScalar* const> frames = {},
                      const StagePlanOptions& options = {});

// K7: maps each `stage.ops` index that hashes a key (`kHtProbe` or `kHash`)
// to the earliest dominating op index with an identical `HashEquivKey`, or
// `HashEquivMap::kNoHashValue` when a fresh hash must be computed.
[[nodiscard]] std::vector<uint32_t> PlanStageHashReuse(
    const StageProgram& stage,
    std::span<const std::optional<HashEquivKey>> op_hash_keys);

// Lightweight, layer-7 descriptor of a relational pipeline node for L1+L2
// maximal vertical fusion planning (no upward dependency on `executor/`).
struct FusionNodeDesc {
  static constexpr uint32_t kNoProducer = UINT32_MAX;

  DomainKind domain_kind{DomainKind::kBase};
  uint32_t producer{kNoProducer};  // Unique input node index, or `kNoProducer`.
  uint32_t user_count{0};
  bool scalar_eligible{false};
  bool shared_cte{false};
  bool has_regions{false};
  bool covers_input{true};
  // D1/A1: allows a terminal `DomainKind::kGroup` Reduce/GroupAgg sink to close
  // a fused `Scan -> Filter* -> Map* -> Reduce` single-loop span (never a
  // scalar producer for downstream ops).
  bool terminal_reduce_sink{false};
  // A5 (L2): allows a shared producer (`user_count >= 2`) to fan out to
  // multiple independent consumers in a single tile-reading loop.
  bool allow_multi_consumer{false};
};

struct FusionSpan {
  uint32_t begin_node{};
  uint32_t end_node{};
  uint32_t node_count{};
  bool operator==(const FusionSpan&) const = default;
};

struct FanoutGroup {
  uint32_t producer{};
  std::vector<uint32_t> consumers;
  bool operator==(const FanoutGroup&) const = default;
};

// Returns true iff `producer` may be vertically fused into `consumer` without
// crossing an unguarded fan-out, shared-CTE, lexical-region, coverage, or
// non-scalar domain boundary (allowing a `terminal_reduce_sink` as the final
// consumer, and `user_count >= 2` when `producer.allow_multi_consumer`).
[[nodiscard]] bool CanFuseStageEdge(const FusionNodeDesc& producer,
                                    const FusionNodeDesc& consumer) noexcept;

// Returns maximal vertically-fusible chains of length >= 2 over topologically
// ordered pipeline nodes (each `nodes[i].producer < i` or `kNoProducer`).
[[nodiscard]] std::vector<FusionSpan> PlanMaximalFusion(
    std::span<const FusionNodeDesc> nodes);

// A5 (L2): identifies shared producers (`user_count >= 2` or >= 2 eligible
// direct consumers) that can co-execute multiple scalar / terminal-reduce
// branches in a single tile-reading fan-out pass.
[[nodiscard]] std::vector<FanoutGroup> PlanMultiConsumerFanout(
    std::span<const FusionNodeDesc> nodes);

// S1: orders pure, error-free, G4-commutable AND conjuncts ascending by
// `(eval_cost + unread_col_decode_cost) / P(stop)` (`P(stop) == 0` last).
// Stops flattening at any throwing, fatal, or masked conjunct so SQL error
// order is preserved verbatim.
[[nodiscard]] std::vector<uint32_t> PlanConjunctOrder(
    const LambScalar& program, uint32_t root_and_id,
    std::span<const Estimate<double>> stop_probs = {});

// S2: splits a predicate DAG's leaf conjuncts into cheap pure fixed-width
// SIMD-clusterable predicates and gated heavy/wide/builtin predicates.
struct PredicateClusterPlan {
  std::vector<uint32_t> cheap_simd_ids;
  std::vector<uint32_t> gated_heavy_ids;
  bool emit_empty_mask_check{false};
};
[[nodiscard]] PredicateClusterPlan PlanPredicateClusters(
    const LambScalar& program, const StageOptResult& analysis);

// S3: per-boundary active-row representation (`kRowListU16` iff
// `tile_rows <= 65536`).
enum class MaskRepr : uint8_t {
  kEmpty = 0,
  kAll = 1,
  kRange = 2,
  kBitmask = 3,
  kRowListU16 = 4,
  kRowListU32 = 5,
  kRunWeighted = 6,
};
[[nodiscard]] MaskRepr ChooseMaskRepr(uint32_t tile_rows, double selectivity,
                                      bool contiguous_run,
                                      bool weighted = false) noexcept;

// S4: branching strategy for conditional arms.
enum class BranchStrategy : uint8_t {
  kTrapFreeSelect = 0,
  kMaskedBranch = 1,
  kSparseRowList = 2,
  kActiveMaskSplit = 3,
};
[[nodiscard]] BranchStrategy ChooseBranchStrategy(
    bool has_volatile_or_corr, bool pure_and_light,
    double active_density) noexcept;

// S5: memory load strategy (contiguous bulk vs gather strictly restricted to
// initialized, in-bounds Flat columns — never speculate past valid bounds).
enum class LoadStrategy : uint8_t {
  kContiguousBulk = 0,
  kGather = 1,
  kScalarIndexed = 2,
};
[[nodiscard]] LoadStrategy ChooseLoadStrategy(bool is_flat_initialized_inbounds,
                                              uint32_t elem_bytes,
                                              double active_density) noexcept;

// --- Wave E.1-codec: C1-C7 two-stage codec boundary, GCM hoist/sink, L14 ---

// C1: 6 canonical representations exposed to Stage 2 (prevents 11^N explosion).
enum class CanonicalRepr : uint8_t {
  kFlat = 0,
  kConst = 1,
  kDictCodes = 2,
  kForBitPack = 3,
  kRle = 4,
  kRowRef = 5,
};

enum class BlockVisibility : uint8_t {
  kBitmask = 0,
  kAllVisible = 1,
};

enum class CodecSourceKind : uint8_t {
  kPax = 0,
  kTlcs = 1,
};

// C1: fixed-size trivially-copyable descriptor binding a PAX (0..10) or TLCS
// (0..13) encoded column into one of the 6 canonical representations.
struct CodecDesc {
  CodecSourceKind source_kind{CodecSourceKind::kPax};
  PaxChunk::Scheme pax_scheme{PaxChunk::Scheme::kPlain};
  TlcsColumnEncoding tlcs_encoding{TlcsColumnEncoding::kVarChar};
  TlcsDictKind dict_kind{TlcsDictKind::kNone};
  ValueType value_type{ValueType::kNull};
  CanonicalRepr canonical_repr{CanonicalRepr::kFlat};
  BlockVisibility visibility{BlockVisibility::kBitmask};
  bool is_unsigned{false};
  bool has_null{false};
  bool bytewise_equality{true};
  uint8_t width_bits{64};
  uint8_t collation{0};  // Collation tag (0=none, 1=binary, 2=und:ci)
  uint64_t dict_id{0};
  uint64_t dict_gen{0};
  uint64_t rle_run_id{0};
  uint32_t dict_size{0};
  int64_t for_base{0};
  int64_t for_step{1};
  bool operator==(const CodecDesc&) const = default;
};
static_assert(std::is_trivially_copyable_v<CodecDesc>);

[[nodiscard]] CodecDesc BindPaxCodecDesc(
    PaxChunk::Scheme scheme, ValueType type, BlockVisibility visibility,
    bool is_unsigned = false, bool has_null = false, uint8_t width_bits = 64,
    uint8_t collation = 0, uint64_t dict_id = 0, uint64_t dict_gen = 0,
    uint32_t dict_size = 0, int64_t for_base = 0,
    int64_t for_step = 1) noexcept;

[[nodiscard]] CodecDesc BindTlcsCodecDesc(
    TlcsColumnEncoding encoding, TlcsDictKind dict_kind, ValueType type,
    BlockVisibility visibility, bool is_unsigned = false, bool has_null = false,
    uint8_t width_bits = 64, uint8_t collation = 0, uint64_t dict_id = 0,
    uint64_t dict_gen = 0, uint32_t dict_size = 0, int64_t for_base = 0,
    int64_t for_step = 1, bool bytewise_equality = true) noexcept;

// C1: re-validates type, width, dict generation, sign, and visibility at each
// stage boundary.
[[nodiscard]] bool CodecBoundaryValid(const CodecDesc& desc) noexcept;

// C2: G1 FreqScope hoisting result per LambScalar instruction.
struct ScopeHoistPlan {
  std::vector<FreqScope> scopes;
  std::vector<uint8_t> observe_err_on_active_only;
};

// C3: predicate pushdown eligibility across canonical/encoded columns.
struct CodecPredPlan {
  bool can_push{false};
  bool run_level{false};
  bool requires_exception_patches{false};
  bool empty_only{false};
};
[[nodiscard]] CodecPredPlan CanPushCodecPredicate(
    const CodecDesc& desc, uint8_t required_collation,
    bool is_empty_check = false, bool has_exception_patch_path = true) noexcept;

// C4: dictionary functor / LUT fusion plan (`Monotonicity` lives in
// `expression/op_traits.hpp`).
struct DictFunctorPlan {
  bool eligible{false};
  bool simd_shuffle_16{false};
  bool u256_bitset_pred{false};
  bool invalidates_uniqueness{true};
  bool invalidates_order{true};
  Monotonicity monotonicity{Monotonicity::kNone};
  bool observe_err_on_referenced_only{true};
};

// C5: aggregate pushdown eligibility (AllVisible + pred_holds_all strictly
// required; ALP/DOUBLE never authorize integer-sum substitution).
enum class CodecAggKind : uint8_t {
  kCount = 0,
  kMinMax = 1,
  kSum = 2,
};
struct CodecAggPlan {
  bool can_push_summary{false};
  bool weighted_const_or_rle{false};
  bool dict_two_stage_local{false};
  bool allow_int_sum{false};
};
[[nodiscard]] CodecAggPlan CanPushCodecAggregate(
    const CodecDesc& desc, CodecAggKind kind, bool pred_holds_all,
    size_t state_bytes = 16, size_t l2_budget_bytes = size_t{256} << 10,
    size_t grant_bytes = 0) noexcept;

// C6: BufferPin / zero-copy slice forwarding policy for borrowed TLCS buffers.
struct SinkPinPlan {
  bool requires_buffer_pin{false};
  bool owns_copy_before_spill{false};
};

// C7: dict-code join / remap selection.
enum class DictJoinStrategy : uint8_t {
  kDecode = 0,
  kDirectCodeCompare = 1,
  kBuildCodeRemap = 2,
};
struct DictJoinPlan {
  DictJoinStrategy strategy{DictJoinStrategy::kDecode};
  bool many_to_one{false};
  bool check_partial_frozen_exceptions{false};
};
[[nodiscard]] DictJoinPlan PlanDictCodeJoin(const CodecDesc& lhs,
                                            const CodecDesc& rhs,
                                            uint64_t est_rows) noexcept;

// L14: recompute vs materialize across an L3 region cut boundary.
[[nodiscard]] bool ShouldRematAcrossCut(bool can_duplicate, bool error_free,
                                        bool proven_ok_upstream,
                                        double eval_cost,
                                        double scratch_write_cost,
                                        double scratch_read_cost,
                                        double l1_pressure_cost = 0.0) noexcept;

// Cohesive E.1-codec planner unifying C1-C7 and L14 for one stage.
// Note: `pred_plans` uses each input's self-collation; callers must re-check
// `CanPushCodecPredicate` against the predicate's actual required collation.
struct CodecStagePlan {
  bool boundary_ok{false};
  ScopeHoistPlan hoist;
  std::vector<CodecPredPlan> pred_plans;
  std::vector<DictFunctorPlan> dict_functors;
  SinkPinPlan pin_plan;
  bool remat_recommended{false};
};
[[nodiscard]] CodecStagePlan PlanCodecStage(
    const LambScalar& program, std::span<const CodecDesc> input_codecs,
    bool sink_spills = false);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_STAGE_OPT_HPP
