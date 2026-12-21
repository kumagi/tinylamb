/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_STAGE_OPT_HPP
#define TINYLAMB_EXPRESSION_STAGE_OPT_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "expression/lamb_facts.hpp"
#include "expression/lamb_scalar.hpp"
#include "expression/zone_map.hpp"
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
  // When false, runs analysis only and leaves `LambScalar` untouched.
  bool enable_rewrite{true};
};

// Optional static/runtime guards indexed by `kInput` slot ordinal (`inst.lhs`).
// Epistemic wrappers (`Proven`, `Guard`) statically prevent `Estimate` stats
// from entering soundness proofs.
struct StageInputGuards {
  std::span<const Guard<const ZoneMap*>> zone_maps{};
  std::span<const Proven<bool>> not_null{};
  std::span<const Proven<bool>> bool_canonical{};
};

// E4 pattern match for `x >= lo && x <= hi` (inclusive integer/date/time range)
// where `lo` and `hi` are query- or static-scoped operands.
struct InRangeHint {
  uint32_t and_id{};
  uint32_t value_id{};
  uint32_t lo_id{};
  uint32_t hi_id{};
  bool operator==(const InRangeHint&) const = default;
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
  // E3: three-point nullability and error summaries on active lanes.
  NullState null_state{NullState::kMayNull};
  ErrorState error_state{ErrorState::kMayFatal};
  // E4: smallest signed bit-width (8, 16, 32, 64; 0 if always-NULL) for
  // INT64/DATE/TIME values.
  uint8_t narrow_signed_bits{64};
  // E4: positive power-of-two shift (1..62) for INT64 `*`, `/`, `%`, or
  // `kNoPow2Shift`. (General `kDivMagicI64` belongs to jit codegen.)
  uint8_t pow2_shift{kNoPow2Shift};
  // E1: every live consumer observes only `!null && bits != 0`.
  bool true_only{false};
  // E3: this operator catches/converts a catchable SQL error (never fatal).
  bool error_suppressed{false};
  // E3: under `ErrorRegime::kPermissiveConj`, this conjunct's catchable SQL
  // error may be masked on lanes where a non-fatal sibling is FALSE/NULL.
  bool permissive_conj_maskable{false};
  // E4: this `kAnd` instruction matches `x >= lo && x <= hi` in `in_range`.
  bool in_range_match{false};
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
  size_t narrowed_ints{};
  size_t pow2_hints{};
  size_t gvn_eliminated{};
  size_t dce_eliminated{};
};

struct StageOptResult {
  std::vector<ScalarInstFacts> facts;
  std::vector<InRangeHint> in_range_hints;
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

// Runs E1 commutative canonicalization, E6 stage-wide masked GVN + effect-aware
// DCE (when `options.enable_rewrite` is true), and E1/E2a-b/E3/E4 fact
// propagation. Fails closed (leaves `program` unchanged) if `program` is
// invalid. Preserves `num_inputs`, `num_frame_slots`, `num_derived`, and
// `imm_words` layout so external `LambLiteralFrame` bindings stay intact.
[[nodiscard]] StageOptResult OptimizeLambScalar(
    LambScalar& program, const StageOptOptions& options = {},
    const StageInputGuards& guards = {});

// E2b guard helper: returns true iff every live instruction in `program` is
// proven (or ZoneMap-guarded) free of SQL and fatal errors.
[[nodiscard]] bool ProveOverflowFree(const LambScalar& program,
                                     const StageInputGuards& guards = {},
                                     ErrorRegime regime = ErrorRegime::kStrict);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_STAGE_OPT_HPP
