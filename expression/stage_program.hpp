/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_STAGE_PROGRAM_HPP
#define TINYLAMB_EXPRESSION_STAGE_PROGRAM_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "expression/lamb_facts.hpp"
#include "expression/lamb_scalar.hpp"

namespace tinylamb {

// Minimal stage-level IR (Wave B.3, D3) describing row-domain transitions,
// scanned input columns, scalar filter/project operations, and the explicit
// error barrier that governs post-loop error sinking in EmitStage.
//
// Scalar DAGs remain owned by the enclosing LambFilterStage /
// LambProjectionStage (referenced by frame index: filter is 0 when present,
// followed by each projection in order) so StageProgram stays compact,
// value-copyable, and never drifts from or dangles into its LambScalar frames.
struct StageProgram {
  enum class OpKind : uint8_t {
    kScanCol = 0,       // Input column ref (scalar_id = input_cols idx, aux =
                        // AliasSetId).
    kFilter = 1,        // Predicate frame -> fresh kSubset domain (scalar_id =
                        // frame idx 0, aux = root SSA id).
    kProject = 2,       // Projection frame on current domain (scalar_id = frame
                        // idx, aux = root count >= 1).
    kErrorBarrier = 3,  // Error-commit point before publication (aux =
                        // BarrierMode).
    kCallTile = 4,      // Generic tile builtin ABI call on current domain
                        // (scalar_id = ScalarFunctionId, aux = arity).
  };

  enum class BarrierMode : uint32_t {
    kPerLane = 0,  // Exit on the first failing lane (required for arena/fatal).
    kPostLoop = 1,  // OR-reduce SQL errors and exit once after the loop (S6).
  };

  // L3 1-shot ROF cut reason that opened a KernelRegion (`kNone` for region 0).
  enum class CutReason : uint8_t {
    kNone = 0,
    kRandomAccess = 1,
    kSelectivityDrop = 2,
    kExpand = 3,
    kExternalOrBarrier = 4,
    kRegisterOrIcachePressure = 5,
    kHitMiss = 6,
  };

  // Contiguous [op_begin, op_end) slice of `ops` emitted as one fused loop by
  // L3 1-shot ROF splitting, sized by L5a `ComputeCacheAwareTileRows`.
  struct KernelRegion {
    uint32_t op_begin{};
    uint32_t op_end{};
    uint32_t domain_in{};
    uint32_t domain_out{};
    uint32_t tile_rows{};
    CutReason entry_cut{CutReason::kNone};
    bool uses_k5b_window{false};
    bool operator==(const KernelRegion&) const = default;
  };

  static constexpr AliasSetId kInputAliasSet = 1;

  struct Domain {
    uint32_t parent{};
    DomainKind kind{DomainKind::kBase};
    uint32_t mask_id{LambScalar::kRootMask};
    bool operator==(const Domain&) const = default;
  };

  struct Op {
    OpKind kind{OpKind::kScanCol};
    ErrorRegime regime{ErrorRegime::kStrict};
    uint32_t domain_in{};
    uint32_t domain_out{};
    uint32_t scalar_id{};
    uint32_t aux{};
    bool operator==(const Op&) const = default;
  };

  struct Passthrough {
    size_t in_slot{};
    size_t out_slot{};
    bool operator==(const Passthrough&) const = default;
  };

  std::vector<Domain> domains;           // domains[0] = {0, kBase, kRootMask}
  std::vector<Op> ops;                   // Topological order
  std::vector<size_t> input_cols;        // Physical input column ordinals
  std::vector<size_t> output_slots;      // Logical output slots (optional)
  std::vector<Passthrough> passthrough;  // Direct (in_slot, out_slot) copies
  // Derived 1-shot L3 ROF partition populated by `PlanStageRegions`. Excluded
  // from `operator==` so structural IR comparisons (e.g. `FilterOp` matching
  // against `LambFilterStage::Match`) remain independent of cardinality hints.
  std::vector<KernelRegion> regions;
  bool rof_planned{false};

  bool operator==(const StageProgram& other) const {
    return domains == other.domains && ops == other.ops &&
           input_cols == other.input_cols &&
           output_slots == other.output_slots &&
           passthrough == other.passthrough;
  }

  // Builds a canonical StageProgram for a filter, projection, fused
  // filter+project, or reduce child-expression stage.
  [[nodiscard]] static StageProgram Build(
      const LambScalar* filter, std::span<const LambScalar* const> projections,
      std::span<const size_t> input_cols = {},
      std::span<const size_t> output_slots = {},
      std::span<const Passthrough> passthrough = {},
      ErrorRegime regime = ErrorRegime::kStrict);

  // Structural validation independent of the backing LambScalar frames.
  [[nodiscard]] bool Valid() const noexcept;

  // Full validation against the backing filter and projection LambScalar
  // frames, including soundness of any kPostLoop kErrorBarrier.
  [[nodiscard]] bool ValidFor(
      const LambScalar* filter,
      std::span<const LambScalar* const> projections) const noexcept;

  // Single source of truth for EmitStage error sinking: true iff at least one
  // kErrorBarrier is present and every kErrorBarrier uses kPostLoop.
  [[nodiscard]] bool CanSinkErrors() const noexcept;

  // Compact single-line summary for EXPLAIN.
  [[nodiscard]] std::string Explain() const;

  // Compact summary of planned L3 ROF regions (`""` when `regions` is empty).
  [[nodiscard]] std::string ExplainRegions() const;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_STAGE_PROGRAM_HPP
