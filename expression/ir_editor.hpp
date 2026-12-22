/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_IR_EDITOR_HPP
#define TINYLAMB_EXPRESSION_IR_EDITOR_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "expression/lamb_facts.hpp"
#include "expression/lamb_scalar.hpp"
#include "expression/stage_program.hpp"
#include "type/collation.hpp"

namespace tinylamb {

// U4a/U4c: incremental invalidation bitmask for the six shared Lamb-IR
// analyses (G1-G6).
enum class AnalysisMask : uint8_t {
  kNone = 0,
  kG1Scope = 1U << 0,   // FreqScope (TemporalRank x IndexFiber)
  kG2Data = 1U << 1,    // Ranges, NullState, KnownBits, Stride, WpGuard
  kG3Demand = 1U << 2,  // Liveness, read/emit set, DemandBits, row domain
  kG4Error = 1U << 3,   // ErrorClass, ErrorState, barrier sinkability
  kG5Repr = 1U << 4,    // ReprFacts, AliasSetId, alignment, tail padding
  kG6Traits = 1U << 5,  // OpTraits / monotonicity / injectivity summaries
  kAll = 0x3FU,
};

[[nodiscard]] constexpr AnalysisMask operator|(AnalysisMask a,
                                               AnalysisMask b) noexcept {
  return static_cast<AnalysisMask>(static_cast<uint8_t>(a) |
                                   static_cast<uint8_t>(b));
}

[[nodiscard]] constexpr AnalysisMask operator&(AnalysisMask a,
                                               AnalysisMask b) noexcept {
  return static_cast<AnalysisMask>(static_cast<uint8_t>(a) &
                                   static_cast<uint8_t>(b));
}

constexpr AnalysisMask& operator|=(AnalysisMask& a, AnalysisMask b) noexcept {
  a = a | b;
  return a;
}

[[nodiscard]] constexpr bool HasAnalysis(AnalysisMask mask,
                                         AnalysisMask bit) noexcept {
  return (mask & bit) != AnalysisMask::kNone;
}

// U4a: direct-rewrite editor for `LambScalar` DAGs.
// - Construction-time hash-consing (deduplicates `kInput` by physical column
//   ordinal when `Options::input_columns` is provided, `kFrameSlot` by
//   `eq_group` unless pinned by a `kDerivedFrame`, `kImm` by exact bit payload,
//   and dominating-mask operations with exact structural equality checks).
// - Optional canonicalization of duplicate INT64 builtins
//   (`kInternalShift{Left,Right}`, `kMod`) to `kBinary`.
// - Intrusive flat use-lists + union-find forwarding for strict O(1)
//   `ReplaceAllUsesWith` (no per-edit full-DAG rewrite).
// - Lazy iterative 3-color topological renumbering + DCE on `Commit()` (fails
//   closed on cycles or any `LambScalar::Valid()` violation).
// - Incremental G1-G6 `AnalysisMask` and dirty-node tracking.
// Options for `ScalarEditor` (defined outside the class so C++20 default
// arguments and member initializers can use `{}` with nested DMIs).
struct ScalarEditorOptions {
  // Optional map from `kInput` slot ordinal to physical column ordinal.
  std::span<const size_t> input_columns{};
  uint32_t domain_id{0};
  ErrorRegime regime{ErrorRegime::kStrict};
  Collation collation{Collation::kNone};
  bool hash_cons{true};
  bool canonicalize_builtin_binary{true};
  bool preserve_explicit_outputs{false};
  // When false, `kFrameSlot` hash-conses strictly by slot ordinal (`lhs`)
  // rather than `eq_group` (`rhs`), for raw `CompileStage` callers that leave
  // `rhs` defaulted to 0 across distinct rebindable slots.
  bool trust_frame_slot_eq_group{true};
};

class ScalarEditor {
 public:
  static constexpr uint32_t kInvalidId = UINT32_MAX;
  using Options = ScalarEditorOptions;

  explicit ScalarEditor(Options opts = {});

  // Imports a `Valid()` `LambScalar`, preserving frame-slot bounds and
  // `imm_words`. Returns `std::nullopt` if `!program.Valid()`. When
  // `opts.hash_cons` is true, performs mask-dominating GVN during import.
  // If `preserve_implicit_root_inst` is true and `program.outputs.empty()`,
  // the final root instruction is not folded into an earlier node on import.
  [[nodiscard]] static std::optional<ScalarEditor> FromProgram(
      const LambScalar& program, Options opts = {},
      bool preserve_implicit_root_inst = false);

  // Resolves forwarding links introduced by `ReplaceAllUsesWith` (amortized
  // O(1) with path halving).
  [[nodiscard]] uint32_t Resolve(uint32_t id) const noexcept;
  [[nodiscard]] uint32_t ResolveMask(uint32_t mask_id) const noexcept;

  // Emits (or hash-conses) an instruction under `mask_id` (`kRootMask` = 0,
  // else `mask_node_id + 1`). For `kSelect` and `kCallBuiltin` with
  // `arity >= 3`, pass the trailing operands in `extra` (`{then, else}` or
  // `arg1..arg_{arity-1}`); `inst.rhs` is ignored and assigned on insertion.
  uint32_t Emit(LambScalar::Inst inst, std::span<const uint32_t> extra = {},
                uint32_t mask_id = LambScalar::kRootMask,
                bool needs_slice_desc = false, bool allow_hash_cons = true);

  uint32_t AddInput(uint32_t slot, ValueType type,
                    bool predicate_result = false,
                    uint32_t mask_id = LambScalar::kRootMask);
  uint32_t AddFrameSlot(uint32_t slot, uint32_t eq_group, ValueType type,
                        uint32_t mask_id = LambScalar::kRootMask,
                        bool needs_slice_desc = false);
  uint32_t AddImmFixed(ValueType type, int64_t bits,
                       uint32_t mask_id = LambScalar::kRootMask);
  uint32_t AddImmSlice(ValueType type, std::string_view bytes,
                       uint32_t mask_id = LambScalar::kRootMask,
                       bool needs_slice_desc = false);
  uint32_t AddNull(ValueType type, bool predicate_result = false,
                   uint32_t mask_id = LambScalar::kRootMask);
  // When building manually, call AddDerived before AddFrameSlot for
  // `src_frame_slot` so the source slot is pinned against cross-slot
  // hash-consing.
  uint32_t AddDerived(LambScalar::DerivedKind dk, uint32_t derived_slot,
                      uint32_t src_frame_slot, ValueType domain);
  // Returns the mask ID (`node_id + 1`) suitable for passing as `mask_id`.
  uint32_t AddMask(LambScalar::MaskOp op, uint32_t operand,
                   uint32_t parent_mask = LambScalar::kRootMask);
  uint32_t AddUnary(UnaryOperation op, uint32_t operand, ValueType type,
                    uint32_t mask_id = LambScalar::kRootMask);
  uint32_t AddBinary(BinaryOperation op, uint32_t lhs, uint32_t rhs,
                     ValueType type, uint32_t mask_id = LambScalar::kRootMask);
  uint32_t AddSelect(uint32_t cond, uint32_t then_id, uint32_t else_id,
                     ValueType type, bool predicate_result = false,
                     uint32_t mask_id = LambScalar::kRootMask);
  uint32_t AddCall(ScalarFunctionId builtin, std::span<const uint32_t> args,
                   ValueType type, uint32_t mask_id = LambScalar::kRootMask);
  uint32_t AddInRange(uint32_t value_id, uint32_t lo_id, uint32_t hi_id,
                      uint8_t flags, uint32_t mask_id = LambScalar::kRootMask);
  uint32_t AddCaseLut(uint32_t key_id, const LambScalar::CaseLutView& lut,
                      uint32_t mask_id = LambScalar::kRootMask);

  // Strict O(1) RAUW: redirects `old_id` to `new_id` and splices `old_id`'s
  // intrusive use-list onto `new_id`. Rejects out-of-range IDs, `kDerivedFrame`
  // nodes, mask/value mismatches, and `ValueType` mismatches. Returns true iff
  // a replacement occurred. Cycles are rejected at `Commit()`.
  bool ReplaceAllUsesWith(uint32_t old_id, uint32_t new_id);

  // Sets explicit or implicit root(s).
  void SetOutputs(std::span<const uint32_t> roots,
                  bool explicit_outputs = true);
  void SetSingleRoot(uint32_t root);

  [[nodiscard]] size_t NodeCount() const noexcept { return nodes_.size(); }
  [[nodiscard]] const LambScalar::Inst& InstAt(uint32_t id) const noexcept {
    return nodes_[Resolve(id)].inst;
  }
  [[nodiscard]] uint32_t MaskAt(uint32_t id) const noexcept {
    return ResolveMask(nodes_[Resolve(id)].mask_id);
  }
  [[nodiscard]] bool IsForwarded(uint32_t id) const noexcept {
    return fwd_[id] != id;
  }
  // Upper bound on users of `Resolve(id)` (may include subsequently forwarded
  // or dead users until `Commit()`).
  [[nodiscard]] uint32_t UseCount(uint32_t id) const noexcept {
    return use_count_[Resolve(id)];
  }
  // Visits each non-forwarded user node ID of `Resolve(id)`.
  template <class Visit>
  void ForEachUser(uint32_t id, Visit&& visit) const {
    const uint32_t r = Resolve(id);
    for (uint32_t e = use_head_[r]; e != kInvalidId; e = use_edges_[e].next) {
      const uint32_t u = use_edges_[e].user;
      if (fwd_[u] == u) visit(u);
    }
  }

  [[nodiscard]] bool MaskDominates(uint32_t ancestor,
                                   uint32_t node) const noexcept;

  // Incremental G1-G6 invalidation state.
  [[nodiscard]] AnalysisMask DirtyAnalyses() const noexcept {
    return dirty_analyses_;
  }
  [[nodiscard]] std::span<const uint32_t> DirtyNodes() const noexcept {
    return dirty_nodes_;
  }
  [[nodiscard]] bool NeedsRenumber() const noexcept { return topo_dirty_; }
  void MarkDirty(AnalysisMask mask) noexcept { dirty_analyses_ |= mask; }
  void MarkClean(AnalysisMask mask) noexcept;
  void ClearDirtyNodes() noexcept;

  [[nodiscard]] size_t HashConsHits() const noexcept { return hash_cons_hits_; }
  [[nodiscard]] size_t CanonicalizedCount() const noexcept {
    return canonicalized_count_;
  }
  [[nodiscard]] size_t LastDceEliminated() const noexcept {
    return last_dce_eliminated_;
  }

  // Lazily performs topological renumbering and DCE from the configured roots,
  // emitting live `kDerivedFrame` descriptors first and validating the result
  // with `LambScalar::Valid()`. Returns `std::nullopt` on empty roots, cycles,
  // or any invariant failure.
  [[nodiscard]] std::optional<LambScalar> Commit();

 private:
  struct Node {
    LambScalar::Inst inst;
    uint32_t mask_id{LambScalar::kRootMask};
    bool needs_slice_desc{false};
  };
  struct UseEdge {
    uint32_t user{kInvalidId};
    uint32_t next{kInvalidId};
  };

  void RecordDirtyNode(uint32_t id);
  void AddUse(uint32_t def, uint32_t user);
  void PinFrameSlot(uint32_t slot);
  [[nodiscard]] bool IsPinnedSlot(uint32_t slot) const noexcept;
  [[nodiscard]] uint64_t HashNode(const LambScalar::Inst& inst,
                                  std::span<const uint32_t> extra,
                                  uint32_t mask_id) const noexcept;
  [[nodiscard]] bool SameNode(uint32_t cand_id, const LambScalar::Inst& inst,
                              std::span<const uint32_t> extra,
                              uint32_t mask_id) const noexcept;
  [[nodiscard]] std::string_view SliceImm(
      const LambScalar::Inst& inst) const noexcept;

  Options opts_{};
  std::vector<Node> nodes_;
  std::vector<uint32_t> extra_operands_;
  std::vector<int64_t> imm_words_;
  mutable std::vector<uint32_t> fwd_;
  std::vector<UseEdge> use_edges_;
  std::vector<uint32_t> use_head_;
  std::vector<uint32_t> use_tail_;
  std::vector<uint32_t> use_count_;
  std::vector<uint32_t> pinned_slots_;
  std::vector<uint32_t> outputs_;
  std::vector<uint32_t> dirty_nodes_;
  std::vector<uint8_t> dirty_seen_;
  std::unordered_map<uint64_t, std::vector<uint32_t>> table_;
  uint32_t num_inputs_{0};
  uint32_t num_frame_slots_{0};
  uint32_t num_derived_{0};
  bool explicit_outputs_{false};
  bool topo_dirty_{false};
  AnalysisMask dirty_analyses_{AnalysisMask::kNone};
  size_t hash_cons_hits_{0};
  size_t canonicalized_count_{0};
  size_t imported_dead_{0};
  size_t last_dce_eliminated_{0};
};

// U4a: direct-rewrite editor for `StageProgram` (18-family Op container).
// Tracks minimal G1-G6 `AnalysisMask` invalidation per `StageProgram::FamilyOf`
// and clears stale L3 ROF `regions` on every structural mutation.
class StageEditor {
 public:
  explicit StageEditor(StageProgram stage = {});

  // Returns the `input_cols` ordinal for `phys_col`, inserting a deduplicated
  // `kScanCol` op at the end of the leading `kScanCol` prefix when absent.
  uint32_t EnsureScanCol(size_t phys_col,
                         AliasSetId alias_set = StageProgram::kInputAliasSet,
                         ErrorRegime regime = ErrorRegime::kStrict);

  // Appends a child row domain and returns its domain ID.
  uint32_t AddDomain(uint32_t parent, DomainKind kind);

  // Inserts `op` immediately before a trailing `kErrorBarrier` if present, or
  // appends it otherwise. Returns the inserted index.
  size_t AppendOpBeforeBarrier(StageProgram::Op op);
  bool InsertOp(size_t index, StageProgram::Op op);
  bool ReplaceOp(size_t index, StageProgram::Op op);
  bool EraseOp(size_t index);

  // Updates an existing trailing `kErrorBarrier`, or appends one on the
  // current final domain if missing.
  void SetBarrierMode(StageProgram::BarrierMode mode,
                      ErrorRegime regime = ErrorRegime::kStrict);

  [[nodiscard]] static AnalysisMask InvalidationFor(
      StageProgram::OpKind kind) noexcept;

  [[nodiscard]] AnalysisMask DirtyAnalyses() const noexcept {
    return dirty_analyses_;
  }
  void MarkClean(AnalysisMask mask) noexcept;
  [[nodiscard]] const StageProgram& Draft() const noexcept { return stage_; }

  // Returns the edited `StageProgram` iff `Valid()` holds.
  [[nodiscard]] std::optional<StageProgram> Commit() const;

 private:
  void Invalidate(AnalysisMask mask) noexcept;

  StageProgram stage_;
  AnalysisMask dirty_analyses_{AnalysisMask::kNone};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_IR_EDITOR_HPP
