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
  // U4b: 18 canonical first-class operation families unifying a single
  // pipeline (`Source -> Sink.Consume`) in one StageProgram container.
  enum class OpFamily : uint8_t {
    kScanCol = 0,         // scan.col
    kDecode = 1,          // decode
    kGather = 2,          // gather
    kMask = 3,            // mask.{and,or,not,andn,phi}
    kDomain = 4,          // domain.{filter,weight,expand}
    kCompact = 5,         // compact
    kConst = 6,           // const.{imm,frame,derived}
    kScalar = 7,          // scalar (alu/cmp/cast/in_range/lut/in_set/text/...)
    kKey = 8,             // key.{pack,norm}
    kHash = 9,            // hash(HashSpec)
    kRuntimeFilter = 10,  // rf.{apply,insert}
    kHashTable = 11,      // ht.{probe,upsert_hit,insert_build}
    kAgg = 12,            // agg.{update,finalize}
    kTopN = 13,           // topn.{fence,offer}
    kSwcScatter = 14,     // swc.scatter
    kOutStore = 15,       // out.store
    kCall = 16,           // call.{row,tile}
    kBarrier = 17,        // barrier (error.barrier, guard.assume)
  };
  static constexpr size_t kOpFamilyCount = 18;

  // Sub-operation tag stored in `Op::aux` for `OpKind::kMaskOp`.
  enum class MaskSubOp : uint32_t {
    kAnd = 0,
    kOr = 1,
    kNot = 2,
    kAndNot = 3,
    kPhi = 4,
  };

  // Enumerators 0..4 preserve their Wave B.3 names and numeric values.
  enum class OpKind : uint8_t {
    kScanCol = 0,       // Input column ref (scalar_id = input_cols idx, aux =
                        // AliasSetId).
    kFilter = 1,        // domain.filter: predicate frame -> fresh kSubset
                        // domain (scalar_id = frame idx 0, aux = root SSA id).
    kProject = 2,       // scalar: projection frame on current domain
                        // (scalar_id = frame idx, aux = root count >= 1).
    kErrorBarrier = 3,  // barrier: error-commit point before publication
                        // (aux = BarrierMode).
    kCallTile = 4,      // call.tile: generic tile builtin ABI call
                        // (scalar_id = ScalarFunctionId, aux = arity).
    kDecode = 5,        // decode: encoded TileColumnView -> flat/narrow.
    kGather = 6,        // gather: late-materialize via rowref/selection.
    kMaskOp = 7,        // mask.{and,or,not,andn,phi} (aux = MaskSubOp).
    kDomainWeight = 8,  // domain.weight -> fresh kWeighted domain.
    kDomainExpand = 9,  // domain.expand -> fresh kExpand domain (1:N).
    kCompact = 10,      // compact: dense active-lane compaction.
    kConst = 11,        // const.{imm,frame,derived} (prologue materialization).
    kKeyPack = 12,      // key.pack: equality key packing (K1b).
    kKeyNorm = 13,      // key.norm: order-preserving normalized key (K1a).
    kHash = 14,         // hash(HashSpec) (K14).
    kRfApply = 15,      // rf.apply: optional fresh kSubset domain.
    kRfInsert = 16,     // rf.insert: runtime-filter build insert.
    kHtProbe = 17,      // ht.probe: hash-table probe (K12/L15).
    kHtUpsertHit = 18,  // ht.upsert_hit: grouped-agg hit/miss probe (L11).
    kHtInsertBuild = 19,  // ht.insert_build: hash-join build insert.
    kAggUpdate = 20,      // agg.update: accumulator update (K4/K5/K13).
    kAggFinalize = 21,    // agg.finalize: optional fresh kGroup domain (L16).
    kTopnFence = 22,      // topn.fence: dynamic threshold filter (K8).
    kTopnOffer = 23,      // topn.offer: bounded heap/sink offer (K8).
    kSwcScatter = 24,     // swc.scatter: software write-combining partition.
    kOutStore = 25,       // out.store: DPS tile output store (L22).
    kCallRow = 26,        // call.row: per-row fallback call (aux = arity).
    kGuardAssume = 27,    // barrier: C14/S8 prologue WP guard assertion.
  };

  [[nodiscard]] static constexpr OpFamily FamilyOf(OpKind kind) noexcept {
    using enum OpKind;
    switch (kind) {
      case kScanCol:
        return OpFamily::kScanCol;
      case kDecode:
        return OpFamily::kDecode;
      case kGather:
        return OpFamily::kGather;
      case kMaskOp:
        return OpFamily::kMask;
      case kFilter:
      case kDomainWeight:
      case kDomainExpand:
        return OpFamily::kDomain;
      case kCompact:
        return OpFamily::kCompact;
      case kConst:
        return OpFamily::kConst;
      case kProject:
        return OpFamily::kScalar;
      case kKeyPack:
      case kKeyNorm:
        return OpFamily::kKey;
      case kHash:
        return OpFamily::kHash;
      case kRfApply:
      case kRfInsert:
        return OpFamily::kRuntimeFilter;
      case kHtProbe:
      case kHtUpsertHit:
      case kHtInsertBuild:
        return OpFamily::kHashTable;
      case kAggUpdate:
      case kAggFinalize:
        return OpFamily::kAgg;
      case kTopnFence:
      case kTopnOffer:
        return OpFamily::kTopN;
      case kSwcScatter:
        return OpFamily::kSwcScatter;
      case kOutStore:
        return OpFamily::kOutStore;
      case kCallTile:
      case kCallRow:
        return OpFamily::kCall;
      case kErrorBarrier:
      case kGuardAssume:
        return OpFamily::kBarrier;
    }
    return OpFamily::kBarrier;
  }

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
  // `root_mask` / `escape_root_mask` partition multi-root `kProject` outputs
  // (up to 64 roots) across pure SIMD vs Cut-3 CallEscape regions; `0` means
  // unpartitioned (all roots of ops in `[op_begin, op_end)`).
  struct KernelRegion {
    uint32_t op_begin{};
    uint32_t op_end{};
    uint32_t domain_in{};
    uint32_t domain_out{};
    uint32_t tile_rows{};
    CutReason entry_cut{CutReason::kNone};
    bool uses_k5b_window{false};
    uint64_t root_mask{0};
    uint64_t escape_root_mask{0};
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

  // Core loop-fusable StageProgram OpKinds executable inside EmitLoopRegion<W>.
  // Non-fusable ops (1:N expansion, weighted RLE domain, stateful sink-build /
  // scatter / heap, and prologue WP guard assertions) stay rejected by
  // `ValidFor` until their dedicated bindings land.
  [[nodiscard]] static constexpr bool IsLoopFusable(OpKind kind) noexcept {
    using enum OpKind;
    switch (kind) {
      case kScanCol:
      case kDecode:
      case kGather:
      case kMaskOp:
      case kFilter:
      case kCompact:
      case kConst:
      case kProject:
      case kKeyPack:
      case kKeyNorm:
      case kHash:
      case kRfApply:
      case kHtProbe:
      case kHtUpsertHit:
      case kHtInsertBuild:
      case kAggUpdate:
      case kAggFinalize:
      case kTopnFence:
      case kOutStore:
      case kCallTile:
      case kCallRow:
      case kErrorBarrier:
        return true;
      case kDomainWeight:
      case kDomainExpand:
      case kRfInsert:
      case kTopnOffer:
      case kSwcScatter:
      case kGuardAssume:
        return false;
    }
    return false;
  }

  // Builds a canonical StageProgram for a filter, projection, fused
  // filter+project, or reduce child-expression stage.
  [[nodiscard]] static StageProgram Build(
      const LambScalar* filter, std::span<const LambScalar* const> projections,
      std::span<const size_t> input_cols = {},
      std::span<const size_t> output_slots = {},
      std::span<const Passthrough> passthrough = {},
      ErrorRegime regime = ErrorRegime::kStrict);

  // Builds a canonical fused Filter -> Map/Project -> [KeyPack -> Hash ->
  // HtUpsertHit] -> AggUpdate* -> ErrorBarrier StageProgram.
  [[nodiscard]] static StageProgram BuildReduce(
      const LambScalar* filter, std::span<const LambScalar* const> projections,
      std::span<const uint32_t> agg_expr_indices, bool grouped = false,
      std::span<const size_t> input_cols = {}, size_t key_count = 0,
      ErrorRegime regime = ErrorRegime::kStrict);

  // K12 hash-table state layouts addressed by `kHtProbe` / `kHtInsertBuild`
  // (`Op::aux`).
  enum class HtLayout : uint32_t {
    kFlatAoS16 = 0,    // `FlatAoS16Slot` open-addressed INT64 slots.
    kDirectArray = 1,  // Dense offset `uint32_t heads[]` (DirectArrayJoin).
    kBitset = 2,       // Dense offset `uint64_t bits[]` (existence/semi/anti).
    kSingleton = 3,    // Single-key build table (SIMD equality compare).
    kSwiss16 = 4,      // 16-slot SIMD H2 tag-match (`SwissGroup16` ctrl[]).
  };
  // `kOutStore::aux` of a join-probe stage.
  enum class HtProbeOut : uint32_t {
    kHeads = 0,           // One head entry per lane (`SIZE_MAX` on miss).
    kPairs = 1,           // Hit lanes only: (probe ordinal, build row).
    kFirstHitExpand = 2,  // L15: 1st hit inline; 1:N overflow to continuation.
    kStarStep = 3,        // F1/L15: L1 u16 active-row probe step (star chain).
  };
  // Builds the canonical F1/L15 join-probe StageProgram:
  // `kScanCol(key) -> [kHash] -> kHtProbe(layout) -> [kCompact]
  // -> kOutStore(out) -> kErrorBarrier(kPerLane)`. 1:N chain expansion is
  // the caller's continuation region (L15 First-Hit Expand split).
  [[nodiscard]] static StageProgram BuildHtProbe(HtLayout layout,
                                                 HtProbeOut out);
  // Builds the canonical F2 join-build StageProgram:
  // `kScanCol(key) -> [kHash] -> kHtInsertBuild(layout) -> kErrorBarrier`.
  [[nodiscard]] static StageProgram BuildHtInsertBuild(HtLayout layout);

  // C1/C3: the 6 canonical encoded read kinds matching `TileEncoding` 1:1.
  enum class EncodedReadKind : uint8_t {
    kFlat = 0,
    kConst = 1,
    kDict = 2,
    kRle = 3,
    kForBp = 4,
    kRowRef = 5,
  };
  struct EncodedReadSpec {
    EncodedReadKind kind{EncodedReadKind::kFlat};
    uint8_t width_spec{8};  // Flat: bytes(8); Dict: code_bytes(1/2/4);
                            // ForBp: bit_width(0..64); RowRef: ref_bytes(4/8).
    bool is_f64{false};
    bool is_slice{false};
    bool is_unsigned{false};
    bool fastlanes{false};
    bool msb_first{false};
    bool has_nulls{false};
    bool const_is_null{false};
    // Optional ForBp runtime invariants (default false = read from runtime).
    bool unit_stride{false};
    bool zero_first_row{false};
    bool operator==(const EncodedReadSpec&) const = default;
  };
  // C15b: Encoded-domain single-column runtime filter descriptor (maps 1:1 to
  // `OpKind::kRfApply`).
  enum class EncodedRfKind : uint8_t {
    kNone = 0,
    kMinMax = 1,
    kBloomWord = 2,  // 64-bit word-blocked Bloom (+ optional [lo, hi] bounds)
    kDenseBits = 3,  // Dense LSB-first bitmap over [lo, hi]
  };
  struct EncodedRfSpec {
    uint8_t col_idx{0};
    EncodedRfKind kind{EncodedRfKind::kNone};
    bool has_bounds{false};
    bool operator==(const EncodedRfSpec&) const = default;
  };
  static constexpr size_t kMaxEncodedRfs = 8;

  // Builds an encoded-domain StageProgram with first-class `kScanCol` /
  // `kConst` / `kDecode` (Dict/ForBp/Rle) / `kGather` (RowRef) read ops
  // feeding optional `kMaskOp` (`active_mask`), `kFilter` / `kProject`,
  // optional `kRfApply`, and `kCompact` / `kOutStore`.
  [[nodiscard]] static StageProgram BuildEncoded(
      const LambScalar* filter, std::span<const LambScalar* const> projections,
      std::span<const EncodedReadSpec> read_specs,
      ErrorRegime regime = ErrorRegime::kStrict,
      std::span<const EncodedRfSpec> rf_specs = {},
      bool has_active_mask = false);

  // Structural validation independent of the backing LambScalar frames.
  [[nodiscard]] bool Valid() const noexcept;

  // Full validation against the backing filter and projection LambScalar
  // frames, including soundness of any kPostLoop kErrorBarrier. When
  // `agg_count > 0`, also permits exactly `agg_count` `kAggUpdate` ops with
  // sequential `scalar_id` values `0..agg_count - 1`. When `grouped` is true,
  // requires `agg_count > 0` and exactly one `kHtUpsertHit` (`scalar_id == 0`)
  // preceding the `kAggUpdate` ops.
  [[nodiscard]] bool ValidFor(const LambScalar* filter,
                              std::span<const LambScalar* const> projections,
                              size_t agg_count = 0,
                              bool grouped = false) const noexcept;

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
