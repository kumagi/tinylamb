/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_SSA_HPP
#define TINYLAMB_EXPRESSION_LAMB_SSA_HPP

#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/status_or.hpp"
#include "expression/lamb_facts.hpp"
#include "expression/stage_program.hpp"
#include "expression/state_ir.hpp"

namespace tinylamb {

// Unified, LLVM-free structured SSA intermediate representation for LambIR
// stages (P1-P5). Replaces per-operator ad-hoc emitters with a single
// lane-polymorphic SSA IR supporting:
//   - Scalar and explicit fixed-width SIMD values (`lanes ∈
//   {1,2,4,8,16,32,64}`)
//   - First-class AliasSetId provenance on every pointer value (automatic
//     LLVM `!alias.scope` / `!noalias` derivation with zero untagged memops)
//   - Structured regions (`Block`, `LoopTile`, `LoopWord64`, `LoopVec`,
//     `LoopWhile`, `LoopStateMachine` [AMAC], `LoopRun`, `If`)
//   - Orthogonal IR-to-IR passes: Lattice/Fold, GVN/DCE, LICM, L1 Micro-Buffer
//     Decoupled Fusion (A3-3), AMAC State-Machine Lowering (A5-1), Error
//     Barrier Sinking (A4-5), and Alias Domain Finalization (A7-4).

using SsaValueId = uint32_t;
using SsaRegionId = uint32_t;
using SsaInstId = uint32_t;

inline constexpr SsaValueId kInvalidSsaValue =
    std::numeric_limits<SsaValueId>::max();
inline constexpr SsaRegionId kInvalidSsaRegion =
    std::numeric_limits<SsaRegionId>::max();

enum class SsaScalarKind : uint8_t {
  kVoid = 0,
  kBool,    // i1
  kI8,      // i8 (signed)
  kI16,     // i16 (signed)
  kI32,     // i32 (signed)
  kI64,     // i64 (signed)
  kI128,    // i128 (signed)
  kU8,      // i8 (unsigned)
  kU16,     // i16 (unsigned)
  kU32,     // i32 (unsigned)
  kU64,     // i64 (unsigned)
  kF64,     // strict IEEE-754 double (fast-math strictly forbidden)
  kDec64,   // packed i64 fixed-point (scale in `SsaType::scale`)
  kDec128,  // packed i128 fixed-point (scale in `SsaType::scale`)
  kPtr,     // opaque pointer tagged with `SsaType::alias_set`
  kToken,   // effect / ordering / barrier token
};

struct SsaType {
  SsaScalarKind kind{SsaScalarKind::kVoid};
  uint8_t lanes{1};      // 1 = scalar; 2/4/8/16/32/64 = explicit SIMD vector.
  uint8_t scale{0};      // Decimal scale for kDec64/kDec128.
  uint8_t alias_set{0};  // Disjoint AliasDomain ID (1-based; 0 = untagged).

  [[nodiscard]] static constexpr SsaType Void() noexcept {
    return {SsaScalarKind::kVoid, 1, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType Bool(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kBool, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType I8(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kI8, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType I16(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kI16, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType I32(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kI32, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType I64(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kI64, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType I128(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kI128, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType U8(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kU8, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType U16(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kU16, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType U32(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kU32, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType U64(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kU64, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType F64(uint8_t w = 1) noexcept {
    return {SsaScalarKind::kF64, w, 0, 0};
  }
  [[nodiscard]] static constexpr SsaType Dec64(uint8_t s,
                                               uint8_t w = 1) noexcept {
    return {SsaScalarKind::kDec64, w, s, 0};
  }
  [[nodiscard]] static constexpr SsaType Ptr(uint8_t alias = 0) noexcept {
    return {SsaScalarKind::kPtr, 1, 0, alias};
  }
  [[nodiscard]] static constexpr SsaType Token() noexcept {
    return {SsaScalarKind::kToken, 1, 0, 0};
  }

  [[nodiscard]] constexpr bool IsVector() const noexcept { return lanes > 1; }
  [[nodiscard]] constexpr bool IsInt() const noexcept {
    return kind == SsaScalarKind::kI8 || kind == SsaScalarKind::kI16 ||
           kind == SsaScalarKind::kI32 || kind == SsaScalarKind::kI64 ||
           kind == SsaScalarKind::kI128 || kind == SsaScalarKind::kU8 ||
           kind == SsaScalarKind::kU16 || kind == SsaScalarKind::kU32 ||
           kind == SsaScalarKind::kU64 || kind == SsaScalarKind::kDec64 ||
           kind == SsaScalarKind::kDec128;
  }
  [[nodiscard]] constexpr bool IsUnsigned() const noexcept {
    return kind == SsaScalarKind::kU8 || kind == SsaScalarKind::kU16 ||
           kind == SsaScalarKind::kU32 || kind == SsaScalarKind::kU64;
  }
  [[nodiscard]] constexpr uint32_t ScalarBits() const noexcept {
    switch (kind) {
      case SsaScalarKind::kVoid:
      case SsaScalarKind::kToken:
        return 0;
      case SsaScalarKind::kBool:
        return 1;
      case SsaScalarKind::kI8:
      case SsaScalarKind::kU8:
        return 8;
      case SsaScalarKind::kI16:
      case SsaScalarKind::kU16:
        return 16;
      case SsaScalarKind::kI32:
      case SsaScalarKind::kU32:
        return 32;
      case SsaScalarKind::kI64:
      case SsaScalarKind::kU64:
      case SsaScalarKind::kF64:
      case SsaScalarKind::kDec64:
      case SsaScalarKind::kPtr:
        return 64;
      case SsaScalarKind::kI128:
      case SsaScalarKind::kDec128:
        return 128;
    }
    return 0;
  }
  [[nodiscard]] constexpr uint32_t ElemBytes() const noexcept {
    const uint32_t b = ScalarBits();
    return b == 0 ? 0 : (b + 7U) / 8U;
  }
  [[nodiscard]] constexpr SsaType WithLanes(uint8_t w) const noexcept {
    return {kind, w, scale, alias_set};
  }
  [[nodiscard]] constexpr SsaType Scalar() const noexcept {
    return WithLanes(1);
  }
  [[nodiscard]] constexpr SsaType WithAlias(uint8_t a) const noexcept {
    return {kind, lanes, scale, a};
  }
  [[nodiscard]] constexpr bool ValidLanes() const noexcept {
    return lanes == 1 || lanes == 2 || lanes == 4 || lanes == 8 ||
           lanes == 16 || lanes == 32 || lanes == 64;
  }
  bool operator==(const SsaType&) const = default;
};
static_assert(sizeof(SsaType) == 4);

enum class SsaCmpPred : uint8_t {
  kEq = 0,
  kNe,
  kSLt,
  kSLe,
  kSGt,
  kSGe,
  kULt,
  kULe,
  kUGt,
  kUGe,
  // Strict IEEE-754 ordered/unordered predicates (no fast-math flags).
  kOEq,
  kONe,
  kOLt,
  kOLe,
  kOGt,
  kOGe,
  kUEq,
  kUNe,
  kOrd,
  kUno,
};

enum class SsaCheckMode : uint8_t {
  kWrap = 0,        // Standard 2's complement wrapping (no nsw/nuw).
  kNsw = 1,         // Proven no signed overflow.
  kNuw = 2,         // Proven no unsigned overflow.
  kNswNuw = 3,      // Proven neither signed nor unsigned overflow.
  kCheckedOvf = 4,  // Emits overflow intrinsic and records SQL error bit.
};

enum class SsaBranchHint : uint8_t {
  kNone = 0,
  kLikely = 1,
  kUnlikely = 2,
};

// Exhaustive orthogonal instruction set for `LambSsaProgram`. Every ALU,
// comparison, cast, memory, and hash op is lane-polymorphic (`lanes = 1` or
// `lanes = W`).
enum class SsaOp : uint8_t {
  // --- Function arguments, constants, scratch, descriptor fields ---
  kArg = 0,        // Function argument `aux = param_idx`.
  kRegionArg,      // Induction variable (aux=0) or loop-carried phi (aux=1+k).
  kConstInt,       // Scalar or splat integer constant (`imm`).
  kConstF64,       // Scalar or splat IEEE-754 double bit pattern (`imm`).
  kConstNullPtr,   // Typed null pointer (`type = Ptr(alias)`).
  kAllocaScratch,  // Stack/L1 micro-buffer: `aux = elem_count`, `imm =
                   // elem_bytes`, `type = Ptr(alias)`.
  kDescLoad,       // Readonly descriptor load: `op[0] = desc_ptr`, `imm =
                   // byte_offset`, `type = loaded`.

  // --- Pointer & Memory ---
  kGep,   // Pointer arithmetic: `op[0] = base_ptr`, `op[1] = index`, `imm =
          // stride_bytes`.
  kLoad,  // Typed load (scalar or <W x T>): `op[0] = ptr`, `aux = align_bytes`.
  kLoadAt,   // Indexed load: `op[0] = base_ptr`, `op[1] = index`, `aux =
             // align_bytes`.
  kStore,    // Typed store: `op[0] = ptr`, `op[1] = val`, `aux = align_bytes`.
  kStoreAt,  // Indexed store: `op[0] = base_ptr`, `op[1] = index`, `op[2] =
             // val`, `aux = align_bytes`.
  kLoadBit,  // Bitmap bit(s) at row(s): `op[0] = bm_ptr`, `op[1] = row_idx` ->
             // Bool(W).
  kGather,   // Masked gather: `op[0] = base_ptr`, `op[1] = idx_vec`, `op[2] =
             // mask`, `op[3] = passthru`.
  kMaskedLoad,     // Contiguous masked vector load: `op[0]=base`, `op[1]=idx`,
                   // `op[2]=mask`, `op[3]=passthru`, `aux=align`.
  kMaskedStore,    // Contiguous masked vector store: `op[0]=base`, `op[1]=idx`,
                   // `op[2]=val`, `op[3]=mask`, `aux=align`.
  kCompressStore,  // AVX-512 vpcompress / AVX2 LUT / NEON tbl: `op[0] = dst`,
                   // `op[1] = cursor`, `op[2] = val_vec`, `op[3] = mask` ->
                   // new_cursor.
  kPrefetch,   // Software prefetch: `op[0] = ptr`, `aux = (for_write ? 1 : 0) |
               // (locality << 1)`.
  kIsNullPtr,  // `op[0] == nullptr` -> Bool(1).
  kIsNotNullPtr,  // `op[0] != nullptr` -> Bool(1).
  kPtrToInt,      // Alignment check only: `op[0]=ptr` -> I64(1).

  // --- Integer / Bitwise / Floating-Point ALU (all lane-polymorphic) ---
  kAdd,
  kSub,
  kMul,
  kSignedMulHi64,  // Signed 64x64 -> high 64 bits (scalar or <W x i64>).
  kSDiv,
  kSRem,
  kUDiv,
  kURem,
  kNeg,
  kAbs,
  kAnd,
  kOr,
  kXor,
  kNot,
  kShl,
  kLShr,
  kAShr,
  kFshl,  // Funnel shift left: `op[0]=hi`, `op[1]=lo`, `op[2]=shift`.
  kFshr,  // Funnel shift right: `op[0]=hi`, `op[1]=lo`, `op[2]=shift`.
  kPopcnt,
  kCttz,  // Count trailing zeros (`imm = is_zero_undef ? 1 : 0`).
  kCtlz,  // Count leading zeros (`imm = is_zero_undef ? 1 : 0`).
  kBlsr,  // Clear lowest set bit: `x & (x - 1)`.
  kByteSwap,
  kFAdd,
  kFSub,
  kFMul,
  kFDiv,
  kFNeg,
  kFAbs,
  kFSqrt,
  kFFloor,
  kFCeil,
  kFTrunc,
  kFRound,
  kIsFinite,  // IEEE-754 finite test on i64 bits -> Bool(W).
  kIsInf,     // IEEE-754 inf test on i64 bits -> Bool(W).
  kIsNaN,     // IEEE-754 NaN test on f64 -> Bool(W).

  // --- Comparisons, Selection, Casts, Vector Shuffles ---
  kICmp,     // `cmp_pred`, `op[0]`, `op[1]` -> Bool(W).
  kFCmp,     // `cmp_pred`, `op[0]`, `op[1]` -> Bool(W).
  kInRange,  // `op[0]=val`, `op[1]=lo`, `op[2]=hi`, `aux=flags` -> Bool(W).
  kSelect,   // `op[0]=cond`, `op[1]=true_val`, `op[2]=false_val`.
  kSExt,
  kZExt,
  kTrunc,
  kSIToFP,
  kUIToFP,
  kFPToSI,
  kBitCast,
  kSplat,         // Broadcast scalar `op[0]` to `type.lanes`.
  kIota,          // Vector step `{op[0], op[0]+1, ..., op[0]+W-1}` in `type`.
  kExtractLane,   // Extract scalar lane `aux` from vector `op[0]`.
  kInsertLane,    // Insert scalar `op[1]` at lane `aux` in vector `op[0]`.
  kDeinterleave,  // Extract even (`aux=0`) or odd (`aux=1`) lanes from <2W>.
  kBitMask,       // Pack `<W x i1>` mask `op[0]` to integer bitmask
                  // `U64(1)`/`U32(1)`.
  kReduceAdd,     // Horizontal vector integer sum -> scalar.
  kReduceOr,      // Horizontal vector bitwise/bool OR -> scalar.
  kReduceAnd,     // Horizontal vector bitwise/bool AND -> scalar.
  kReduceSMin,    // Horizontal signed integer min -> scalar.
  kReduceSMax,    // Horizontal signed integer max -> scalar.
  kReduceFMin,    // Horizontal strict ordered float min -> scalar.
  kReduceFMax,    // Horizontal strict ordered float max -> scalar.

  // --- Unified Database Primitives (lane-polymorphic where applicable) ---
  kHashInt64,      // Canonical K14 SplitMix64 finalizer (scalar or <W x i64>).
  kHashCombine64,  // Canonical K14 HashCombine64 (scalar or <W x i64>).
  // Compares two 16-byte inline `StringSlice` values (`sizeof == 16`,
  // `length@0`, `prefix@4`, `tail@8`) passed as `I128(W)` -> `Bool(W)`.
  // PRECONDITION: ONLY sound for inline slices (`length <= 12`,
  // `StringSlice::kInlineLimit`) with zero-padded trailing bytes
  // `[4 + length, 16)` (`StringSlice::IsZeroPadded() == true`). Passing
  // pointer-backed slices (`length > 12`) or non-zero-padded inline tails is
  // unsound.
  kSliceEq16,
  // Canonical BlockedBloomRuntimeFilter::WordMask(uint64_t z):
  // `(1ULL << (z & 63)) | (1ULL << ((z >> 6) & 63)) |
  //  (1ULL << ((z >> 12) & 63))` (scalar or `<W x i64>` / `<W x u64>`).
  kBloomWordMask,
  kSwissTagMatch16,  // Portable <16 x i8> SIMD H2 tag/empty match -> U16
                     // bitmask.
  kFastLanesUnpack,  // FastLanes 1024-value LE bitpack decode (`op[0]=packed`,
                     // `op[1]=row`, `op[2]=base`, `op[3]=stride`,
                     // `aux=bit_width`).
  kBitUnpack,        // Scalar packed-column bit unpack (`op[0]=codes`,
                     // `op[1]=idx`, `op[2]=bytes`, `op[3]=last`, `aux=bits`,
                     // `flags=(msb?1)|(bounds?2)|(fastlanes?4)`).
  kSimdByteLut16,    // 16-byte SIMD pshufb/tbl1 lookup (`op[0]=tbl16`,
                     // `op[1]=idx`).
  kExactF64WinStep,  // K5b 2/3-limb register window accumulate step.
  kTwoSumAdd,  // Knuth TwoSum exactness check: returns `{sum_bits, ok_bit}` via
               // aux.

  // --- Structured Control, Regions, Errors, Runtime Calls ---
  kRegion,  // Executes `sub_region` (`Loop*` or `If`), yielding `results`.
  kRegionResult,   // Secondary result `aux` of a multi-result `kRegion`
                   // (`op[0]`).
  kYield,          // Terminates current region with `operands` as loop-next /
                   // if-result.
  kBreakIf,        // Early exit from `kLoopWhile` / `kLoopVec`: `op[0]=cond`,
                   // `op[1..]=yields`.
  kErrorAccum,     // `op[0] | (op[1] & op[2])` (err_acc | (active & lane_err)).
  kErrorBarrier,   // `op[0]=err_flag`, `op[1]=bail_ret_val`, `aux=BarrierMode`.
  kGuardAssume,    // `llvm.assume(op[0])`.
  kCallBc,         // Call embedded bitcode helper `symbols[aux]` (inlined at
                   // Tier A/B).
  kCallCold,       // Call external `preserve_most` + `cold` helper
                   // `symbols[aux]`.
  kCallInternal,   // Call module-internal helper `helpers[aux]`.
  kConstTablePtr,  // Address of module-private constant u32 table
                   // `const_tables[aux]`.
  kReturn,         // Function return `op[0]` (or `{op[0], op[1]}` / void).
};

enum class SsaRegionKind : uint8_t {
  kBlock = 0,   // Straight-line block (function entry or helper block).
  kLoopTile,    // Outer L1/L2 tile loop `[begin, end)` step `tile_rows`.
  kLoopWord64,  // 64-row strip-mined loop `[begin, full_end)` step 64.
  kLoopVec,     // Counted loop `[begin, end)` step `lanes` (1..64).
  kLoopWhile,   // General while loop (cond evaluated in body via kBreakIf).
  kLoopStateMachine,  // A5-1 AMAC ring state machine (`amac_ring_size`,
                      // `stages`).
  kLoopRun,           // A2-4 RLE run-weighted loop.
  kIf,  // Structured conditional (`then_region`, optional `else_region`).
};

struct SsaAliasDomain {
  uint8_t id{0};  // 1-based; distinct IDs are mutually `!noalias`.
  std::string name;
  bool readonly{false};
  bool exact_call_group{false};
  // True only when backing memory is immutable for the entire process/program
  // lifetime (never re-bound or mutated between batch calls). Required for
  // LLVM `!invariant.load` (M3/M13).
  bool immutable_lifetime{false};
  bool operator==(const SsaAliasDomain&) const = default;
};

struct SsaParam {
  std::string name;
  SsaType type;
  uint32_t align{0};
  uint32_t deref_bytes{0};
  bool nonnull{false};
  bool noalias{false};
  bool readonly{false};
  bool writeonly{false};
  bool nocapture{true};
  bool no_undef{false};
  bool operator==(const SsaParam&) const = default;
};

enum class SsaMemLocality : uint8_t {
  kAuto = 0,
  kSequential,
  kIrregular,
  kChained,
};

struct SsaInst {
  SsaOp op{SsaOp::kArg};
  SsaType type{SsaType::Void()};
  SsaCheckMode check_mode{SsaCheckMode::kWrap};
  SsaCmpPred cmp_pred{SsaCmpPred::kEq};
  SsaBranchHint branch_hint{SsaBranchHint::kNone};
  uint8_t flags{0};  // Op-specific flags (e.g., bit0=nuw_step, bit1=no_unroll).
  SsaMemLocality locality{SsaMemLocality::kAuto};
  uint32_t op_begin{0};
  uint32_t op_count{0};
  uint32_t aux{0};
  SsaRegionId sub_region{kInvalidSsaRegion};
  int64_t imm{0};

  [[nodiscard]] bool HasSideEffect() const noexcept;
  [[nodiscard]] bool IsPure() const noexcept;
  [[nodiscard]] bool IsTerminator() const noexcept {
    return op == SsaOp::kYield || op == SsaOp::kReturn;
  }
  bool operator==(const SsaInst&) const = default;
};

enum class SsaLoopRole : uint8_t {
  kDefault = 0,
  kReduction,
  kTinyConstTrip,
  kAmacRing,
};

enum class SsaWorkingSetRegime : uint8_t {
  kAuto = 0,
  kFitsL3Serial,
  kExceedsL3Amac,
};

inline constexpr size_t kDefaultL3PerCoreBytes = 2ULL * 1024ULL * 1024ULL;

struct SsaWorkingSetDispatch {
  size_t working_set_bytes{0};
  size_t l3_per_core_bytes{kDefaultL3PerCoreBytes};
  SsaWorkingSetRegime regime{SsaWorkingSetRegime::kAuto};
};

[[nodiscard]] constexpr SsaWorkingSetRegime ResolveWorkingSetRegime(
    const SsaWorkingSetDispatch& ws) noexcept {
  if (ws.regime != SsaWorkingSetRegime::kAuto) return ws.regime;
  if (ws.working_set_bytes > ws.l3_per_core_bytes) {
    return SsaWorkingSetRegime::kExceedsL3Amac;
  }
  return SsaWorkingSetRegime::kFitsL3Serial;
}

struct SsaRegion {
  SsaRegionKind kind{SsaRegionKind::kBlock};
  SsaRegionId parent{kInvalidSsaRegion};
  std::string tag;
  uint8_t lanes{1};
  uint32_t tile_rows{0};
  uint32_t trip_hint{0};  // Emits `llvm.loop.estimated_trip_count` when > 0.
  uint8_t amac_ring_size{0};  // A5-1 ring depth (e.g. 8) for kLoopStateMachine.
  SsaLoopRole loop_role{SsaLoopRole::kDefault};
  bool disable_vec_unroll{false};
  bool nuw_step{true};
  bool pre_lowered_ring{false};  // L29 group pipeline lowered into `insts`.
  bool l25_amac_loop{false};     // L25 auto-AMAC loop (!"tinylamb.l25.amac").
  bool l25_mbuf_loop{false};  // L25 micro-buffer loop (!"tinylamb.l25.mbuf").
  SsaBranchHint branch_hint{SsaBranchHint::kNone};

  // For `kLoop*`: `begin`, `end`, `step` (optional), and initial values of
  // loop-carried phis. For `kIf`: `cond` in `loop_begin`.
  SsaValueId loop_begin{kInvalidSsaValue};
  SsaValueId loop_end{kInvalidSsaValue};
  SsaValueId loop_step{kInvalidSsaValue};
  std::vector<SsaValueId> carried_inits;
  std::vector<SsaType> result_types;

  // Ordered instructions belonging to this region.
  std::vector<SsaInstId> insts;

  // For `kIf`: `else_region` holds the false branch (may be kInvalidSsaRegion).
  // For `kLoopStateMachine`: `sub_stages` holds S0..S_{K-1} stage regions.
  SsaRegionId else_region{kInvalidSsaRegion};
  std::vector<SsaRegionId> sub_stages;

  // L26 (Stage D of L25): optional runtime working-set byte count SSA value
  // compared against `l3_per_core_bytes` to dispatch between serial/SIMD and
  // AMAC ring variants.
  SsaValueId working_set_bytes_val{kInvalidSsaValue};
  uint64_t l3_per_core_bytes{kDefaultL3PerCoreBytes};

  // L8a: optional caller-supplied 64B-aligned scratch arena carved via
  // `kGep(base, byte_off, stride=1)` instead of entry-stack `kAllocaScratch`.
  SsaValueId amac_scratch_base{kInvalidSsaValue};
  uint32_t amac_scratch_capacity{0U};
  uint8_t amac_scratch_alias{0U};

  bool operator==(const SsaRegion&) const = default;
};

struct SsaExternalCallSpec {
  std::string name;
  std::string fallback_name;  // Used when `.bc` is unavailable or on Tier D.
  SsaType ret_type;
  std::vector<SsaType> arg_types;
  bool is_bc{false};
  bool preserve_most{false};
  bool readonly{false};
  bool no_sync_no_free{true};
  uint8_t alias_group{0};  // Alias domain affected by this call (0 = none).
  std::vector<uint8_t> readonly_args{};
  std::vector<uint8_t> nonnull_args{};
  SsaType ret_type2{SsaType::Void()};
  // 0 = derive from `readonly`; 1 = pure none; 2 = Ref/Ref;
  // 3 = ModRef/Ref/ModRef/ModRef (write_arg_read_other);
  // 4 = ModRef/Ref/ModRef (numeric_ptr);
  // 5 = ModRef/ModRef/ModRef (arena_alloc);
  // 6 = ModRef/ModRef/ModRef/ModRef (arena_alloc_errno).
  uint8_t mem_mode{0};
  std::vector<uint8_t> nocapture_args{};
  bool noalias_outputs{false};
  bool noalias_in_and_out{false};
  bool operator==(const SsaExternalCallSpec&) const = default;
};

struct SsaConstTable {
  std::string name;
  std::vector<uint32_t> words{};
  std::vector<uint64_t> words64{};
  std::vector<uint8_t> bytes{};
  std::vector<double> doubles{};
  // Non-sentinel => 16B constant `StringSlice` `{i32 slice_len, [4 x i8] bytes,
  // ptr @const_tables[slice_target] + slice_offset}`.
  uint32_t slice_target{UINT32_MAX};
  uint32_t slice_offset{0};
  uint32_t slice_len{0};
  uint8_t alias_set{0};
  bool is_mutable{false};
  bool operator==(const SsaConstTable&) const = default;
};

// S11: StringSlice length/representation classification for sound fast paths
// (e.g. L28 `kSliceEq16` requires `kInline12ZeroPadded` or `kFixedLen <= 12`
// with zero-padded tail).
enum class SsaSliceLenClass : uint8_t {
  kUnknown = 0,
  kInline12ZeroPadded = 1,
  kFixedLen = 2,
  kGeneral = 3,
};

// S11: per-value or per-input-slot semantic fact summary carried on
// `LambSsaProgram::facts`. Reuses `NullState` (`kNotNull`, `kMayNull`,
// `kAlwaysNull`), `IntRange`, `DoubleRange`, and `FactStrength` from
// `lamb_facts.hpp`. Each field tracks its own `FactStrength` so `kGuarded`
// facts can never be silently laundered into `kProven`.
struct SsaFact {
  NullState null_state{NullState::kMayNull};
  FactStrength null_strength{FactStrength::kNone};
  IntRange int_range{IntRange::Full()};
  FactStrength int_range_strength{FactStrength::kNone};
  DoubleRange double_range{DoubleRange::Full()};
  FactStrength double_range_strength{FactStrength::kNone};
  SsaSliceLenClass slice_len_class{SsaSliceLenClass::kUnknown};
  uint32_t fixed_slice_len{0};
  FactStrength slice_strength{FactStrength::kNone};
  bool unique_keys{false};
  FactStrength unique_strength{FactStrength::kNone};

  [[nodiscard]] bool HasAny() const noexcept;
  [[nodiscard]] static SsaFact Meet(const SsaFact& a,
                                    const SsaFact& b) noexcept;
  bool operator==(const SsaFact&) const noexcept = default;
};

struct SsaValueFact {
  SsaValueId value_id{kInvalidSsaValue};
  SsaFact fact{};
  bool operator==(const SsaValueFact&) const noexcept = default;
};

struct SsaSlotFact {
  uint32_t param_idx{0};
  SsaFact fact{};
  bool operator==(const SsaSlotFact&) const noexcept = default;
};

// S11: declarative semantic fact table attached to `LambSsaProgram`.
struct SsaFactTable {
  std::vector<SsaValueFact> value_facts;
  std::vector<SsaSlotFact> slot_facts;

  [[nodiscard]] bool Empty() const noexcept {
    return value_facts.empty() && slot_facts.empty();
  }
  void Clear() noexcept {
    value_facts.clear();
    slot_facts.clear();
  }
  void SetValueFact(SsaValueId id, const SsaFact& fact);
  void MeetValueFact(SsaValueId id, const SsaFact& fact);
  [[nodiscard]] const SsaFact* FindValueFact(SsaValueId id) const noexcept;
  void SetSlotFact(uint32_t param_idx, const SsaFact& fact);
  void MeetSlotFact(uint32_t param_idx, const SsaFact& fact);
  [[nodiscard]] const SsaFact* FindSlotFact(uint32_t param_idx) const noexcept;
  [[nodiscard]] static SsaFactTable Meet(const SsaFactTable& a,
                                         const SsaFactTable& b);
  bool operator==(const SsaFactTable&) const noexcept = default;
};

struct LambSsaProgram {
  std::string fn_name;
  std::string alias_domain_name;
  SsaType return_type{SsaType::Void()};
  SsaType return_type2{SsaType::Void()};  // Non-void => `{ret1, ret2}` struct.
  bool is_explicit_simd{false};  // Selects Tier A-Vec vs Tier A-Scalar.
  bool is_internal{false};       // InternalLinkage helper inside a module.
  bool use_c_cc{false};          // Keep default C calling conv on internal fn.
  bool no_inline{false};
  bool cold{false};
  bool preserve_most{false};
  bool disable_loop_vec{false};
  bool no_sync_no_free{false};
  bool preserve_order{false};  // L25 precondition 5: preserve row output order.
  // 0 = default; 1..4 = GroupAgg modes; 5 = Ref/Ref; 6 = Ref/ModRef;
  // 7 = ModRef/Ref; 8 = ModRef/ModRef (no inaccessible).
  uint8_t fn_mem_mode{0};
  uint16_t prefer_vec_width{0};
  std::vector<uint8_t> out_alias_ids{};
  uint8_t arena_alias_id{0};
  std::vector<SsaParam> params;
  std::vector<SsaAliasDomain> alias_domains;
  std::vector<SsaExternalCallSpec> call_specs;
  std::vector<SsaConstTable> const_tables;
  std::vector<LambSsaProgram> helpers;
  std::vector<SsaInst> insts;
  std::vector<SsaValueId> operand_pool;
  std::vector<SsaRegion> regions;
  SsaRegionId entry_region{0};
  SsaFactTable facts{};

  [[nodiscard]] std::span<const SsaValueId> Operands(
      SsaInstId id) const noexcept {
    const auto& inst = insts[id];
    return std::span<const SsaValueId>(operand_pool.data() + inst.op_begin,
                                       inst.op_count);
  }
  [[nodiscard]] SsaValueId Operand(SsaInstId id, size_t idx) const noexcept {
    return operand_pool[insts[id].op_begin + idx];
  }
  [[nodiscard]] const SsaAliasDomain* FindAliasDomain(
      uint8_t id) const noexcept {
    for (const auto& d : alias_domains) {
      if (d.id == id) return &d;
    }
    return nullptr;
  }
  [[nodiscard]] bool Empty() const noexcept { return regions.empty(); }
};

// Fluent builder for constructing well-typed `LambSsaProgram` instances.
class LambSsaBuilder {
 public:
  LambSsaBuilder(std::string fn_name, SsaType ret_type,
                 std::string alias_domain = "tl_ssa");

  // Registers a disjoint alias domain (1-based ID; distinct IDs are
  // `!noalias`).
  uint8_t AddAliasDomain(std::string name, bool readonly = false,
                         bool exact_call_group = false,
                         bool immutable_lifetime = false);

  // Appends a function parameter and returns its SSA value in `entry_region`.
  SsaValueId AddParam(SsaParam param);

  // Registers an external `.bc` or cold helper call signature.
  uint32_t AddCallSpec(SsaExternalCallSpec spec);

  // Registers a module-private constant u32 or u64 table and returns its index.
  uint32_t AddConstTable(std::string name, std::vector<uint32_t> words,
                         uint8_t alias_set = 0);
  uint32_t AddConstTable64(std::string name, std::vector<uint64_t> words,
                           uint8_t alias_set = 0, bool is_mutable = false);
  uint32_t AddConstTableBytes(std::string name, std::vector<uint8_t> bytes,
                              uint8_t alias_set = 0);
  uint32_t AddConstTableF64(std::string name, std::vector<double> doubles,
                            uint8_t alias_set = 0);
  // Registers a 16B constant `StringSlice` pointing at `target_table_idx +
  // byte_offset` (payload length > StringSlice::kInlineLimit).
  uint32_t AddConstSlice(std::string name, uint32_t target_table_idx,
                         uint32_t byte_offset, uint32_t len,
                         std::span<const uint8_t> prefix4,
                         uint8_t alias_set = 0);

  // Registers an internal helper function inside this module.
  uint32_t AddHelper(LambSsaProgram helper);

  [[nodiscard]] SsaRegionId CurrentRegion() const noexcept { return cur_reg_; }
  void SetRegion(SsaRegionId r) noexcept { cur_reg_ = r; }
  void SetInstLocality(SsaValueId id, SsaMemLocality loc) noexcept {
    if (id < prog_.insts.size()) prog_.insts[id].locality = loc;
  }

  SsaValueId Emit(SsaOp op, SsaType type, std::span<const SsaValueId> ops = {},
                  int64_t imm = 0, uint32_t aux = 0,
                  SsaCheckMode check = SsaCheckMode::kWrap,
                  SsaCmpPred pred = SsaCmpPred::kEq,
                  SsaBranchHint hint = SsaBranchHint::kNone, uint8_t flags = 0);

  // Shorthand value constructors (lane-polymorphic via `w` or operand width).
  SsaValueId ConstI(SsaType ty, int64_t v);
  SsaValueId ConstI64(int64_t v, uint8_t w = 1) {
    return ConstI(SsaType::I64(w), v);
  }
  SsaValueId ConstI32(int32_t v, uint8_t w = 1) {
    return ConstI(SsaType::I32(w), v);
  }
  SsaValueId ConstU8(uint8_t v, uint8_t w = 1) {
    return ConstI(SsaType::U8(w), v);
  }
  SsaValueId ConstBool(bool v, uint8_t w = 1) {
    return ConstI(SsaType::Bool(w), v ? 1 : 0);
  }
  SsaValueId ConstF64(double v, uint8_t w = 1);
  SsaValueId ConstNullPtr(uint8_t alias = 0) {
    return Emit(SsaOp::kConstNullPtr, SsaType::Ptr(alias));
  }
  SsaValueId AllocaScratch(SsaType elem_ty, uint32_t count, uint8_t alias_set);
  SsaValueId DescLoad(SsaValueId desc_ptr, uint32_t byte_off, SsaType ty,
                      bool is_volatile = false);
  SsaValueId Gep(SsaValueId base, SsaValueId index, uint32_t stride_bytes,
                 bool non_inbounds_freeze = false);
  SsaValueId Load(SsaValueId ptr, SsaType ty, uint32_t align = 0,
                  bool is_volatile = false);
  SsaValueId LoadAt(SsaValueId base, SsaValueId index, SsaType ty,
                    uint32_t align = 0, bool is_volatile = false,
                    bool nofpclass = false);
  void Store(SsaValueId ptr, SsaValueId val, uint32_t align = 0);
  void StoreAt(SsaValueId base, SsaValueId index, SsaValueId val,
               uint32_t align = 0);
  SsaValueId LoadBit(SsaValueId bm_ptr, SsaValueId row, uint8_t w = 1,
                     bool maybe_absent = false, bool rotate = false);
  SsaValueId Gather(SsaValueId base, SsaValueId idx, SsaValueId mask,
                    SsaValueId pass_thru, SsaType out_ty, uint32_t align = 0,
                    bool byte_indexed = false);
  SsaValueId MaskedLoad(SsaValueId base, SsaValueId index, SsaValueId mask,
                        SsaValueId pass_thru, SsaType out_ty,
                        uint32_t align = 0);
  void MaskedStore(SsaValueId base, SsaValueId index, SsaValueId val,
                   SsaValueId mask, uint32_t align = 0);
  SsaValueId IsNullPtr(SsaValueId ptr);
  SsaValueId IsNotNullPtr(SsaValueId ptr);
  SsaValueId PtrToInt(SsaValueId ptr);
  void Prefetch(SsaValueId ptr, bool for_write = false, uint8_t locality = 1);

  SsaValueId Add(SsaValueId a, SsaValueId b,
                 SsaCheckMode mode = SsaCheckMode::kWrap);
  SsaValueId Sub(SsaValueId a, SsaValueId b,
                 SsaCheckMode mode = SsaCheckMode::kWrap);
  SsaValueId Mul(SsaValueId a, SsaValueId b,
                 SsaCheckMode mode = SsaCheckMode::kWrap);
  SsaValueId SignedMulHi64(SsaValueId a, SsaValueId b);
  SsaValueId SDiv(SsaValueId a, SsaValueId b);
  SsaValueId SRem(SsaValueId a, SsaValueId b);
  SsaValueId UDiv(SsaValueId a, SsaValueId b);
  SsaValueId URem(SsaValueId a, SsaValueId b);
  SsaValueId Neg(SsaValueId a);
  SsaValueId Abs(SsaValueId a);
  SsaValueId And(SsaValueId a, SsaValueId b);
  SsaValueId Or(SsaValueId a, SsaValueId b);
  SsaValueId LAnd(SsaValueId a, SsaValueId b);
  SsaValueId LOr(SsaValueId a, SsaValueId b);
  SsaValueId Xor(SsaValueId a, SsaValueId b);
  SsaValueId Not(SsaValueId a);
  SsaValueId Shl(SsaValueId a, SsaValueId b);
  SsaValueId LShr(SsaValueId a, SsaValueId b);
  SsaValueId AShr(SsaValueId a, SsaValueId b);
  SsaValueId Fshl(SsaValueId hi, SsaValueId lo, SsaValueId shift);
  SsaValueId Fshr(SsaValueId hi, SsaValueId lo, SsaValueId shift);
  SsaValueId ICmp(SsaCmpPred pred, SsaValueId a, SsaValueId b);
  SsaValueId FCmp(SsaCmpPred pred, SsaValueId a, SsaValueId b);
  SsaValueId InRange(SsaValueId x, SsaValueId lo, SsaValueId hi, uint8_t flags);
  SsaValueId Select(SsaValueId cond, SsaValueId t, SsaValueId f);
  SsaValueId ZExt(SsaValueId a, SsaType dst);
  SsaValueId SExt(SsaValueId a, SsaType dst);
  SsaValueId Trunc(SsaValueId a, SsaType dst);
  SsaValueId SIToFP(SsaValueId a, SsaType dst);
  SsaValueId UIToFP(SsaValueId a, SsaType dst);
  SsaValueId FPToSI(SsaValueId a, SsaType dst);
  SsaValueId BitCast(SsaValueId a, SsaType dst);
  SsaValueId FAdd(SsaValueId a, SsaValueId b);
  SsaValueId FSub(SsaValueId a, SsaValueId b);
  SsaValueId FMul(SsaValueId a, SsaValueId b);
  SsaValueId FDiv(SsaValueId a, SsaValueId b);
  SsaValueId FNeg(SsaValueId a);
  SsaValueId FAbs(SsaValueId a);
  SsaValueId FSqrt(SsaValueId a);
  SsaValueId FFloor(SsaValueId a);
  SsaValueId FCeil(SsaValueId a);
  SsaValueId FTrunc(SsaValueId a);
  SsaValueId FRound(SsaValueId a);
  SsaValueId ByteSwap(SsaValueId a);
  SsaValueId IsFinite(SsaValueId a);
  SsaValueId IsInf(SsaValueId a);
  SsaValueId IsNaN(SsaValueId a);
  SsaValueId Splat(SsaValueId scalar, uint8_t lanes);
  SsaValueId Iota(SsaValueId base, SsaType vec_ty);
  SsaValueId ExtractLane(SsaValueId vec, uint32_t lane, SsaType elem_ty);
  SsaValueId InsertLane(SsaValueId vec, SsaValueId elem, uint32_t lane);
  SsaValueId Deinterleave(SsaValueId vec_2w, bool odd);
  SsaValueId BitMask(SsaValueId mask_vec, SsaType dst);
  SsaValueId Popcnt(SsaValueId x);
  SsaValueId Cttz(SsaValueId x, bool is_zero_undef = true);
  SsaValueId Ctlz(SsaValueId x, bool is_zero_undef = false);
  SsaValueId Blsr(SsaValueId x);
  SsaValueId SwissTagMatch16(SsaValueId ctrl16, SsaValueId tag16);
  SsaValueId SimdByteLut16(SsaValueId tbl16, SsaValueId idx);
  SsaValueId FastLanesUnpack(SsaValueId packed, SsaValueId row, SsaValueId base,
                             SsaValueId stride, uint8_t bit_width,
                             SsaType out_ty);
  SsaValueId FastLanesUnpackDynamic(SsaValueId packed, SsaValueId row,
                                    SsaValueId base, SsaValueId stride,
                                    SsaValueId bit_width, bool small_fl,
                                    SsaType out_ty);
  SsaValueId ForBpUnpack(SsaValueId packed, SsaValueId row, SsaValueId base,
                         SsaValueId stride, uint8_t bit_width, bool fastlanes,
                         bool msb_first, SsaType out_ty);
  SsaValueId BitUnpack(SsaValueId codes, SsaValueId idx, SsaValueId bytes,
                       SsaValueId last, uint8_t bits, bool msb_first,
                       bool bounds_checked, bool fastlanes);
  SsaValueId ReduceAdd(SsaValueId vec);
  SsaValueId ReduceOr(SsaValueId vec);
  SsaValueId ReduceAnd(SsaValueId vec);
  SsaValueId ReduceSMin(SsaValueId vec);
  SsaValueId ReduceSMax(SsaValueId vec);
  SsaValueId ReduceFMin(SsaValueId vec);
  SsaValueId ReduceFMax(SsaValueId vec);
  SsaValueId HashInt64(SsaValueId key);
  SsaValueId HashCombine64(SsaValueId h1, SsaValueId h2);
  // Precondition: both operands are `I128(W)` holding inline zero-padded
  // `StringSlice` values (`length <= 12`, `IsZeroPadded() == true`).
  SsaValueId SliceEq16(SsaValueId lhs, SsaValueId rhs);
  // Matches `BlockedBloomRuntimeFilter::WordMask(uint64_t)` bit-for-bit on
  // scalar or `<W x i64>` / `<W x u64>`.
  SsaValueId BloomWordMask(SsaValueId hash);
  std::array<SsaValueId, 6> ExactF64WinStep(SsaValueId bits, SsaValueId keep,
                                            SsaValueId w0,
                                            const std::array<SsaValueId, 6>& st,
                                            bool two_limb = false,
                                            bool split_oow = false);
  SsaValueId TwoSumAdd(SsaValueId a_f64, SsaValueId b_f64);
  std::pair<SsaValueId, SsaValueId> TwoSumAddPair(SsaValueId a_f64,
                                                  SsaValueId b_f64);
  SsaValueId RegionResult(SsaValueId primary_id, uint32_t idx, SsaType ty);
  SsaValueId CompressStore(SsaValueId dst, SsaValueId cursor, SsaValueId vec,
                           SsaValueId mask, bool exact_bounds = false);
  SsaValueId CallBc(uint32_t spec_id, std::span<const SsaValueId> args);
  SsaValueId CallCold(uint32_t spec_id, std::span<const SsaValueId> args);
  std::pair<SsaValueId, SsaValueId> CallCold2(uint32_t spec_id,
                                              std::span<const SsaValueId> args);
  SsaValueId CallInternal(uint32_t helper_idx, std::span<const SsaValueId> args,
                          SsaType ret_ty = SsaType::Void(),
                          bool tail_call = false);
  SsaValueId ConstTablePtr(uint32_t table_idx, uint8_t alias_set = 0);

  // Structured region builders:
  // Creates a counted loop `[begin, end)` with step `lanes` and loop-carried
  // state `inits`. Returns the region's final yielded values.
  struct LoopHandle {
    SsaRegionId region{kInvalidSsaRegion};
    SsaValueId iv{kInvalidSsaValue};
    std::vector<SsaValueId> carried;
  };
  LoopHandle BeginLoop(SsaRegionKind kind, std::string tag, SsaValueId begin,
                       SsaValueId end, std::span<const SsaValueId> inits,
                       uint8_t lanes = 1, uint32_t tile_rows = 0,
                       uint32_t trip_hint = 0, bool nuw_step = true,
                       bool disable_vec_unroll = false);
  LoopHandle BeginWhile(std::string tag, std::span<const SsaValueId> inits,
                        uint32_t trip_hint = 0,
                        bool disable_vec_unroll = true) {
    return BeginLoop(SsaRegionKind::kLoopWhile, std::move(tag),
                     kInvalidSsaValue, kInvalidSsaValue, inits, 1, 0, trip_hint,
                     true, disable_vec_unroll);
  }
  std::vector<SsaValueId> EndLoop(const LoopHandle& handle,
                                  std::span<const SsaValueId> next_vals);

  struct IfHandle {
    SsaRegionId parent{kInvalidSsaRegion};
    SsaRegionId then_reg{kInvalidSsaRegion};
    SsaRegionId else_reg{kInvalidSsaRegion};
    SsaValueId cond{kInvalidSsaValue};
    SsaBranchHint hint{SsaBranchHint::kNone};
    std::vector<SsaType> result_types;
  };
  IfHandle BeginIf(std::string tag, SsaValueId cond,
                   std::span<const SsaType> result_types = {},
                   SsaBranchHint hint = SsaBranchHint::kNone);
  void BeginElse(IfHandle& handle, std::span<const SsaValueId> then_yields = {},
                 std::string else_tag = {});
  std::vector<SsaValueId> EndIf(IfHandle& handle,
                                std::span<const SsaValueId> branch_yields = {});

  // A5-1: Creates an AMAC state-machine region over `[begin, end)` with
  // `ring_size` concurrent slots and `num_stages` interleaved sub-stages.
  struct AmacHandle {
    SsaRegionId region{kInvalidSsaRegion};
    std::vector<SsaRegionId> stages;
    std::vector<SsaValueId> stage_ivs;
    std::vector<SsaValueId> carried;
  };
  AmacHandle BeginAmac(std::string tag, SsaValueId begin, SsaValueId end,
                       uint8_t ring_size, uint8_t num_stages,
                       std::span<const SsaValueId> inits);
  std::vector<SsaValueId> EndAmac(const AmacHandle& handle,
                                  std::span<const SsaValueId> final_yields);

  void Yield(std::span<const SsaValueId> vals = {});
  void BreakIf(SsaValueId cond, std::span<const SsaValueId> yields = {});
  void Return(SsaValueId val = kInvalidSsaValue);
  void Return2(SsaValueId v0, SsaValueId v1);

  [[nodiscard]] LambSsaProgram& Program() noexcept { return prog_; }
  [[nodiscard]] const LambSsaProgram& Program() const noexcept { return prog_; }
  [[nodiscard]] LambSsaProgram Finish() && noexcept { return std::move(prog_); }

 private:
  SsaRegionId CreateRegion(SsaRegionKind kind, SsaRegionId parent,
                           std::string tag);
  LambSsaProgram prog_;
  SsaRegionId cur_reg_{0};
};

// Structural, dominance, type, lane-width, and alias-domain verifier.
[[nodiscard]] Status VerifyLambSsa(const LambSsaProgram& prog);

// L28: declarative control-flag specialization bitmask. Maps a bounded subset
// of bits (`mask`) of a designated scalar integer flags parameter/value to
// constant values (`values`). Any `(flags & c)` / `(flags & c) != 0` / bit
// shift-trunc whose outcome is determined by `mask` is replaced with
// `kConstInt` before LatticeFold and Unswitch/DeadRegion (E22).
inline constexpr size_t kMaxSpecBitCount = 3;
inline constexpr size_t kMaxSpecVariants = size_t{1} << kMaxSpecBitCount;

struct SsaSpecBits {
  // Targets `flags_value` when != `kInvalidSsaValue`, otherwise targets any
  // `kArg` instruction with `aux == flags_param`.
  uint32_t flags_param{0};
  SsaValueId flags_value{kInvalidSsaValue};
  uint64_t mask{0};
  uint64_t values{0};

  [[nodiscard]] constexpr bool Active() const noexcept { return mask != 0; }
  [[nodiscard]] constexpr uint64_t MaskedValues() const noexcept {
    return values & mask;
  }
  [[nodiscard]] constexpr bool Matches(uint64_t flags) const noexcept {
    return (flags & mask) == (values & mask);
  }
  [[nodiscard]] constexpr bool WithinVariantCap() const noexcept {
    return static_cast<size_t>(std::popcount(mask)) <= kMaxSpecBitCount;
  }
  [[nodiscard]] constexpr size_t VariantCount() const noexcept {
    const int bits = std::popcount(mask);
    return bits >= 63 ? std::numeric_limits<size_t>::max()
                      : (size_t{1} << bits);
  }
  bool operator==(const SsaSpecBits&) const noexcept = default;
};

// Substitutes control-flag tests determined by `spec` with `kConstInt` and
// returns the number of instructions rewritten. Returns 0 when `!spec.Active()`
// or `!spec.WithinVariantCap()` (M8 cap: fall back to the general kernel).
size_t ApplySpecBits(LambSsaProgram& prog, const SsaSpecBits& spec);

// Optimization options and telemetry for `OptimizeLambSsa`.
struct LambSsaOptOptions {
  uint8_t target_vec_lanes_64{1};  // Host <W x i64> SIMD width (1/2/4/8).
  bool enable_lattice_fold{true};
  bool enable_gvn_dce{true};
  bool enable_licm{true};
  bool enable_unswitch{true};
  bool enable_micro_buffer{true};
  bool enable_amac_lower{true};
  bool enable_error_sink{true};
  bool allow_stack_scratch{true};  // False on scalar_stage for G5 alloca=0.
  SsaWorkingSetDispatch working_set{};
  SsaSpecBits spec_bits{};
};

struct LambSsaOptStats {
  size_t constants_folded{0};
  size_t const_cmp_folded{0};
  size_t spec_bits_folded{0};
  size_t strength_reduced{0};
  size_t ovf_checks_elided{0};
  size_t gvn_eliminated{0};
  size_t dce_eliminated{0};
  size_t hoisted_licm{0};
  size_t m13_licm_hoisted{0};
  size_t dead_regions_removed{0};
  size_t loop_unswitch{0};
  size_t micro_buffers_inserted{0};
  size_t amac_loops_lowered{0};
  size_t error_barriers_sunk{0};
  size_t regime_dispatches_inserted{0};
  uint64_t double_range_proven = 0;
  SsaWorkingSetRegime resolved_regime{SsaWorkingSetRegime::kFitsL3Serial};
};

// Runs the orthogonal LambSSA IR-to-IR optimization pipeline in fixed phase
// order: LatticeFold -> GvnDce -> Licm -> Unswitch/DeadRegion ->
// MicroBuffer(A3-3) -> AmacLower(A5-1) -> ErrorSink(A4-5) -> final GvnDce +
// Verify.
[[nodiscard]] StatusOr<LambSsaOptStats> OptimizeLambSsa(
    LambSsaProgram& prog, const LambSsaOptOptions& opts = {});

// Human-readable IR printer for diagnostics, tests, and EXPLAIN (IR).
[[nodiscard]] std::string ExplainLambSsa(const LambSsaProgram& prog);

// Shared lane-polymorphic LambScalar -> LambSSA lowering (used by encoded
// and scalar stages).
struct StageOptResult;

struct SsaLaneVal {
  SsaValueId bits{kInvalidSsaValue};
  SsaValueId is_null{kInvalidSsaValue};
  bool is_double{false};
};

struct SsaLaneShape {
  uint8_t width{1};
  SsaScalarKind elem{SsaScalarKind::kI64};
  bool checked{true};
  [[nodiscard]] constexpr bool IsUnsigned() const noexcept {
    return SsaType{elem, 1, 0, 0}.IsUnsigned();
  }
  [[nodiscard]] constexpr SsaType ElemType() const noexcept {
    return SsaType{elem, width, 0, 0};
  }
  [[nodiscard]] constexpr SsaType ScalarElemType() const noexcept {
    return SsaType{elem, 1, 0, 0};
  }
};

// Appends `first_row + k` for every lane `k` set in `keep` to `out_rows[cur..)`
// and returns the advanced cursor.
SsaValueId EmitAppendRowsSsa(LambSsaBuilder& b, SsaValueId keep,
                             SsaValueId first_row, SsaValueId out_rows,
                             SsaValueId cursor, uint8_t width,
                             bool has_avx512f);

// Lowers an arena-free fixed-width `LambScalar` frame (`order` in program
// order) onto `LambSsaBuilder`, writing per-instruction SSA lanes into `vals`
// and returning the per-lane failure mask (`Bool(shape.width)`).
SsaValueId EmitLambScalarToSsa(LambSsaBuilder& b, const LambScalar& program,
                               const StageOptResult& opt,
                               std::span<const uint32_t> order,
                               const SsaLaneShape& shape,
                               std::span<const SsaLaneVal> inputs,
                               std::span<const SsaValueId> literals,
                               std::vector<SsaLaneVal>* vals);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_LAMB_SSA_HPP
