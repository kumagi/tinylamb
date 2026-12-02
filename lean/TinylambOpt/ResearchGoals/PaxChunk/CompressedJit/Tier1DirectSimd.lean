import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
import TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe
import TinylambOpt.ResearchGoals.PaxChunk.JitExecutionBridge

/-!
# Compressed-Run JIT Lowering Goals — Tier 1: Direct Non-Decode Branchless SIMD JIT (20 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 20 `PaxChunk::Scheme`
encodings that lower **directly into non-decode, branchless SIMD / bit-parallel LLVM JIT IR**
(specializing bit-width `w`, byte-width `bpv`, dictionary LUTs, or block metadata at JIT
compile time, and fusing predicate evaluation, `COUNT`/`SUM`, and HashJoin probe without
materializing an intermediate `int_cells` array):

`0:kPlain`, `1:kConst`, `3:kForBp`, `4:kDict`, `6:kBitmap`, `8:kBitWeave`, `13:kByteSlice`,
`20:kAlp`, `22:kOpDict`, `24:kFreq`, `27:kArith`, `34:kPBitS`, `40:kBp128`, `53:kSimdFor`,
`56:kTopk`, `57:kSfor`, `59:kTileDict`, `60:kExpFor`, `61:kSortDict`, `66:kFastPfor`.
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier1DirectSimd

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
open TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe
open TinylambOpt.ResearchGoals.PaxChunk.JitExecutionBridge

/-- Helper: build a 64-bit LSB-first mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

-- ============================================================================
-- Scheme 0: kPlain
-- ============================================================================

/-- **Goal (`T1_Plain_DirectSimdFusedPredSum`)**:
    On `kPlain`, JIT-fusing predicate evaluation, `AndNotColumnNulls`, and masked
    `SUM` in one vector loop matches two-stage decode + filter + sum. -/
def T1_Plain_DirectSimdFusedPredSum.Goal : Prop :=
  ∀ (pred : Int → Bool) (vals : Nat → Int) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let rawMask := mkMask64 (fun i => pred (vals i))
    let eff := rawMask &&& ~~~nullMask &&& tailValidMask rc
    maskSum vals eff =
      ((List.range rc).filter (fun i =>
        (evalPred3vl pred (if nullMask.getLsbD i then none else some (vals i))).inWhere)).foldl
        (fun acc (i : Nat) => acc + vals i) 0

-- ============================================================================
-- Scheme 1: kConst
-- ============================================================================

/-- **Goal (`T1_Const_JitConstantFoldO1`)**:
    JIT specialization of `kConst(c)` folds any pure predicate `pred` at compile/entry
    time to `0` or `~~~nullMask`, and fuses `SUM` to `c * popcount(eff)` with zero
    payload memory loads. -/
def T1_Const_JitConstantFoldO1.Goal : Prop :=
  ∀ (c : Int) (pred : Int → Bool) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := (if pred c then ~~~0#64 else 0#64) &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun _ => c) eff =
      if pred c then c * (maskPopcount (~~~nullMask &&& tailValidMask rc) : Int) else 0

-- ============================================================================
-- Scheme 3: kForBp
-- ============================================================================

/-- **Goal (`T1_ForBp_ConstBpvThresholdShiftJit`)**:
    Specializing `bpv ∈ [1, 8]` in JIT IR lets unsigned non-wrapping `kForBp` evaluate
    `base + off ≥ k` directly on packed `bpv`-byte offsets (`off ≥ k - base`), eliminating
    per-lane `add base` instructions while remaining exact under `AndNotColumnNulls`. -/
def T1_ForBp_ConstBpvThresholdShiftJit.Goal : Prop :=
  ∀ (base k : Int) (offs : Nat → Int) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    (∀ i : Nat, i < rc → 0 ≤ offs i) →
    let directMask := mkMask64 (fun i => decide (base + offs i ≥ k))
    let shiftedMask := mkMask64 (fun i => if k ≤ base then true else decide (offs i ≥ k - base))
    (directMask &&& ~~~nullMask &&& tailValidMask rc) =
      (shiftedMask &&& ~~~nullMask &&& tailValidMask rc)

-- ============================================================================
-- Scheme 4: kDict
-- ============================================================================

/-- **Goal (`T1_Dict_CodeDomainLutAndHashProbeJit`)**:
    JIT lowering of `kDict` replaces per-row `dict[code]` loads with a precomputed
    predicate/probe LUT indexed by `code`, matching value-domain evaluation for every
    non-NULL lane when all codes are in-bounds. -/
def T1_Dict_CodeDomainLutAndHashProbeJit.Goal : Prop :=
  ∀ (dict : List Int) (codes : Nat → Nat) (pred : Int → Bool) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    (∀ i : Nat, i < rc → codes i < dict.length) →
    let lut : Nat → Bool := fun c => pred (dict[c]?.getD 0)
    let codeMask := mkMask64 (fun i => lut (codes i))
    let valMask  := mkMask64 (fun i => pred (dict[codes i]?.getD 0))
    (codeMask &&& ~~~nullMask &&& tailValidMask rc) =
      (valMask &&& ~~~nullMask &&& tailValidMask rc)

-- ============================================================================
-- Scheme 6: kBitmap
-- ============================================================================

/-- **Goal (`T1_Bitmap_PureBitwiseSelectAndSumJit`)**:
    JIT lowering of two-valued `kBitmap(vT, vF, bm)` emits zero per-row loads or
    comparisons: predicate selection is a single bitwise op on `bm`, and `SUM` is
    `popcount(eff &&& bm)*vT + popcount(eff &&& ~~~bm)*vF`. -/
def T1_Bitmap_PureBitwiseSelectAndSumJit.Goal : Prop :=
  ∀ (vT vF : Int) (bm sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => if bm.getLsbD i then vT else vF) eff =
      (maskPopcount (eff &&& bm) : Int) * vT +
      (maskPopcount (eff &&& ~~~bm) : Int) * vF

-- ============================================================================
-- Scheme 8: kBitWeave
-- ============================================================================

/-- **Goal (`T1_BitWeave_ConstWidthUnpackSumJit`)**:
    Specializing `w ≤ 64` at JIT compile time turns `kBitWeave` into shift-mask SIMD
    unpacking directly into `COUNT * base + SUM(off_i)` without materializing `base + off_i`. -/
def T1_BitWeave_ConstWidthUnpackSumJit.Goal : Prop :=
  ∀ (w : Nat) (base : Int) (offs : Nat → BitVec 64) (sel nullMask : BitVec 64) (rc : Nat),
    w ≤ 64 → rc ≤ 64 →
    (∀ i : Nat, i < rc → (offs i).toNat < 2 ^ w) →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => base + (((offs i).toNat % (2 ^ w) : Nat) : Int)) eff =
      (maskPopcount eff : Int) * base +
      maskSum (fun i => ((offs i).toNat : Int)) eff

-- ============================================================================
-- Scheme 13: kByteSlice
-- ============================================================================

/-- **Goal (`T1_ByteSlice_BitParallelSumJit`)**:
    JIT-unrolling `b = 0..w-1` over `kByteSlice` bit-planes computes exact filtered `SUM`
    as `∑ 2^b * popcount(eff &&& slice_b)` without horizontal value reconstruction. -/
def T1_ByteSlice_BitParallelSumJit.Goal : Prop :=
  ∀ (w : Nat) (vals : Nat → BitVec 64) (sel nullMask : BitVec 64) (rc : Nat),
    w ≤ 64 → rc ≤ 64 →
    (∀ i : Nat, i < 64 → (vals i).toNat < 2 ^ w) →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => ((vals i).toNat : Int)) eff =
      (List.range w).foldl
        (fun acc b =>
          let sliceB := mkMask64 (fun i => (vals i).getLsbD b)
          acc + (2 ^ b : Int) * (maskPopcount (eff &&& sliceB) : Int))
        0

-- ============================================================================
-- Scheme 20: kAlp
-- ============================================================================

/-- **Goal (`T1_Alp_ScaledIntPredWithExcTwoPassJit`)**:
    In `kAlp`, non-exception rows satisfy `v = m / 10^e`, so JIT lowers `v < k` on the
    dense integer mantissa plane to integer comparison `m < k * 10^e` (Pass 1) and
    patches `-0.0` / NaN / non-factoring exceptions (Pass 2) before `AndNotColumnNulls`. -/
def T1_Alp_ScaledIntPredWithExcTwoPassJit.Goal : Prop :=
  ∀ (e : Nat) (k : Int) (mantissas : Nat → Int) (excPred : Nat → Bool)
    (isExc nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let scale : Int := (10 ^ e : Nat)
    let pass1 := mkMask64 (fun j => decide (mantissas j < k * scale))
    let pass2 := mkMask64 excPred
    let merged := (pass1 &&& ~~~isExc) ||| (pass2 &&& isExc)
    (merged &&& ~~~nullMask).getLsbD i =
      if nullMask.getLsbD i then false
      else if isExc.getLsbD i then excPred i
      else decide (mantissas i < k * scale)

-- ============================================================================
-- Scheme 22: kOpDict
-- ============================================================================

/-- **Goal (`T1_OpDict_SingleUnsignedRangeCompareJit`)**:
    Because `kOpDict` codes preserve value order, JIT compiles any closed range
    `lo ≤ v ≤ hi` into a single unsigned branchless comparison `(c - loC) < (hiC - loC)`
    on the packed code plane (zero LUT memory loads). -/
def T1_OpDict_SingleUnsignedRangeCompareJit.Goal : Prop :=
  ∀ (loC hiC c : Nat),
    loC ≤ hiC →
    decide (loC ≤ c ∧ c < hiC) = decide (loC ≤ c ∧ c - loC < hiC - loC)

-- ============================================================================
-- Scheme 24: kFreq
-- ============================================================================

/-- **Goal (`T1_Freq_OnTopPopcountPlusExcJit`)**:
    JIT lowers `kFreq(top, onTop, exc)` into O(1) bitwise selection on `onTop` for
    dominant lanes plus a compact exception-only loop for `~~~onTop` lanes. -/
def T1_Freq_OnTopPopcountPlusExcJit.Goal : Prop :=
  ∀ (top : Int) (pred : Int → Bool) (excAt : Nat → Int)
    (onTop nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let topMask := if pred top then onTop else 0#64
    let excMask := mkMask64 (fun i => pred (excAt i)) &&& ~~~onTop
    let eff := (topMask ||| excMask) &&& ~~~nullMask &&& tailValidMask rc
    let vals := fun i => if onTop.getLsbD i then top else excAt i
    maskSum vals eff =
      (if pred top then (maskPopcount (onTop &&& ~~~nullMask &&& tailValidMask rc) : Int) * top else 0) +
      maskSum excAt (excMask &&& ~~~nullMask &&& tailValidMask rc)

-- ============================================================================
-- Scheme 27: kArith
-- ============================================================================

/-- **Goal (`T1_Arith_ClosedFormWindowPlusExcJit`)**:
    For `kArith(a, d, onLine, exc)` with `d > 0`, JIT computes the on-line matching
    index window `[iLo, iHi)` in O(1) (no loop over on-line rows) and merges only the
    exception bitmap lanes `~~~onLine`. -/
def T1_Arith_ClosedFormWindowPlusExcJit.Goal : Prop :=
  ∀ (a d lo hi : Int) (excAt : Nat → Int) (onLine nullMask : BitVec 64) (rc : Nat),
    0 < d → rc ≤ 64 →
    ∃ iLo iHi : Nat,
      iLo ≤ iHi ∧ iHi ≤ rc ∧
      let pred : Int → Bool := fun v => decide (lo ≤ v ∧ v ≤ hi)
      let winMask := mkMask64 (fun i => decide (iLo ≤ i ∧ i < iHi))
      let excMask := mkMask64 (fun i => pred (excAt i))
      let fused := ((winMask &&& onLine) ||| (excMask &&& ~~~onLine)) &&& ~~~nullMask &&& tailValidMask rc
      let refMask := mkMask64 (fun i =>
        pred (if onLine.getLsbD i then a + (i : Int) * d else excAt i)) &&& ~~~nullMask &&& tailValidMask rc
      fused = refMask

-- ============================================================================
-- Scheme 34: kPBitS
-- ============================================================================

/-- **Goal (`T1_PBitS_ParallelBitSliceFusedSumJit`)**:
    JIT-unrolling `kPBitS` bit-slices fuses predicate mask construction,
    `AndNotColumnNulls`, and weighted popcount `SUM` with zero row materialization. -/
def T1_PBitS_ParallelBitSliceFusedSumJit.Goal : Prop :=
  ∀ (w : Nat) (base : Int) (offs : Nat → BitVec 64) (sel nullMask : BitVec 64) (rc : Nat),
    w ≤ 64 → rc ≤ 64 →
    (∀ i : Nat, i < 64 → (offs i).toNat < 2 ^ w) →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => base + ((offs i).toNat : Int)) eff =
      (maskPopcount eff : Int) * base +
      (List.range w).foldl
        (fun acc b =>
          let sliceB := mkMask64 (fun i => (offs i).getLsbD b)
          acc + (2 ^ b : Int) * (maskPopcount (eff &&& sliceB) : Int))
        0

-- ============================================================================
-- Scheme 40: kBp128
-- ============================================================================

/-- **Goal (`T1_Bp128_ThreeWayBlockDispatchJit`)**:
    Using validated 128-row `[bMin, bMax, blockSum]` metadata, JIT dispatches each
    block in O(1) to: (a) skip (`0`), (b) full-block `blockSum` when non-null & all-pass,
    or (c) width-specialized SIMD unpack for boundary blocks only. -/
def T1_Bp128_ThreeWayBlockDispatchJit.Goal : Prop :=
  ∀ (bMin bMax : Int) (pred : Int → Bool) (vals : Nat → Int) (rc : Nat),
    rc ≤ 128 →
    (∀ i : Nat, i < rc → bMin ≤ vals i ∧ vals i ≤ bMax) →
    ((∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = false) →
      ((List.range rc).filter (fun i => pred (vals i))).foldl (fun acc (i : Nat) => acc + vals i) 0 = 0) ∧
    ((∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = true) →
      ((List.range rc).filter (fun i => pred (vals i))).foldl (fun acc (i : Nat) => acc + vals i) 0 =
        (List.range rc).foldl (fun acc (i : Nat) => acc + vals i) 0)

-- ============================================================================
-- Scheme 53: kSimdFor
-- ============================================================================

/-- **Goal (`T1_SimdFor_ConstWidth4LaneVectorJit`)**:
    Specializing `w ∈ [1, 64]` at JIT compile time lets LLVM emit aligned 4×64-bit
    vector loads (`<4 x i64>`), constant-shift unpack, and direct fused predicate/sum
    without scalar gather or `switch(w)` dispatch. -/
def T1_SimdFor_ConstWidth4LaneVectorJit.Goal : Prop :=
  ∀ (w : Nat) (base : BitVec 64) (vals : Nat → BitVec 64) (k : Nat),
    1 ≤ w → w ≤ 64 →
    (∀ i : Nat, i < 4 * (64 / w) → (vals i - base).toNat < 2 ^ w) →
    k < 4 * (64 / w) →
    let lane := k % 4
    let slot := k / 4
    4 * slot + lane = k ∧
    base + BitVec.ofNat 64 ((vals k - base).toNat % (2 ^ w)) = vals k

-- ============================================================================
-- Scheme 56: kTopk
-- ============================================================================

/-- **Goal (`T1_Topk_NibbleLutPlusExcJit`)**:
    JIT lowers `kTopk` into a 16-entry register-resident LUT (nibbles `0..14` via
    `pshufb`/`tbl`, sentinel `15` routed to the exception mask) followed by
    `AndNotColumnNulls`. -/
def T1_Topk_NibbleLutPlusExcJit.Goal : Prop :=
  ∀ (hot : List Int) (nibs : Nat → Nat) (excAt : Nat → Int) (pred : Int → Bool)
    (nullMask : BitVec 64) (rc : Nat),
    hot.length = 15 → rc ≤ 64 →
    (∀ i : Nat, i < rc → nibs i < 16) →
    let isExc := mkMask64 (fun i => nibs i == 15)
    let hotMask := mkMask64 (fun i => pred (hot[nibs i]?.getD 0)) &&& ~~~isExc
    let excMask := mkMask64 (fun i => pred (excAt i)) &&& isExc
    let refMask := mkMask64 (fun i =>
      pred (if nibs i < 15 then hot[nibs i]?.getD 0 else excAt i))
    ((hotMask ||| excMask) &&& ~~~nullMask &&& tailValidMask rc) =
      (refMask &&& ~~~nullMask &&& tailValidMask rc)

-- ============================================================================
-- Scheme 57: kSfor
-- ============================================================================

/-- **Goal (`T1_Sfor_GroupBracketAndUnsignedSplitJit`)**:
    For non-negative finite doubles in `kSfor`, JIT prunes ascending `(msb, base)`
    groups in O(1) using unsigned 64-bit integer comparisons and shifts predicates
    onto the `w`-bit low plane for overlapping groups. -/
def T1_Sfor_GroupBracketAndUnsignedSplitJit.Goal : Prop :=
  ∀ (b1 b2 : BitVec 64),
    b1.getLsbD 63 = false → b2.getLsbD 63 = false →
    (b1.toNat ≤ b2.toNat ↔ (expForBitsToKey b1).toNat ≤ (expForBitsToKey b2).toNat)

-- ============================================================================
-- Scheme 59: kTileDict
-- ============================================================================

/-- **Goal (`T1_TileDict_64RowTileBracketAndRegisterLutJit`)**:
    Because each `kTileDict` tile has `≤ 64` ascending entries (`w ≤ 6`), JIT prunes
    disjoint tiles via `[dict[0], dict[d-1]]` and lowers overlapping tiles to a single
    unsigned code-window check `[loC, hiC)` on 64 packed codes. -/
def T1_TileDict_64RowTileBracketAndRegisterLutJit.Goal : Prop :=
  ∀ (dict : List Int) (codes : Nat → Nat) (lo hi : Int) (nullMask : BitVec 64) (rc : Nat),
    0 < dict.length → dict.length ≤ 64 → rc ≤ 64 →
    (∀ i j : Nat, i < j → j < dict.length → dict[i]?.getD 0 < dict[j]?.getD 0) →
    (∀ i : Nat, i < rc → codes i < dict.length) →
    ∃ loC hiC : Nat,
      loC ≤ hiC ∧ hiC ≤ dict.length ∧
      let winMask := mkMask64 (fun i => decide (loC ≤ codes i ∧ codes i < hiC))
      let refMask := mkMask64 (fun i => decide (lo ≤ dict[codes i]?.getD 0 ∧ dict[codes i]?.getD 0 ≤ hi))
      (winMask &&& ~~~nullMask &&& tailValidMask rc) =
        (refMask &&& ~~~nullMask &&& tailValidMask rc)

-- ============================================================================
-- Scheme 60: kExpFor
-- ============================================================================

/-- **Goal (`T1_ExpFor_OrderedKeyRunPruneAndMantissaShiftJit`)**:
    In `kExpFor`, JIT transforms query float bounds once via `expForBitsToKey`, prunes
    disjoint top-12-bit runs in O(1), and evaluates overlapping runs directly on the
    `w`-bit mantissa offset plane without IEEE-754 FP instructions. -/
def T1_ExpFor_OrderedKeyRunPruneAndMantissaShiftJit.Goal : Prop :=
  ∀ (a b : BitVec 64),
    isIeee754NaN a = false → isIeee754NaN b = false →
    a ≠ 0x8000000000000000#64 → b ≠ 0x8000000000000000#64 →
    BitVec.ult (expForBitsToKey a) (expForBitsToKey b) = tinylambFloatLt a b

-- ============================================================================
-- Scheme 61: kSortDict
-- ============================================================================

/-- **Goal (`T1_SortDict_RankPlaneRangeSelectJit`)**:
    For `kSortDict`, JIT locates the sorted index window `[rLo, rHi)` once via O(log n)
    bisect and then evaluates the selection mask in one branchless SIMD pass over the
    `rank` plane (`rLo ≤ rank[i] < rHi`) without touching the sorted value array. -/
def T1_SortDict_RankPlaneRangeSelectJit.Goal : Prop :=
  ∀ (sorted : List Int) (rank : Nat → Nat) (lo hi : Int) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    (∀ i j : Nat, i ≤ j → j < sorted.length → sorted[i]?.getD 0 ≤ sorted[j]?.getD 0) →
    (∀ i : Nat, i < rc → rank i < sorted.length) →
    ∃ rLo rHi : Nat,
      rLo ≤ rHi ∧ rHi ≤ sorted.length ∧
      let rankMask := mkMask64 (fun i => decide (rLo ≤ rank i ∧ rank i < rHi))
      let valMask  := mkMask64 (fun i => decide (lo ≤ sorted[rank i]?.getD 0 ∧ sorted[rank i]?.getD 0 ≤ hi))
      (rankMask &&& ~~~nullMask &&& tailValidMask rc) =
        (valMask &&& ~~~nullMask &&& tailValidMask rc)

-- ============================================================================
-- Scheme 66: kFastPfor
-- ============================================================================

/-- **Goal (`T1_FastPfor_BlockMetaPlusTwoPassSimdJit`)**:
    In `kFastPfor`, JIT uses per-128-row `[bMin, bMax, blockSum]` for O(1) prune/fast-sum
    and compiles boundary blocks into a 2-pass kernel: Pass 1 branchless `w`-bit SIMD
    FOR, Pass 2 overwrite only lanes set in `excBmp`, then `AndNotColumnNulls`. -/
def T1_FastPfor_BlockMetaPlusTwoPassSimdJit.Goal : Prop :=
  ∀ (pred : Int → Bool) (lowVals excVals : Nat → Int)
    (excBmp nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let p1 := mkMask64 (fun i => pred (lowVals i))
    let p2 := mkMask64 (fun i => pred (excVals i))
    let twoPass := ((p1 &&& ~~~excBmp) ||| (p2 &&& excBmp)) &&& ~~~nullMask &&& tailValidMask rc
    let ref := mkMask64 (fun i =>
      pred (if excBmp.getLsbD i then excVals i else lowVals i)) &&& ~~~nullMask &&& tailValidMask rc
    twoPass = ref

end TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier1DirectSimd

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- expression/jit.hpp
-- expression/jit.cpp
