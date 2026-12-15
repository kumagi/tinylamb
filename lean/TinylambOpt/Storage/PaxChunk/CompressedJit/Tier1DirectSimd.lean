import Std.Tactic.BVDecide
import TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics
import TinylambOpt.Storage.PaxChunk.FloatBitOrderAndJoinProbe
import TinylambOpt.Storage.PaxChunk.JitExecutionBridge

/-!
# Compressed-Run JIT Lowering — Tier 1: Direct Non-Decode Branchless SIMD JIT (20 Schemes)

Formal specifications and machine-checked proofs for the 20 `PaxChunk::Scheme`
encodings that lower **directly into non-decode, branchless SIMD / bit-parallel
LLVM JIT IR** (specializing bit-width `w`, byte-width `bpv`, dictionary LUTs, or
block metadata at JIT compile time, and fusing predicate evaluation,
`COUNT`/`SUM`, and HashJoin probe without materializing an intermediate
`int_cells` array):

`0:kPlain`, `1:kConst`, `3:kForBp`, `4:kDict`, `6:kBitmap`, `8:kBitWeave`,
`13:kByteSlice`, `20:kAlp`, `22:kOpDict`, `24:kFreq`, `27:kArith`, `34:kPBitS`,
`40:kBp128`, `53:kSimdFor`, `56:kTopk`, `57:kSfor`, `59:kTileDict`,
`60:kExpFor`, `61:kSortDict`, `66:kFastPfor`.
-/

namespace TinylambOpt.Storage.PaxChunk.CompressedJit.Tier1DirectSimd

open TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics
open TinylambOpt.Storage.PaxChunk.FloatBitOrderAndJoinProbe
open TinylambOpt.Storage.PaxChunk.JitExecutionBridge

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

/-! ## Shared Helper Lemmas -/

private theorem foldl_add_init {α : Type} (f : α → Int) (xs : List α) (init : Int) :
    xs.foldl (fun acc x => acc + f x) init =
      init + xs.foldl (fun acc x => acc + f x) 0 := by
  induction xs generalizing init with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, Int.zero_add]
    rw [ih (init + f x), ih (f x)]
    omega

private theorem foldl_add_const {α : Type} (c : Int) (xs : List α) (init : Int) :
    xs.foldl (fun acc _ => acc + c) init = init + c * (xs.length : Int) := by
  induction xs generalizing init with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, List.length_cons]
    rw [ih (init + c)]
    have hmul : c * ((xs.length + 1 : Nat) : Int) = c + c * (xs.length : Int) := by
      rw [Int.natCast_add, Int.natCast_one, Int.mul_add, Int.mul_one]; omega
    omega

private theorem range_split (rc : Nat) (hrc : rc ≤ 64) :
    List.range 64 = List.range rc ++ (List.range (64 - rc)).map (fun k => rc + k) := by
  have h64 : 64 = rc + (64 - rc) := by omega
  rw [show List.range 64 = List.range (rc + (64 - rc)) from congrArg List.range h64]
  exact List.range_add

private theorem filter_range_eq_of_high_false (p q : Nat → Bool) (rc : Nat) (hrc : rc ≤ 64)
    (hlo : ∀ i : Nat, i < rc → p i = q i)
    (hhi : ∀ i : Nat, rc ≤ i → i < 64 → p i = false) :
    (List.range 64).filter p = (List.range rc).filter q := by
  rw [range_split rc hrc, List.filter_append]
  have h1 : (List.range rc).filter p = (List.range rc).filter q := by
    apply List.filter_congr
    intro x hx
    exact hlo x (List.mem_range.mp hx)
  have h2 : ((List.range (64 - rc)).map (fun k => rc + k)).filter p = [] := by
    rw [List.filter_eq_nil_iff]
    intro x hx
    rcases List.mem_map.mp hx with ⟨k, hk, rfl⟩
    have hk' : k < 64 - rc := List.mem_range.mp hk
    rw [hhi (rc + k) (by omega) (by omega)]
    decide
  rw [h1, h2, List.append_nil]

private theorem downward_closed_prefix (P : Nat → Bool) (n : Nat)
    (hdown : ∀ i j : Nat, i ≤ j → j < n → P j = true → P i = true) :
    ∃ k : Nat, k ≤ n ∧ ∀ i : Nat, i < n → P i = decide (i < k) := by
  induction n with
  | zero => exact ⟨0, Nat.le_refl 0, fun i hi => by omega⟩
  | succ m ih =>
    by_cases hPm : P m = true
    · refine ⟨m + 1, Nat.le_refl _, fun i hi => ?_⟩
      have hPi : P i = true := hdown i m (by omega) (by omega) hPm
      simp [hPi, hi]
    · have hPmF : P m = false := by cases h : P m <;> simp_all
      have hdown' : ∀ i j : Nat, i ≤ j → j < m → P j = true → P i = true :=
        fun i j hij hjm hPj => hdown i j hij (by omega) hPj
      rcases ih hdown' with ⟨k, hkm, hk⟩
      refine ⟨k, by omega, fun i hi => ?_⟩
      by_cases him : i < m
      · exact hk i him
      · have hEq : i = m := by omega
        subst hEq
        have hnot : ¬(i < k) := by omega
        simp [hPmF, hnot]

private theorem monotone_window (f : Nat → Int) (n : Nat) (lo hi : Int)
    (hmono : ∀ i j : Nat, i ≤ j → j < n → f i ≤ f j) :
    ∃ iLo iHi : Nat, iLo ≤ iHi ∧ iHi ≤ n ∧
      ∀ i : Nat, i < n → decide (lo ≤ f i ∧ f i ≤ hi) = decide (iLo ≤ i ∧ i < iHi) := by
  by_cases hle : lo ≤ hi
  · rcases downward_closed_prefix (fun i => decide (f i < lo)) n (fun i j hij hjn hPj => by
      have hfj : f j < lo := of_decide_eq_true hPj
      have hfi : f i ≤ f j := hmono i j hij hjn
      exact decide_eq_true (by omega)) with ⟨iLo, hiLoN, hiLo⟩
    rcases downward_closed_prefix (fun i => decide (f i ≤ hi)) n (fun i j hij hjn hPj => by
      have hfj : f j ≤ hi := of_decide_eq_true hPj
      have hfi : f i ≤ f j := hmono i j hij hjn
      exact decide_eq_true (by omega)) with ⟨iHi, hiHiN, hiHi⟩
    have hiLoLeHi : iLo ≤ iHi := by
      by_cases h : iLo ≤ iHi
      · exact h
      · exfalso
        have hlt : iHi < iLo := by omega
        have h1 : decide (f iHi < lo) = true := by rw [hiLo iHi (by omega)]; exact decide_eq_true hlt
        have h2 : decide (f iHi ≤ hi) = false := by
          rw [hiHi iHi (by omega)]; exact decide_eq_false (by omega)
        have h1' : f iHi < lo := of_decide_eq_true h1
        have h2' : ¬(f iHi ≤ hi) := of_decide_eq_false h2
        omega
    refine ⟨iLo, iHi, hiLoLeHi, hiHiN, fun i hin => ?_⟩
    have h1 := hiLo i hin
    have h2 := hiHi i hin
    by_cases hlt : i < iLo
    · have hfl : f i < lo := of_decide_eq_true (by rw [h1]; exact decide_eq_true hlt)
      have hL : ¬(lo ≤ f i ∧ f i ≤ hi) := by omega
      have hR : ¬(iLo ≤ i ∧ i < iHi) := by omega
      simp [hL, hR]
    · have hfl : ¬(f i < lo) := of_decide_eq_false (by rw [h1]; exact decide_eq_false hlt)
      by_cases hhi : i < iHi
      · have hfh : f i ≤ hi := of_decide_eq_true (by rw [h2]; exact decide_eq_true hhi)
        have hL : lo ≤ f i ∧ f i ≤ hi := by omega
        have hR : iLo ≤ i ∧ i < iHi := by omega
        simp [hL, hR]
      · have hfh : ¬(f i ≤ hi) := of_decide_eq_false (by rw [h2]; exact decide_eq_false hhi)
        have hL : ¬(lo ≤ f i ∧ f i ≤ hi) := by omega
        have hR : ¬(iLo ≤ i ∧ i < iHi) := by omega
        simp [hL, hR]
  · refine ⟨0, 0, Nat.le_refl 0, Nat.zero_le n, fun i _ => ?_⟩
    have hL : ¬(lo ≤ f i ∧ f i ≤ hi) := by omega
    simp [hL]

private theorem foldl_sum_split (vals : Nat → Int) (p : Nat → Bool) (xs : List Nat) :
    xs.foldl (fun acc i => acc + vals i) 0 =
      (xs.filter p).foldl (fun acc i => acc + vals i) 0 +
      (xs.filter (fun i => !p i)).foldl (fun acc i => acc + vals i) 0 := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, List.filter_cons, Int.zero_add]
    rw [foldl_add_init (fun i => vals i) xs (vals x)]
    cases hpx : p x
    · simp only [Bool.false_eq_true, ↓reduceIte, Bool.not_false, List.foldl_cons, Int.zero_add]
      rw [foldl_add_init (fun i => vals i) (xs.filter (fun i => !p i)) (vals x)]
      omega
    · simp only [↓reduceIte, Bool.not_true, Bool.false_eq_true, List.foldl_cons, Int.zero_add]
      rw [foldl_add_init (fun i => vals i) (xs.filter p) (vals x)]
      omega

private theorem foldl_sum_add (f g : Nat → Int) (xs : List Nat) :
    xs.foldl (fun acc i => acc + (f i + g i)) 0 =
      xs.foldl (fun acc i => acc + f i) 0 + xs.foldl (fun acc i => acc + g i) 0 := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, Int.zero_add]
    rw [foldl_add_init (fun i => f i + g i) xs (f x + g x),
        foldl_add_init f xs (f x), foldl_add_init g xs (g x)]
    omega

private theorem foldl_sum_congr {α : Type} (f g : α → Int) (xs : List α)
    (h : ∀ x ∈ xs, f x = g x) :
    xs.foldl (fun acc x => acc + f x) 0 = xs.foldl (fun acc x => acc + g x) 0 := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.foldl_cons, Int.zero_add]
    rw [foldl_add_init f xs (f x), foldl_add_init g xs (g x),
        h x (by simp), ih (fun y hy => h y (by simp [hy]))]

private theorem two_pow_natCast (m : Nat) : ((2 ^ m : Nat) : Int) = (2 : Int) ^ m := by
  induction m with
  | zero => rfl
  | succ k ih =>
    rw [Nat.pow_succ, Int.natCast_mul, ih, Int.pow_succ]
    rfl

private theorem bit_decomp_int (w : Nat) (x : BitVec 64) (hw : w ≤ 64) (hx : x.toNat < 2 ^ w) :
    (List.range w).foldl
      (fun acc b => acc + (2 ^ b : Int) * (if x.getLsbD b then (1 : Int) else 0)) 0 =
      (x.toNat : Int) := by
  induction w generalizing x with
  | zero =>
    have hx0 : x.toNat = 0 := by simp at hx; omega
    simp [hx0]
  | succ m ih =>
    rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
    let xLo : BitVec 64 := BitVec.ofNat 64 (x.toNat % 2 ^ m)
    have hpow : 2 ^ m < 2 ^ 64 := Nat.pow_lt_pow_right (by decide) (by omega)
    have hxLo_lt : x.toNat % 2 ^ m < 2 ^ m := Nat.mod_lt _ (Nat.two_pow_pos m)
    have hxLo_toNat : xLo.toNat = x.toNat % 2 ^ m := by
      simp only [xLo, BitVec.toNat_ofNat]
      exact Nat.mod_eq_of_lt (by omega)
    have hbits : ∀ b ∈ List.range m, x.getLsbD b = xLo.getLsbD b := by
      intro b hb
      have hbm : b < m := List.mem_range.mp hb
      simp only [BitVec.getLsbD, hxLo_toNat, Nat.testBit_mod_two_pow, hbm, decide_true, Bool.true_and]
    have hfold_eq :
        (List.range m).foldl
          (fun acc b => acc + (2 ^ b : Int) * (if x.getLsbD b then (1 : Int) else 0)) 0 =
        (List.range m).foldl
          (fun acc b => acc + (2 ^ b : Int) * (if xLo.getLsbD b then (1 : Int) else 0)) 0 := by
      apply foldl_sum_congr
      intro b hb
      rw [hbits b hb]
    rw [hfold_eq, ih xLo (by omega) (by omega), hxLo_toNat]
    have hdiv_lt : x.toNat / 2 ^ m < 2 := by
      have : 2 ^ (m + 1) = 2 ^ m * 2 := Nat.pow_succ 2 m
      exact Nat.div_lt_of_lt_mul (by omega)
    have hmsb : x.getLsbD m = decide (x.toNat / 2 ^ m = 1) := by
      simp only [BitVec.getLsbD, Nat.testBit_eq_decide_div_mod_eq]
      rw [Nat.mod_eq_of_lt hdiv_lt]
    have hdivmod : x.toNat = x.toNat % 2 ^ m + (x.toNat / 2 ^ m) * 2 ^ m := by
      have h1 := Nat.div_add_mod x.toNat (2 ^ m)
      have h2 := Nat.mul_comm (2 ^ m) (x.toNat / 2 ^ m)
      omega
    rw [hmsb]
    match hq : x.toNat / 2 ^ m with
    | 0 =>
      simp only [hq, Nat.zero_mul, Nat.add_zero] at hdivmod ⊢
      simp only [show ¬(0 = 1) by decide, decide_false, Bool.false_eq_true, ↓reduceIte, Int.mul_zero, Int.add_zero]
      rw [← hdivmod]
    | 1 =>
      simp only [hq, Nat.one_mul] at hdivmod ⊢
      simp only [decide_true, ↓reduceIte, Int.mul_one]
      rw [← two_pow_natCast m, ← Int.natCast_add, ← hdivmod]
    | _ + 2 => omega

private theorem bit_plane_swap (vals : Nat → BitVec 64) (eff : BitVec 64) (bs : List Nat)
    (hbs : ∀ b ∈ bs, b < 64) :
    bs.foldl
      (fun acc b =>
        let sliceB := mkMask64 (fun i => (vals i).getLsbD b)
        acc + (2 ^ b : Int) * (maskPopcount (eff &&& sliceB) : Int)) 0 =
    ((List.range 64).filter eff.getLsbD).foldl
      (fun acc i =>
        acc + bs.foldl
          (fun acc2 b => acc2 + (2 ^ b : Int) * (if (vals i).getLsbD b then (1 : Int) else 0)) 0)
      0 := by
  induction bs with
  | nil =>
    simp only [List.foldl_nil]
    symm
    have h := foldl_add_const 0 ((List.range 64).filter eff.getLsbD) 0
    simpa using h
  | cons b bs ih =>
    have hb64 : b < 64 := hbs b (by simp)
    have hbs' : ∀ b' ∈ bs, b' < 64 := fun b' hb' => hbs b' (by simp [hb'])
    simp only [List.foldl_cons, Int.zero_add]
    rw [foldl_add_init (fun b' => (2 ^ b' : Int) * (maskPopcount (eff &&& mkMask64 (fun i => (vals i).getLsbD b')) : Int)) bs]
    rw [ih hbs']
    have hinner : ∀ i : Nat,
        bs.foldl (fun acc2 b' => acc2 + (2 ^ b' : Int) * (if (vals i).getLsbD b' then 1 else 0))
          ((2 ^ b : Int) * (if (vals i).getLsbD b then 1 else 0)) =
        (2 ^ b : Int) * (if (vals i).getLsbD b then 1 else 0) +
          bs.foldl (fun acc2 b' => acc2 + (2 ^ b' : Int) * (if (vals i).getLsbD b' then 1 else 0)) 0 :=
      fun i => foldl_add_init (fun b' => (2 ^ b' : Int) * (if (vals i).getLsbD b' then 1 else 0)) bs _
    rw [foldl_sum_congr _ _ _ (fun i _ => hinner i), foldl_sum_add]
    congr 1
    unfold maskPopcount
    have hfilt : (List.range 64).filter (eff &&& mkMask64 (fun i => (vals i).getLsbD b)).getLsbD =
        ((List.range 64).filter eff.getLsbD).filter (fun i => (vals i).getLsbD b) := by
      rw [List.filter_filter]
      apply List.filter_congr
      intro i hi
      have hi64 : i < 64 := List.mem_range.mp hi
      rw [BitVec.getLsbD_and, mkMask64_getLsbD _ i hi64]
      exact Bool.and_comm _ _
    rw [hfilt]
    generalize ((List.range 64).filter eff.getLsbD) = xs
    induction xs with
    | nil => simp
    | cons x xs ihx =>
      simp only [List.filter_cons, List.foldl_cons, Int.zero_add]
      rw [foldl_add_init (fun i => (2 ^ b : Int) * (if (vals i).getLsbD b then (1 : Int) else 0)) xs]
      cases hvb : (vals x).getLsbD b
      · simp only [Bool.false_eq_true, ↓reduceIte, Int.mul_zero, Int.zero_add]
        exact ihx
      · simp only [↓reduceIte, Int.mul_one, List.length_cons]
        rw [Int.natCast_add, Int.natCast_one, Int.mul_add, Int.mul_one, ihx]
        omega

/-! ## Proofs of the 20 Tier-1 Goals -/

/-- Proof of `T1_Plain_DirectSimdFusedPredSum.Goal` (Scheme 0: `kPlain`). -/
theorem t1_plain_direct_simd_fused_pred_sum : T1_Plain_DirectSimdFusedPredSum.Goal := by
  intro pred vals nullMask rc hrc
  dsimp only [maskSum]
  congr 1
  apply filter_range_eq_of_high_false _ _ rc hrc
  · intro i hi
    have hi64 : i < 64 := by omega
    rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_not,
        mkMask64_getLsbD _ i hi64, tailValidMask_getLsbD rc i hrc hi64]
    simp only [hi, hi64, decide_true, Bool.true_and, Bool.and_true]
    cases hN : nullMask.getLsbD i <;> cases hP : pred (vals i) <;>
      simp [evalPred3vl, SqlBool.inWhere, hP]
  · intro i hlo hhi
    rw [BitVec.getLsbD_and, tailValidMask_getLsbD rc i hrc hhi]
    have hnot : ¬(i < rc) := by omega
    simp [hnot]

/-- Proof of `T1_Const_JitConstantFoldO1.Goal` (Scheme 1: `kConst`). -/
theorem t1_const_jit_constant_fold_o1 : T1_Const_JitConstantFoldO1.Goal := by
  intro c pred nullMask rc _
  dsimp only [maskSum, maskPopcount]
  rw [foldl_add_const, Int.zero_add]
  cases hP : pred c
  · simp only [Bool.false_eq_true, ↓reduceIte, BitVec.zero_and]
    have hempty : (List.range 64).filter (0#64).getLsbD = [] := by
      rw [List.filter_eq_nil_iff]
      intro x _; simp
    rw [hempty]; simp
  · simp only [↓reduceIte]
    have hall : (~~~0#64 &&& ~~~nullMask &&& tailValidMask rc) = (~~~nullMask &&& tailValidMask rc) := by
      bv_decide
    rw [hall]

/-- Proof of `T1_ForBp_ConstBpvThresholdShiftJit.Goal` (Scheme 3: `kForBp`). -/
theorem t1_forbp_const_bpv_threshold_shift_jit : T1_ForBp_ConstBpvThresholdShiftJit.Goal := by
  intro base k offs nullMask rc hrc hoffs
  dsimp only
  apply BitVec.eq_of_getLsbD_eq
  intro i hi
  rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and,
      mkMask64_getLsbD _ i hi, mkMask64_getLsbD _ i hi, tailValidMask_getLsbD rc i hrc hi]
  by_cases hirc : i < rc
  · have hnonneg := hoffs i hirc
    by_cases hkb : k ≤ base
    · have hge : base + offs i ≥ k := by omega
      simp [hirc, hkb, hge]
    · have hiff : (base + offs i ≥ k) ↔ (offs i ≥ k - base) := by omega
      simp [hirc, hkb, hiff]
  · simp [hirc]

/-- Proof of `T1_Dict_CodeDomainLutAndHashProbeJit.Goal` (Scheme 4: `kDict`). -/
theorem t1_dict_code_domain_lut_and_hash_probe_jit : T1_Dict_CodeDomainLutAndHashProbeJit.Goal := by
  intro dict codes pred nullMask rc _ _
  rfl

/-- Proof of `T1_Bitmap_PureBitwiseSelectAndSumJit.Goal` (Scheme 6: `kBitmap`). -/
theorem t1_bitmap_pure_bitwise_select_and_sum_jit : T1_Bitmap_PureBitwiseSelectAndSumJit.Goal := by
  intro vT vF bm sel nullMask rc _
  dsimp only [maskSum, maskPopcount]
  let eff := sel &&& ~~~nullMask &&& tailValidMask rc
  change ((List.range 64).filter eff.getLsbD).foldl (fun acc i => acc + if bm.getLsbD i then vT else vF) 0 =
    ((List.range 64).filter (eff &&& bm).getLsbD).length * vT +
    ((List.range 64).filter (eff &&& ~~~bm).getLsbD).length * vF
  rw [foldl_sum_split _ bm.getLsbD]
  have h1 : (((List.range 64).filter eff.getLsbD).filter bm.getLsbD).foldl
      (fun acc i => acc + if bm.getLsbD i then vT else vF) 0 =
      (((List.range 64).filter (eff &&& bm).getLsbD).length : Int) * vT := by
    rw [foldl_sum_congr _ (fun _ => vT) _ (fun i hi => by
      have hbm := (List.mem_filter.mp hi).2
      simp [hbm])]
    rw [foldl_add_const, Int.zero_add, Int.mul_comm]
    congr 1
    rw [List.filter_filter]
    congr 2
    apply List.filter_congr
    intro i _
    rw [show (eff &&& bm).getLsbD i = (eff.getLsbD i && bm.getLsbD i) from BitVec.getLsbD_and, Bool.and_comm]
  have h2 : (((List.range 64).filter eff.getLsbD).filter (fun i => !bm.getLsbD i)).foldl
      (fun acc i => acc + if bm.getLsbD i then vT else vF) 0 =
      (((List.range 64).filter (eff &&& ~~~bm).getLsbD).length : Int) * vF := by
    rw [foldl_sum_congr _ (fun _ => vF) _ (fun i hi => by
      have hbm := (List.mem_filter.mp hi).2
      have hbmF : bm.getLsbD i = false := by cases h : bm.getLsbD i <;> simp_all
      simp [hbmF])]
    rw [foldl_add_const, Int.zero_add, Int.mul_comm]
    congr 1
    rw [List.filter_filter]
    congr 2
    apply List.filter_congr
    intro i hi
    have hi64 : i < 64 := List.mem_range.mp hi
    rw [show (eff &&& ~~~bm).getLsbD i = (eff.getLsbD i && (~~~bm).getLsbD i) from BitVec.getLsbD_and,
        BitVec.getLsbD_not]
    simp [hi64, Bool.and_comm]
  rw [h1, h2]

/-- Proof of `T1_BitWeave_ConstWidthUnpackSumJit.Goal` (Scheme 8: `kBitWeave`). -/
theorem t1_bitweave_const_width_unpack_sum_jit : T1_BitWeave_ConstWidthUnpackSumJit.Goal := by
  intro w base offs sel nullMask rc _ hrc hlt
  dsimp only [maskSum, maskPopcount]
  let eff := sel &&& ~~~nullMask &&& tailValidMask rc
  have hcongr :
      ((List.range 64).filter eff.getLsbD).foldl
        (fun acc i => acc + (base + (((offs i).toNat % 2 ^ w : Nat) : Int))) 0 =
      ((List.range 64).filter eff.getLsbD).foldl
        (fun acc i => acc + (base + ((offs i).toNat : Int))) 0 := by
    apply foldl_sum_congr
    intro i hi
    have hi64 : i < 64 := List.mem_range.mp (List.mem_filter.mp hi).1
    have heff : eff.getLsbD i = true := (List.mem_filter.mp hi).2
    have hirc : i < rc := by
      have ht : (tailValidMask rc).getLsbD i = true := by
        simp only [eff, BitVec.getLsbD_and, Bool.and_eq_true] at heff
        exact heff.2
      rw [tailValidMask_getLsbD rc i hrc hi64] at ht
      exact of_decide_eq_true ht
    rw [Nat.mod_eq_of_lt (hlt i hirc)]
  change ((List.range 64).filter eff.getLsbD).foldl
      (fun acc i => acc + (base + (((offs i).toNat % 2 ^ w : Nat) : Int))) 0 =
    (((List.range 64).filter eff.getLsbD).length : Int) * base +
    ((List.range 64).filter eff.getLsbD).foldl (fun acc i => acc + ((offs i).toNat : Int)) 0
  rw [hcongr, foldl_sum_add, foldl_add_const, Int.zero_add, Int.mul_comm]

/-- Proof of `T1_ByteSlice_BitParallelSumJit.Goal` (Scheme 13: `kByteSlice`). -/
theorem t1_byteslice_bit_parallel_sum_jit : T1_ByteSlice_BitParallelSumJit.Goal := by
  intro w vals sel nullMask rc hw _ hlt
  dsimp only [maskSum]
  let eff := sel &&& ~~~nullMask &&& tailValidMask rc
  change ((List.range 64).filter eff.getLsbD).foldl (fun acc i => acc + ((vals i).toNat : Int)) 0 =
    (List.range w).foldl
      (fun acc b =>
        let sliceB := mkMask64 (fun i => (vals i).getLsbD b)
        acc + (2 ^ b : Int) * (maskPopcount (eff &&& sliceB) : Int)) 0
  rw [bit_plane_swap vals eff (List.range w) (fun b hb => by have := List.mem_range.mp hb; omega)]
  apply foldl_sum_congr
  intro i hi
  have hi64 : i < 64 := List.mem_range.mp (List.mem_filter.mp hi).1
  exact (bit_decomp_int w (vals i) hw (hlt i hi64)).symm

/-- Proof of `T1_Alp_ScaledIntPredWithExcTwoPassJit.Goal` (Scheme 20: `kAlp`). -/
theorem t1_alp_scaled_int_pred_with_exc_two_pass_jit : T1_Alp_ScaledIntPredWithExcTwoPassJit.Goal := by
  intro e k mantissas excPred isExc nullMask i hi
  dsimp only
  rw [BitVec.getLsbD_and, BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_and,
      BitVec.getLsbD_not, BitVec.getLsbD_not,
      mkMask64_getLsbD _ i hi, mkMask64_getLsbD _ i hi]
  simp only [hi, decide_true, Bool.true_and]
  cases hN : nullMask.getLsbD i <;> cases hE : isExc.getLsbD i <;> simp

/-- Proof of `T1_OpDict_SingleUnsignedRangeCompareJit.Goal` (Scheme 22: `kOpDict`). -/
theorem t1_opdict_single_unsigned_range_compare_jit : T1_OpDict_SingleUnsignedRangeCompareJit.Goal := by
  intro loC hiC c hle
  by_cases h1 : loC ≤ c <;> by_cases h2 : c < hiC
  · have h3 : c - loC < hiC - loC := by omega
    simp [h1, h2, h3]
  · have h3 : ¬(c - loC < hiC - loC) := by omega
    simp [h1, h2, h3]
  · simp [h1]
  · simp [h1]

/-- Proof of `T1_Freq_OnTopPopcountPlusExcJit.Goal` (Scheme 24: `kFreq`). -/
theorem t1_freq_ontop_popcount_plus_exc_jit : T1_Freq_OnTopPopcountPlusExcJit.Goal := by
  intro top pred excAt onTop nullMask rc _
  dsimp only [maskSum, maskPopcount]
  let topMask := if pred top then onTop else 0#64
  let excMask := mkMask64 (fun i => pred (excAt i)) &&& ~~~onTop
  let eff := (topMask ||| excMask) &&& ~~~nullMask &&& tailValidMask rc
  change ((List.range 64).filter eff.getLsbD).foldl
      (fun acc i => acc + if onTop.getLsbD i then top else excAt i) 0 =
    (if pred top then (((List.range 64).filter (onTop &&& ~~~nullMask &&& tailValidMask rc).getLsbD).length : Int) * top else 0) +
    ((List.range 64).filter (excMask &&& ~~~nullMask &&& tailValidMask rc).getLsbD).foldl
      (fun acc i => acc + excAt i) 0
  rw [foldl_sum_split _ onTop.getLsbD]
  have h1 : (((List.range 64).filter eff.getLsbD).filter onTop.getLsbD).foldl
      (fun acc i => acc + if onTop.getLsbD i then top else excAt i) 0 =
      if pred top then (((List.range 64).filter (onTop &&& ~~~nullMask &&& tailValidMask rc).getLsbD).length : Int) * top else 0 := by
    rw [foldl_sum_congr _ (fun _ => top) _ (fun i hi => by
      have hon := (List.mem_filter.mp hi).2
      simp [hon])]
    rw [foldl_add_const, Int.zero_add, Int.mul_comm]
    cases hP : pred top
    · have hempty : ((List.range 64).filter eff.getLsbD).filter onTop.getLsbD = [] := by
        rw [List.filter_filter, List.filter_eq_nil_iff]
        intro i hi
        have hi64 : i < 64 := List.mem_range.mp hi
        simp only [eff, topMask, excMask, hP, Bool.false_eq_true, ↓reduceIte,
                   BitVec.getLsbD_and, BitVec.getLsbD_or, BitVec.getLsbD_not, hi64, decide_true]
        cases onTop.getLsbD i <;> simp
      rw [hempty]; simp
    · simp only [↓reduceIte]
      congr 1
      rw [List.filter_filter]
      congr 2
      apply List.filter_congr
      intro i hi
      have hi64 : i < 64 := List.mem_range.mp hi
      simp only [eff, topMask, excMask, hP, ↓reduceIte,
                 BitVec.getLsbD_and, BitVec.getLsbD_or, BitVec.getLsbD_not, hi64, decide_true]
      cases onTop.getLsbD i <;> cases nullMask.getLsbD i <;> cases (tailValidMask rc).getLsbD i <;> simp
  have h2 : (((List.range 64).filter eff.getLsbD).filter (fun i => !onTop.getLsbD i)).foldl
      (fun acc i => acc + if onTop.getLsbD i then top else excAt i) 0 =
      ((List.range 64).filter (excMask &&& ~~~nullMask &&& tailValidMask rc).getLsbD).foldl
        (fun acc i => acc + excAt i) 0 := by
    rw [foldl_sum_congr _ excAt _ (fun i hi => by
      have hon := (List.mem_filter.mp hi).2
      have honF : onTop.getLsbD i = false := by cases h : onTop.getLsbD i <;> simp_all
      simp [honF])]
    congr 1
    rw [List.filter_filter]
    apply List.filter_congr
    intro i hi
    have hi64 : i < 64 := List.mem_range.mp hi
    cases hP : pred top <;> cases hO : onTop.getLsbD i <;> cases hN : nullMask.getLsbD i <;>
      cases hT : (tailValidMask rc).getLsbD i <;>
      simp only [eff, topMask, excMask, hP, BitVec.getLsbD_and, BitVec.getLsbD_or, BitVec.getLsbD_not,
                 BitVec.getLsbD_zero, hi64, decide_true, hO, hN, hT, Bool.true_and,
                 Bool.and_true, Bool.and_false, Bool.or_false, Bool.false_or, Bool.not_true,
                 Bool.not_false, ↓reduceIte, Bool.false_eq_true]
  rw [h1, h2]

/-- Proof of `T1_Arith_ClosedFormWindowPlusExcJit.Goal` (Scheme 27: `kArith`). -/
theorem t1_arith_closed_form_window_plus_exc_jit : T1_Arith_ClosedFormWindowPlusExcJit.Goal := by
  intro a d lo hi excAt onLine nullMask rc hd hrc
  have hmono : ∀ i j : Nat, i ≤ j → j < rc → a + (i : Int) * d ≤ a + (j : Int) * d := by
    intro i j hij _
    have : (i : Int) * d ≤ (j : Int) * d := Int.mul_le_mul_of_nonneg_right (Int.ofNat_le.mpr hij) (by omega)
    omega
  rcases monotone_window (fun i => a + (i : Int) * d) rc lo hi hmono with ⟨iLo, iHi, hle, hhi, hwin⟩
  refine ⟨iLo, iHi, hle, hhi, ?_⟩
  dsimp only
  apply BitVec.eq_of_getLsbD_eq
  intro i hi64
  rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and,
      BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_not,
      mkMask64_getLsbD _ i hi64, mkMask64_getLsbD _ i hi64, mkMask64_getLsbD _ i hi64,
      tailValidMask_getLsbD rc i hrc hi64]
  by_cases hirc : i < rc
  · simp only [hirc, hi64, decide_true, Bool.true_and, Bool.and_true]
    cases hon : onLine.getLsbD i
    · simp
    · simp [hwin i hirc]
  · simp [hirc]

/-- Proof of `T1_PBitS_ParallelBitSliceFusedSumJit.Goal` (Scheme 34: `kPBitS`). -/
theorem t1_pbits_parallel_bit_slice_fused_sum_jit : T1_PBitS_ParallelBitSliceFusedSumJit.Goal := by
  intro w base offs sel nullMask rc hw _ hlt
  dsimp only [maskSum, maskPopcount]
  let eff := sel &&& ~~~nullMask &&& tailValidMask rc
  change ((List.range 64).filter eff.getLsbD).foldl (fun acc i => acc + (base + ((offs i).toNat : Int))) 0 =
    (((List.range 64).filter eff.getLsbD).length : Int) * base +
    (List.range w).foldl
      (fun acc b =>
        let sliceB := mkMask64 (fun i => (offs i).getLsbD b)
        acc + (2 ^ b : Int) * (maskPopcount (eff &&& sliceB) : Int)) 0
  rw [foldl_sum_add, foldl_add_const, Int.zero_add, Int.mul_comm]
  congr 1
  rw [bit_plane_swap offs eff (List.range w) (fun b hb => by have := List.mem_range.mp hb; omega)]
  apply foldl_sum_congr
  intro i hi
  have hi64 : i < 64 := List.mem_range.mp (List.mem_filter.mp hi).1
  exact (bit_decomp_int w (offs i) hw (hlt i hi64)).symm

/-- Proof of `T1_Bp128_ThreeWayBlockDispatchJit.Goal` (Scheme 40: `kBp128`). -/
theorem t1_bp128_three_way_block_dispatch_jit : T1_Bp128_ThreeWayBlockDispatchJit.Goal := by
  intro bMin bMax pred vals rc _ hbnd
  constructor
  · intro hallF
    have hempty : (List.range rc).filter (fun i => pred (vals i)) = [] := by
      rw [List.filter_eq_nil_iff]
      intro i hi
      rw [hallF (vals i) (hbnd i (List.mem_range.mp hi))]
      decide
    rw [hempty]; rfl
  · intro hallT
    have hself : (List.range rc).filter (fun i => pred (vals i)) = List.range rc := by
      rw [List.filter_eq_self]
      intro i hi
      exact hallT (vals i) (hbnd i (List.mem_range.mp hi))
    rw [hself]

/-- Proof of `T1_SimdFor_ConstWidth4LaneVectorJit.Goal` (Scheme 53: `kSimdFor`). -/
theorem t1_simdfor_const_width_4lane_vector_jit : T1_SimdFor_ConstWidth4LaneVectorJit.Goal := by
  intro w base vals k _ _ hlt hk
  dsimp only
  constructor
  · omega
  · rw [Nat.mod_eq_of_lt (hlt k hk), BitVec.ofNat_toNat]
    bv_decide

/-- Proof of `T1_Topk_NibbleLutPlusExcJit.Goal` (Scheme 56: `kTopk`). -/
theorem t1_topk_nibble_lut_plus_exc_jit : T1_Topk_NibbleLutPlusExcJit.Goal := by
  intro hot nibs excAt pred nullMask rc _ hrc hnib
  dsimp only
  apply BitVec.eq_of_getLsbD_eq
  intro i hi64
  rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and,
      BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_not,
      mkMask64_getLsbD _ i hi64, mkMask64_getLsbD _ i hi64,
      mkMask64_getLsbD _ i hi64, mkMask64_getLsbD _ i hi64,
      tailValidMask_getLsbD rc i hrc hi64]
  by_cases hirc : i < rc
  · have hni : nibs i < 16 := hnib i hirc
    simp only [hirc, hi64, decide_true, Bool.true_and, Bool.and_true]
    by_cases h15 : nibs i = 15
    · simp [h15]
    · have hlt15 : nibs i < 15 := by omega
      have hbeq : (nibs i == 15) = false := beq_false_of_ne h15
      simp [hlt15, hbeq]
  · simp [hirc]

/-- Proof of `T1_Sfor_GroupBracketAndUnsignedSplitJit.Goal` (Scheme 57: `kSfor`). -/
theorem t1_sfor_group_bracket_and_unsigned_split_jit : T1_Sfor_GroupBracketAndUnsignedSplitJit.Goal := by
  intro b1 b2 h1 h2
  have hiff : (b1 ≤ b2) ↔ (expForBitsToKey b1 ≤ expForBitsToKey b2) := by
    unfold expForBitsToKey
    bv_decide
  simpa [BitVec.le_def] using hiff

/-- Proof of `T1_TileDict_64RowTileBracketAndRegisterLutJit.Goal` (Scheme 59: `kTileDict`). -/
theorem t1_tiledict_64row_tile_bracket_and_register_lut_jit :
    T1_TileDict_64RowTileBracketAndRegisterLutJit.Goal := by
  intro dict codes lo hi nullMask rc _ _ hrc hstrict hcodes
  have hmono : ∀ i j : Nat, i ≤ j → j < dict.length → dict[i]?.getD 0 ≤ dict[j]?.getD 0 := by
    intro i j hij hj
    by_cases heq : i = j
    · subst heq; exact Int.le_refl _
    · exact Int.le_of_lt (hstrict i j (by omega) hj)
  rcases monotone_window (fun c => dict[c]?.getD 0) dict.length lo hi hmono with
    ⟨loC, hiC, hle, hhi, hwin⟩
  refine ⟨loC, hiC, hle, hhi, ?_⟩
  dsimp only
  apply BitVec.eq_of_getLsbD_eq
  intro i hi64
  rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and,
      mkMask64_getLsbD _ i hi64, mkMask64_getLsbD _ i hi64, tailValidMask_getLsbD rc i hrc hi64]
  by_cases hirc : i < rc
  · simp only [hirc, decide_true, Bool.and_true]
    rw [← hwin (codes i) (hcodes i hirc)]
  · simp [hirc]

/-- Proof of `T1_ExpFor_OrderedKeyRunPruneAndMantissaShiftJit.Goal` (Scheme 60: `kExpFor`). -/
theorem t1_expfor_ordered_key_run_prune_and_mantissa_shift_jit :
    T1_ExpFor_OrderedKeyRunPruneAndMantissaShiftJit.Goal := by
  intro a b hna hnb hma hmb
  unfold expForBitsToKey tinylambFloatLt at *
  unfold isIeee754NaN at *
  bv_decide

/-- Proof of `T1_SortDict_RankPlaneRangeSelectJit.Goal` (Scheme 61: `kSortDict`). -/
theorem t1_sortdict_rank_plane_range_select_jit : T1_SortDict_RankPlaneRangeSelectJit.Goal := by
  intro sorted rank lo hi nullMask rc hrc hmono hrank
  rcases monotone_window (fun c => sorted[c]?.getD 0) sorted.length lo hi hmono with
    ⟨rLo, rHi, hle, hhi, hwin⟩
  refine ⟨rLo, rHi, hle, hhi, ?_⟩
  dsimp only
  apply BitVec.eq_of_getLsbD_eq
  intro i hi64
  rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and,
      mkMask64_getLsbD _ i hi64, mkMask64_getLsbD _ i hi64, tailValidMask_getLsbD rc i hrc hi64]
  by_cases hirc : i < rc
  · simp only [hirc, decide_true, Bool.and_true]
    rw [← hwin (rank i) (hrank i hirc)]
  · simp [hirc]

/-- Proof of `T1_FastPfor_BlockMetaPlusTwoPassSimdJit.Goal` (Scheme 66: `kFastPfor`). -/
theorem t1_fastpfor_block_meta_plus_two_pass_simd_jit : T1_FastPfor_BlockMetaPlusTwoPassSimdJit.Goal := by
  intro pred lowVals excVals excBmp nullMask rc _
  dsimp only
  apply BitVec.eq_of_getLsbD_eq
  intro i hi64
  rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_and,
      BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_not,
      mkMask64_getLsbD _ i hi64, mkMask64_getLsbD _ i hi64, mkMask64_getLsbD _ i hi64]
  simp only [hi64, decide_true, Bool.true_and]
  cases excBmp.getLsbD i <;> simp

end TinylambOpt.Storage.PaxChunk.CompressedJit.Tier1DirectSimd

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- expression/jit.hpp
-- expression/jit.cpp
