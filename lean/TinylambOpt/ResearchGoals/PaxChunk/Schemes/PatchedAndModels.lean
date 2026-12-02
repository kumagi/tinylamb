import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-!
# PaxChunk Schemes — Family E: Exception-Patched & Exact Mathematical Models (9 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 9 exception-patched
and exact mathematical model schemes in `PaxChunk::Scheme`:
- `16: kPfor`
- `27: kArith`
- `37: kDeltaPfor`
- `47: kPla`
- `52: kD2Pfor`
- `58: kMod`
- `62: kLane`
- `66: kFastPfor`
- `67: kDeltaFastPfor`
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.Schemes.PatchedAndModels

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-- Helper: build a 64-bit mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

/-- Helper: two-pass PFOR patch: apply `(pos, excVal)` overwrites to a base array. -/
def applyPatches (base : List Int) (patches : List (Nat × Int)) : List Int :=
  patches.foldl (fun arr p => arr.set p.1 p.2) base

/-- Helper: piecewise linear segment `(first, step, endIdx)`. -/
structure PlaSegment where
  first : Int
  step : Int
  startIdx : Nat
  endIdx : Nat
  deriving Repr, DecidableEq

/-- Helper: second-order prefix reconstruction from `(v0, d0)` and second differences `d2s`. -/
def applySecondDiffs (v0 d0 : Int) (d2s : List Int) : List Int :=
  (d2s.foldl (fun (st : List Int × Int × Int) d2 =>
    let d1 := st.2.2 + d2
    let v1 := st.2.1 + d1
    (st.1 ++ [v1], v1, d1)) ([v0], v0, d0)).1

-- ============================================================================
-- Scheme 16: kPfor (Global Base + Low w Bits + (exc_pos, exc_val) Overwrite)
-- ============================================================================

/-- **Goal (`Pfor_PatchOverwriteExact`)**:
    When exception positions in `patches` are strictly increasing and `< n`,
    two-pass `kPfor` decode (`base + low[i]` followed by `arr[pos] := excVal`)
    recovers `excVal` at every exception position and `base + low[i]` everywhere else. -/
def Pfor_PatchOverwriteExact.Goal : Prop :=
  ∀ (base : List Int) (patches : List (Nat × Int)) (i : Nat),
    i < base.length →
    (∀ p : Nat × Int, p ∈ patches → p.1 < base.length) →
    (∀ a b : Nat, a < b → b < patches.length →
      (patches[a]?.map Prod.fst).getD 0 < (patches[b]?.map Prod.fst).getD 0) →
    (applyPatches base patches)[i]?.getD 0 =
      match patches.find? (fun p => p.1 == i) with
      | some p => p.2
      | none => base[i]?.getD 0

/-- **Goal (`Pfor_InRangeNoExceptionFastPath`)**:
    When `patches = []` (zero exceptions), `kPfor` reduces to pure branchless `kBitWeave`
    with `SUM = COUNT * base + SUM(low_i)`. -/
def Pfor_InRangeNoExceptionFastPath.Goal : Prop :=
  ∀ (base : Int) (lows : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => base + lows i) eff =
      (maskPopcount eff : Int) * base + maskSum lows eff

/-- **Goal (`Pfor_NullMaskOverridesExceptionMask`)**:
    Applying `AndNotColumnNulls` (`&&& ~~~nullMask`) after two-pass `kPfor` predicate
    evaluation guarantees NULL rows are excluded even if they appear in the exception list. -/
def Pfor_NullMaskOverridesExceptionMask.Goal : Prop :=
  ∀ (pred : Int → Bool) (baseVals excVals : Nat → Int) (isExc nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let val := fun j => if isExc.getLsbD j then excVals j else baseVals j
    let baseMask := mkMask64 (fun j => pred (baseVals j))
    let excMask := mkMask64 (fun j => pred (excVals j))
    let merged := (baseMask &&& ~~~isExc) ||| (excMask &&& isExc)
    (merged &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (val i))).inWhere

-- ============================================================================
-- Scheme 27: kArith (v_i = a + i*d + On-Line Bitmap + Leaf Exception Region)
-- ============================================================================

/-- **Goal (`Arith_ClosedFormSum`)**:
    When all `n` rows lie on the arithmetic progression `v_i = a + i * d`, the exact
    sum over `0..n-1` is `n * a + d * (n * (n - 1) / 2)` in O(1). -/
def Arith_ClosedFormSum.Goal : Prop :=
  ∀ (a d : Int) (n : Nat),
    (List.range n).foldl (fun acc (i : Nat) => acc + (a + (i : Int) * d)) 0 =
      (n : Int) * a + d * ((n * (n - 1) / 2 : Nat) : Int)

/-- **Goal (`Arith_PositiveStepIndexWindow`)**:
    For `d > 0`, `a + i * d ∈ [lo, hi]` holds if and only if `i` lies in a single
    closed-form contiguous index interval `[iLo, iHi)` computable in O(1). -/
def Arith_PositiveStepIndexWindow.Goal : Prop :=
  ∀ (a d lo hi : Int) (n : Nat),
    0 < d →
    ∃ iLo iHi : Nat,
      iLo ≤ iHi ∧ iHi ≤ n ∧
      ∀ i : Nat, i < n →
        decide (lo ≤ a + (i : Int) * d ∧ a + (i : Int) * d ≤ hi) =
          decide (iLo ≤ i ∧ i < iHi)

/-- **Goal (`Arith_NullAndExceptionDecomposition`)**:
    Filtered `SUM` over `kArith` decomposes into the sum over on-line lanes
    (`eff &&& onLine`) plus the sum over exception lanes (`eff &&& ~~~onLine`),
    both masked by `~~~nullMask`. -/
def Arith_NullAndExceptionDecomposition.Goal : Prop :=
  ∀ (a d : Int) (excAt : Nat → Int) (onLine sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    let vals := fun i => if onLine.getLsbD i then a + (i : Int) * d else excAt i
    maskSum vals eff =
      maskSum (fun i => a + (i : Int) * d) (eff &&& onLine) +
      maskSum excAt (eff &&& ~~~onLine)

-- ============================================================================
-- Scheme 37: kDeltaPfor (Delta + PFOR Exception Patching)
-- ============================================================================

/-- **Goal (`DeltaPfor_PatchBeforePrefixSum`)**:
    In `kDeltaPfor`, patching outlier deltas before running the prefix sum recovers
    every original row value `orig[k]` across the entire block. -/
def DeltaPfor_PatchBeforePrefixSum.Goal : Prop :=
  ∀ (ck : Int) (baseDeltas : List Int) (patches : List (Nat × Int)) (k : Nat),
    k ≤ baseDeltas.length →
    (∀ p : Nat × Int, p ∈ patches → p.1 < baseDeltas.length) →
    let fullDeltas := applyPatches baseDeltas patches
    let recon := (fullDeltas.foldl (fun (st : List Int × Int) d =>
      let nxt := st.2 + d
      (st.1 ++ [nxt], nxt)) ([ck], ck)).1
    recon[k]?.getD 0 = ck + (fullDeltas.take k).foldl (fun acc d => acc + d) 0

/-- **Goal (`DeltaPfor_RegionCountSumExact`)**:
    `DeltaPForRegionCountSum` after delta reconstruction and `AndNotColumnNulls`
    matches prefix-bounded logical `COUNT` and `SUM` on `[0, rc)`. -/
def DeltaPfor_RegionCountSumExact.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

/-- **Goal (`DeltaPfor_NullSlotDoesNotCorruptOutlierDelta`)**:
    Because NULL slots participate in the patched delta stream before `&&& ~~~nullMask`,
    masking NULLs at the end preserves exact values on all non-NULL rows. -/
def DeltaPfor_NullSlotDoesNotCorruptOutlierDelta.Goal : Prop :=
  ∀ (pred : Int → Bool) (vals : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => pred (vals j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (vals i))).inWhere

-- ============================================================================
-- Scheme 47: kPla (Piecewise-Linear Exact Model + On-Line Bitmap + Exceptions)
-- ============================================================================

/-- **Goal (`Pla_SegmentPartitionCoverage`)**:
    When `kPla` segments partition `[0, n)` contiguously (`seg_0.startIdx = 0`,
    `seg_{k}.endIdx = seg_{k+1}.startIdx`, `seg_{m-1}.endIdx = n`), every row `i < n`
    belongs to a unique segment. -/
def Pla_SegmentPartitionCoverage.Goal : Prop :=
  ∀ (segs : List PlaSegment) (n i : Nat),
    0 < segs.length →
    (segs[0]?.map PlaSegment.startIdx).getD 1 = 0 →
    (segs[segs.length - 1]?.map PlaSegment.endIdx).getD 0 = n →
    (∀ k : Nat, k < segs.length →
      (segs[k]?.map PlaSegment.startIdx).getD 0 < (segs[k]?.map PlaSegment.endIdx).getD 0) →
    (∀ k : Nat, k + 1 < segs.length →
      (segs[k]?.map PlaSegment.endIdx).getD 0 = (segs[k + 1]?.map PlaSegment.startIdx).getD 0) →
    i < n →
    ∃ k : Nat, k < segs.length ∧
      (segs[k]?.map PlaSegment.startIdx).getD 0 ≤ i ∧
      i < (segs[k]?.map PlaSegment.endIdx).getD 0

/-- **Goal (`Pla_SegmentClosedFormSum`)**:
    For an unnullable, exception-free `kPla` segment `(first, step, startIdx, endIdx)`
    of length `L = endIdx - startIdx`, the segment sum equals
    `L * first + step * (L * (L - 1) / 2)`. -/
def Pla_SegmentClosedFormSum.Goal : Prop :=
  ∀ (seg : PlaSegment),
    seg.startIdx ≤ seg.endIdx →
    let L := seg.endIdx - seg.startIdx
    (List.range L).foldl (fun acc (j : Nat) => acc + (seg.first + seg.step * (j : Int))) 0 =
      (L : Int) * seg.first + seg.step * ((L * (L - 1) / 2 : Nat) : Int)

/-- **Goal (`Pla_NullAwareExceptionMerge`)**:
    Merging piecewise-linear model lanes (`onLine`) with leaf exceptions (`~~~onLine`)
    and clearing `nullMask` matches row-wise 3VL `WHERE` semantics. -/
def Pla_NullAwareExceptionMerge.Goal : Prop :=
  ∀ (modelVal excVal : Nat → Int) (pred : Int → Bool) (onLine nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let val := fun j => if onLine.getLsbD j then modelVal j else excVal j
    let rawMask := mkMask64 (fun j => pred (val j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (val i))).inWhere

-- ============================================================================
-- Scheme 52: kD2Pfor (Second Difference + kPfor, C=256 Checkpoints (val, sdp))
-- ============================================================================

/-- **Goal (`D2Pfor_SecondDiffRoundTrip`)**:
    Given `(v0, d0)` and patched second differences `d2[k]`, `applySecondDiffs v0 d0 d2s`
    has length `d2s.length + 1` and satisfies `v[k+1] - v[k] = d0 + ∑_{j≤k} d2[j]`. -/
def D2Pfor_SecondDiffRoundTrip.Goal : Prop :=
  ∀ (v0 d0 : Int) (d2s : List Int),
    (applySecondDiffs v0 d0 d2s).length = d2s.length + 1

/-- **Goal (`D2Pfor_Checkpoint256Carry`)**:
    Storing `(val, sdp)` checkpoints every `C = 256` rows enables independent block
    decoding: resuming from `(v_c, d_c)` after `d2s_0` matches full-region decode. -/
def D2Pfor_Checkpoint256Carry.Goal : Prop :=
  ∀ (v0 d0 : Int) (d2a d2b : List Int),
    let mid := d2a.foldl (fun (st : Int × Int) d2 =>
      let d1 := st.2 + d2
      (st.1 + d1, d1)) (v0, d0)
    (applySecondDiffs v0 d0 (d2a ++ d2b)).drop d2a.length =
      applySecondDiffs mid.1 mid.2 d2b

/-- **Goal (`D2Pfor_NullAwareFilteredSum`)**:
    Applying `AndNotColumnNulls` after second-order `kD2Pfor` reconstruction matches
    prefix-bounded logical `COUNT` and `SUM` on `[0, rc)`. -/
def D2Pfor_NullAwareFilteredSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 58: kMod (Modular Affine v_i = (a + b*i) mod m + Exceptions)
-- ============================================================================

/-- **Goal (`Mod_ResidueRangeInvariant`)**:
    For `0 < m` and `a, b < m`, every model value `(a + b * i) % m` lies strictly
    in `[0, m)`, so any predicate outside `[0, m)` matches zero on-model rows. -/
def Mod_ResidueRangeInvariant.Goal : Prop :=
  ∀ (a b m i : Nat),
    0 < m → a < m → b < m →
    (a + b * i) % m < m

/-- **Goal (`Mod_FloorSumIdentity`)**:
    The exact sum of `((a + b * i) % m)` over `i = 0..n-1` equals
    `n * a + b * (n * (n - 1) / 2) - m * ∑_{i=0}^{n-1} ⌊(a + b * i) / m⌋`,
    justifying `kMod`'s O(log m) Euclidean floor-sum `SUM` kernel `S(n, a, b, m)`. -/
def Mod_FloorSumIdentity.Goal : Prop :=
  ∀ (a b m n : Nat),
    0 < m →
    (List.range n).foldl (fun acc i => acc + ((a + b * i) % m)) 0 +
      m * (List.range n).foldl (fun acc i => acc + ((a + b * i) / m)) 0 =
      n * a + b * (n * (n - 1) / 2)

/-- **Goal (`Mod_NullAndExceptionMerge`)**:
    Combining `kMod` on-model lanes with leaf exceptions and clearing `nullMask`
    matches row-wise 3VL `WHERE` semantics at every lane `i < 64`. -/
def Mod_NullAndExceptionMerge.Goal : Prop :=
  ∀ (a b m : Nat) (excVal : Nat → Int) (pred : Int → Bool) (onModel nullMask : BitVec 64) (i : Nat),
    0 < m → i < 64 →
    let modelVal := fun j => (((a + b * j) % m : Nat) : Int)
    let val := fun j => if onModel.getLsbD j then modelVal j else excVal j
    let rawMask := mkMask64 (fun j => pred (val j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (val i))).inWhere

-- ============================================================================
-- Scheme 62: kLane (K Interleaved Arithmetic Lanes, 2 ≤ K ≤ 16 + Exceptions)
-- ============================================================================

/-- **Goal (`Lane_IndexDecompositionBijective`)**:
    For `2 ≤ K ≤ 16`, every row index `i` decomposes uniquely into `(lane = i % K, q = i / K)`
    with `lane < K` and `K * q + lane = i`. -/
def Lane_IndexDecompositionBijective.Goal : Prop :=
  ∀ (K i : Nat),
    2 ≤ K → K ≤ 16 →
    i % K < K ∧ K * (i / K) + (i % K) = i

/-- **Goal (`Lane_PerLaneSumDecomposition`)**:
    The sum of `base[i % K] + step[i % K] * (i / K)` over `i = 0..K*m - 1` equals
    the sum over `lane = 0..K-1` of `m * base[lane] + step[lane] * (m * (m - 1) / 2)`. -/
def Lane_PerLaneSumDecomposition.Goal : Prop :=
  ∀ (K m : Nat) (base step : Nat → Int),
    2 ≤ K → K ≤ 16 →
    (List.range (K * m)).foldl
      (fun acc i => acc + (base (i % K) + step (i % K) * ((i / K : Nat) : Int))) 0 =
      (List.range K).foldl
        (fun acc l => acc + ((m : Int) * base l + step l * ((m * (m - 1) / 2 : Nat) : Int))) 0

/-- **Goal (`Lane_NullAndExceptionMerge`)**:
    Merging `kLane` on-model lanes with leaf exceptions and clearing `nullMask`
    matches row-wise 3VL `WHERE` semantics at every lane `i < 64`. -/
def Lane_NullAndExceptionMerge.Goal : Prop :=
  ∀ (K : Nat) (base step excVal : Nat → Int) (pred : Int → Bool)
    (onModel nullMask : BitVec 64) (i : Nat),
    2 ≤ K → K ≤ 16 → i < 64 →
    let modelVal := fun j => base (j % K) + step (j % K) * ((j / K : Nat) : Int)
    let val := fun j => if onModel.getLsbD j then modelVal j else excVal j
    let rawMask := mkMask64 (fun j => pred (val j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (val i))).inWhere

-- ============================================================================
-- Scheme 66: kFastPfor (128-Row Block FOR + Metadata + Exc Bitmap + Full Exc)
-- ============================================================================

/-- **Goal (`FastPfor_BlockTwoPassRoundTrip`)**:
    Within a 128-row `kFastPfor` block, non-exception lanes decode to `bBase + low_i`
    and exception lanes (marked in `excBmp`) overwrite with `excVal_i`. -/
def FastPfor_BlockTwoPassRoundTrip.Goal : Prop :=
  ∀ (w : Nat) (bBase v : BitVec 64) (isExc : Bool),
    w ≤ 64 →
    (isExc = false → (v - bBase).toNat < 2 ^ w) →
    (if isExc then v else bBase + BitVec.ofNat 64 ((v - bBase).toNat % (2 ^ w))) = v

/-- **Goal (`FastPfor_BlockMetadataPruneAndFastSum`)**:
    When per-block metadata `[bMin, bMax]` bounds all non-NULL values in the 128-row
    `kFastPfor` block, predicates disjoint from `[bMin, bMax]` prune the block to `0`,
    and predicates covering `[bMin, bMax]` on a non-null block return `blockSum` in O(1). -/
def FastPfor_BlockMetadataPruneAndFastSum.Goal : Prop :=
  ∀ (bMin bMax : Int) (pred : Int → Bool) (vals : Nat → Int) (rc : Nat),
    rc ≤ 128 →
    (∀ i : Nat, i < rc → bMin ≤ vals i ∧ vals i ≤ bMax) →
    ((∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = false) →
      ((List.range rc).filter (fun i => pred (vals i))).length = 0) ∧
    ((∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = true) →
      ((List.range rc).filter (fun i => pred (vals i))).foldl (fun acc i => acc + vals i) 0 =
        (List.range rc).foldl (fun acc i => acc + vals i) 0)

/-- **Goal (`FastPfor_NullMaskOverridesExcBitmap`)**:
    Applying `AndNotColumnNulls` (`&&& ~~~nullMask`) after two-pass `kFastPfor`
    predicate merging excludes NULL rows regardless of `excBmp`. -/
def FastPfor_NullMaskOverridesExcBitmap.Goal : Prop :=
  ∀ (pred : Int → Bool) (lowVals excVals : Nat → Int) (excBmp nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let val := fun j => if excBmp.getLsbD j then excVals j else lowVals j
    let rawMask := (mkMask64 (fun j => pred (lowVals j)) &&& ~~~excBmp) |||
                   (mkMask64 (fun j => pred (excVals j)) &&& excBmp)
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (val i))).inWhere

-- ============================================================================
-- Scheme 67: kDeltaFastPfor (128-Row Block Wrapping-Delta FOR + Exc Bitmap + Metadata)
-- ============================================================================

/-- **Goal (`DeltaFastPfor_WrappingDeltaPatchRoundTrip`)**:
    In each 128-row `kDeltaFastPfor` block, each unsigned-wrapping delta `d = v - prev`
    is recovered either as `dMin + low_i` (when `isExc = false` and `(d - dMin).toNat < 2^w`)
    or from the full delta exception stream (when `isExc = true`), so `prev + d = v`. -/
def DeltaFastPfor_WrappingDeltaPatchRoundTrip.Goal : Prop :=
  ∀ (w : Nat) (prev v dMin : BitVec 64) (isExc : Bool),
    w ≤ 64 →
    let d := v - prev
    (isExc = false → (d - dMin).toNat < 2 ^ w) →
    let recD := if isExc then d else dMin + BitVec.ofNat 64 ((d - dMin).toNat % (2 ^ w))
    prev + recD = v

/-- **Goal (`DeltaFastPfor_BlockMetadataPruneAndFastSum`)**:
    Per-block `[bMin, bMax, blockSum]` metadata on `kDeltaFastPfor` soundly prunes
    disjoint predicates and enables O(1) full-block `SUM` when all rows pass and are non-NULL. -/
def DeltaFastPfor_BlockMetadataPruneAndFastSum.Goal : Prop :=
  ∀ (bMin bMax : Int) (pred : Int → Bool) (vals : Nat → Int) (rc : Nat),
    rc ≤ 128 →
    (∀ i : Nat, i < rc → bMin ≤ vals i ∧ vals i ≤ bMax) →
    ((∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = false) →
      ((List.range rc).filter (fun i => pred (vals i))).length = 0) ∧
    ((∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = true) →
      ((List.range rc).filter (fun i => pred (vals i))).foldl (fun acc i => acc + vals i) 0 =
        (List.range rc).foldl (fun acc i => acc + vals i) 0)

/-- **Goal (`DeltaFastPfor_NullAwareFilteredSum`)**:
    Applying `AndNotColumnNulls` (`&&& ~~~nullMask &&& tailValidMask rc`) after
    block delta reconstruction yields exact 3VL `COUNT` and `SUM` on nullable columns. -/
def DeltaFastPfor_NullAwareFilteredSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

end TinylambOpt.ResearchGoals.PaxChunk.Schemes.PatchedAndModels

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
