import Std.Tactic.BVDecide
import TinylambOpt.JitSimd.BranchlessJitCodegen

/-!
# PaxChunk Semantics Foundation: Null Bitmaps, 64-Row Masks, Tail Padding, and ZoneMaps

Formal specifications and machine-checked proofs for the core null-handling and
64-row bitmask semantics shared across all `LSTable` / `PaxChunk` column
encodings in Tinylamb:

1. `msbNullByte_to_lsbWord_exact`: MSB-first null-bitmap bytes reversed via
   `rle8ReverseByte` into an LSB-first 64-bit word agree with `cellIsNull`.
2. `rawPredMask_to_kleene3vl_sound`: lifting branchless raw predicate masks with
   external null masks preserves Kleene 3VL `NOT`, `AND`, `OR`, and `WHERE`.
3. `tailWord_validMask_sound`: masking trailing 64-row words with
   `tailValidMask rc` makes word-level `COUNT`/`SUM`/`MIN`/`MAX` match the
   logical prefix `[0, rc)`.
4. `zonemap_null_zero_overlap_sound`: disjoint ZoneMaps prune safely even when
   NULL slots store raw `0` that satisfies `pred`.
5. `omit_andNotNulls_counterexample`: counterexample proving `AndNotColumnNulls`
   cannot be omitted on nullable batches.

Also provides the shared `mkMask64`, `mkMask64_getLsbD`, and
`tailValidMask_getLsbD` utilities reused by the `PaxChunk` scheme and
compressed-JIT modules.
-/

namespace TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics

open TinylambOpt

/-- Exact 3-stage bit reversal on a byte, matching `Rle8ReverseByte` in
    `table/pax_chunk/pax_chunk_codecs.cpp`. -/
def rle8ReverseByte (v : BitVec 8) : BitVec 8 :=
  let v1 := ((v &&& 0x55#8) <<< 1) ||| ((v &&& 0xAA#8) >>> 1)
  let v2 := ((v1 &&& 0x33#8) <<< 2) ||| ((v1 &&& 0xCC#8) >>> 2)
  (v2 <<< 4) ||| (v2 >>> 4)

/-- MSB-first per-byte null test, matching `CellIsNull(null_bmp, row)`:
    bit `7 - (row % 8)` of byte `row / 8`. -/
def cellIsNull (nullBmp : List (BitVec 8)) (row : Nat) : Bool :=
  let b := nullBmp[row / 8]?.getD 0#8
  b.getLsbD (7 - (row % 8))

/-- Assemble 8 consecutive MSB-first null-bitmap bytes into a single LSB-first
    64-bit word via `rle8ReverseByte`, matching `AndNotColumnNulls` in
    `table/pax_chunk/pax_chunk_aggregate.cpp`. -/
def msbBytesToLsbWord (bytes : List (BitVec 8)) : BitVec 64 :=
  (List.range 8).foldl
    (fun acc k =>
      let rev := rle8ReverseByte (bytes[k]?.getD 0#8)
      acc ||| (rev.zeroExtend 64 <<< (8 * k)))
    0#64

/-- Build a 64-bit LSB-first mask from a per-lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

/-- Valid-row bitmask for a 64-row word containing `rc` logical rows (`rc ≤ 64`):
    low `min 64 rc` bits are 1, high padding bits are 0. -/
def tailValidMask (rc : Nat) : BitVec 64 :=
  BitVec.ofNat 64 (2 ^ (min 64 rc) - 1)

/-- Popcount of a 64-bit mask over lanes `0..63`. -/
def maskPopcount (w : BitVec 64) : Nat :=
  ((List.range 64).filter w.getLsbD).length

/-- Sum of values at selected lanes of a 64-row word. -/
def maskSum (vals : Nat → Int) (sel : BitVec 64) : Int :=
  ((List.range 64).filter sel.getLsbD).foldl (fun acc i => acc + vals i) 0

/-- Minimum of values at selected lanes of a 64-row word (`none` if empty). -/
def maskMin (vals : Nat → Int) (sel : BitVec 64) : Option Int :=
  ((List.range 64).filter sel.getLsbD).foldl
    (fun acc i =>
      match acc with
      | none => some (vals i)
      | some m => some (min m (vals i)))
    none

/-- Maximum of values at selected lanes of a 64-row word (`none` if empty). -/
def maskMax (vals : Nat → Int) (sel : BitVec 64) : Option Int :=
  ((List.range 64).filter sel.getLsbD).foldl
    (fun acc i =>
      match acc with
      | none => some (vals i)
      | some m => some (max m (vals i)))
    none

/-- Prefix-bounded logical aggregation helpers over `0..rc-1`. -/
def prefixPopcount (sel : BitVec 64) (rc : Nat) : Nat :=
  ((List.range (min 64 rc)).filter sel.getLsbD).length

def prefixSum (vals : Nat → Int) (sel : BitVec 64) (rc : Nat) : Int :=
  ((List.range (min 64 rc)).filter sel.getLsbD).foldl (fun acc i => acc + vals i) 0

def prefixMin (vals : Nat → Int) (sel : BitVec 64) (rc : Nat) : Option Int :=
  ((List.range (min 64 rc)).filter sel.getLsbD).foldl
    (fun acc i =>
      match acc with
      | none => some (vals i)
      | some m => some (min m (vals i)))
    none

def prefixMax (vals : Nat → Int) (sel : BitVec 64) (rc : Nat) : Option Int :=
  ((List.range (min 64 rc)).filter sel.getLsbD).foldl
    (fun acc i =>
      match acc with
      | none => some (vals i)
      | some m => some (max m (vals i)))
    none

/-- Lift a raw 64-row predicate bitmask and LSB-first null mask into a 3VL `BitMask64`. -/
def liftRawPredMask (rawMatch nullMask : BitVec 64) : BitMask64 :=
  { trueMask := rawMatch &&& ~~~nullMask
    nullMask := nullMask }

/-- Reference SQL 3VL evaluation of a single-column predicate on `Option Int`. -/
def evalPred3vl (pred : Int → Bool) : Option Int → SqlBool
  | none => .tNull
  | some v => if pred v then .tTrue else .tFalse

-- Sanity checks on `rle8ReverseByte` and `msbBytesToLsbWord`.
#guard rle8ReverseByte 0x80#8 == 0x01#8
#guard rle8ReverseByte 0x01#8 == 0x80#8
#guard (msbBytesToLsbWord [0x80#8]).getLsbD 0 == true
#guard (msbBytesToLsbWord [0x80#8]).getLsbD 7 == false

/-- **Goal 1.1 (`MsbNullByteToLsbWordExact`)**:
    Converting 8 bytes of MSB-first `null_bitmaps` via `Rle8ReverseByte` into an
    LSB-first `BitVec 64` matches `CellIsNull` at every lane `i < 64`. -/
def MsbNullByteToLsbWordExact.Goal : Prop :=
  ∀ (nullBmp : List (BitVec 8)) (i : Nat),
    i < 64 →
    (msbBytesToLsbWord nullBmp).getLsbD i = cellIsNull nullBmp i

/-- **Goal 1.2 (`RawPredMaskToKleene3vlSound`)**:
    Evaluating predicates branchlessly on raw decoded payloads (where NULL slots may
    hold arbitrary garbage, e.g. `0`), lifting to `BitMask64 := ⟨rawMatch &&& ~~~nullMask, nullMask⟩`,
    and composing via Kleene 3VL (`not`, `and`, `or`) plus `WHERE` (`trueMask &&& ~~~nullMask`)
    matches row-wise `SqlBool` semantics at every lane `i < 64`. -/
def RawPredMaskToKleene3vlSound.Goal : Prop :=
  ∀ (predA predB : Int → Bool)
    (rawValsA rawValsB : Nat → Int)
    (rawMatchA rawMatchB nullMaskA nullMaskB : BitVec 64)
    (i : Nat),
    i < 64 →
    (∀ j : Nat, j < 64 → rawMatchA.getLsbD j = predA (rawValsA j)) →
    (∀ j : Nat, j < 64 → rawMatchB.getLsbD j = predB (rawValsB j)) →
    let colA := fun j => if nullMaskA.getLsbD j then none else some (rawValsA j)
    let colB := fun j => if nullMaskB.getLsbD j then none else some (rawValsB j)
    let mA := liftRawPredMask rawMatchA nullMaskA
    let mB := liftRawPredMask rawMatchB nullMaskB
    let sA := evalPred3vl predA (colA i)
    let sB := evalPred3vl predB (colB i)
    (mA.not).laneAt i = sA.not ∧
    (mA.and mB).laneAt i = sA.and sB ∧
    (mA.or mB).laneAt i = sA.or sB ∧
    ((mA.trueMask &&& ~~~mA.nullMask).getLsbD i = sA.inWhere)

/-- **Goal 1.3 (`TailWordValidMaskSound`)**:
    When a final 64-row word has `rc ≤ 64` logical rows, masking the selection word
    with `tailValidMask rc` guarantees that word-level `COUNT`, `SUM`, `MIN`, and `MAX`
    agree with the logical prefix `[0, rc)` regardless of arbitrary high padding bits. -/
def TailWordValidMaskSound.Goal : Prop :=
  ∀ (rc : Nat) (sel : BitVec 64) (vals : Nat → Int),
    rc ≤ 64 →
    let masked := sel &&& tailValidMask rc
    maskPopcount masked = prefixPopcount sel rc ∧
    maskSum vals masked = prefixSum vals sel rc ∧
    maskMin vals masked = prefixMin vals sel rc ∧
    maskMax vals masked = prefixMax vals sel rc

/-- **Goal 1.4 (`ZoneMapNullZeroOverlapSound`)**:
    A row-group ZoneMap `[zMin, zMax]` summarizes non-NULL values only, while NULL
    slots may store raw `0` in compressed buffers. If `pred` is false on every
    integer in `[zMin, zMax]`, then after `AndNotColumnNulls` (`&&& ~~~nullMask`)
    no logical row passes—even when `pred 0 = true` and NULLs are present. -/
def ZoneMapNullZeroOverlapSound.Goal : Prop :=
  ∀ (zMin zMax : Int) (pred : Int → Bool)
    (rawVals : Nat → Int) (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    (∀ v : Int, zMin ≤ v ∧ v ≤ zMax → pred v = false) →
    (∀ i : Nat, i < rc →
      nullMask.getLsbD i = false → zMin ≤ rawVals i ∧ rawVals i ≤ zMax) →
    (∀ i : Nat, i < rc → rawMatch.getLsbD i = pred (rawVals i)) →
    (rawMatch &&& ~~~nullMask &&& tailValidMask rc) = 0#64

/-- **Goal 1.5 (`OmitAndNotNullsCounterexample`)**:
    Omitting `AndNotColumnNulls` when NULL slots decode to raw `0` is unsound:
    there exists a nullable 1-row batch (with a NULL slot holding raw `0`) where
    evaluating `v ≥ 0` or `NOT (v = 1)` without masking by `~~~nullMask` erroneously
    accepts the NULL row. -/
def OmitAndNotNullsCounterexample.Goal : Prop :=
  ∃ (rawVal : Int) (nullMask : BitVec 64),
    rawVal = 0 ∧
    nullMask.getLsbD 0 = true ∧
    let predGe0 : Int → Bool := fun v => decide (v ≥ 0)
    let predNe1 : Int → Bool := fun v => !(decide (v = 1))
    let rawMaskGe0 : BitVec 64 := if predGe0 rawVal then 1#64 else 0#64
    let rawMaskNe1 : BitVec 64 := if predNe1 rawVal then 1#64 else 0#64
    rawMaskGe0.getLsbD 0 ≠ (evalPred3vl predGe0 none).inWhere ∧
    rawMaskNe1.getLsbD 0 ≠ ((evalPred3vl (fun v => decide (v = 1)) none).not).inWhere

/-! ## Shared & Helper Lemmas -/

private theorem mkMask64_foldl_step (f : Nat → Bool) (xs : List Nat)
    (acc : BitVec 64) (i : Nat) (hi : i < 64) (hxs : ∀ x ∈ xs, x < 64) :
    (xs.foldl (fun a j => if f j then a ||| (1#64 <<< j) else a) acc).getLsbD i =
      (acc.getLsbD i || (decide (i ∈ xs) && f i)) := by
  induction xs generalizing acc with
  | nil => simp
  | cons x xs ih =>
    have hx64 : x < 64 := hxs x (by simp)
    have hxs' : ∀ y ∈ xs, y < 64 := fun y hy => hxs y (by simp [hy])
    rw [List.foldl_cons, ih _ hxs']
    by_cases hfx : f x
    · simp only [hfx, ↓reduceIte, BitVec.getLsbD_or, BitVec.getLsbD_shiftLeft,
                 BitVec.getLsbD_one, hi, decide_true, Bool.true_and, List.mem_cons]
      by_cases hix : i = x
      · subst hix; simp [hx64, hfx]
      · have hne : ¬(i < x) → i - x ≠ 0 := by omega
        by_cases hlt : i < x
        · simp [hlt, hix]
        · simp [hlt, hne hlt, hix]
    · simp only [hfx, Bool.false_eq_true, ↓reduceIte, List.mem_cons]
      by_cases hix : i = x
      · subst hix; simp [hfx]
      · simp [hix]

/-- Lane `i < 64` of `mkMask64 f` equals `f i`. -/
theorem mkMask64_getLsbD (f : Nat → Bool) (i : Nat) (hi : i < 64) :
    (mkMask64 f).getLsbD i = f i := by
  unfold mkMask64
  rw [mkMask64_foldl_step f (List.range 64) 0#64 i hi (fun x hx => List.mem_range.mp hx)]
  simp [List.mem_range, hi]

/-- Lane `i < 64` of `tailValidMask rc` (`rc ≤ 64`) is set iff `i < rc`. -/
theorem tailValidMask_getLsbD (rc i : Nat) (hrc : rc ≤ 64) (hi : i < 64) :
    (tailValidMask rc).getLsbD i = decide (i < rc) := by
  unfold tailValidMask
  have hmin : min 64 rc = rc := Nat.min_eq_right hrc
  rw [hmin, BitVec.getLsbD_ofNat]
  simp only [hi, decide_true, Bool.true_and, Nat.testBit_two_pow_sub_one]

private theorem rle8ReverseByte_getLsbD (v : BitVec 8) (j : Nat) (hj : j < 8) :
    (rle8ReverseByte v).getLsbD j = v.getLsbD (7 - j) := by
  have hCases : j = 0 ∨ j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 ∨ j = 5 ∨ j = 6 ∨ j = 7 := by omega
  rcases hCases with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;>
    (unfold rle8ReverseByte; bv_decide)

private theorem byteShift_getLsbD (x : BitVec 8) (k i : Nat) (hi : i < 64) :
    (x.zeroExtend 64 <<< (8 * k)).getLsbD i =
      if i / 8 == k then x.getLsbD (i % 8) else false := by
  simp only [BitVec.getLsbD_shiftLeft, BitVec.zeroExtend, BitVec.getLsbD_setWidth,
             hi, decide_true, Bool.true_and]
  by_cases h1 : 8 * k ≤ i
  · have hNotLt : ¬(i < 8 * k) := by omega
    by_cases h2 : i - 8 * k < 8
    · have hk : i / 8 = k := by omega
      have hm : i - 8 * k = i % 8 := by omega
      have h64 : i % 8 < 64 := by omega
      simp [hNotLt, hk, hm, h64]
    · have hk : i / 8 ≠ k := by omega
      have hge : 8 ≤ i - 8 * k := by omega
      simp [hNotLt, beq_false_of_ne hk, BitVec.getLsbD_of_ge x (i - 8 * k) hge]
  · have hLt : i < 8 * k := by omega
    have hk : i / 8 ≠ k := by omega
    simp [hLt, beq_false_of_ne hk]

private theorem range_split_at (rc : Nat) (hrc : rc ≤ 64) :
    List.range 64 = List.range rc ++ (List.range (64 - rc)).map (· + rc) := by
  have h := List.range_add (n := rc) (m := 64 - rc)
  have h64 : rc + (64 - rc) = 64 := by omega
  rw [h64] at h
  rw [h]
  congr 1
  apply List.map_congr_left
  intro x _
  omega

private theorem filter_range64_masked (rc : Nat) (sel : BitVec 64) (hrc : rc ≤ 64) :
    (List.range 64).filter (sel &&& tailValidMask rc).getLsbD =
      (List.range rc).filter sel.getLsbD := by
  rw [range_split_at rc hrc, List.filter_append]
  have hLeft :
      (List.range rc).filter (sel &&& tailValidMask rc).getLsbD =
        (List.range rc).filter sel.getLsbD := by
    apply List.filter_congr
    intro i hi
    have hlt : i < rc := List.mem_range.mp hi
    have h64 : i < 64 := by omega
    rw [BitVec.getLsbD_and, tailValidMask_getLsbD rc i hrc h64]
    simp [hlt]
  have hRight :
      ((List.range (64 - rc)).map (· + rc)).filter (sel &&& tailValidMask rc).getLsbD = [] := by
    rw [List.filter_eq_nil_iff]
    intro x hx
    rcases List.mem_map.mp hx with ⟨y, hy, rfl⟩
    have hyLt : y < 64 - rc := List.mem_range.mp hy
    have h64 : y + rc < 64 := by omega
    have hge : ¬(y + rc < rc) := by omega
    rw [BitVec.getLsbD_and, tailValidMask_getLsbD rc (y + rc) hrc h64]
    simp [hge]
  rw [hLeft, hRight, List.append_nil]

private theorem liftRawPredMask_laneAt
    (pred : Int → Bool) (rawVals : Nat → Int) (rawMatch nullMask : BitVec 64)
    (i : Nat) (hi : i < 64) (hMatch : rawMatch.getLsbD i = pred (rawVals i)) :
    (liftRawPredMask rawMatch nullMask).laneAt i =
      evalPred3vl pred (if nullMask.getLsbD i then none else some (rawVals i)) := by
  unfold liftRawPredMask BitMask64.laneAt evalPred3vl
  simp only [BitVec.getLsbD_and, BitVec.getLsbD_not, hi, decide_true, Bool.true_and, hMatch]
  cases hN : nullMask.getLsbD i <;> simp

/-! ## Proofs of the 5 Goals -/

/-- Proof of Goal 1.1 (`MsbNullByteToLsbWordExact.Goal`). -/
theorem msbNullByte_to_lsbWord_exact : MsbNullByteToLsbWordExact.Goal := by
  intro nullBmp i hi
  have hRange : List.range 8 = [0, 1, 2, 3, 4, 5, 6, 7] := by decide
  unfold msbBytesToLsbWord cellIsNull
  rw [hRange]
  simp only [List.foldl_cons, List.foldl_nil, BitVec.getLsbD_or, BitVec.getLsbD_zero,
             Bool.false_or, byteShift_getLsbD _ _ i hi]
  have hDiv : i / 8 < 8 := by omega
  have hMod : i % 8 < 8 := Nat.mod_lt i (by decide)
  have hCases :
      i / 8 = 0 ∨ i / 8 = 1 ∨ i / 8 = 2 ∨ i / 8 = 3 ∨
      i / 8 = 4 ∨ i / 8 = 5 ∨ i / 8 = 6 ∨ i / 8 = 7 := by omega
  rcases hCases with h | h | h | h | h | h | h | h <;>
    simp [h, rle8ReverseByte_getLsbD _ (i % 8) hMod]

/-- Proof of Goal 1.2 (`RawPredMaskToKleene3vlSound.Goal`). -/
theorem rawPredMask_to_kleene3vl_sound : RawPredMaskToKleene3vlSound.Goal := by
  intro predA predB rawValsA rawValsB rawMatchA rawMatchB nullMaskA nullMaskB i hi hA hB
  dsimp only
  have hLaneA := liftRawPredMask_laneAt predA rawValsA rawMatchA nullMaskA i hi (hA i hi)
  have hLaneB := liftRawPredMask_laneAt predB rawValsB rawMatchB nullMaskB i hi (hB i hi)
  have h3vl := bitmask64_3vl_sound (liftRawPredMask rawMatchA nullMaskA)
    (liftRawPredMask rawMatchB nullMaskB) i hi
  rw [hLaneA, hLaneB] at h3vl
  exact h3vl

/-- Proof of Goal 1.3 (`TailWordValidMaskSound.Goal`). -/
theorem tailWord_validMask_sound : TailWordValidMaskSound.Goal := by
  intro rc sel vals hrc
  dsimp only
  have hmin : min 64 rc = rc := Nat.min_eq_right hrc
  have hList := filter_range64_masked rc sel hrc
  refine ⟨?_, ?_, ?_, ?_⟩
  · unfold maskPopcount prefixPopcount; rw [hmin, hList]
  · unfold maskSum prefixSum; rw [hmin, hList]
  · unfold maskMin prefixMin; rw [hmin, hList]
  · unfold maskMax prefixMax; rw [hmin, hList]

/-- Proof of Goal 1.4 (`ZoneMapNullZeroOverlapSound.Goal`). -/
theorem zonemap_null_zero_overlap_sound : ZoneMapNullZeroOverlapSound.Goal := by
  intro zMin zMax pred rawVals rawMatch nullMask rc hrc hDisjoint hZone hMatch
  apply BitVec.eq_of_getLsbD_eq
  intro i hi
  rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_not,
      tailValidMask_getLsbD rc i hrc hi, BitVec.getLsbD_zero]
  simp only [hi, decide_true, Bool.true_and]
  by_cases hLt : i < rc
  · cases hN : nullMask.getLsbD i
    · have hIn := hZone i hLt hN
      have hPredFalse := hDisjoint (rawVals i) hIn
      have hM : rawMatch.getLsbD i = false := by rw [hMatch i hLt, hPredFalse]
      simp [hM]
    · simp
  · simp [hLt]

/-- Proof of Goal 1.5 (`OmitAndNotNullsCounterexample.Goal`). -/
theorem omit_andNotNulls_counterexample : OmitAndNotNullsCounterexample.Goal := by
  refine ⟨0, 1#64, rfl, by decide, ?_, ?_⟩ <;> decide

end TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- expression/jit.cpp
