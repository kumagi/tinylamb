import Std.Tactic.BVDecide
import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-!
# Proofs for `PaxChunk.NullAndMaskSemantics`

Machine-checked proofs (zero `sorry`) of all 5 goals in
`TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics`:
1. `msbNullByte_to_lsbWord_exact`
2. `rawPredMask_to_kleene3vl_sound`
3. `tailWord_validMask_sound`
4. `zonemap_null_zero_overlap_sound`
5. `omit_andNotNulls_counterexample`
-/

namespace TinylambOpt.ResearchProofs.PaxChunk.NullAndMaskSemantics

open TinylambOpt
open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-! ## Helper lemmas -/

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

private theorem testBit_two_pow_sub_one (rc i : Nat) :
    Nat.testBit (2 ^ rc - 1) i = decide (i < rc) := by
  induction rc generalizing i with
  | zero => simp
  | succ n ih =>
    have hpow : 2 ^ (n + 1) - 1 = 2 * (2 ^ n - 1) + 1 := by
      have hpos : 1 ≤ 2 ^ n := Nat.one_le_two_pow
      have : 2 ^ (n + 1) = 2 * 2 ^ n := by rw [Nat.pow_succ, Nat.mul_comm]
      omega
    rw [hpow]
    cases i with
    | zero =>
      simp [Nat.testBit_zero]
    | succ j =>
      have hodd : (2 * (2 ^ n - 1) + 1) / 2 = 2 ^ n - 1 := by omega
      rw [Nat.testBit_succ, hodd, ih j]
      simp

private theorem tailValidMask_getLsbD (rc i : Nat) (hrc : rc ≤ 64) (hi : i < 64) :
    (tailValidMask rc).getLsbD i = decide (i < rc) := by
  unfold tailValidMask
  have hmin : min 64 rc = rc := Nat.min_eq_right hrc
  rw [hmin, BitVec.getLsbD_ofNat]
  simp only [hi, decide_true, Bool.true_and]
  exact testBit_two_pow_sub_one rc i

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

/-- ✅ Proof of Goal 1.1 (`MsbNullByteToLsbWordExact.Goal`). -/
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

/-- ✅ Proof of Goal 1.2 (`RawPredMaskToKleene3vlSound.Goal`). -/
theorem rawPredMask_to_kleene3vl_sound : RawPredMaskToKleene3vlSound.Goal := by
  intro predA predB rawValsA rawValsB rawMatchA rawMatchB nullMaskA nullMaskB i hi hA hB
  dsimp only
  have hLaneA := liftRawPredMask_laneAt predA rawValsA rawMatchA nullMaskA i hi (hA i hi)
  have hLaneB := liftRawPredMask_laneAt predB rawValsB rawMatchB nullMaskB i hi (hB i hi)
  have h3vl := bitmask64_3vl_sound (liftRawPredMask rawMatchA nullMaskA)
    (liftRawPredMask rawMatchB nullMaskB) i hi
  rw [hLaneA, hLaneB] at h3vl
  exact h3vl

/-- ✅ Proof of Goal 1.3 (`TailWordValidMaskSound.Goal`). -/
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

/-- ✅ Proof of Goal 1.4 (`ZoneMapNullZeroOverlapSound.Goal`). -/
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

/-- ✅ Proof of Goal 1.5 (`OmitAndNotNullsCounterexample.Goal`). -/
theorem omit_andNotNulls_counterexample : OmitAndNotNullsCounterexample.Goal := by
  refine ⟨0, 1#64, rfl, by decide, ?_, ?_⟩ <;> decide

end TinylambOpt.ResearchProofs.PaxChunk.NullAndMaskSemantics

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- expression/jit.cpp
