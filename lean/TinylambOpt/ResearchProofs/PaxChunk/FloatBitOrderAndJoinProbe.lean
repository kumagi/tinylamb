import Std.Tactic.BVDecide
import TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe

/-!
# Proofs for `PaxChunk.FloatBitOrderAndJoinProbe`

Machine-checked proofs (zero `sorry`) of all 3 goals in
`TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe`:
1. `ieee754_branchless_totalOrder_key` (`bv_decide`)
2. `branchless_hashProbe_nullMask_sound`
3. `compressed_leftJoin_nullPreserve_sound`
-/

namespace TinylambOpt.ResearchProofs.PaxChunk.FloatBitOrderAndJoinProbe

open TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe

/-! ## Helper lemmas -/

private theorem mkBitMask64_foldl_step (f : Nat → Bool) (xs : List Nat)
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

private theorem mkBitMask64_getLsbD (f : Nat → Bool) (i : Nat) (hi : i < 64) :
    (mkBitMask64 f).getLsbD i = f i := by
  unfold mkBitMask64
  rw [mkBitMask64_foldl_step f (List.range 64) 0#64 i hi (fun x hx => List.mem_range.mp hx)]
  simp [List.mem_range, hi]

private theorem expFor_roundtrip_left (a : BitVec 64) :
    expForKeyToBits (expForBitsToKey a) = a := by
  unfold expForKeyToBits expForBitsToKey
  bv_decide

private theorem expFor_roundtrip_right (a : BitVec 64) :
    expForBitsToKey (expForKeyToBits a) = a := by
  unfold expForBitsToKey expForKeyToBits
  bv_decide

private theorem canonicalFloatOrderKey_eq (a b : BitVec 64) :
    (canonicalFloatOrderKey a == canonicalFloatOrderKey b) = tinylambFloatEq a b := by
  unfold canonicalFloatOrderKey tinylambFloatEq isIeee754NaN expForBitsToKey
  bv_decide

private theorem canonicalFloatOrderKey_lt (a b : BitVec 64) :
    BitVec.ult (canonicalFloatOrderKey a) (canonicalFloatOrderKey b) = tinylambFloatLt a b := by
  unfold canonicalFloatOrderKey tinylambFloatLt isIeee754NaN expForBitsToKey
  bv_decide

/-! ## Proofs of the 3 Goals -/

/-- ✅ Proof of Goal 5.1 (`Ieee754BranchlessTotalOrderKey.Goal`). -/
theorem ieee754_branchless_totalOrder_key : Ieee754BranchlessTotalOrderKey.Goal := by
  intro a b
  exact ⟨expFor_roundtrip_left a, expFor_roundtrip_right a,
         canonicalFloatOrderKey_eq a b, canonicalFloatOrderKey_lt a b⟩

/-- ✅ Proof of Goal 5.2 (`BranchlessHashProbeNullMaskSound.Goal`). -/
theorem branchless_hashProbe_nullMask_sound : BranchlessHashProbeNullMaskSound.Goal := by
  intro table logCap hashFn rawKeys nullMask i _ hLogHi hSize hi
  dsimp only
  constructor
  · have hPowLt : 2 ^ logCap < 2 ^ 64 := Nat.pow_lt_pow_right (by decide : 1 < 2) (by omega)
    have hMaskLt : 2 ^ logCap - 1 < 2 ^ logCap := by
      have hpos : 1 ≤ 2 ^ logCap := Nat.one_le_two_pow
      omega
    have hMask64 : (BitVec.ofNat 64 (2 ^ logCap - 1)).toNat = 2 ^ logCap - 1 := by
      rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by omega)]
    rw [BitVec.toNat_and]
    have hLe : (hashFn (rawKeys i)).toNat &&& (BitVec.ofNat 64 (2 ^ logCap - 1)).toNat ≤
        (BitVec.ofNat 64 (2 ^ logCap - 1)).toNat := Nat.and_le_right
    rw [hMask64] at hLe ⊢
    omega
  · rw [BitVec.getLsbD_and, BitVec.getLsbD_not,
        mkBitMask64_getLsbD (fun j => (speculativeHashProbe table logCap hashFn (rawKeys j)).1) i hi]
    simp only [hi, decide_true, Bool.true_and]
    cases hN : nullMask.getLsbD i <;> simp [sqlInnerJoinHit]

/-- ✅ Proof of Goal 5.3 (`CompressedLeftJoinNullPreserveSound.Goal`). -/
theorem compressed_leftJoin_nullPreserve_sound : CompressedLeftJoinNullPreserveSound.Goal := by
  intro table logCap hashFn rawKeys nullMask i _ _ _ _
  dsimp only
  cases hN : nullMask.getLsbD i <;>
    simp [branchlessLeftJoinOut, sqlLeftJoinPayload]

end TinylambOpt.ResearchProofs.PaxChunk.FloatBitOrderAndJoinProbe

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- executor/hash_join.cpp
-- expression/jit.cpp
