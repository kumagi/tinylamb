import Std.Tactic.BVDecide
import TinylambOpt.ResearchGoals.PaxChunk.FixedWidthBranchless

/-!
# Proofs for `PaxChunk.FixedWidthBranchless`

Machine-checked proofs (zero `sorry`) of all 4 goals in
`TinylambOpt.ResearchGoals.PaxChunk.FixedWidthBranchless`:
1. `forBp_roundtrip_and_no_poison`
2. `wideLoad_tail_bounds_sound`
3. `forBp_predicate_shift_sound`
4. `byteslice_pbits_compareMask_sound`
-/

namespace TinylambOpt.ResearchProofs.PaxChunk.FixedWidthBranchless

open TinylambOpt.ResearchGoals.PaxChunk.FixedWidthBranchless

/-! ## Helper lemmas -/

private theorem allOnes64_getLsbD (i : Nat) (hi : i < 64) :
    (18446744073709551615#64).getLsbD i = true := by
  have h : (18446744073709551615#64) = ~~~0#64 := rfl
  rw [h, BitVec.getLsbD_not, BitVec.getLsbD_zero]
  simp [hi]

private theorem testBit_two_pow_sub_one (w i : Nat) :
    Nat.testBit (2 ^ w - 1) i = decide (i < w) := by
  induction w generalizing i with
  | zero => simp
  | succ n ih =>
    have hpow : 2 ^ (n + 1) - 1 = 2 * (2 ^ n - 1) + 1 := by
      have hpos : 1 ≤ 2 ^ n := Nat.one_le_two_pow
      have : 2 ^ (n + 1) = 2 * 2 ^ n := by rw [Nat.pow_succ, Nat.mul_comm]
      omega
    rw [hpow]
    cases i with
    | zero => simp [Nat.testBit_zero]
    | succ j =>
      have hodd : (2 * (2 ^ n - 1) + 1) / 2 = 2 ^ n - 1 := by omega
      rw [Nat.testBit_succ, hodd, ih j]
      simp

private theorem safeWidthMask_getLsbD (w i : Nat) (hw : w ≤ 64) (hi : i < 64) :
    (safeWidthMask w).getLsbD i = decide (i < w) := by
  unfold safeWidthMask
  by_cases h64 : w = 64
  · subst h64
    simp only [ge_iff_le, Nat.le_refl, ↓reduceIte, hi, decide_true]
    rw [BitVec.getLsbD_not, BitVec.getLsbD_zero]
    simp [hi]
  · have hlt : w < 64 := by omega
    have hge : ¬(w ≥ 64) := by omega
    simp only [hge, ↓reduceIte]
    have hpow : (1#64 <<< w) - 1#64 = BitVec.ofNat 64 (2 ^ w - 1) := by
      apply BitVec.eq_of_toNat_eq
      have h1 : (1#64 <<< w).toNat = 2 ^ w := by
        simp only [BitVec.toNat_shiftLeft, BitVec.toNat_ofNat]
        have hmod1 : (1 : Nat) % 2 ^ 64 = 1 := Nat.mod_eq_of_lt (by decide)
        rw [hmod1, Nat.shiftLeft_eq, Nat.one_mul]
        exact Nat.mod_eq_of_lt (Nat.pow_lt_pow_right (by decide : 1 < 2) hlt)
      have hpos : 1 ≤ 2 ^ w := Nat.one_le_two_pow
      have h2 : (1#64 <<< w).toNat ≥ 1 := by omega
      rw [BitVec.toNat_sub]
      simp only [BitVec.toNat_ofNat]
      have hlt264 : 2 ^ w < 2 ^ 64 := Nat.pow_lt_pow_right (by decide : 1 < 2) hlt
      rw [h1]
      have hmod1 : (1 : Nat) % 2 ^ 64 = 1 := Nat.mod_eq_of_lt (by decide)
      rw [hmod1]
      omega
    rw [hpow, BitVec.getLsbD_ofNat]
    simp only [hi, decide_true, Bool.true_and]
    exact testBit_two_pow_sub_one w i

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

private theorem signedToOrderKey_lt_iff (x y : BitVec 64) :
    BitVec.ult (signedToOrderKey x) (signedToOrderKey y) = BitVec.slt x y := by
  unfold signedToOrderKey
  bv_decide

private theorem signedToOrderKey_eq_iff (x y : BitVec 64) :
    (signedToOrderKey x == signedToOrderKey y) = (x == y) := by
  unfold signedToOrderKey
  bv_decide

private theorem toNat_div_step (m : BitVec 64) (n : Nat) (hn : n < 64) :
    m.toNat / 2 ^ (63 - n) =
      2 * (m.toNat / 2 ^ (64 - n)) + (if m.getLsbD (63 - n) then 1 else 0) := by
  have hpow : 2 ^ (64 - n) = 2 ^ (63 - n) * 2 := by
    have h64 : 64 - n = (63 - n) + 1 := by omega
    rw [h64, Nat.pow_succ]
  have hdiv : m.toNat / 2 ^ (64 - n) = (m.toNat / 2 ^ (63 - n)) / 2 := by
    rw [hpow, Nat.div_div_eq_div_mul]
  have hbit : m.getLsbD (63 - n) = decide ((m.toNat / 2 ^ (63 - n)) % 2 = 1) := by
    rw [BitVec.getLsbD_eq_getElem (by omega), BitVec.getElem_eq_testBit_toNat,
        Nat.testBit_eq_decide_div_mod_eq]
  rw [hdiv, hbit]
  generalize m.toNat / 2 ^ (63 - n) = q
  by_cases hmod : q % 2 = 1 <;> simp [hmod] <;> omega

/-- Bitwise prefix invariant for `bitSliceCompareState`:
    after `n` MSB-to-LSB steps (`n ≤ 64`), lane `i` of `(ltMask, eqMask)` equals
    comparing the top `n` bits `toNat / 2^(64 - n)` of `signedToOrderKey (vals i)` and
    `signedToOrderKey lit`. -/
private theorem bitSliceCompare_prefix_invariant
    (vals : Nat → BitVec 64) (lit : BitVec 64) (i : Nat) (hi : i < 64) :
    ∀ n : Nat, n ≤ 64 →
      let x := signedToOrderKey (vals i)
      let y := signedToOrderKey lit
      let st := (List.range n).foldl
        (fun (st : BitVec 64 × BitVec 64) (k : Nat) =>
          let (ltMask, eqMask) := st
          let plane := bitPlane vals k
          let litBitMask : BitVec 64 :=
            if y.getLsbD (63 - k) then ~~~0#64 else 0#64
          let lt' := ltMask ||| (eqMask &&& ~~~plane &&& litBitMask)
          let eq' := eqMask &&& ~~~(plane ^^^ litBitMask)
          (lt', eq'))
        (0#64, ~~~0#64)
      st.1.getLsbD i = decide (x.toNat / 2 ^ (64 - n) < y.toNat / 2 ^ (64 - n)) ∧
      st.2.getLsbD i = decide (x.toNat / 2 ^ (64 - n) = y.toNat / 2 ^ (64 - n))
  | 0, _ => by
    dsimp only
    have hx : (signedToOrderKey (vals i)).toNat < 2 ^ 64 := BitVec.isLt _
    have hy : (signedToOrderKey lit).toNat < 2 ^ 64 := BitVec.isLt _
    simp [Nat.div_eq_of_lt hx, Nat.div_eq_of_lt hy]
    exact allOnes64_getLsbD i hi
  | n + 1, hn => by
    have hlt64 : n < 64 := by omega
    have hn' : n ≤ 64 := by omega
    have ih := bitSliceCompare_prefix_invariant vals lit i hi n hn'
    dsimp only at ih ⊢
    rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
    dsimp only
    rcases ih with ⟨ihLt, ihEq⟩
    have hPlane : (bitPlane vals n).getLsbD i = (signedToOrderKey (vals i)).getLsbD (63 - n) := by
      unfold bitPlane
      exact mkBitMask64_getLsbD _ i hi
    have hStepX := toNat_div_step (signedToOrderKey (vals i)) n hlt64
    have hStepY := toNat_div_step (signedToOrderKey lit) n hlt64
    have h64sub : 64 - (n + 1) = 63 - n := by omega
    simp only [BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_not,
               BitVec.getLsbD_xor, hi, decide_true, Bool.true_and, hPlane, ihLt, ihEq,
               h64sub, hStepX, hStepY]
    have hAll : (18446744073709551615#64).getLsbD i = true := allOnes64_getLsbD i hi
    generalize (signedToOrderKey (vals i)).toNat / 2 ^ (64 - n) = a at *
    generalize (signedToOrderKey lit).toNat / 2 ^ (64 - n) = b at *
    cases (signedToOrderKey (vals i)).getLsbD (63 - n) <;>
      cases (signedToOrderKey lit).getLsbD (63 - n) <;>
      simp [hAll] <;>
      by_cases hCmp : a < b <;> by_cases hEq : a = b <;>
      simp [hCmp, hEq] <;> omega

/-! ## Proofs of the 4 Goals -/

/-- ✅ Proof of Goal 2.1 (`ForBpRoundtripAndNoPoison.Goal`). -/
theorem forBp_roundtrip_and_no_poison : ForBpRoundtripAndNoPoison.Goal := by
  intro base off bitPos w hw hPos hSum hMask
  dsimp only
  unfold decodeForBp unpackForBpOffset
  congr 1
  apply BitVec.eq_of_getLsbD_eq
  intro i hi
  rw [BitVec.getLsbD_and, safeWidthMask_getLsbD w i hw hi,
      BitVec.getLsbD_ushiftRight, BitVec.getLsbD_shiftLeft]
  by_cases hiw : i < w
  · have hsum64 : bitPos + i < 64 := by omega
    have hnotlt : ¬(bitPos + i < bitPos) := by omega
    have hsub : bitPos + i - bitPos = i := by omega
    simp [hiw, hsum64, hnotlt, hsub]
  · have h0 := congrArg (fun bv : BitVec 64 => bv.getLsbD i) hMask
    rw [BitVec.getLsbD_and, BitVec.getLsbD_not, safeWidthMask_getLsbD w i hw hi,
        BitVec.getLsbD_zero] at h0
    simp only [hi, decide_true, hiw, decide_false, Bool.not_false, Bool.and_true] at h0
    simp [hiw, h0]

/-- ✅ Proof of Goal 2.2 (`WideLoadTailBoundsSound.Goal`). -/
theorem wideLoad_tail_bounds_sound : WideLoadTailBoundsSound.Goal := by
  intro bpv rc regLen loadWidth i hBpvLo hBpvHi _ hReg hIdx
  unfold rowByteOffset at *
  constructor
  · intro hGuard
    omega
  · intro hTail
    have hStep : 8 + i * bpv + bpv ≤ regLen := by
      have hmul : (i + 1) * bpv ≤ rc * bpv := Nat.mul_le_mul_right bpv hIdx
      rw [Nat.add_mul, Nat.one_mul] at hmul
      omega
    omega

/-- ✅ Proof of Goal 2.3 (`ForBpPredicateShiftSound.Goal`). -/
theorem forBp_predicate_shift_sound : ForBpPredicateShiftSound.Goal := by
  intro op base lit w off _ hOff
  have hOffInt : (off : Int) < ((2 ^ w : Nat) : Int) := Int.ofNat_lt.mpr hOff
  have hNonNeg : (0 : Int) ≤ (off : Int) := Int.natCast_nonneg off
  simp only [evalShiftedForPredicate, evalCompare]
  generalize ((2 ^ w : Nat) : Int) = M at hOffInt ⊢
  cases op <;> (repeat' split) <;>
    (apply Bool.eq_iff_iff.mpr; simp_all; try omega)

/-- ✅ Proof of Goal 2.4 (`ByteSlicePbitsCompareMaskSound.Goal`). -/
theorem byteslice_pbits_compareMask_sound : ByteSlicePbitsCompareMaskSound.Goal := by
  intro vals lit nullMask i hi
  dsimp only
  have hInv := bitSliceCompare_prefix_invariant vals lit i hi 64 (Nat.le_refl 64)
  dsimp only at hInv
  simp only [Nat.sub_self, Nat.pow_zero, Nat.div_one] at hInv
  rcases hInv with ⟨hLt, hEq⟩
  unfold bitSliceCompareState
  rw [BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_and, BitVec.getLsbD_not]
  simp only [hi, decide_true, Bool.true_and, hLt, hEq]
  have hUlt : decide ((signedToOrderKey (vals i)).toNat < (signedToOrderKey lit).toNat) =
      BitVec.slt (vals i) lit := by
    rw [← signedToOrderKey_lt_iff]
    rfl
  have hBeq : decide ((signedToOrderKey (vals i)).toNat = (signedToOrderKey lit).toNat) =
      (vals i == lit) := by
    rw [← signedToOrderKey_eq_iff]
    by_cases h : (signedToOrderKey (vals i)).toNat = (signedToOrderKey lit).toNat
    · have hBv : signedToOrderKey (vals i) = signedToOrderKey lit := BitVec.eq_of_toNat_eq h
      simp [hBv]
    · have hBv : signedToOrderKey (vals i) ≠ signedToOrderKey lit :=
        fun heq => h (congrArg BitVec.toNat heq)
      simp [h, hBv]
  rw [hUlt, hBeq]
  cases nullMask.getLsbD i <;> simp

end TinylambOpt.ResearchProofs.PaxChunk.FixedWidthBranchless

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
