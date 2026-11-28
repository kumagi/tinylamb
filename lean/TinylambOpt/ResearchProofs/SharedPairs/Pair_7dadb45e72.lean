import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

namespace V1
theorem signed_not_overflow (n : Int) :
    signed n = !((n ≥ (2^63 : Int)) || (n < -(2^63 : Int))) := by
  unfold signed
  generalize hA : decide (-(2^63 : Int) ≤ n) = A
  generalize hB : decide (n < (2^63 : Int)) = B
  generalize hC : decide (n ≥ (2^63 : Int)) = C
  generalize hD : decide (n < -(2^63 : Int)) = D
  cases A <;> cases B <;> cases C <;> cases D <;> simp_all <;> omega

theorem floorMask_toNat (y : W) (hy : y.toNat < 64) :
    (floorMask y).toNat = 2 ^ y.toNat - 1 := by
  have hpow : 2 ^ y.toNat < 2^64 := Nat.pow_lt_pow_right (by omega) hy
  have hpowpos : 1 ≤ 2 ^ y.toNat := Nat.one_le_two_pow
  unfold floorMask
  rw [BitVec.toNat_sub]
  change (2^64 - 1 + (↑(1 <<< y.toNat) : W).toNat) % 2^64 = _
  have hof : (↑(1 <<< y.toNat) : W).toNat = 2 ^ y.toNat := by
    rw [Nat.shiftLeft_eq]
    simp [Nat.mod_eq_of_lt hpow]
  rw [hof]
  rw [show 2^64 - 1 + 2 ^ y.toNat = 2^64 + (2 ^ y.toNat - 1) by omega]
  rw [Nat.add_mod_left, Nat.mod_eq_of_lt (by omega)]

theorem findIdx_congr {α : Type} (p q : α → Bool) :
    ∀ (L : List α), (∀ x ∈ L, p x = q x) → L.findIdx p = L.findIdx q := by
  intro L
  induction L with
  | nil => intro _; rfl
  | cons a t ih =>
    intro h
    simp only [List.findIdx_cons]
    rw [h a (by simp)]
    rw [ih (fun x hx => h x (by simp [hx]))]

end V1

namespace V2
theorem hguard : SignedNarrow.GuardExact.Goal := by
  unfold SignedNarrow.GuardExact.Goal guardExact
  dsimp [SignedNarrow.op]
  intro x y
  apply Bool.eq_iff_iff.mpr
  rw [beq_iff_eq]
  constructor
  · intro h
    have ht : (signExt32 x).toInt = x.toInt := congrArg BitVec.toInt h
    dsimp [signExt32] at ht
    simp only [BitVec.toInt_ofInt] at ht
    have hz1 := BitVec.le_two_mul_toInt (x := BitVec.ofNat 32 x.toNat)
    have hz2 := BitVec.two_mul_toInt_lt (x := BitVec.ofNat 32 x.toNat)
    have hmb : ((BitVec.ofNat 32 x.toNat).toInt).bmod (2^64) = (BitVec.ofNat 32 x.toNat).toInt := by
      apply Int.bmod_eq_of_le <;> omega
    rw [hmb] at ht
    simp only [Bool.and_eq_true, decide_eq_true_eq]
    constructor <;> omega
  · intro hrange
    simp only [Bool.and_eq_true, decide_eq_true_eq] at hrange
    have hlo : -(2^31 : Int) ≤ x.toInt := hrange.1
    have hhi : x.toInt < (2^31 : Int) := hrange.2
    have hdiv : (2^32 : Int) ∣ 2^64 := by decide
    have hxn : x.toInt % (2^64 : Int) = (x.toNat : Int) := BitVec.toInt_emod_two_pow x
    have hxm : x.toInt % (2^32 : Int) = (x.toNat : Int) % (2^32 : Int) := by
      rw [← Int.emod_emod_of_dvd x.toInt hdiv]
      rw [hxn]
    have hzm : (BitVec.ofNat 32 x.toNat).toInt % (2^32 : Int) =
        ((BitVec.ofNat 32 x.toNat).toNat : Int) := BitVec.toInt_emod_two_pow _
    have hzto : ((BitVec.ofNat 32 x.toNat).toNat : Int) = (x.toNat : Int) % (2^32 : Int) := by
      simp
    have hm : (BitVec.ofNat 32 x.toNat).toInt % (2^32 : Int) = (x.toNat : Int) % (2^32 : Int) := by
      rw [hzm, hzto]
    have hz1 := BitVec.le_two_mul_toInt (x := BitVec.ofNat 32 x.toNat)
    have hz2 := BitVec.two_mul_toInt_lt (x := BitVec.ofNat 32 x.toNat)
    have htInt : (BitVec.ofNat 32 x.toNat).toInt = x.toInt := by omega
    apply BitVec.toInt_inj.mp
    dsimp [signExt32]
    rw [BitVec.toInt_ofInt]
    have hmb : ((BitVec.ofNat 32 x.toNat).toInt).bmod (2^64) = (BitVec.ofNat 32 x.toNat).toInt := by
      apply Int.bmod_eq_of_le <;> omega
    rw [hmb]
    exact htInt

end V2

namespace V3
theorem hguard : UnsignedAdd.GuardExact.Goal := by
  unfold UnsignedAdd.GuardExact.Goal guardExact
  dsimp [UnsignedAdd.op]
  intro x y
  by_cases h : x.toNat + y.toNat < 2^64
  · have hmod : (x.toNat + y.toNat) % 2^64 = x.toNat + y.toNat := Nat.mod_eq_of_lt h
    simp [h, BitVec.le_def, BitVec.toNat_add, hmod, show x.toNat ≤ x.toNat + y.toNat by omega]
  · have hge : 2^64 ≤ x.toNat + y.toNat := by omega
    have hmod : (x.toNat + y.toNat) % 2^64 = x.toNat + y.toNat - 2^64 := by
      rw [Nat.mod_eq_sub_mod hge]
      exact Nat.mod_eq_of_lt (by omega)
    have hle : ¬ x.toNat ≤ (x.toNat + y.toNat - 2^64) := by omega
    simp [h, BitVec.le_def, BitVec.toNat_add, hmod, hle]

end V3

namespace V4
theorem hguard : UnsignedLeftShift.GuardExact.Goal := by
  unfold UnsignedLeftShift.GuardExact.Goal guardExact
  dsimp [UnsignedLeftShift.op]
  intro x y
  by_cases hy : y.toNat < 64
  · have hround : (((x <<< y.toNat) >>> y.toNat) == x) = decide (x.toNat * 2 ^ y.toNat < 2^64) := by
      apply Bool.eq_iff_iff.mpr
      rw [beq_iff_eq, decide_eq_true_eq]
      constructor
      · intro h
        have hle : ((x.toNat * 2^y.toNat) % 2^64) / 2^y.toNat * 2^y.toNat ≤
            (x.toNat * 2^y.toNat) % 2^64 := Nat.div_mul_le_self _ _
        have hrto : ((x <<< y.toNat) >>> y.toNat).toNat =
            ((x.toNat * 2^y.toNat) % 2^64) / 2^y.toNat := by
          rw [BitVec.toNat_ushiftRight, BitVec.toNat_shiftLeft]
          simp only [Nat.shiftLeft_eq, Nat.shiftRight_eq_div_pow]
        have hxto : x.toNat = ((x.toNat * 2^y.toNat) % 2^64) / 2^y.toNat := by
          have := congrArg BitVec.toNat h
          rw [hrto] at this
          simpa using this.symm
        have hle' : x.toNat * 2^y.toNat ≤ (x.toNat * 2^y.toNat) % 2^64 := by
          rw [← hxto] at hle
          exact hle
        have hlt : (x.toNat * 2^y.toNat) % 2^64 < 2^64 := Nat.mod_lt _ (by decide)
        omega
      · intro hlt
        apply BitVec.eq_of_toNat_eq
        rw [BitVec.toNat_ushiftRight, BitVec.toNat_shiftLeft]
        simp only [Nat.shiftLeft_eq, Nat.shiftRight_eq_div_pow]
        rw [Nat.mod_eq_of_lt hlt]
        rw [Nat.mul_comm]
        exact Nat.mul_div_right x.toNat (Nat.two_pow_pos y.toNat)
    have hdec : decide (y.toNat < 64) = true := by simp [hy]
    rw [hdec, hround]
  · have hdec : decide (y.toNat < 64) = false := by simp [hy]
    rw [hdec]
    simp

end V4

namespace V5
theorem hguard : UnsignedProduct.GuardExact.Goal := by
  unfold UnsignedProduct.GuardExact.Goal guardExact
  dsimp [UnsignedProduct.op]
  intro x y
  by_cases hyz : y == (0 : W)
  · have hy0 : y = 0 := by simpa using hyz
    subst y
    simp
  · have hyne : y ≠ 0 := by
      intro h
      subst h
      simp at hyz
    have hypos : 0 < y.toNat := by
      have hne : y.toNat ≠ 0 := by
        intro h
        apply hyne
        exact BitVec.eq_of_toNat_eq h
      omega
    have hiff : (x.toNat ≤ (2^64 - 1) / y.toNat) ↔ x.toNat * y.toNat < 2^64 := by
      rw [Nat.le_div_iff_mul_le hypos]
      omega
    simp [hiff]
    intro hy0
    subst y
    simp

end V5

namespace V6
theorem hguard : UnsignedSub.GuardExact.Goal := by
  unfold UnsignedSub.GuardExact.Goal guardExact
  dsimp [UnsignedSub.op]
  intro x y
  by_cases h : y.toNat ≤ x.toNat
  · have hmod : (2^64 - y.toNat + x.toNat) % 2^64 = x.toNat - y.toNat := by
      rw [show 2^64 - y.toNat + x.toNat = 2^64 + (x.toNat - y.toNat) by omega]
      rw [Nat.add_mod_left, Nat.mod_eq_of_lt]
      omega
    simp [h, BitVec.le_def, BitVec.toNat_sub, hmod, show x.toNat - y.toNat ≤ x.toNat by omega]
  · have hlt : x.toNat < y.toNat := by omega
    have hmod : (2^64 - y.toNat + x.toNat) % 2^64 = 2^64 - y.toNat + x.toNat := by
      exact Nat.mod_eq_of_lt (by omega)
    have hle : ¬ 2^64 - y.toNat + x.toNat ≤ x.toNat := by omega
    simp [h, BitVec.le_def, BitVec.toNat_sub, hmod, hle]

end V6

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
