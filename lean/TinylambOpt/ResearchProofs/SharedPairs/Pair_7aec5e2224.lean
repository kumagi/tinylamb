import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7aec5e2224
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
def paintBits (w base : Nat) (x acc : Nat) : Nat :=
  (List.range w).foldl (fun a b => if x.testBit b then a ||| 2^(base+b) else a) acc

theorem bits_sum_lt (a w : Nat) :
    ((List.range w).map (fun b => if a.testBit b then 2^b else 0)).sum < 2^w := by
  induction w with
  | zero => simp
  | succ w ih =>
      rw [List.range_succ, List.map_append, List.sum_append]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      by_cases h : a.testBit w
      · simp [h, Nat.pow_succ]
        have hp : 0 < 2^w := Nat.two_pow_pos w
        omega
      · simp [h]
        exact Nat.lt_trans ih (Nat.pow_lt_pow_right (by decide : 1 < 2) (by omega))

theorem bits_sum_testBit (a w j : Nat) :
    (((List.range w).map (fun b => if a.testBit b then 2^b else 0)).sum).testBit j =
      if j < w then a.testBit j else false := by
  induction w with
  | zero => simp
  | succ w ih =>
      rw [List.range_succ, List.map_append, List.sum_append]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      by_cases h : a.testBit w
      · simp [h]
        rw [Nat.add_comm]
        by_cases hj : j < w
        · rw [Nat.testBit_two_pow_add_gt hj, ih]
          have hjlt : j < w + 1 := by omega
          simp [hj, hjlt]
        · by_cases hjw : j = w
          · subst j
            rw [Nat.testBit_two_pow_add_eq]
            have hSfalse : (((List.range w).map (fun b => if a.testBit b then 2^b else 0)).sum).testBit w = false :=
              Nat.testBit_lt_two_pow (bits_sum_lt a w)
            simp [hSfalse, h]
          · have hlt : 2^w + ((List.range w).map (fun b => if a.testBit b then 2^b else 0)).sum < 2^j := by
              have hSlt := bits_sum_lt a w
              have hpowle : 2^(w+1) ≤ 2^j := Nat.pow_le_pow_right (by decide : 0 < 2) (by omega)
              rw [Nat.pow_add_one'] at hpowle
              have hp : 0 < 2^w := Nat.two_pow_pos w
              omega
            rw [Nat.testBit_lt_two_pow hlt]
            have hjnot : ¬ j < w + 1 := by omega
            simp [hjnot]
      · simp [h, ih]
        by_cases hj : j < w
        · have hjlt : j < w + 1 := by omega
          simp [hj, hjlt]
        · by_cases hjw : j = w
          · subst j
            have hjnot : ¬ w < w := by omega
            simp [hjnot, h]
          · have hjnot : ¬ j < w + 1 := by omega
            simp [hj, hjnot]

theorem bits_sum (a w : Nat) :
    ((List.range w).map (fun b => if a.testBit b then 2^b else 0)).sum = a % 2^w := by
  apply Nat.eq_of_testBit_eq
  intro j
  rw [Nat.testBit_mod_two_pow, bits_sum_testBit]
  by_cases hj : j < w <;> simp [hj]

theorem foldPaint_testBit_true (bs : List Nat) (base x acc p : Nat) :
    (bs.foldl (fun a b => if x.testBit b then a ||| 2^(base+b) else a) acc).testBit p = true ↔
      acc.testBit p = true ∨ ∃ b ∈ bs, x.testBit b = true ∧ base+b = p := by
  induction bs generalizing acc with
  | nil => simp
  | cons b bs ih =>
      rw [List.foldl_cons, ih]
      constructor
      · intro h
        rcases h with hA | hTail
        · by_cases hxb : x.testBit b
          · simp [hxb, Nat.testBit_or] at hA
            rcases hA with hAcc | hPow
            · exact Or.inl hAcc
            · have hbp : base+b = p := by
                simpa [Nat.testBit_two_pow] using hPow
              exact Or.inr ⟨b, by simp, hxb, hbp⟩
          · have hAcc : acc.testBit p = true := by simpa [hxb] using hA
            exact Or.inl hAcc
        · rcases hTail with ⟨z, hz, hxz, hzp⟩
          exact Or.inr ⟨z, by simp [hz], hxz, hzp⟩
      · intro h
        rcases h with hAcc | hHead
        · by_cases hxb : x.testBit b
          · simp [hxb, Nat.testBit_or, hAcc]
          · have h : (if x.testBit b then acc ||| 2^(base+b) else acc).testBit p = true := by
              simpa [hxb] using hAcc
            exact Or.inl h
        · rcases hHead with ⟨z, hz, hxz, hzp⟩
          by_cases hzb : z = b
          · subst z
            subst p
            simp [hxz, Nat.testBit_or]
          · have hzin : z ∈ bs := by simpa [hzb] using hz
            right
            exact ⟨z, hzin, hxz, hzp⟩

theorem paintBits_testBit_true (w base x acc p : Nat) :
    (paintBits w base x acc).testBit p = true ↔
      acc.testBit p = true ∨ (base ≤ p ∧ p < base+w ∧ x.testBit (p-base) = true) := by
  unfold paintBits
  rw [foldPaint_testBit_true]
  constructor
  · intro h
    rcases h with hacc | ⟨b, hbmem, hxb, hbp⟩
    · exact Or.inl hacc
    · have hb : b < w := by simpa using hbmem
      have hbase : base ≤ p := by omega
      have hp : p < base+w := by omega
      have hsub : p-base = b := by omega
      subst p
      exact Or.inr ⟨hbase, hp, by simpa [hsub] using hxb⟩
  · intro h
    rcases h with hacc | ⟨hbase, hp, hx⟩
    · exact Or.inl hacc
    · exact Or.inr ⟨p-base, by simp; omega, hx, by omega⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7aec5e2224
