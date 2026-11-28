import TinylambOpt.ResearchGoals.JitKernels.PlanePredicates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_be2b2270d5
open TinylambOpt.ResearchGoals.JitKernels.PlanePredicates

namespace V1
theorem sum_bitValues (x w : Nat) (hx : x < 2^w) :
    ((List.range w).map (fun j => if bit x j then 2^j else 0)).sum = x := by
  induction w generalizing x with
  | zero =>
      have hx0 : x = 0 := by omega
      subst x
      simp
  | succ w ih =>
      rw [List.range_succ, List.map_append, List.sum_append]
      have hmodx : x % 2^w < 2^w := Nat.mod_lt _ (Nat.two_pow_pos w)
      have ih' := ih (x % 2^w) hmodx
      have hcong :
          ((List.range w).map (fun j => if bit x j then 2^j else 0)).sum =
          ((List.range w).map (fun j => if bit (x % 2^w) j then 2^j else 0)).sum := by
        apply congrArg List.sum
        apply List.map_congr_left
        intro j hj
        simp only [List.mem_range] at hj
        unfold bit
        rw [Nat.testBit_mod_two_pow]
        simp [hj]
      rw [hcong, ih']
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      have hqxlt : x / 2^w < 2 := by
        rw [Nat.div_lt_iff_lt_mul (Nat.two_pow_pos w)]
        simpa [Nat.pow_succ, Nat.mul_comm] using hx
      have hxqx : x = 2^w * (x / 2^w) + x % 2^w := (Nat.div_add_mod x (2^w)).symm
      have hxbits : bit x w = (x / 2^w).testBit 0 := by
        unfold bit
        simpa using (Nat.testBit_add x 0 w)
      have hqx01 : x / 2^w = 0 ∨ x / 2^w = 1 :=
        Nat.le_one_iff_eq_zero_or_eq_one.mp (by omega)
      rcases hqx01 with hqx | hqx
      · have hxv : x = x % 2^w := by rw [hxqx, hqx]; simp
        simp [hxbits, hqx]
        omega
      · have hxv : x = 2^w + x % 2^w := by rw [hxqx, hqx]; simp [Nat.mul_comm]
        have hb : (if bit x w then 2^w else 0) = 2^w := by simp [hxbits, hqx]
        rw [hb]
        omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_be2b2270d5
