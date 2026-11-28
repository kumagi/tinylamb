import TinylambOpt.ResearchProofs.SharedPairs.Pair_4c0d5de722
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `IntersectingCycles.FractionalCap` — `∀ n db b weights den, cover pattern weights den
  → (reference pattern n (fun r x y => if db r x y == 0 then 0 else 1) b).toNat ^ den
  ≤ ((pattern.atoms.zip weights).map (fun (a,w) => support n db a pattern b ^
  w)).prod`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_IntersectingCycles_FractionalCap
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4c0d5de722.V1 (Fprod I I_all_nonneg_le_one I_eq_ne I_le_one I_nonneg N_zero_of_s_zero S S_nonneg bound_0156 bound_025 bound_0345 bound_046 bound_1346 bound_135 countP_eq_sumI drop_mul frac_bound fv int_sum_nat integrate_mono integrate_nonneg integrate_pairs_canonical integrate_path_canonical integrate_perm integrate_split_canonical integrate_zero mul_le_one_nonneg pairF_046 pairF_135 path_013 path_035 path_124 path_245 path_453 peel7 prod3_le_one prod4_le_one prod7_le_keep3 prod7_le_keep3_aeg prod7_le_keep3_bdf prod7_le_keep4 prod7_le_keep4_abfg prod7_le_keep4_adef prod7_le_keep4_bdeg prod7_pos prod_nonneg_of_S ref_eq_integrate ref_eq_sum ref_nonneg rsum rsum6_prod rsum6_split rsum_add rsum_comm rsum_congr rsum_const_mul rsum_le rsum_mul_const rsum_mul_le_products_aux rsum_neg rsum_nonneg rsum_path_le rsum_sub rsum_succ rsum_zero_const split_0156 split_0345 split_1346 sum_bool support_eq_S vcov7)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.IntersectingCycles

/-- Sanity checks on the concrete pattern. -/
example : pattern.freeVars = [4, 5, 1, 2, 3, 0] := by rfl
example : pattern.atoms =
    [⟨0, 0, 1⟩, ⟨0, 1, 2⟩, ⟨0, 2, 3⟩, ⟨0, 3, 0⟩,
     ⟨1, 2, 4⟩, ⟨2, 4, 5⟩, ⟨2, 5, 3⟩] := by rfl
















/-! ## FractionalCap: indicator expansion and integral cover bounds. -/
























/-! ## Cover bounds for FractionalCap. -/















/-! ## Specialized factorization and path bounds. -/

























theorem sound_IntersectingCycles_FractionalCap :
    TinylambOpt.ResearchGoals.Atlas.JoinPlans.IntersectingCycles.FractionalCap.Goal := by
  intro n db b weights den hcover
  rcases hcover with ⟨hden, hwlen, hcov⟩
  cases weights with
  | nil => simp [pattern] at hwlen
  | cons w0 ws1 =>
    cases ws1 with
    | nil => simp [pattern] at hwlen
    | cons w1 ws2 =>
      cases ws2 with
      | nil => simp [pattern] at hwlen
      | cons w2 ws3 =>
        cases ws3 with
        | nil => simp [pattern] at hwlen
        | cons w3 ws4 =>
          cases ws4 with
          | nil => simp [pattern] at hwlen
          | cons w4 ws5 =>
            cases ws5 with
            | nil => simp [pattern] at hwlen
            | cons w5 ws6 =>
              cases ws6 with
              | nil => simp [pattern] at hwlen
              | cons w6 ws7 =>
                cases ws7 with
                | nil =>
                    let N : Nat := (reference pattern n
                      (fun r x y => if db r x y == 0 then 0 else 1) b).toNat
                    let s0 := support n db ⟨0,0,1⟩ pattern b
                    let s1 := support n db ⟨0,1,2⟩ pattern b
                    let s2 := support n db ⟨0,2,3⟩ pattern b
                    let s3 := support n db ⟨0,3,0⟩ pattern b
                    let s4 := support n db ⟨1,2,4⟩ pattern b
                    let s5 := support n db ⟨2,4,5⟩ pattern b
                    let s6 := support n db ⟨2,5,3⟩ pattern b
                    have hNint : (N : Int) = reference pattern n
                        (fun r x y => if db r x y == 0 then 0 else 1) b := by
                      dsimp [N]
                      exact Int.toNat_of_nonneg (ref_nonneg n db b)
                    have hs0 : (s0 : Int) = S n db 0 := by
                      dsimp [s0]; apply support_eq_S <;> native_decide
                    have hs1 : (s1 : Int) = S n db 0 := by
                      dsimp [s1]; apply support_eq_S <;> native_decide
                    have hs2 : (s2 : Int) = S n db 0 := by
                      dsimp [s2]; apply support_eq_S <;> native_decide
                    have hs3 : (s3 : Int) = S n db 0 := by
                      dsimp [s3]; apply support_eq_S <;> native_decide
                    have hs4 : (s4 : Int) = S n db 1 := by
                      dsimp [s4]; apply support_eq_S <;> native_decide
                    have hs5 : (s5 : Int) = S n db 2 := by
                      dsimp [s5]; apply support_eq_S <;> native_decide
                    have hs6 : (s6 : Int) = S n db 2 := by
                      dsimp [s6]; apply support_eq_S <;> native_decide
                    have h025 : N ≤ s0 * s2 * s5 := by
                      apply Int.ofNat_le.mp
                      rw [hNint]
                      simp only [Int.natCast_mul]
                      rw [hs0, hs2, hs5]
                      simpa using bound_025 n db b
                    have h046 : N ≤ s0 * s4 * s6 := by
                      apply Int.ofNat_le.mp
                      rw [hNint]
                      simp only [Int.natCast_mul]
                      rw [hs0, hs4, hs6]
                      simpa using bound_046 n db b
                    have h135 : N ≤ s1 * s3 * s5 := by
                      apply Int.ofNat_le.mp
                      rw [hNint]
                      simp only [Int.natCast_mul]
                      rw [hs1, hs3, hs5]
                      simpa using bound_135 n db b
                    have h0156 : N ≤ s0 * s1 * s5 * s6 := by
                      apply Int.ofNat_le.mp
                      rw [hNint]
                      simp only [Int.natCast_mul]
                      rw [hs0, hs1, hs5, hs6]
                      simpa using bound_0156 n db b
                    have h0345 : N ≤ s0 * s3 * s4 * s5 := by
                      apply Int.ofNat_le.mp
                      rw [hNint]
                      simp only [Int.natCast_mul]
                      rw [hs0, hs3, hs4, hs5]
                      simpa using bound_0345 n db b
                    have h1346 : N ≤ s1 * s3 * s4 * s6 := by
                      apply Int.ofNat_le.mp
                      rw [hNint]
                      simp only [Int.natCast_mul]
                      rw [hs1, hs3, hs4, hs6]
                      simpa using bound_1346 n db b
                    have hvc : vcov7 w0 w1 w2 w3 w4 w5 w6 den := by
                      simp [pattern] at hcov
                      rcases hcov with ⟨hv0, hv1, hv2, hv3, hv4, hv5⟩
                      exact ⟨by omega, by omega, by omega, by omega, by omega, by omega⟩
                    have hNdef : (reference pattern n
                        (fun r x y => if db r x y == 0 then 0 else 1) b).toNat = N := rfl
                    rw [hNdef]
                    by_cases hz : s0 = 0 ∨ s1 = 0 ∨ s2 = 0 ∨ s3 = 0 ∨ s4 = 0 ∨ s5 = 0 ∨ s6 = 0
                    · have hN0 := N_zero_of_s_zero N s0 s1 s2 s3 s4 s5 s6
                        h025 h046 h135 h0156 h0345 h1346 hz
                      rw [hN0]
                      have hzpow : (0 : Nat) ^ den = 0 := by
                        cases den with
                        | zero => omega
                        | succ k => simp
                      rw [hzpow]
                      exact Nat.zero_le _
                    · have hs0p : 0 < s0 := Nat.pos_of_ne_zero (by intro h; exact hz (Or.inl h))
                      have hs1p : 0 < s1 := Nat.pos_of_ne_zero (by intro h; exact hz (Or.inr (Or.inl h)))
                      have hs2p : 0 < s2 := Nat.pos_of_ne_zero (by intro h; exact hz (Or.inr (Or.inr (Or.inl h))))
                      have hs3p : 0 < s3 := Nat.pos_of_ne_zero (by intro h; exact hz (Or.inr (Or.inr (Or.inr (Or.inl h)))))
                      have hs4p : 0 < s4 := Nat.pos_of_ne_zero (by intro h; exact hz (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl h))))))
                      have hs5p : 0 < s5 := Nat.pos_of_ne_zero (by intro h; exact hz (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inl h)))))))
                      have hs6p : 0 < s6 := Nat.pos_of_ne_zero (by intro h; exact hz (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr (Or.inr h)))))))
                      simpa [s0, s1, s2, s3, s4, s5, s6, pattern, Nat.mul_assoc] using
                        (frac_bound N s0 s1 s2 s3 s4 s5 s6 hs0p hs1p hs2p hs3p hs4p hs5p hs6p den w0 w1 w2 w3 w4 w5 w6
                          h025 h046 h135 h0156 h0345 h1346 hvc)
                | cons w7 _ => simp [pattern] at hwlen

end TinylambOpt.ResearchProofs.Atlas.Goal_IntersectingCycles_FractionalCap
