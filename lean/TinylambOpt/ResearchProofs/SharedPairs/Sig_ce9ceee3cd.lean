import TinylambOpt.ResearchProofs.SharedPairs.Pair_6c0b37dc37
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ce9ceee3cd
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6c0b37dc37.V1 (contains_dvd)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (bezout_reduced_inverse bezout_spec contains_iff_mem first_le_of_congruence first_root_dvd mem_of_bounds_dvd progMem progVal reduced_coprime root_dvd span_contains_iff)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem contains_bounds (a : Progression) (v : Int) (h : contains a v = true) :
    a.lo ≤ v ∧ v ≤ lastVal a := by
  have hm := (contains_iff_mem a v).mp h
  obtain ⟨k, hk, hval⟩ := hm
  unfold progVal at hval
  have hk' : k ≤ a.n - 1 := Nat.le_pred_of_lt hk
  have hkint : (k : Int) ≤ (a.n - 1 : Nat) := by exact_mod_cast hk'
  have hmul := Int.mul_le_mul_of_nonneg_left hkint (by omega : 0 ≤ (a.step : Int))
  have hmul' : (k : Int) * a.step ≤ ((a.n - 1 : Nat) : Int) * a.step := by
    simpa [Int.mul_comm] using hmul
  unfold lastVal
  rw [hval]
  constructor
  · exact Int.le_add_of_nonneg_right
      (Int.mul_nonneg (by exact_mod_cast (Nat.zero_le k)) (by omega : 0 ≤ (a.step : Int)))
  · exact Int.add_le_add_left hmul' a.lo

theorem common_gap_dvd (a b : Progression) (v : Int)
    (ha : contains a v = true) (hb : contains b v = true) :
    (a.step.gcd b.step : Int) ∣ b.lo - a.lo := by
  obtain ⟨i, _, hi⟩ := (contains_iff_mem a v).mp ha
  obtain ⟨j, _, hj⟩ := (contains_iff_mem b v).mp hb
  unfold progVal at hi hj
  have h1 : (a.step.gcd b.step : Int) ∣ (b.step : Int) * (j : Int) := by
    simpa only using (Int.dvd_mul_of_dvd_left
      (by exact_mod_cast (Nat.gcd_dvd_right a.step b.step) :
        (a.step.gcd b.step : Int) ∣ (b.step : Int)) :
      (a.step.gcd b.step : Int) ∣ (b.step : Int) * (j : Int))
  have h2 : (a.step.gcd b.step : Int) ∣ (a.step : Int) * (i : Int) := by
    simpa only using (Int.dvd_mul_of_dvd_left
      (by exact_mod_cast (Nat.gcd_dvd_left a.step b.step) :
        (a.step.gcd b.step : Int) ∣ (a.step : Int)) :
      (a.step.gcd b.step : Int) ∣ (a.step : Int) * (i : Int))
  have hi' : v = a.lo + (a.step : Int) * (i : Int) := by simpa [Int.mul_comm] using hi
  have hj' : v = b.lo + (b.step : Int) * (j : Int) := by simpa [Int.mul_comm] using hj
  clear hi hj
  have hiv : (a.step : Int) * (i : Int) = v - a.lo := by
    rw [hi']
    omega
  have hjb : (b.step : Int) * (j : Int) = v - b.lo := by
    rw [hj']
    omega
  clear hi' hj'
  have heq : (a.step : Int) * (i : Int) - (b.step : Int) * (j : Int) = b.lo - a.lo := by
    rw [hiv, hjb]
    clear ha hb h1 h2
    omega
  rw [← heq]
  exact Int.dvd_sub h2 h1

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ce9ceee3cd
