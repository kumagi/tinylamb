import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_79fa8b846c
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V3 (lanePoints)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (bezout_reduced_inverse bezout_spec contains_iff_mem countP_eq_sum filterMap_congr' first_le_of_congruence first_root_dvd mem_of_bounds_dvd not_mem_erase_self_of_nodup partialSum_eq_sum partialSum_succ perm_of_mem_iff_nodup progMem progVal reduced_coprime root_dvd span_contains_iff squares_succ sum_map_const_int sum_natCast_eq sum_range_succ tri_succ)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem common_gap_dvd2 (a b : Progression) (v : Int)
    (ha : contains a v = true) (hb : contains b v = true) :
    (a.step.gcd b.step : Int) ∣ b.lo - a.lo := by
  obtain ⟨i, _, hi⟩ := (contains_iff_mem a v).mp ha
  obtain ⟨j, _, hj⟩ := (contains_iff_mem b v).mp hb
  unfold progVal at hi hj
  have hgd : ((a.step.gcd b.step : Nat) : Int) ∣ (b.step : Int) := by
    exact_mod_cast (Nat.gcd_dvd_right a.step b.step)
  have hgl : ((a.step.gcd b.step : Nat) : Int) ∣ (a.step : Int) := by
    exact_mod_cast (Nat.gcd_dvd_left a.step b.step)
  have h1 : (a.step.gcd b.step : Int) ∣ (b.step : Int) * (j : Int) :=
    Int.dvd_mul_of_dvd_left hgd
  have h2 : (a.step.gcd b.step : Int) ∣ (a.step : Int) * (i : Int) :=
    Int.dvd_mul_of_dvd_left hgl
  rw [Int.mul_comm (i : Int) a.step] at hi
  rw [Int.mul_comm (j : Int) b.step] at hj
  have heq : (a.step : Int) * (i : Int) - (b.step : Int) * (j : Int) = b.lo - a.lo := by
    omega
  rw [← heq]
  exact Int.dvd_sub h2 h1

theorem lanePoints_values (a : Lane) :
    (lanePoints a).map Prod.snd = (List.range a.n).map (fun i : Nat => a.base + (i : Int) * a.step) := by
  unfold lanePoints
  rw [List.map_map]
  rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_79fa8b846c
