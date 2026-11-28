import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_55d55b340c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ac3b921696
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6.V1 (period_dvd_delta)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_55d55b340c.V1 (contains_dvd)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V3 (choose2_succ intersection_step_pos)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V2 (countP_eq_sum_nat nodup_filter_bool sum_map_ite_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (bezout_reduced_inverse bezout_spec contains_iff_mem contains_prog_one contains_values_iff countP_eq_sum countP_range_unique count_tiles decide_eq_of_iff div_eq_one_of_bounds filterMap_congr' filterMap_some_eq_map filter_congr_bool first_le_of_congruence first_root_dvd hit hit_eq_contains_ne hit_eq_joinCount hit_step_ne hit_step_zero laneVal laneVal_list_nodup laneVal_mem_values length_filterMap_isSome map_pair_filter mem_of_bounds_dvd min_succ_right mod_step_count partialSum_eq_sum partialSum_succ progMem progVal range_filterMap_all range_filter_mod_eq reduced_coprime root_dvd span_contains_iff squares_succ striped_sum_partition_nat succ_div_step succ_mod_step sum_filterMap_ite sum_filter_eq_countP sum_map_add_int sum_map_const_int sum_map_const_nat sum_map_sub sum_map_zero_nat sum_natCast_eq sum_range_const_nat sum_range_succ sum_update_nat tile_even_iff tri_succ)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PagedTombstones

namespace V1
theorem contains_const_iff (lo : Int) (n : Nat) (v : Int) :
    contains ⟨lo, 0, n⟩ v = true ↔ 0 < n ∧ v = lo := by
  rw [contains_iff_mem]
  constructor
  · rintro ⟨k, hk, hv⟩
    unfold progVal at hv
    simp only [Int.ofNat_zero, Int.mul_zero, Int.add_zero] at hv
    change k < n at hk
    have hnpos : 0 < n := by omega
    exact ⟨hnpos, hv⟩
  · rintro ⟨hn, hv⟩
    subst v
    exact ⟨0, hn, by simp [progVal]⟩

theorem contains_bounds (a : Progression) (v : Int) (h : contains a v = true) :
    a.lo ≤ v ∧ v ≤ lastVal a := by
  have hm := (contains_iff_mem a v).mp h
  obtain ⟨k, hk, hval⟩ := hm
  unfold progVal at hval
  have hkint : (k : Int) ≤ (a.n - 1 : Nat) := by exact_mod_cast (by omega)
  have hmul := Int.mul_le_mul_of_nonneg_right hkint (by omega : 0 ≤ (a.step : Int))
  have hmul' : (k : Int) * a.step ≤ ((a.n - 1 : Nat) : Int) * a.step := hmul
  unfold lastVal
  constructor
  · rw [hval]
    exact Int.le_add_of_nonneg_right (Int.mul_nonneg (by omega) (by omega))
  · rw [hval]
    exact Int.add_le_add_left hmul' a.lo

theorem rows_sum_hit (c : Config) (b : Lane) :
    (((rows layout c).map (fun r => (List.range b.n).countP
      (fun i : Nat => r.2 == b.base + b.step * (i : Int)))).sum) =
    ((List.range c.n).map (fun i : Nat =>
      if (i / width c) % 2 == 0 then
        (List.range b.n).countP (fun j : Nat => c.base + c.step * (i : Int) == b.base + b.step * (j : Int))
      else 0)).sum := by
  unfold rows
  dsimp [layout]
  induction (List.range c.n) with
  | nil => simp
  | cons i is ih =>
      by_cases h : i / width c % 2 = 0
      · simp [h] at ih
        simp [h, ih, hit]
      · simp [h] at ih
        simp [h, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ac3b921696
