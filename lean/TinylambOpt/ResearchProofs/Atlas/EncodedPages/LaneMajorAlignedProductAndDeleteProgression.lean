import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1f37f15475

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `LaneMajor.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `LaneMajor.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.LaneMajorAlignedProductAndDeleteProgression
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1f37f15475.V1 (stride_LaneMajor)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (lmValue)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c.V1 (alignedProduct_generic aligned_lane beq_comm_bool bezout_reduced_inverse bezout_spec bvalAt bvalAt_at choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_mem contains_unit_le_one countP_beq_const_list countP_beq_eq_one_of_mem_nodup countP_beq_progVals countP_eq_sum_one countP_perm count_common decide_eq_of_iff deleteProgression_generic deletedSum_lane filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_lanePosVals filter_map_eq first_le_of_congruence first_root_dvd flatMap_congr_left flatMap_map_sum flatMap_map_sum_nat inner_aligned inter_positions_perm intersection_const_left intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_count_eq lanePoints_count_eq_aux lanePoints_filter_snd lanePosVals laneVals laneVals_count_eq laneVals_nodup_of_step lcm_dvd_of_dvd_of_dvd list_sum_perm list_sum_perm_nat map_congr map_pair_filter mem_laneVals_iff mem_of_bounds_dvd mem_of_mem_filter mem_of_mem_flatMap moment_sum nodup_filter nodup_map_inj pairwise_range_rel partialSum_eq_sum partialSum_succ perm_length posF posF_at posF_inter posF_inter_of pos_lt_iff progMem progMem_iff_mem_progVals progMem_values_lane progVal progVal_inj_of_pos progVals progVals_nodup_of_pos progVals_of_step_zero progVals_values_perm prog_join_count range_filterMap_all range_filter_eq_singleton reduced_coprime residueJoin_generic residue_count_eq_zero_of_ge residue_flatMap_nodup_gen residue_lt_of_count residue_rows_perm_gen root_dvd rows_range_map span_contains_iff squares_eq_sum_sq squares_succ sum_eq_single_int sum_filter_complement sum_indicator_common sum_ite_filter_nat sum_ite_filter_one sum_map_add_int sum_map_const_int sum_map_mul_int sum_map_sub_int sum_map_zero_int sum_posF_inter sum_range_const_nat sum_range_succ_int tri_succ values_step_zero)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.LaneMajor

/-! ## Generic list helpers -/































/-! # Arithmetic progressions and their intersection -/




















/-! ## Progressions as value lists -/
















/-! ## Lane points and residue partitions -/












/-! ## Lane value lists -/









/-! ## Deleted arithmetic progressions -/














/-! ## Aligned products -/










/-! ## Generic goal wrappers -/












/-! ## LaneMajor-specific rows / lanes correspondence -/


private theorem rows_lanes_LaneMajor (c : Config) :
    (rows LaneMajor.layout c).Perm ((LaneMajor.layout.lanes c).flatMap lanePoints) := by
  let p := width c
  have hp : 0 < p := by dsimp [p, width]; omega
  have hrows : rows LaneMajor.layout c =
      (List.range c.n).map (fun i : Nat => (i, lmValue c i)) := by
    unfold rows
    apply range_filterMap_all
    intro i hi
    simp [LaneMajor.layout, lmValue]
  rw [hrows]
  have hperm := residue_rows_perm_gen c.n p (min p c.n) hp (Nat.min_le_left _ _) (lmValue c)
  have hfilter : (List.range c.n).filter (fun i : Nat => i % p < min p c.n) = List.range c.n := by
    apply List.filter_eq_self.mpr
    intro i hi
    have hiN : i < c.n := List.mem_range.mp hi
    by_cases hpn : p ≤ c.n
    · rw [Nat.min_eq_left hpn]
      simp [Nat.mod_lt i hp]
    · rw [Nat.min_eq_right (by omega)]
      simp [Nat.lt_of_le_of_lt (Nat.mod_le i p) hiN]
  have hRHS :
      ((List.range (min p c.n)).flatMap (fun r : Nat =>
        (List.range ((c.n - r + p - 1) / p)).map (fun q : Nat =>
          (r + q * p, lmValue c (r + q * p))))) =
      ((LaneMajor.layout.lanes c).flatMap lanePoints) := by
    dsimp [p]
    dsimp [LaneMajor.layout, striped]
    rw [List.flatMap_map]
    apply flatMap_congr_left
    intro r hr
    have hrp : r < width c := by have := List.mem_range.mp hr; omega
    unfold lanePoints lane
    dsimp
    congr 1
    funext q
    have hw : 0 < width c := by dsimp [width]; omega
    have hmod : (r + q * width c) % width c = r := by
      rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hrp]
    have hdiv : (r + q * width c) / width c = q := by
      rw [Nat.add_mul_div_right r q hw, Nat.div_eq_of_lt hrp]
      simp
    dsimp [lmValue]
    have hcast : ((r + q * width c : Nat) : Int) =
        (r : Int) + (q : Int) * (width c : Int) := by push_cast; rfl
    have hdivI : ((r : Int) + (q : Int) * (width c : Int)) / (width c : Int) = (q : Int) := by
      rw [← hcast]
      exact_mod_cast hdiv
    have hmodI : ((r : Int) + (q : Int) * (width c : Int)) % (width c : Int) = (r : Int) := by
      rw [← hcast]
      exact_mod_cast hmod
    rw [hdivI, hmodI]
    rw [Int.mul_comm c.step (q : Int)]
    ac_rfl
  have hperm' :
      ((List.range c.n).map (fun i : Nat => (i, lmValue c i))).Perm
        ((List.range (min p c.n)).flatMap (fun r : Nat =>
          (List.range ((c.n - r + p - 1) / p)).map (fun q : Nat =>
            (r + q * p, lmValue c (r + q * p))))) := by
    rw [← hfilter]
    simpa [Nat.min_assoc] using hperm
  rw [← hRHS]
  exact hperm'


theorem sound_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LaneMajor.DeleteProgression.Goal := by
  intro c m
  exact deleteProgression_generic LaneMajor.layout c m
    (rows_lanes_LaneMajor c) (stride_LaneMajor c)

theorem sound_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LaneMajor.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_generic LaneMajor.layout c b
    (rows_lanes_LaneMajor c) (stride_LaneMajor c) hb

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.LaneMajorAlignedProductAndDeleteProgression
