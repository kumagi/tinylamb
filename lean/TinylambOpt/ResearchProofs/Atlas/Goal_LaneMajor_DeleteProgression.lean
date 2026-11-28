import TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1f37f15475
import TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `LaneMajor.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_LaneMajor_DeleteProgression
open TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1.V1 (flatMap_congr_self)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1f37f15475.V1 (stride_LaneMajor)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c.V1 (beq_comm_bool bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_mem contains_unit_le_one countP_beq_const_list countP_beq_eq_one_of_mem_nodup countP_beq_progVals countP_eq_sum_one countP_perm count_common decide_eq_of_iff deleteProgression_generic deletedSum_lane filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_lanePosVals filter_map_eq first_le_of_congruence first_root_dvd flatMap_map_sum flatMap_map_sum_nat inter_positions_perm intersection_const_left intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_filter_snd lanePosVals laneVals laneVals_nodup_of_step lcm_dvd_of_dvd_of_dvd list_sum_perm list_sum_perm_nat map_congr map_pair_filter mem_laneVals_iff mem_of_bounds_dvd mem_of_mem_filter mem_of_mem_flatMap nodup_filter nodup_map_inj pairwise_range_rel partialSum_eq_sum partialSum_succ perm_length posF posF_at posF_inter posF_inter_of pos_lt_iff progMem progMem_iff_mem_progVals progMem_values_lane progVal progVal_inj_of_pos progVals progVals_nodup_of_pos progVals_of_step_zero progVals_values_perm prog_join_count range_filterMap_all range_filter_eq_singleton reduced_coprime residue_count_eq_zero_of_ge residue_flatMap_nodup_gen residue_lt_of_count residue_rows_perm_gen root_dvd rows_range_map span_contains_iff squares_eq_sum_sq squares_succ sum_filter_complement sum_indicator_common sum_ite_filter_nat sum_ite_filter_one sum_map_add_int sum_map_const_int sum_map_mul_int sum_map_sub_int sum_posF_inter sum_range_const_nat sum_range_succ_int tri_succ values_step_zero)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.LaneMajor


/-! Self-contained machinery for the generic deleted-position identity. -/
































/-! # Arithmetic progressions and their intersection -/




















/-! ## Progressions as value lists -/
















/-! ## Lane points and residue partitions -/












/-! ## Lane value lists -/









/-! ## Deleted arithmetic progressions -/













/-! ## LaneMajor specialization -/


private theorem rows_lanes_LaneMajor (c : Config) :
    (rows LaneMajor.layout c).Perm ((LaneMajor.layout.lanes c).flatMap lanePoints) := by
  let w := width c
  have hw : 0 < w := by dsimp [w, width]; omega
  let f : Nat → Int := fun i => c.base + c.step * (i / w : Nat) + c.bias * (i % w : Nat)
  have hrows : rows LaneMajor.layout c = (List.range c.n).map (fun i : Nat => (i, f i)) := by
    unfold rows LaneMajor.layout f
    simp [w]
  rw [hrows]
  have hk : min w c.n ≤ w := Nat.min_le_left _ _
  have hperm := residue_rows_perm_gen c.n w (min w c.n) hw hk f
  have hfilter : (List.range c.n).filter (fun i : Nat => i % w < min w c.n) = List.range c.n := by
    apply List.filter_eq_self.mpr
    intro i hi
    have hin : i < c.n := List.mem_range.mp hi
    have himod : i % w < min w c.n := Nat.lt_min.mpr
      ⟨Nat.mod_lt i hw, Nat.lt_of_le_of_lt (Nat.mod_le i w) hin⟩
    simp [himod]
  rw [hfilter] at hperm
  have hmin : min (min w c.n) c.n = min w c.n := by omega
  have hRHS :
      ((List.range (min (min w c.n) c.n)).flatMap fun r =>
        (List.range ((c.n - r + w - 1) / w)).map fun q =>
          (r + q*w, f (r + q*w))) =
      ((LaneMajor.layout.lanes c).flatMap lanePoints) := by
    rw [hmin]
    unfold LaneMajor.layout striped lanePoints lane
    rw [List.flatMap_map]
    dsimp only
    apply flatMap_congr_self
    intro r hr
    have hrn : r < min w c.n := List.mem_range.mp hr
    have hrp : r < w := by omega
    apply List.map_congr_left
    intro q hq
    have hdiv : (r + q*w) / w = q := by
      rw [Nat.add_mul_div_right r q hw, Nat.div_eq_of_lt hrp]
      omega
    have hmod : (r + q*w) % w = r := by
      rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hrp]
    dsimp [f]
    have hdivI : ((↑r + ↑q * ↑w : Int) / ↑w) = (q : Int) := by
      rw [← Int.natCast_mul, ← Int.natCast_add]
      exact_mod_cast hdiv
    have hmodI : ((↑r + ↑q * ↑w : Int) % ↑w) = (r : Int) := by
      rw [← Int.natCast_mul, ← Int.natCast_add]
      exact_mod_cast hmod
    rw [hdivI, hmodI]
    simp [w, Int.mul_comm]
    ac_rfl
  rw [hRHS] at hperm
  exact hperm


theorem sound_LaneMajor_DeleteProgression : LaneMajor.DeleteProgression.Goal := by
  intro c m
  exact deleteProgression_generic LaneMajor.layout c m
    (rows_lanes_LaneMajor c) (stride_LaneMajor c)

end TinylambOpt.ResearchProofs.Atlas.Goal_LaneMajor_DeleteProgression
