import TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved (9 claims, including the following)

- `AlternatingSign.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout
  c).map (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `AlternatingSign.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `AlternatingSign.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.DictionaryAndSignProgressions
open TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c.V1 (alignedProduct_generic aligned_lane beq_comm_bool bezout_reduced_inverse bezout_spec bvalAt bvalAt_at choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_mem contains_unit_le_one countP_beq_const_list countP_beq_eq_one_of_mem_nodup countP_beq_progVals countP_eq_sum_one countP_perm count_common decide_eq_of_iff deleteProgression_generic deletedSum_lane filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_lanePosVals filter_map_eq first_le_of_congruence first_root_dvd flatMap_congr_left flatMap_map_sum flatMap_map_sum_nat inner_aligned inter_positions_perm intersection_const_left intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_count_eq lanePoints_count_eq_aux lanePoints_filter_snd lanePosVals laneVals laneVals_count_eq laneVals_nodup_of_step lcm_dvd_of_dvd_of_dvd list_sum_perm list_sum_perm_nat map_congr map_pair_filter mem_laneVals_iff mem_of_bounds_dvd mem_of_mem_filter mem_of_mem_flatMap moment_sum nodup_filter nodup_map_inj pairwise_range_rel partialSum_eq_sum partialSum_succ perm_length posF posF_at posF_inter posF_inter_of pos_lt_iff progMem progMem_iff_mem_progVals progMem_values_lane progVal progVal_inj_of_pos progVals progVals_nodup_of_pos progVals_of_step_zero progVals_values_perm prog_join_count range_filterMap_all range_filter_eq_singleton reduced_coprime residueJoin_generic residue_count_eq_zero_of_ge residue_flatMap_nodup_gen residue_lt_of_count residue_rows_perm_gen root_dvd rows_lanes_AlternatingSign rows_lanes_DictionaryCycle rows_lanes_DictionaryDrift rows_range_map span_contains_iff squares_eq_sum_sq squares_succ stride_AlternatingSign stride_DictionaryCycle stride_DictionaryDrift sum_eq_single_int sum_filter_complement sum_indicator_common sum_ite_filter_nat sum_ite_filter_one sum_map_add_int sum_map_const_int sum_map_mul_int sum_map_sub_int sum_map_zero_int sum_posF_inter sum_range_const_nat sum_range_succ_int tri_succ values_step_zero)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## Generic list helpers -/































/-! # Arithmetic progressions and their intersection -/




















/-! ## Progressions as value lists -/
















/-! ## Lane points and residue partitions -/












/-! ## Lane value lists -/









/-! ## Deleted arithmetic progressions -/














/-! ## Aligned products -/










/-! ## Generic goal wrappers -/












/-! ## Rows as permuted lanes -/







/-! ## The nine theorems -/




theorem DictionaryCycle_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryCycle.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_generic DictionaryCycle.layout c b
    (rows_lanes_DictionaryCycle c)

theorem DictionaryCycle_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryCycle.DeleteProgression.Goal := by
  intro c m
  exact deleteProgression_generic DictionaryCycle.layout c m
    (rows_lanes_DictionaryCycle c) (stride_DictionaryCycle c)

theorem DictionaryCycle_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryCycle.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_generic DictionaryCycle.layout c b
    (rows_lanes_DictionaryCycle c) (stride_DictionaryCycle c) hb

theorem DictionaryDrift_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryDrift.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_generic DictionaryDrift.layout c b
    (rows_lanes_DictionaryDrift c)

theorem DictionaryDrift_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryDrift.DeleteProgression.Goal := by
  intro c m
  exact deleteProgression_generic DictionaryDrift.layout c m
    (rows_lanes_DictionaryDrift c) (stride_DictionaryDrift c)

theorem DictionaryDrift_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryDrift.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_generic DictionaryDrift.layout c b
    (rows_lanes_DictionaryDrift c) (stride_DictionaryDrift c) hb

theorem AlternatingSign_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.AlternatingSign.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_generic AlternatingSign.layout c b
    (rows_lanes_AlternatingSign c)

theorem AlternatingSign_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.AlternatingSign.DeleteProgression.Goal := by
  intro c m
  exact deleteProgression_generic AlternatingSign.layout c m
    (rows_lanes_AlternatingSign c) (stride_AlternatingSign c)

theorem AlternatingSign_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.AlternatingSign.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_generic AlternatingSign.layout c b
    (rows_lanes_AlternatingSign c) (stride_AlternatingSign c) hb

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.DictionaryAndSignProgressions
