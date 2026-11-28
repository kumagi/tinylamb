import TinylambOpt.ResearchProofs.SharedPairs.Pair_d69bb9e876
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved (9 claims, including the following)

- `LinearOrdinal.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `LinearOrdinal.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `LinearOrdinal.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.OrdinalCounterAndSlopeProgressions
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d69bb9e876.V1 (affine_inj alignedProduct_of_rows_lanes aligned_lane bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_step_one_ite contains_values_of_step0 countP_eq_sum countP_range_beq count_lane_val count_prog_mem_pos count_values_mem decide_eq_of_iff deleteProgression_of_rows_lanes delete_lane deleted_sum_lane dvd_of_dvd_pair filterMap_congr' filterMap_some_eq_map filter_congr_bool firstAt_stride_one first_le_of_congruence first_root_dvd flatMap_filter_length flatMap_map_filter_sum flatMap_map_sum flatMap_map_sum_nat intersection_contains intersection_main_form intersection_step0_left intersection_step0_right intersection_step_one_right intersection_step_pos lanePoints laneVal_inj laneVal_mem_values lane_join_count lcm_eq_div_mul list_sum_perm map_pair_filter mem_of_bounds_dvd nodup_flatMap_unique nodup_map_of_injective overlap_exists partialSum_eq_sum partialSum_succ positions_contains_index positions_cover progMem progVal range_filterMap_all reduced_coprime residueJoin_of_rows_lanes root_dvd rows_lanes_LO rows_lanes_SC rows_lanes_SS rows_map_SC rows_map_SS rows_range_map slopeAt_stride_one span_contains_iff squares_succ sum_affine sum_filter_not_int sum_ite_nat sum_map_add_int sum_map_const_int sum_map_ite_zero sum_map_mul_int sum_map_mul_int_nat sum_map_sub_int sum_map_zero_int sum_map_zero_nat sum_prod_affine sum_range_k sum_squares_eq tri_succ values_cover)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## Generic list helpers -/





















/-! ## Lane arithmetic -/







/-! ## Rows as lane points for the three models -/






/-! ## Progressions, Bezout, and intersection -/























/-! ## Lane values and counts -/







/-! ## ResidueJoin -/








theorem sound_LinearOrdinal_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LinearOrdinal.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_of_rows_lanes LinearOrdinal.layout c b (rows_lanes_LO c)

theorem sound_SaturatingCounter_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_of_rows_lanes SaturatingCounter.layout c b (rows_lanes_SC c)

theorem sound_SegmentedSlope_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_of_rows_lanes SegmentedSlope.layout c b (rows_lanes_SS c)

/-! ## Position overlaps -/













theorem sound_LinearOrdinal_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LinearOrdinal.DeleteProgression.Goal := by
  intro c mask
  exact deleteProgression_of_rows_lanes LinearOrdinal.layout c mask (rows_lanes_LO c) (by
    intro a ha
    simp [LinearOrdinal.layout] at ha
    rcases ha with rfl | rfl <;> simp [lane])

theorem sound_SaturatingCounter_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.DeleteProgression.Goal := by
  intro c mask
  exact deleteProgression_of_rows_lanes SaturatingCounter.layout c mask (rows_lanes_SC c) (by
    intro a ha
    simp [SaturatingCounter.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane])

theorem sound_SegmentedSlope_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope.DeleteProgression.Goal := by
  intro c mask
  exact deleteProgression_of_rows_lanes SegmentedSlope.layout c mask (rows_lanes_SS c) (by
    intro a ha
    simp [SegmentedSlope.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane])

/-! ## AlignedProduct -/








theorem sound_LinearOrdinal_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LinearOrdinal.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_of_rows_lanes LinearOrdinal.layout c b (rows_lanes_LO c) (by
    intro a ha
    simp [LinearOrdinal.layout] at ha
    rcases ha with rfl | rfl <;> simp [lane]) hb

theorem sound_SaturatingCounter_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_of_rows_lanes SaturatingCounter.layout c b (rows_lanes_SC c) (by
    intro a ha
    simp [SaturatingCounter.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane]) hb

theorem sound_SegmentedSlope_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_of_rows_lanes SegmentedSlope.layout c b (rows_lanes_SS c) (by
    intro a ha
    simp [SegmentedSlope.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane]) hb

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.OrdinalCounterAndSlopeProgressions
