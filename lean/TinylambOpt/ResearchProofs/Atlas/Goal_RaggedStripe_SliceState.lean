import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4cd65d71e
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4cd65d71e.V1 (beforePos_eq_min beforePos_lane_eq_count beq_comm_bool ceilDiv_eq choose2_succ countP_eq_count_map countP_eq_sum count_residue_mod decide_eq_of_iff div_eq_one_of_bounds filterMap_congr' filterMap_ite_eq filterMap_some_eq_map filter_congr_bool filter_map_pair_range flatMap_congr_left flatMap_filter_length flatMap_filter_snd_sum lanePoints lanePoints_filter_eq lanePoints_nodup lane_slice_count lane_slice_sum lane_value_of_striped list_sum_perm map_congr map_pair_filter mem_of_mem_filter mem_of_mem_flatMap mod_step_count nodup_filter nodup_map_of_injective nodup_pairs_range pairwise_range_rel partialSum_eq_sum partialSum_succ perm_length pos_lt_iff range_count_between range_count_lt range_filterMap_all range_filter_mod_eq range_succ_map_sum range_sum_between residue_count_eq_zero_of_ge residue_count_succ residue_flatMap_nodup residue_lt_of_count residue_partition_count_range residue_partition_sum_full residue_partition_sum_range residue_rows_perm rows_lanes_perm rows_range_map slice_from_perm slice_from_rows_eq stripedSlice succ_div_step succ_mod_step sum_congr_int sum_const_one_range sum_eq_single_int sum_filter_const sum_ite_filter sum_map_add sum_map_le sum_map_mul_int sum_map_sub sum_map_sub_nat sum_map_zero_int sum_map_zero_nat sum_natCast_eq' sum_range_add sum_range_add_int sum_range_const_nat sum_range_mul_const sum_update_int tri_succ)

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `RaggedStripe.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RaggedStripe_SliceState

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## List helpers -/






























/-! ## Lane arithmetic and slices -/



















/-! ## Residue partitions and striped layouts -/




















/-! ## Residue-list enumeration and uniqueness -/













namespace RaggedStripe

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RaggedStripe


theorem sound_RaggedStripe_SliceState : SliceState.Goal := by
  intro c lo hi hle
  apply slice_from_perm layout c lo hi hle (rows_lanes_perm c)
  intro a ha
  simp [layout] at ha
  rcases ha with ⟨r, hr, rfl⟩
  have hw : 0 < width c := by dsimp [width]; omega
  simp [lane]
  exact hw

end RaggedStripe
end TinylambOpt.ResearchProofs.Atlas.Goal_RaggedStripe_SliceState
