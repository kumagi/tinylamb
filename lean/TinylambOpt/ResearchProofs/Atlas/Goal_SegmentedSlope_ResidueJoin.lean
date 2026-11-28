import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `SegmentedSlope.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_SegmentedSlope_ResidueJoin
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384.V1 (bezout_reduced_inverse bezout_spec common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_if_single contains_iff_mem contains_iff_progVals countP_contains_prog countP_eq_sum_ite countP_map_const countP_map_eq count_eq_one_of_nodup_mem first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_snd laneVals lane_count_contains lane_residue_join lcm_dvd_of_dvd mem_of_bounds_dvd nodup_filter nodup_map_of_injective perm_of_nodup_mem progMem progVal progVals progVals_nodup progVals_values_lane_perm range_filterMap_all reduced_coprime root_dvd segmented_rows_eq span_contains_iff span_contains_iff_nat sum_map_mul_const values_mem_iff_lane)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope





















-- =====================================================================
-- Counting common values of two progressions
-- =====================================================================












-- =====================================================================
-- Lane value multisets are the progressions used by joinCount
-- =====================================================================











-- =====================================================================
-- SegmentedSlope layout: rows are the concatenation of its two lanes
-- =====================================================================






theorem sound_SegmentedSlope_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope.ResidueJoin.Goal := by
  intro c b
  rw [segmented_rows_eq]
  simp only [List.map_append, List.sum_append]
  rw [lane_residue_join, lane_residue_join]
  simp [TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope.layout, span]

end TinylambOpt.ResearchProofs.Atlas.Goal_SegmentedSlope_ResidueJoin
