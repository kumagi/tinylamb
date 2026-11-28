import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `RotatedPage.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `RotatedPage.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `RotatedPage.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.RotatedPageProgressions
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384.V1 (aligned_eq_sum bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_if_single contains_iff_mem contains_iff_progVals contains_positions_stride_one countP_contains_prog countP_eq_sum_ite countP_map_const countP_map_eq count_eq_one_of_nodup_mem deletedSum_eq_sum firstAt_eq_laneValAt first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_filter_sum lanePoints_inner_sum lanePoints_snd lanePositions lanePositions_snd_value laneValAt laneValAt_progress laneValAt_progress_step laneVals lane_aligned lane_count_contains lane_delete_sum lane_inner_sum lane_residue_join lcm_dvd_of_dvd mem_lanePositions_iff mem_of_bounds_dvd nodup_filter nodup_map_of_injective partialSum_eq_sum partialSum_succ perm_of_nodup_mem perm_sum_eq positions_mem_iff_lane progMem progVal progVals progVals_nodup progVals_values_lane_perm range_filterMap_all reduced_coprime root_dvd rotated_rows_eq span_contains_iff span_contains_iff_nat squares_succ sum_eq_single_idx sum_filter_eq_sum_ite sum_map_mul_const sum_map_zero_int sum_range_linear sum_range_quadratic sum_squares_eq tri_succ values_mem_iff_lane)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RotatedPage





















-- =====================================================================
-- Counting common values of two progressions
-- =====================================================================












-- =====================================================================
-- Lane value multisets are the progressions used by joinCount
-- =====================================================================











-- =====================================================================
-- RotatedPage layout: rows are the concatenation of its two lanes
-- =====================================================================






theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.RotatedPage.ResidueJoin.Goal := by
  intro c b
  rw [rotated_rows_eq]
  simp only [List.map_append, List.sum_append]
  rw [lane_residue_join, lane_residue_join]
  simp [TinylambOpt.ResearchGoals.Atlas.EncodedPages.RotatedPage.layout]


-- =====================================================================
-- Arithmetic of finite arithmetic-progression sums
-- =====================================================================


















theorem sound_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.RotatedPage.DeleteProgression.Goal := by
  intro c mask
  rw [rotated_rows_eq]
  simp only [List.filter_append, List.map_append, List.sum_append]
  rw [lanePoints_filter_sum
        (span c 0 (c.n - c.split % c.n) (c.base + c.step * ((c.split % c.n : Nat) : Int)) c.step)
        (by simp [span, lane]) mask,
      lanePoints_filter_sum (span c (c.n - c.split % c.n) c.n c.base c.step)
        (by simp [span, lane]) mask]
  simp only [TinylambOpt.ResearchGoals.Atlas.EncodedPages.RotatedPage.layout,
    List.map_cons, List.sum_cons, List.map_nil, List.sum_nil]
  rw [lane_delete_sum
        (span c 0 (c.n - c.split % c.n) (c.base + c.step * ((c.split % c.n : Nat) : Int)) c.step)
        (by simp [span, lane]) mask,
      lane_delete_sum (span c (c.n - c.split % c.n) c.n c.base c.step)
        (by simp [span, lane]) mask]
  omega


-- =====================================================================
-- Quadratic sums and the aligned-product identity
-- =====================================================================












theorem sound_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.RotatedPage.AlignedProduct.Goal := by
  intro c b hbs
  rw [rotated_rows_eq]
  simp only [List.map_append, List.sum_append]
  rw [lane_aligned
        (span c 0 (c.n - c.split % c.n) (c.base + c.step * ((c.split % c.n : Nat) : Int)) c.step)
        b (by simp [span, lane]) hbs,
      lane_aligned (span c (c.n - c.split % c.n) c.n c.base c.step)
        b (by simp [span, lane]) hbs]
  simp only [TinylambOpt.ResearchGoals.Atlas.EncodedPages.RotatedPage.layout,
    List.map_cons, List.sum_cons, List.map_nil, List.sum_nil]
  omega

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.RotatedPageProgressions

