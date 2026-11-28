import TinylambOpt.ResearchProofs.SharedPairs.Pair_83e5f17a0b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `PeriodicPatch.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `PeriodicPatch.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `PeriodicPatch.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false

/-! Proof of `PeriodicPatch.AlignedProduct.Goal`: the ordinal-aligned
    product sum over decoded rows equals the sum of `aligned lane b` over
    the striped lanes.  The rows of `PeriodicPatch.layout` are exactly the
    flat-map of its lane points, and `aligned a b` is the closed form of the
    inner dot product of a lane with `b` over their common ordinals. -/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PeriodicPatch_AlignedProduct
open TinylambOpt.ResearchProofs.SharedPairs.Pair_83e5f17a0b.V1 (aligned_eq_sum deletedSum_eq_sum lanePoints_filter_sum lanePoints_inner_sum lanePoints_keep_sum lanePositions_snd_value laneValAt_progress lane_aligned lane_delete_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384.V1 (bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_if_single contains_iff_mem contains_iff_progVals contains_positions_stride_one countP_contains_prog countP_eq_sum_ite countP_map_const countP_map_eq count_eq_one_of_nodup_mem div_eq_one_of_bounds firstAt_eq_laneValAt first_le_of_congruence first_root_dvd flatMap_map_sum inter_step_dvd intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_snd lanePositions laneValAt laneVals lane_count_contains lane_inner_sum lane_residue_join lane_residue_join_int lcm_dvd_of_dvd lcm_step_dvd mem_lanePositions_iff mem_of_bounds_dvd mod_step_count nodup_filter nodup_map_of_injective partialSum_eq_sum partialSum_succ periodicPatch_lane_rows periodicPatch_lane_stride_pos periodicPatch_read_mod periodicPatch_sum perm_of_nodup_mem perm_sum_eq positions_mem_iff_lane progMem progVal progVals progVals_nodup progVals_values_lane_perm range_filterMap_all range_filter_mod_eq reduced_coprime root_dvd span_contains_iff span_contains_iff_nat squares_succ striped_sum_partition striped_sum_partition_min succ_div_step succ_mod_step sum_eq_single_idx sum_filter_eq_sum_ite sum_map_mul_const sum_map_zero_int sum_map_zero_list sum_natCast_eq sum_range_linear sum_range_quadratic sum_squares_eq sum_update tri_succ values_mem_iff_lane)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PeriodicPatch





















-- =====================================================================
-- Counting common values of two progressions
-- =====================================================================












-- =====================================================================
-- Lane value multisets are the progressions used by joinCount
-- =====================================================================











-- =====================================================================
-- PeriodicPatch layout: rows are partitioned by their residue modulo width
-- =====================================================================


















































theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.PeriodicPatch.ResidueJoin.Goal := by
  intro c b
  let F : Nat × Int → Int := fun r => ((List.range b.n).countP
    (fun i : Nat => r.2 == b.base + b.step * (i : Int)) : Int)
  have hInt : ((rows PeriodicPatch.layout c).map F).sum =
      ((PeriodicPatch.layout.lanes c).map (fun a => (joinCount a b : Int))).sum := by
    rw [periodicPatch_sum c F]
    rw [flatMap_map_sum]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_residue_join_int a b
  have hleft : ((rows PeriodicPatch.layout c).map F).sum =
      (((rows PeriodicPatch.layout c).map (fun r => (List.range b.n).countP
        (fun i : Nat => r.2 == b.base + b.step * (i : Int)))).sum : Int) := by
    dsimp [F]
    exact sum_natCast_eq _ _
  have hright : ((PeriodicPatch.layout.lanes c).map (fun a => (joinCount a b : Int))).sum =
      (((PeriodicPatch.layout.lanes c).map (fun a => joinCount a b)).sum : Int) := by
    exact sum_natCast_eq _ _
  have hcast : (((rows PeriodicPatch.layout c).map (fun r => (List.range b.n).countP
        (fun i : Nat => r.2 == b.base + b.step * (i : Int)))).sum : Int) =
      (((PeriodicPatch.layout.lanes c).map (fun a => joinCount a b)).sum : Int) := by
    rw [← hleft, ← hright]
    exact hInt
  exact_mod_cast hcast



theorem sound_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.PeriodicPatch.DeleteProgression.Goal := by
  intro c mask
  let F : Nat × Int → Int := fun r => if !contains mask (r.1 : Int) then r.2 else 0
  have hfilter : (((rows PeriodicPatch.layout c).filter
        (fun r => !contains mask (r.1 : Int))).map Prod.snd).sum =
      ((rows PeriodicPatch.layout c).map F).sum := by
    dsimp [F]
    exact sum_filter_eq_sum_ite (rows PeriodicPatch.layout c)
      (fun r => !contains mask (r.1 : Int)) Prod.snd
  rw [hfilter, periodicPatch_sum c F]
  rw [flatMap_map_sum]
  apply congrArg List.sum
  apply List.map_congr_left
  intro a ha
  dsimp [F]
  exact lanePoints_keep_sum a (periodicPatch_lane_stride_pos c ha) mask


theorem sound_PeriodicPatch_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.PeriodicPatch.AlignedProduct.Goal := by
  intro c b hbs
  let F : Nat × Int → Int := fun r => ((List.range b.n).map (fun i : Nat =>
    if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum
  rw [periodicPatch_sum c F]
  rw [flatMap_map_sum]
  apply congrArg List.sum
  apply List.map_congr_left
  intro a ha
  exact lane_aligned a b (periodicPatch_lane_stride_pos c ha) hbs

end TinylambOpt.ResearchProofs.Atlas.Goal_PeriodicPatch_AlignedProduct
