import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `MirroredTail.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `MirroredTail.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.MirroredTailDeletesAndProduct
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384.V1 (aligned_eq_sum bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_if_single contains_iff_mem contains_iff_progVals contains_positions_stride_one countP_contains_prog countP_eq_sum_ite countP_map_const countP_map_eq count_eq_one_of_nodup_mem deletedSum_eq_sum firstAt_eq_laneValAt first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_filter_sum lanePoints_inner_sum lanePoints_snd lanePositions lanePositions_snd_value laneValAt laneValAt_progress laneValAt_progress_step laneVals lane_aligned lane_count_contains lane_delete_sum lane_inner_sum lane_residue_join lcm_dvd_of_dvd mem_lanePositions_iff mem_of_bounds_dvd nodup_filter nodup_map_of_injective partialSum_eq_sum partialSum_succ perm_of_nodup_mem perm_sum_eq positions_mem_iff_lane progMem progVal progVals progVals_nodup progVals_values_lane_perm range_filterMap_all reduced_coprime root_dvd span_contains_iff span_contains_iff_nat squares_succ sum_eq_single_idx sum_filter_eq_sum_ite sum_map_mul_const sum_map_zero_int sum_range_linear sum_range_quadratic sum_squares_eq tri_succ values_mem_iff_lane)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail





















-- =====================================================================
-- Counting common values of two progressions
-- =====================================================================












-- =====================================================================
-- Lane value multisets are the progressions used by joinCount
-- =====================================================================











-- =====================================================================
-- MirroredTail layout: rows are the concatenation of its two lanes
-- =====================================================================



private theorem filterMap_eq_map {α β : Type} (l : List α) (f : α → Option β) (g : α → β)
    (h : ∀ x ∈ l, f x = some (g x)) : l.filterMap f = l.map g := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

private theorem mirrored_rows_eq (c : Config) :
    rows TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout c =
      lanePoints (span c 0 c.split c.base c.step) ++
      lanePoints (span c c.split c.n
        (c.base + c.step * ((c.n - 1 - c.split : Nat) : Int)) (-c.step)) := by
  by_cases hsn : c.split ≤ c.n
  · have hmin1 : min c.n c.split = c.split := Nat.min_eq_right hsn
    have hsum : c.split + (c.n - c.split) = c.n := Nat.add_sub_of_le hsn
    unfold rows
    rw [← hsum, List.range_add, List.filterMap_append]
    have hfirst : (List.range c.split).filterMap
        (fun i => (TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout.read c i).map
          (fun v => (i, v))) =
        (List.range c.split).map (fun i : Nat => (i, c.base + c.step * (i : Int))) := by
      apply range_filterMap_all
      intro i hi
      have hi' : i < c.split := hi
      simp [TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout, hi']
    rw [hfirst]
    have hsecond : ((List.range (c.n - c.split)).map (fun j : Nat => c.split + j)).filterMap
        (fun i => (TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout.read c i).map
          (fun v => (i, v))) =
        ((List.range (c.n - c.split)).map (fun j : Nat => c.split + j)).map
          (fun i : Nat => (i, c.base + c.step * ((c.n - 1 - i : Nat) : Int))) := by
      apply filterMap_eq_map
      intro i hi
      rcases List.mem_map.mp hi with ⟨j, hj, rfl⟩
      have hjlt : j < c.n - c.split := List.mem_range.mp hj
      have hnot : ¬ c.split + j < c.split := by omega
      simp [TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout, hnot]
    rw [hsecond]
    rw [List.map_map]
    unfold lanePoints span lane
    simp only
    rw [hmin1]
    have hmin2 : min c.n (c.split + (c.n - c.split)) = c.n := by omega
    rw [hmin2]
    have hcnt1 : (c.split - 0 + 1 - 1) / 1 = c.split := by omega
    rw [hcnt1]
    have hcnt2 : (c.n - c.split + 1 - 1) / 1 = c.n - c.split := by omega
    rw [hcnt2]
    congr 1
    · apply List.map_congr_left
      intro i hi
      simp [Int.mul_comm]
    · apply List.map_congr_left
      intro j hj
      have hjlt : j < c.n - c.split := List.mem_range.mp hj
      simp only [Function.comp_apply]
      have hsub : c.n - 1 - (c.split + j) = c.n - 1 - c.split - j := by omega
      rw [hsub]
      have hjle : j ≤ c.n - 1 - c.split := by omega
      have hcast : ((c.n - 1 - c.split - j : Nat) : Int) =
          ((c.n - 1 - c.split : Nat) : Int) - (j : Int) := by omega
      rw [hcast]
      grind
  · have hsn' : c.n < c.split := by omega
    unfold rows
    have hFM : (List.range c.n).filterMap
        (fun i => (TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout.read c i).map
          (fun v => (i, v))) =
        (List.range c.n).map (fun i : Nat => (i, c.base + c.step * (i : Int))) := by
      apply range_filterMap_all
      intro i hi
      have hi' : i < c.n := hi
      have his : i < c.split := by omega
      simp [TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout, his]
    rw [hFM]
    unfold lanePoints span lane
    simp only
    have hmin1 : min c.n c.split = c.n := Nat.min_eq_left (Nat.le_of_lt hsn')
    rw [hmin1]
    have hminself : min c.n c.n = c.n := by omega
    rw [hminself]
    have hcnt1 : (c.n - 0 + 1 - 1) / 1 = c.n := by omega
    rw [hcnt1]
    have hcnt2 : (c.n - c.split + 1 - 1) / 1 = 0 := by omega
    rw [hcnt2]
    simp [Int.mul_comm]



-- =====================================================================
-- Arithmetic of finite arithmetic-progression sums
-- =====================================================================


















theorem sound_MirroredTail_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.DeleteProgression.Goal := by
  intro c mask
  rw [mirrored_rows_eq]
  simp only [List.filter_append, List.map_append, List.sum_append]
  rw [lanePoints_filter_sum
        (span c 0 c.split c.base c.step) (by simp [span, lane]) mask,
      lanePoints_filter_sum
        (span c c.split c.n
          (c.base + c.step * ((c.n - 1 - c.split : Nat) : Int)) (-c.step))
        (by simp [span, lane]) mask]
  simp only [TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout,
    List.map_cons, List.sum_cons, List.map_nil, List.sum_nil]
  rw [lane_delete_sum
        (span c 0 c.split c.base c.step) (by simp [span, lane]) mask,
      lane_delete_sum
        (span c c.split c.n
          (c.base + c.step * ((c.n - 1 - c.split : Nat) : Int)) (-c.step))
        (by simp [span, lane]) mask]
  omega


-- =====================================================================
-- Quadratic sums and the aligned-product identity
-- =====================================================================












theorem sound_MirroredTail_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.AlignedProduct.Goal := by
  intro c b hbs
  rw [mirrored_rows_eq]
  simp only [List.map_append, List.sum_append]
  rw [lane_aligned
        (span c 0 c.split c.base c.step) b (by simp [span, lane]) hbs,
      lane_aligned
        (span c c.split c.n
          (c.base + c.step * ((c.n - 1 - c.split : Nat) : Int)) (-c.step))
        b (by simp [span, lane]) hbs]
  simp only [TinylambOpt.ResearchGoals.Atlas.EncodedPages.MirroredTail.layout,
    List.map_cons, List.sum_cons, List.map_nil, List.sum_nil]
  omega

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.MirroredTailDeletesAndProduct

