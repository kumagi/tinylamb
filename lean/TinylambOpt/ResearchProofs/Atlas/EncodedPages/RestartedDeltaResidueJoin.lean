import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `RestartedDelta.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.RestartedDeltaResidueJoin
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384.V1 (bezout_reduced_inverse bezout_spec common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_if_single contains_iff_mem contains_iff_progVals countP_contains_prog countP_eq_sum_ite countP_map_const countP_map_eq count_eq_one_of_nodup_mem first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos joinCount_lane lanePoints laneVals lane_count_contains lane_residue_join lcm_dvd_of_dvd mem_of_bounds_dvd nodup_filter nodup_map_of_injective perm_of_nodup_mem progMem progVal progVals progVals_nodup progVals_values_lane_perm range_filterMap_all reduced_coprime root_dvd span_contains_iff span_contains_iff_nat sum_map_mul_const values_mem_iff_lane)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta





















-- =====================================================================
-- Counting common values of two progressions
-- =====================================================================












-- =====================================================================
-- Lane value multisets are the progressions used by joinCount
-- =====================================================================











-- =====================================================================
-- SegmentedSlope layout: rows are the concatenation of its two lanes
-- =====================================================================



-- =====================================================================
-- RestartedDelta layout: rows are the concatenation of its two lanes
-- =====================================================================

private theorem restarted_rows_eq (c : Config) :
    rows TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta.layout c =
      lanePoints (span c 0 c.split c.base c.step) ++
      lanePoints (span c c.split c.n c.bias c.step) := by
  unfold rows
  have hFM : (List.range c.n).filterMap
        (fun i => (TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta.layout.read c i).map (fun v => (i, v))) =
      (List.range c.n).map (fun i : Nat =>
        (i, if i < c.split then c.base + c.step * (i : Int)
            else c.bias + c.step * ((i - c.split : Nat) : Int))) := by
    apply range_filterMap_all
    intro i hi
    by_cases hs : i < c.split <;>
      simp [TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta.layout, hs]
  rw [hFM]
  let s := min c.n c.split
  have hn : c.n = s + (c.n - s) := by dsimp [s]; omega
  rw [hn, List.range_add]
  simp only [List.map_append]
  congr 1
  · unfold lanePoints span lane
    simp [s, Nat.mul_comm]
    intro a ha
    have ha' : a < c.split := by omega
    simp [ha']
    rw [Int.mul_comm]
  · by_cases hsplit : c.split ≤ c.n
    · unfold lanePoints span lane
      simp only
      have hs : s = c.split := by
        show min c.n c.split = c.split
        exact Nat.min_eq_right hsplit
      have hlen : c.n - s = c.n - c.split := by rw [hs]
      rw [hlen]
      have hsum : c.split + (c.n - c.split) = c.n := by omega
      have hlen2 : min c.n (s + (c.n - c.split)) = c.n := by
        rw [hs, hsum]
        simp
      rw [hlen2]
      have hdiv : (c.n - c.split + 1 - 1) / 1 = c.n - c.split := by omega
      rw [hdiv]
      rw [List.map_map]
      apply List.map_congr_left
      intro j hj
      have hjlt : j < c.n - c.split := List.mem_range.mp hj
      rw [hs]
      have hnot : ¬ c.split + j < c.split := by omega
      have hsub : c.split + j - c.split = j := by omega
      simp [hnot, hsub, Nat.mul_comm]
      rw [Int.mul_comm]
    · unfold lanePoints span lane
      have hs : s = c.n := by
        show min c.n c.split = c.n
        exact Nat.min_eq_left (by omega)
      have hz : c.n - c.split = 0 := by omega
      simp [hs, hz, hsplit]


theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta.ResidueJoin.Goal := by
  intro c b
  rw [restarted_rows_eq]
  simp only [List.map_append, List.sum_append]
  rw [lane_residue_join, lane_residue_join]
  simp [TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta.layout, span]

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.RestartedDeltaResidueJoin
