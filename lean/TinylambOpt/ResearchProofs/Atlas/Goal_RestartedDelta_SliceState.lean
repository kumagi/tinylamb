import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `RestartedDelta.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RestartedDelta_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (lanePoints_filter_eq lane_slice_count lane_slice_sum partialSum_eq_sum slice_from_rows_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V2 (choose2_succ sum_map_sub)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (beforePos_eq_min countP_eq_sum countP_sum_indicator decide_eq_of_iff filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_snd flatMap_congr_left flatMap_filter_length flatMap_filter_snd_sum lanePoints list_sum_perm map_pair_filter partialSum_succ perm_length pos_lt_iff range_count_between range_count_lt range_filterMap_all range_sum_between rows_range_map sum_map_add sum_map_mul_int tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta

/-! ## Generic list helpers -/

















/-! ## Lane arithmetic and slices -/

















/-! ## RestartedDelta -/

private theorem rows_map (c : Config) :
    rows layout c = (List.range c.n).map (fun i =>
      (i, if i < c.split then c.base + c.step * (i : Int)
        else c.bias + c.step * ((i - c.split : Nat) : Int))) := by
  apply rows_range_map
  intro i _
  by_cases h : i < c.split <;> simp [layout, h]

private theorem rows_lanes (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  rw [rows_map]
  simp only [layout, List.flatMap_cons, List.flatMap_nil, List.append_nil]
  by_cases h : c.split ≤ c.n
  · have h1 : span c 0 c.split c.base c.step = ⟨0, 1, c.split, c.base, c.step⟩ := by
      unfold span lane
      simp [Nat.min_eq_right h]
    have h2 : span c c.split c.n c.bias c.step =
        ⟨c.split, 1, c.n - c.split, c.bias, c.step⟩ := by
      unfold span lane
      simp
    rw [h1, h2]
    unfold lanePoints
    simp only
    have hn : c.split + (c.n - c.split) = c.n := Nat.add_sub_of_le h
    have hrange : List.range c.n =
        List.range c.split ++ List.map (fun x => c.split + x) (List.range (c.n - c.split)) := by
      calc
        List.range c.n = List.range (c.split + (c.n - c.split)) := congrArg List.range hn.symm
        _ = _ := List.range_add
    rw [hrange, List.map_append]
    simp only [List.map_map, Function.comp_def]
    have hfirst : (List.range c.split).map (fun i =>
        (i, if i < c.split then c.base + c.step * (i : Int)
          else c.bias + c.step * ((i - c.split : Nat) : Int))) =
        (List.range c.split).map (fun i : Nat => (0 + i * 1, c.base + (i : Int) * c.step)) := by
      apply List.map_congr_left
      intro i hi
      have hi' : i < c.split := List.mem_range.mp hi
      simp [hi', Int.mul_comm]
    have hsecond : (List.range (c.n - c.split)).map (fun i =>
        (c.split + i, if c.split + i < c.split then c.base + c.step * ((c.split + i : Nat) : Int)
          else c.bias + c.step * (((c.split + i) - c.split : Nat) : Int))) =
        (List.range (c.n - c.split)).map (fun i : Nat =>
          (c.split + i * 1, c.bias + (i : Int) * c.step)) := by
      apply List.map_congr_left
      intro i hi
      have hnot : ¬ c.split + i < c.split := by omega
      have hsub : c.split + i - c.split = i := by omega
      simp [hnot, hsub, Int.mul_comm]
    rw [hfirst, hsecond]
  · have h1 : span c 0 c.split c.base c.step = ⟨0, 1, c.n, c.base, c.step⟩ := by
      unfold span lane
      simp [Nat.min_eq_left (by omega : c.n ≤ c.split)]
    have h2 : span c c.split c.n c.bias c.step = ⟨c.split, 1, 0, c.bias, c.step⟩ := by
      unfold span lane
      simp [Nat.sub_eq_zero_of_le (by omega : c.n ≤ c.split)]
    rw [h1, h2]
    unfold lanePoints
    simp
    intro i hi
    have hi' : i < c.n := hi
    have his : i < c.split := by omega
    simp [his, Int.mul_comm]

theorem sound_RestartedDelta_SliceState : RestartedDelta.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_rows_eq layout c lo hi hle (rows_lanes c) (by
    intro a ha
    simp [layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane])

end TinylambOpt.ResearchProofs.Atlas.Goal_RestartedDelta_SliceState
