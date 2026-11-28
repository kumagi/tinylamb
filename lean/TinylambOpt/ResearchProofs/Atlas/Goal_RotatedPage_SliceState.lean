import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `RotatedPage.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RotatedPage_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (lanePoints_filter_eq lane_slice_count lane_slice_sum partialSum_eq_sum slice_from_rows_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V2 (choose2_succ sum_map_sub)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (beforePos_eq_min countP_eq_sum countP_sum_indicator decide_eq_of_iff filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_snd flatMap_congr_left flatMap_filter_length flatMap_filter_snd_sum lanePoints list_sum_perm map_pair_filter partialSum_succ perm_length pos_lt_iff range_count_between range_count_lt range_filterMap_all range_sum_between rows_range_map sum_map_add sum_map_mul_int tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RotatedPage
/-! ## Generic list helpers -/

















/-! ## Lane arithmetic and slices -/

















/-! ## RotatedPage -/

private theorem range_split (n s : Nat) (hs : s ≤ n) :
    List.range n = List.range (n - s) ++ (List.range s).map (fun j => n - s + j) := by
  calc
    List.range n = List.range ((n - s) + s) := by rw [Nat.sub_add_cancel hs]
    _ = List.range (n - s) ++ (List.range s).map (fun j => n - s + j) := by
      rw [List.range_add]

private theorem rows_map (c : Config) (hn : 0 < c.n) :
    rows layout c =
      (List.range (c.n - c.split % c.n)).map
          (fun j : Nat => (j, c.base + c.step * ((j + c.split % c.n : Nat) : Int))) ++
      (List.range (c.split % c.n)).map
          (fun j : Nat => (c.n - c.split % c.n + j, c.base + c.step * (j : Int))) := by
  have hs : c.split % c.n < c.n := Nat.mod_lt _ hn
  have hsle : c.split % c.n ≤ c.n := Nat.le_of_lt hs
  unfold rows
  have hc : (List.range c.n).filterMap (fun i : Nat => (layout.read c i).map (fun v => (i, v))) =
      (List.range c.n).map
        (fun i : Nat => (i, c.base + c.step * (((i + c.split % c.n) % c.n : Nat) : Int))) := by
    apply range_filterMap_all
    intro i hi
    simp [layout]
  rw [hc, range_split c.n (c.split % c.n) hsle, List.map_append]
  congr 1
  · apply List.map_congr_left
    intro j hj
    have hjs : j + c.split % c.n < c.n := by
      have := List.mem_range.mp hj
      omega
    rw [Nat.mod_eq_of_lt hjs]
  · rw [List.map_map]
    apply List.map_congr_left
    intro j hj
    have hjs : j < c.split % c.n := List.mem_range.mp hj
    have hsum : c.n - c.split % c.n + j + c.split % c.n = c.n + j := by omega
    have hmod : (c.n - c.split % c.n + j + c.split % c.n) % c.n = j := by
      rw [hsum, Nat.add_mod_left, Nat.mod_eq_of_lt (by omega)]
    simp only [Function.comp_apply]
    rw [hmod]

private theorem rows_lanes (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  by_cases hn : c.n = 0
  · rcases c with ⟨n, sp, pa, b, st, bi, d⟩
    simp at hn
    subst n
    simp [rows, layout, span, lane, lanePoints]
  · have hnpos : 0 < c.n := Nat.pos_of_ne_zero hn
    have hsle : c.split % c.n ≤ c.n := Nat.le_of_lt (Nat.mod_lt _ hnpos)
    have hmin1 : min c.n (c.n - c.split % c.n) = c.n - c.split % c.n :=
      Nat.min_eq_right (by omega)
    have hmin2 : min c.n c.n = c.n := Nat.min_eq_left (by omega)
    have hsub : c.n - (c.n - c.split % c.n) = c.split % c.n := by omega
    have hL1 : span c 0 (c.n - c.split % c.n) (c.base + c.step * ((c.split % c.n : Nat) : Int)) c.step =
        ⟨0, 1, c.n - c.split % c.n,
          c.base + c.step * ((c.split % c.n : Nat) : Int), c.step⟩ := by
      unfold span lane
      simp [hmin1]
    have hL2 : span c (c.n - c.split % c.n) c.n c.base c.step =
        ⟨c.n - c.split % c.n, 1, c.split % c.n, c.base, c.step⟩ := by
      unfold span lane
      simp [hmin2, hsub]
    have hlanes : layout.lanes c =
        [span c 0 (c.n - c.split % c.n) (c.base + c.step * ((c.split % c.n : Nat) : Int)) c.step,
         span c (c.n - c.split % c.n) c.n c.base c.step] := by
      rfl
    rw [rows_map c hnpos, hlanes, hL1, hL2]
    unfold lanePoints
    simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil]
    congr 1
    · apply List.map_congr_left
      intro j hj
      simp [Int.natCast_add, Int.mul_add, Int.mul_comm]
      omega
    · apply List.map_congr_left
      intro j hj
      simp [Int.mul_comm]

theorem sound_RotatedPage_SliceState : RotatedPage.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_rows_eq layout c lo hi hle (rows_lanes c) (by
    intro a ha
    simp [layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane])

end TinylambOpt.ResearchProofs.Atlas.Goal_RotatedPage_SliceState
