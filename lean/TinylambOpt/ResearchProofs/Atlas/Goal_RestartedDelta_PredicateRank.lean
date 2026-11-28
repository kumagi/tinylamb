import TinylambOpt.ResearchProofs.SharedPairs.Pair_da6487e674
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `RestartedDelta.PredicateRank` — `∀ c lo hi, ((rows layout c).countP (fun r => lo ≤
  r.2 && r.2 < hi)) = ((layout.lanes c).map (fun a => band a lo hi)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RestartedDelta_PredicateRank
open TinylambOpt.ResearchProofs.SharedPairs.Pair_da6487e674.V1 (band_eq_count beforeVal_eq_count countP_eq_sum count_lt_partition decide_eq_of_iff filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_subset_length gt_floor_iff lanePoints lane_band length_filter_not lt_ceil_iff map_congr range_count_ge range_count_lt range_filterMap_all rows_range_map sum_map_zero_nat sum_range_zero_tail)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta

/-! Brute-force sanity check over small pages, splits, signed steps and a grid
    of cut points: no counterexample occurs. -/
#eval do
  let mut bad := 0
  for n in List.range 14 do
    for split in List.range 16 do
      for st in [-3, -1, 0, 2] do
        for bs in [0, 5] do
          for lo in [-6, -1, 0, 3] do
            for hi in [-4, 0, 1, 8] do
              let c : Config := ⟨n, split, 0, 2, st, bs, []⟩
              let lhs := (rows layout c).countP
                (fun (r : Nat × Int) => lo ≤ r.2 && r.2 < hi)
              let rhs := ((layout.lanes c).map (fun a => band a lo hi)).sum
              if lhs != rhs then bad := bad + 1
  pure bad

/-! ## Generic list helpers -/















/-! ## `beforeVal` counts arithmetic-progression elements below a cut -/








private theorem flatMap_countP (ls : List Lane) (p : Nat × Int → Bool) :
    (ls.flatMap lanePoints).countP p =
      (ls.map (fun a => (lanePoints a).countP p)).sum := by
  induction ls with
  | nil => simp [lanePoints]
  | cons a as ih => simp [List.countP_append, ih]

private theorem rows_lanes_eq (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  have hrows : rows layout c =
      (List.range c.n).map (fun i : Nat =>
        (i, if i < c.split then c.base + c.step * (i : Int)
            else c.bias + c.step * ((i - c.split : Nat) : Int))) := by
    unfold rows
    apply range_filterMap_all
    intro i hi
    by_cases hi' : i < c.split <;> simp [layout, hi']
  rw [hrows]
  simp only [layout, List.flatMap_cons, List.flatMap_nil, List.append_nil]
  simp [lanePoints, span, lane]
  by_cases hs : c.split ≤ c.n
  · have hmin : min c.n c.split = c.split := Nat.min_eq_right hs
    have hn : c.n = c.split + (c.n - c.split) := by omega
    rw [hmin, hn, List.range_add]
    have hadd : c.split + (c.n - c.split) - c.split = c.n - c.split := by omega
    rw [hadd]
    simp only [List.map_append, List.map_map, Function.comp_apply]
    congr 1
    · apply List.map_congr_left
      intro i hi
      have hi' : i < c.split := List.mem_range.mp hi
      simp [hi']
    · apply List.map_congr_left
      intro j hj
      have hnot : ¬ c.split + j < c.split := by omega
      simp [hnot, Nat.add_sub_cancel_left]
  · have hnlt : c.n < c.split := by omega
    have hmin : min c.n c.split = c.n := Nat.min_eq_left (Nat.le_of_lt hnlt)
    have hzero : c.n - c.split = 0 := by omega
    rw [hmin, hzero]
    simp only [List.range_zero, List.map_nil, List.append_nil]
    apply List.map_congr_left
    intro i hi
    have hi' : i < c.split := by
      have : i < c.n := List.mem_range.mp hi
      omega
    simp [hi']

theorem sound_RestartedDelta_PredicateRank : RestartedDelta.PredicateRank.Goal := by
  intro c lo hi
  rw [rows_lanes_eq c, flatMap_countP]
  apply congrArg List.sum
  apply List.map_congr_left
  intro a _
  exact (lane_band a lo hi).symm

end TinylambOpt.ResearchProofs.Atlas.Goal_RestartedDelta_PredicateRank
