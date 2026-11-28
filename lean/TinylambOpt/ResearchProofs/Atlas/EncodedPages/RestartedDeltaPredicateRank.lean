import TinylambOpt.ResearchProofs.SharedPairs.Pair_be836debff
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

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.RestartedDeltaPredicateRank
open TinylambOpt.ResearchProofs.SharedPairs.Pair_be836debff.V1 (filterMap_range_split)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_da6487e674.V1 (band_eq_count beforeVal_eq_count countP_eq_sum count_lt_partition decide_eq_of_iff filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_subset_length gt_floor_iff lanePoints lane_band length_filter_not lt_ceil_iff map_congr range_count_ge range_count_lt range_filterMap_all rows_range_map sum_map_zero_nat sum_range_zero_tail)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta

/-! ## Generic list helpers -/















/-! ## `beforeVal` counts arithmetic-progression elements below a cut -/










private theorem rows_lanes (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  simp only [layout, List.flatMap_cons, List.flatMap_nil, List.append_nil]
  unfold rows lanePoints span lane
  dsimp only
  have hn1 : (min c.n c.split - 0 + 1 - 1) / 1 = min c.n c.split := by omega
  have hn2 : (min c.n c.n - c.split + 1 - 1) / 1 = c.n - c.split := by omega
  rw [hn1, hn2]
  have hnk : min c.n c.split + (c.n - min c.n c.split) = c.n := by omega
  have key := filterMap_range_split
    (fun i => Option.map (fun x => (i, x))
      (if i < c.split then some (c.base + c.step * (i : Int))
        else some (c.bias + c.step * ((i - c.split : Nat) : Int))))
    (min c.n c.split) (c.n - min c.n c.split)
  rw [hnk] at key
  rw [key]
  congr 1
  · rw [range_filterMap_all _ _ (fun i : Nat => (i, c.base + c.step * (i : Int))) (by
      intro i hi
      have : i < c.split := by omega
      simp [this])]
    apply List.map_congr_left
    intro i _
    simp
  · by_cases hk : c.n - min c.n c.split = 0
    · rw [hk]
      have : c.n - c.split = 0 := by omega
      rw [this]; rfl
    · have hms : min c.n c.split = c.split := by omega
      rw [hms]
      rw [range_filterMap_all _ _ (fun j : Nat => (c.split + j, c.bias + c.step * (j : Int))) (by
        intro j hj
        have h1 : ¬ (c.split + j < c.split) := by omega
        have h2 : c.split + j - c.split = j := by omega
        simp [h1, h2])]
      apply List.map_congr_left
      intro i _
      simp

private theorem countP_flatMap_sum {α β : Type} (l : List α) (f : α → List β) (p : β → Bool) :
    (l.flatMap f).countP p = (l.map (fun a => (f a).countP p)).sum := by
  induction l with
  | nil => simp
  | cons a as ih => simp [List.countP_append, ih]

theorem sound_RestartedDelta_PredicateRank : RestartedDelta.PredicateRank.Goal := by
  intro c lo hi
  rw [rows_lanes c, countP_flatMap_sum]
  apply congrArg List.sum
  apply List.map_congr_left
  intro a _
  exact (lane_band a lo hi).symm

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.RestartedDeltaPredicateRank

-- C++ references to this model or its proof.
-- executor/detail/execution_strategies.hpp
