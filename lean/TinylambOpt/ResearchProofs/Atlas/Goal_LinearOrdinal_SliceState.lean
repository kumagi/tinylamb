import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `LinearOrdinal.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_LinearOrdinal_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (partialSum_eq_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V2 (choose2_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (filterMap_congr' filterMap_some_eq_map map_pair_filter partialSum_succ range_count_between range_filterMap_all range_sum_between tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.LinearOrdinal

/-! ## Generic list helpers -/





private theorem map_pair_snd {α β : Type} (xs : List α) (f : α → Nat) (g : α → β) :
    (xs.map (fun x => (f x, g x))).map Prod.snd = xs.map g := by
  induction xs with
  | nil => rfl
  | cons x xs ih => simp [ih]



/-! ## Lane arithmetic -/





private theorem partialSum_eq_sum_mul (a : Lane) (k : Nat) :
    partialSum a k = ((List.range k).map (fun i : Nat => a.base + a.step * (i : Int))).sum := by
  rw [partialSum_eq_sum]
  apply congrArg List.sum
  apply List.map_congr_left
  intro i hi
  simp [Int.mul_comm]

/-! ## LinearOrdinal -/

private theorem rows_map (c : Config) :
    rows layout c = (List.range c.n).map (fun i : Nat => (i, c.base + c.step * (i : Int))) := by
  unfold rows
  apply range_filterMap_all
  intro i hi
  simp [layout]

theorem sound_LinearOrdinal_SliceState : LinearOrdinal.SliceState.Goal := by
  intro c lo hi hle
  dsimp
  rw [rows_map c]
  have hf : ((List.range c.n).map (fun i : Nat => (i, c.base + c.step * (i : Int)))).filter
        (fun r => lo ≤ r.1 && r.1 < hi) =
      ((List.range c.n).filter (fun i : Nat => lo ≤ i && i < hi)).map
        (fun i : Nat => (i, c.base + c.step * (i : Int))) := by
    simpa using (map_pair_filter (List.range c.n) (fun i : Nat => i)
      (fun i : Nat => c.base + c.step * (i : Int)) (fun x : Nat => lo ≤ x && x < hi))
  rw [hf]
  apply Prod.ext
  · simp only [List.length_map]
    rw [range_count_between c.n lo hi hle]
    simp [layout, lane, beforePos]
  · rw [map_pair_snd]
    rw [range_sum_between c.n lo hi (fun i : Nat => c.base + c.step * (i : Int)) hle]
    simp [layout, lane, beforePos]
    rw [partialSum_eq_sum_mul, partialSum_eq_sum_mul]

end TinylambOpt.ResearchProofs.Atlas.Goal_LinearOrdinal_SliceState
