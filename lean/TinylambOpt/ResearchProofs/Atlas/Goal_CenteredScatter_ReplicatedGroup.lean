import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `CenteredScatter.ReplicatedGroup` — `∀ n x, measure ((List.replicate n x).flatten) =
  (n:Int)^2*measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_ReplicatedGroup
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (flatMap_map measure_cons pairs_cons sum_map_sq_sub zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures






private theorem measure_eq_moment (x : Series) :
    CenteredScatter.measure x = (x.length : Int) * (x.map (fun v => v^2)).sum - x.sum^2 := by
  induction x with
  | nil => simp [CenteredScatter.measure, pairs]
  | cons a xs ih =>
      rw [measure_cons, sum_map_sq_sub, ih]
      simp
      grind

private theorem flatten_replicate_length (n : Nat) (x : Series) :
    (((List.replicate n x).flatten).length : Int) = (n : Int) * (x.length : Int) := by
  induction n with
  | zero => simp
  | succ n => simp

private theorem flatten_replicate_sum (n : Nat) (x : Series) :
    ((List.replicate n x).flatten).sum = (n : Int) * x.sum := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.replicate_succ, List.flatten_cons, List.sum_append, ih]
      grind

private theorem flatten_replicate_sumsq (n : Nat) (x : Series) :
    ((List.replicate n x).flatten.map (fun v => v^2)).sum =
      (n : Int) * (x.map (fun v => v^2)).sum := by
  simpa [List.map_flatten] using flatten_replicate_sum n (x.map (fun v => v^2))

theorem sound_CenteredScatter_ReplicatedGroup : CenteredScatter.ReplicatedGroup.Goal := by
  intro n x
  rw [measure_eq_moment, measure_eq_moment]
  rw [flatten_replicate_length, flatten_replicate_sum, flatten_replicate_sumsq]
  grind

end TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_ReplicatedGroup
