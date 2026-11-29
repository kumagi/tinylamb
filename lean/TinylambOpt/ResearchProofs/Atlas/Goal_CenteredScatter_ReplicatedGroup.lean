import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
import TinylambOpt.ResearchProofs.SharedPairs.Sig_3a8523c762
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1f12f7a0e6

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
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1f12f7a0e6.V1 (measure_eq_moment)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_3a8523c762.V1 (flatten_replicate_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (flatMap_map measure_cons pairs_cons sum_map_sq_sub zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures







private theorem flatten_replicate_length (n : Nat) (x : Series) :
    (((List.replicate n x).flatten).length : Int) = (n : Int) * (x.length : Int) := by
  induction n with
  | zero => simp
  | succ n => simp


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
