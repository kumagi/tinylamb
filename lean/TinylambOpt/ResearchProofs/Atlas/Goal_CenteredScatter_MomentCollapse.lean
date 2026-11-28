import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `CenteredScatter.MomentCollapse` — `∀ x, measure x = size x*(x.map
  (·^2)).sum-x.sum^2`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_MomentCollapse
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (flatMap_map measure_cons pairs_cons sum_map_sq_sub zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures






theorem sound_CenteredScatter_MomentCollapse : CenteredScatter.MomentCollapse.Goal := by
  intro x
  induction x with
  | nil => simp [CenteredScatter.measure, pairs, size]
  | cons a xs ih =>
      rw [measure_cons, sum_map_sq_sub, ih]
      simp [size]
      grind

end TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_MomentCollapse
