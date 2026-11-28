import TinylambOpt.ResearchProofs.SharedPairs.Pair_7e071d8077
import TinylambOpt.ResearchProofs.SharedPairs.Pair_3a3005dcce
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `PrefixEnergy.OffsetQuadratic` — `∀ x y, measure (x++y) = measure x + measure y +
  2*x.sum*PrefixExposure.measure y + size y*x.sum^2`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PrefixEnergy_OffsetQuadratic
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7e071d8077.V1 (sum_map_sq_affine)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3a3005dcce.V1 (prefs_append prefs_cons prefs_length)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures





theorem sound_PrefixEnergy_OffsetQuadratic : PrefixEnergy.OffsetQuadratic.Goal := by
  intro x y
  change ((prefs (x ++ y)).map (fun v => v ^ 2)).sum =
    ((prefs x).map (fun v => v ^ 2)).sum + ((prefs y).map (fun v => v ^ 2)).sum +
      2 * x.sum * (prefs y).sum + (y.length : Int) * x.sum ^ 2
  rw [prefs_append, List.map_append, List.sum_append, List.map_map, Function.comp_def]
  have hsq := sum_map_sq_affine x.sum (prefs y)
  rw [prefs_length] at hsq
  rw [hsq]
  grind

end TinylambOpt.ResearchProofs.Atlas.Goal_PrefixEnergy_OffsetQuadratic
