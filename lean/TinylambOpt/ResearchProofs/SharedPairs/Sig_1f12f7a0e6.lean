import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1f12f7a0e6
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (flatMap_map measure_cons pairs_cons sum_map_sq_sub zipIdx_add)
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem measure_eq_moment (x : Series) :
    CenteredScatter.measure x = (x.length : Int) * (x.map (fun v => v^2)).sum - x.sum^2 := by
  induction x with
  | nil => simp [CenteredScatter.measure, pairs]
  | cons a xs ih =>
      rw [measure_cons, sum_map_sq_sub, ih]
      simp
      grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1f12f7a0e6
