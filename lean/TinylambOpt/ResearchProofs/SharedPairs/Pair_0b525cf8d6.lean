import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0b525cf8d6
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.GiniDistance

namespace V1
theorem distance_symm (a b : Int) : distance a b = distance b a := by
  unfold distance
  have h : a - b = -(b - a) := by omega
  rw [h, Int.natAbs_neg]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0b525cf8d6
