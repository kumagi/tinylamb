import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2199393a15
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem pairs_singleton (a : Int) : pairs [a] = [] := by
  simp [pairs]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2199393a15
