import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a145f1ce17
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem max_zero_twice (d : Int) : 2 * max 0 d = (d.natAbs : Int) + d := by
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a145f1ce17
