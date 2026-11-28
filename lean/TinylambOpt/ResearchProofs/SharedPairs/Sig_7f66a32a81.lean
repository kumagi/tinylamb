import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_7f66a32a81
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem max0_nonneg (xs : List Int) : 0 ≤ max0 xs := by
  unfold max0
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_7f66a32a81
