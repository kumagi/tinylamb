import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_23f6ef971c
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem prefs_length (x : Series) : (prefs x).length = x.length := by
  simp [prefs]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_23f6ef971c
