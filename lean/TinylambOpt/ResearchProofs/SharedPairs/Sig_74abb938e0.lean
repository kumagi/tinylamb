import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_74abb938e0
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem put_same (b : Bind) (v : Nat) : put b v (b v) = b := by
  funext i
  by_cases h : i = v
  · subst i; simp [put]
  · simp [put, show (i == v) = false by simpa using h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_74abb938e0
