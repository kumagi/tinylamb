import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7a7a5fb6db
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem put_put_same (b : Bind) (v x y : Nat) : put (put b v x) v y = put b v y := by
  funext i
  by_cases h : i == v <;> simp [put, h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7a7a5fb6db
