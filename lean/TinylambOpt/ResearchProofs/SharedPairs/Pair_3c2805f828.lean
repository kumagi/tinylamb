import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3c2805f828
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
def rsumN (n : Nat) (f : Nat → Nat) : Nat := ((List.range n).map f).sum

theorem rsumN_succ (n : Nat) (f : Nat → Nat) : rsumN (n+1) f = rsumN n f + f n := by
  simp [rsumN, List.range_succ]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3c2805f828
