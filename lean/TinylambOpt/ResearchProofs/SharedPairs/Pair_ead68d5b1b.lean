import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ead68d5b1b
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.PageMoments

namespace V1
theorem mul_succ_cast (c : Nat) (R : Int) : ((c : Int) + 1) * R = (c : Int) * R + R := by
  grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ead68d5b1b
