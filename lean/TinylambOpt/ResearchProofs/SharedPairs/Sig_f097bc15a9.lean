import TinylambOpt.ResearchGoals.EngineBoundaries.PlanEnvelope

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_f097bc15a9
open TinylambOpt.ResearchGoals.EngineBoundaries.PlanEnvelope

namespace V1
theorem cost_add (p : Plan) (lo n g : Nat) (hlo : lo ≤ n) :
    cost p n g = cost p lo g + p.perRow * (n - lo) := by
  unfold cost
  have hmul : p.perRow * lo + p.perRow * (n - lo) = p.perRow * n := by
    rw [← Nat.mul_add, Nat.add_sub_of_le hlo]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_f097bc15a9
