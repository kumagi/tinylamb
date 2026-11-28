import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771
import TinylambOpt.ResearchGoals.Frontiers.Contractions

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_57b3ff4719
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771.V1 (erase_erase_filter filter_ne_eq_erase product_filter_mul put_comm_ne)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (dot total)

namespace V1
theorem put_pinned (b : Bind) (v : Nat) : put b v (b v) = b := by
  funext i
  by_cases h : i = v
  · subst i; simp [put]
  · simp [put, h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_57b3ff4719
