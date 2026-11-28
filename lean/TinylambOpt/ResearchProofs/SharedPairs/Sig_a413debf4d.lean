import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a413debf4d
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem nat_sum_cast (l : List Nat) : ((l.sum : Nat) : Int) = (l.map (fun x : Nat => (x : Int))).sum := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a413debf4d
