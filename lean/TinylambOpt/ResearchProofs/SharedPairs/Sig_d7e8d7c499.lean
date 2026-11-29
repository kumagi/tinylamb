import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_d7e8d7c499
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem int_sum_cast (l : List Nat) : ((l.sum : Nat) : Int) =
    (l.map (fun x : Nat => (x : Int))).sum := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_d7e8d7c499
