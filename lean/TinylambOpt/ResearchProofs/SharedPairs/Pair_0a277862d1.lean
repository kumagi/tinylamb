import TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0a277862d1
open TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission

namespace V1
theorem sum_map_filter_add_sum_map_filter_not (f : Ticket → Nat) (p : Ticket → Bool) (ts : List Ticket) :
    ((ts.filter p).map f).sum + ((ts.filter (fun t => !p t)).map f).sum = (ts.map f).sum := by
  induction ts with
  | nil => simp
  | cons t ts ih =>
      by_cases hp : p t = true
      · simp [hp, ih]; omega
      · have hp' : p t = false := by cases h : p t <;> simp_all
        simp [hp', ih]; omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0a277862d1
