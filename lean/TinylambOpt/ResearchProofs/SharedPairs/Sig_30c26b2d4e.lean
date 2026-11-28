import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_30c26b2d4e
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem put_keep_other (b : Bind) (v w x : Nat) (hvw : v ≠ w) :
    put (put b v x) w (b w) = put b v x := by
  funext i
  by_cases hi : i = w
  · subst i
    have hwv : (w == v) = false := by cases h' : (w == v) <;> simp_all
    simp [put, hwv]
  · by_cases hv : i = v
    · subst i
      have hvw' : (v == w) = false := by cases h' : (v == w) <;> simp_all
      simp [put, hvw']
    · simp [put, hi, hv]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_30c26b2d4e
