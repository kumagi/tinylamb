import TinylambOpt.ResearchProofs.SharedPairs.Pair_69db0f41d6
import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchGoals.Frontiers.Contractions

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_897a13c1c5
open TinylambOpt.ResearchProofs.SharedPairs.Pair_69db0f41d6.V1 (Respects product_respects_eq respects_value)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (dot total)

namespace V1
theorem product_put_eq {fs : List Factor} (h : ∀ f ∈ fs, Respects f)
    (hnot : ∀ f ∈ fs, f.scope.contains v = false) (b : Bind) (x : Nat) :
    product fs (put b v x) = product fs b := by
  apply product_respects_eq h
  intro f hf w hw
  by_cases h' : w == v
  · have hwv : w = v := Nat.eq_of_beq_eq_true h'
    subst w
    rw [hnot f hf] at hw
    simp at hw
  · simp [put, h']

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_897a13c1c5
