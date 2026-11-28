import TinylambOpt.ResearchGoals.EngineBoundaries.PlanEnvelope

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1561e1719a
open TinylambOpt.ResearchGoals.EngineBoundaries.PlanEnvelope

namespace V1
theorem min_cons_of_le (a b : Nat) (xs : List Nat) (h : a ≤ b) :
    (a :: b :: xs).min? = (a :: xs).min? := by
  cases hx : xs.min? with
  | none =>
      have hnil : xs = [] := List.min?_eq_none_iff.mp hx
      subst xs
      simp [h]
  | some m =>
      rw [List.min?_cons]
      rw [List.min?_cons, hx]
      rw [List.min?_cons, hx]
      simp only [Option.some.injEq, Option.elim_some]
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1561e1719a
