import TinylambOpt.ResearchGoals.EngineBoundaries.RadixBudget

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c98045c5b5
open TinylambOpt.ResearchGoals.EngineBoundaries.RadixBudget

namespace V1
theorem perm_cons_append {α} (x : α) (l t : List α) : (l ++ x :: t).Perm (x :: (l ++ t)) := by
  induction l with
  | nil => simp
  | cons y ys ih =>
      simp
      exact (ih.cons y).trans (List.Perm.swap x y (ys ++ t))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c98045c5b5
