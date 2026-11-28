import TinylambOpt.ResearchGoals.Frontiers.Contractions

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_bca80db018
open TinylambOpt.ResearchGoals.Frontiers.Contractions (Mat Vec dot total)

namespace V1
theorem sum_map_nonneg {α : Type} (xs : List α) (f : α → Int)
    (h : ∀ x ∈ xs, 0 ≤ f x) : 0 ≤ (xs.map f).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons]
      have hx := h x (by simp)
      have ht := ih (by intro y hy; exact h y (by simp [hy]))
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_bca80db018
