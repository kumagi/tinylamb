import TinylambOpt.ResearchGoals.Frontiers.RankedJoins
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 0
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Frontiers.Common_RankedJoins
open TinylambOpt.ResearchProofs.StdHelperCommon
open TinylambOpt.ResearchGoals.Frontiers.RankedJoins

theorem sortedInt (xs : List Int) : xs.mergeSort.Pairwise (fun a b : Int => a ≤ b) := by
  have h := List.pairwise_mergeSort (le := fun a b : Int => decide (a ≤ b))
    (by intro a b c hab hbc; by_cases h1 : a ≤ b <;> by_cases h2 : b ≤ c <;> simp_all; omega)
    (by intro a b; by_cases h : a ≤ b <;> simp [h] <;> omega) xs
  exact h.imp (by intro a b hab; simpa using hab)

end TinylambOpt.ResearchProofs.Frontiers.Common_RankedJoins
