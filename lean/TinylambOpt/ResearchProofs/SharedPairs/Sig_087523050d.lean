import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_087523050d
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns

namespace V1
theorem mass_eq_count (rs : List (Nat × Nat)) (k : Nat) :
    bag.mass rs k = (bag.expand rs).count k := by
  induction rs with
  | nil => simp [bag]
  | cons r t ih =>
      rcases r with ⟨x,n⟩
      rw [show bag.mass ((x,n)::t) k = (if x = k then n else 0) + bag.mass t k by
            by_cases h : x = k
            · subst k; simp [bag]
            · simp [bag, h]]
      rw [show (bag.expand ((x,n)::t)).count k =
            (if x = k then n else 0) + (bag.expand t).count k by
            simp [bag, List.count_replicate]]
      rw [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_087523050d
