import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4d7b5330db
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns

namespace V1
theorem mem_keys_of_mass_pos (rs : List (Nat × Nat)) (k : Nat)
    (h : 0 < bag.mass rs k) : k ∈ bag.keys rs := by
  induction rs with
  | nil => simp [bag] at h
  | cons r rs ih =>
      obtain ⟨x, n⟩ := r
      simp only [bag, List.map_cons, List.mem_cons]
      by_cases hx : x == k
      · exact Or.inl (eq_of_beq hx).symm
      · right
        apply ih
        simpa [bag, hx] using h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4d7b5330db
