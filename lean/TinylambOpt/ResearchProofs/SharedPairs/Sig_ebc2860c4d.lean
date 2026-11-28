import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ebc2860c4d
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns

namespace V1
abbrev B := bag

theorem count_expand_eq_mass (rs : List (Nat × Nat)) (k : Nat) :
    (B.expand rs).count k = B.mass rs k := by
  unfold B bag
  simp only
  induction rs with
  | nil => simp
  | cons r rs ih =>
    obtain ⟨x, n⟩ := r
    simp only [List.flatMap_cons, List.count_append, List.count_replicate]
    rw [ih]
    simp only [List.filter_cons]
    by_cases hx : x == k <;> simp [hx]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ebc2860c4d
