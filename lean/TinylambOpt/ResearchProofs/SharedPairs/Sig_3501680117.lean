import TinylambOpt.ResearchProofs.SharedPairs.Pair_cdab1c73ea
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_3501680117
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cdab1c73ea.V1 (le_peak max?_some_of_ne_nil)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.IntervalCover
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem exists_cover_of_mass_pos (rs : List (Nat × Nat)) (k : Nat) :
    0 < bag.mass rs k ↔ ∃ r ∈ rs, r.1 ≤ k ∧ k < r.1 + r.2 := by
  induction rs with
  | nil => simp [bag]
  | cons r rs ih =>
      obtain ⟨s, n⟩ := r
      simp [bag]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_3501680117
