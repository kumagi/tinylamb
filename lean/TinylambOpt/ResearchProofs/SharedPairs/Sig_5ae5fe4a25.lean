import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_5ae5fe4a25
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup

namespace V1
theorem mem_keys_of_mass_pos (xs ys : List Nat) (k : Nat)
    (h : 0 < bag.mass (xs, ys) k) : k ∈ bag.keys (xs, ys) := by
  change k ∈ xs
  dsimp [bag] at h
  have hxpos : 0 < xs.count k := Nat.pos_of_mul_pos_right h
  exact List.count_pos_iff.mp hxpos

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_5ae5fe4a25
