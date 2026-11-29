import TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_6cf6feaf62
open TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents

namespace V1
theorem flatMap_relocate_eq (directory : List Nat) (old new : Nat → List Nat)
    (relocate : Nat → Nat)
    (h : ∀ id ∈ directory, new (relocate id) = old id) :
    (directory.map relocate).flatMap new = directory.flatMap old := by
  induction directory with
  | nil => simp
  | cons id ids ih =>
      have hid : new (relocate id) = old id := h id (by simp)
      have htail : ∀ j ∈ ids, new (relocate j) = old j := by
        intro j hj
        exact h j (by simp [hj])
      simp [ih htail, hid]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_6cf6feaf62
