import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6ad959ca8e
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

namespace V1
def geRel (a b : Nat) : Bool := decide (b ≤ a)

theorem ge_trans : ∀ a b c : Nat, geRel a b = true → geRel b c = true → geRel a c = true := by
  intro a b c h₁ h₂
  simp [geRel] at h₁ h₂ ⊢
  omega

theorem ge_total (a b : Nat) : (geRel a b || geRel b a) = true := by
  simp [geRel]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6ad959ca8e
