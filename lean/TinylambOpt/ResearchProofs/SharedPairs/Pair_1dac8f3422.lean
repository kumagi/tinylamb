import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1dac8f3422
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

namespace V1
def desc (a b : Nat) : Bool := a ≥ b

theorem desc_trans : ∀ a b c : Nat, desc a b → desc b c → desc a c := by
  intro a b c hab hbc
  simp [desc] at hab hbc ⊢
  omega

theorem desc_total : ∀ a b : Nat, desc a b || desc b a := by
  intro a b
  simp [desc]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1dac8f3422
