import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_092936caac
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem nodup3 (a c d : Nat) : [a, c, d].Nodup ↔ a ≠ c ∧ a ≠ d ∧ c ≠ d := by
  simp
  constructor
  · intro h
    exact ⟨h.1.1, h.1.2, h.2⟩
  · intro h
    exact ⟨⟨h.1, h.2.1⟩, h.2.2⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_092936caac
