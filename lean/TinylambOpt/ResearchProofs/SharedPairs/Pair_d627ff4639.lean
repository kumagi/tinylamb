import TinylambOpt.ResearchGoals.Atlas.TextExecution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d627ff4639
open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Lcp

namespace V1
theorem isPrefixOf_true_iff (p a : Word) : p.isPrefixOf a = true ↔ ∃ t, a = p ++ t := by
  constructor
  · intro h
    have hp : List.IsPrefix p a := by simpa using h
    rcases hp with ⟨t, ht⟩
    exact ⟨t, ht.symm⟩
  · rintro ⟨t, rfl⟩
    simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d627ff4639
