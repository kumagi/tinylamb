import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_bcd3fa9229
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem max?_some_of_ne_nil : ∀ {xs : List Nat}, xs ≠ [] → ∃ m, xs.max? = some m := by
  intro xs hne
  cases xs with
  | nil => contradiction
  | cons a as =>
      rw [List.max?_cons]
      exact ⟨as.max?.elim a (max a), rfl⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_bcd3fa9229
