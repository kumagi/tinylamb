import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6f62bad6a9
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors

namespace V1
theorem max?_some_of_ne_nil : ∀ {xs : List Nat}, xs ≠ [] → ∃ m, xs.max? = some m := by
  intro xs
  cases xs with
  | nil => simp
  | cons a as =>
      intro _
      rw [List.max?_cons]
      exact ⟨as.max?.elim a (max a), rfl⟩

theorem lag_take_one (h : List Int) : lag (h.take 1) 0 = lag h 0 := by
  cases h with
  | nil => simp [lag]
  | cons x xs => simp [lag]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6f62bad6a9
