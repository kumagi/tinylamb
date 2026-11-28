import TinylambOpt.ResearchGoals.JitKernels.ExcursionGuards

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_57f09e764f
open TinylambOpt.ResearchGoals.JitKernels.ExcursionGuards

namespace V1
theorem some_min (xs : List Int) : ∃ m, (path xs).min? = some m := by
  cases h : (path xs).min? with
  | some m => exact ⟨m, rfl⟩
  | none => exact absurd (List.min?_eq_none_iff.mp h) (by simp [path])

theorem some_max (xs : List Int) : ∃ m, (path xs).max? = some m := by
  cases h : (path xs).max? with
  | some m => exact ⟨m, rfl⟩
  | none => exact absurd (List.max?_eq_none_iff.mp h) (by simp [path])

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_57f09e764f
