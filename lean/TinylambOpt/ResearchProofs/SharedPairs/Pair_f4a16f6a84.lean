import TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates
import TinylambOpt.ResearchGoals.QueryRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f4a16f6a84
open TinylambOpt.ResearchGoals.QueryRewrites

namespace V1
theorem total_filter_zero {α : Type} (xs : List α) (p : α → Bool) (f : α → Int)
    (hz : ∀ a, p a = false → f a = 0) :
    total (xs.filter p) f = total xs f := by
  simp only [total]
  induction xs with
  | nil => simp
  | cons x xs ih =>
      by_cases hp : p x = true
      · simp [hp, ih]
      · have hp' : p x = false := by cases h : p x <;> simp_all
        have hf : f x = 0 := hz x hp'
        simp [hp', hf, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f4a16f6a84
