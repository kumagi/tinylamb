
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b2b8e6a953

namespace V1
theorem filter_swap {α : Type} (l : List α) (p q : α → Bool) :
    (l.filter p).filter q = (l.filter q).filter p := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      by_cases hpa : p a = true <;> by_cases hqa : q a = true <;> simp [hpa, hqa, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b2b8e6a953
