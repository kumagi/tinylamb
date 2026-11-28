import TinylambOpt.ResearchGoals.QueryRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a2c2f0dc6c
open TinylambOpt.ResearchGoals.QueryRewrites

namespace V1
theorem sum_filterMap_eq_of_nsum_eq {xs ys : List (Option Int)} (h : nsum xs = nsum ys) :
    (xs.filterMap id).sum = (ys.filterMap id).sum := by
  unfold nsum at h
  by_cases hx : (xs.filterMap id).isEmpty
  · rw [List.isEmpty_iff] at hx
    by_cases hy : (ys.filterMap id).isEmpty
    · rw [List.isEmpty_iff] at hy
      simp [hx, hy]
    · simp [hx, hy] at h
  · by_cases hy : (ys.filterMap id).isEmpty
    · rw [List.isEmpty_iff] at hy
      simp [hx, hy] at h
    · simp [hx, hy] at h ⊢
      exact h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a2c2f0dc6c
