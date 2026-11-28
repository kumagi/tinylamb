import TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_85331bf085
open TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics

namespace V1
theorem count_filterMap_some (b : List (Option Nat)) (k : Nat) :
    (b.filterMap id).count k = b.count (some k) := by
  induction b with
  | nil => rfl
  | cons x xs ih =>
      cases x with
      | none => simp [ih]
      | some v =>
          by_cases hv : v = k
          · subst v
            simp [ih]
          · have hbe : (v == k) = false := beq_eq_false_iff_ne.mpr hv
            simp [List.count_cons, ih, hbe, hv]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_85331bf085
