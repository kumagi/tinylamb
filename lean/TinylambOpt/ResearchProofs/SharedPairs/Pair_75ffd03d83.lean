import TinylambOpt.ResearchGoals.ResourcePolicies.ConnectionFlow

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_75ffd03d83
open TinylambOpt.ResearchGoals.ResourcePolicies.ConnectionFlow

namespace V1
theorem rem_flatten : ∀ (fs : Frames) (n : Nat),
    (remaining n fs).flatten = fs.flatten.drop n := by
  intro fs
  induction fs with
  | nil => intro n; simp [remaining]
  | cons f fs ih =>
    intro n
    simp only [remaining, List.flatten_cons]
    by_cases hn : n < f.length
    · rw [if_pos hn]
      simp only [List.flatten_cons]
      rw [List.drop_append, Nat.sub_eq_zero_of_le (Nat.le_of_lt hn), List.drop_zero]
    · rw [if_neg hn, ih, List.drop_append,
        List.drop_eq_nil_of_le (Nat.le_of_not_lt hn), List.nil_append]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_75ffd03d83
