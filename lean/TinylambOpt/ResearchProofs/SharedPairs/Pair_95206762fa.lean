import TinylambOpt.ResearchGoals.ResourcePolicies.ConnectionFlow

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_95206762fa
open TinylambOpt.ResearchGoals.ResourcePolicies.ConnectionFlow

namespace V1
theorem sum_le {k : Nat} : ∀ (loads : List Nat),
    (∀ n ∈ loads, n ≤ k) → loads.sum ≤ loads.length * k := by
  intro loads
  induction loads with
  | nil => intro _; simp
  | cons x xs ih =>
    intro h
    simp only [List.sum_cons, List.length_cons]
    rw [Nat.add_mul, Nat.one_mul]
    have hx : x ≤ k := h x (by simp)
    have hrest := ih fun n hn => h n (by simp [hn])
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_95206762fa
