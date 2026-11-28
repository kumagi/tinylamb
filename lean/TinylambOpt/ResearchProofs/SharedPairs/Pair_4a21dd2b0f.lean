import TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4a21dd2b0f
open TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission

namespace V1
theorem sum_map_le_sum_map_const {l : List Nat} {c : Nat} (h : ∀ x ∈ l, x ≤ c) :
    l.sum ≤ l.length * c := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      have hx : x ≤ c := h x List.mem_cons_self
      have hxs : ∀ y ∈ xs, y ≤ c := fun y hy => h y (List.mem_cons_of_mem x hy)
      simp only [List.sum_cons, List.length_cons, Nat.succ_mul]
      have := ih hxs
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4a21dd2b0f
