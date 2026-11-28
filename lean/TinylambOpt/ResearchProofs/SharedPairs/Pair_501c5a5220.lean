import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_501c5a5220
open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

namespace V1
theorem foldl_min_eq_of_le {x : Nat} : ∀ (l : List Nat) (a : Nat),
    l.foldl min a ≤ x → l.foldl min (min a x) = l.foldl min a := by
  intro l
  induction l with
  | nil =>
    intro a h
    simp at h
    simp [Nat.min_eq_left h]
  | cons y ys ih =>
    intro a h
    simp only [List.foldl_cons] at h ⊢
    have hmin : min (min a x) y = min (min a y) x := by omega
    rw [hmin]
    exact ih (min a y) h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_501c5a5220
