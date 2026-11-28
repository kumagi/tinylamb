import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_d3d7720bd5
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.Exchanges

namespace V1
theorem volume_append (a b : List Bucket) (d : Nat) :
    volume (a ++ b) d = volume a d + volume b d := by
  simp [volume, List.filter_append, List.map_append, List.sum_append]

theorem sum_le_sum_of_mem {α : Type} (l : List α) (f g : α → Nat)
    (h : ∀ x ∈ l, f x ≤ g x) : (l.map f).sum ≤ (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons]
      exact Nat.add_le_add (h x (by simp))
        (ih (by intro y hy; exact h y (by simp [hy])))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_d3d7720bd5
