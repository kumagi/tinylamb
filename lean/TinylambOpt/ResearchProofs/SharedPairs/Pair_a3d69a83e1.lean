import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a3d69a83e1
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.Exchanges

namespace V1
theorem packets_le_iff (cap v c : Nat) (hcap : 0 < cap) :
    packets cap v ≤ c ↔ v ≤ cap * c := by
  unfold packets
  rw [Nat.div_le_iff_le_mul_add_pred hcap]
  omega

theorem sum_map_le_nat {α : Type} (l : List α) (f g : α → Nat)
    (h : ∀ x ∈ l, f x ≤ g x) : (l.map f).sum ≤ (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      exact Nat.add_le_add (h x (by simp)) (ih (fun y hy => h y (by simp [hy])))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a3d69a83e1
