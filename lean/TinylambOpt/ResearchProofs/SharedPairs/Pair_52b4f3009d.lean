import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_52b4f3009d
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem list_sum_congr {α} (l : List α) (f g : α → Int)
    (h : ∀ x ∈ l, f x = g x) : (l.map f).sum = (l.map g).sum := by
  induction l with
  | nil => rfl
  | cons a l ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [h a (by simp), ih (fun x hx => h x (by simp [hx]))]

theorem put_self (b : Bind) (v x : Nat) : put b v x v = x := by simp [put]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_52b4f3009d
