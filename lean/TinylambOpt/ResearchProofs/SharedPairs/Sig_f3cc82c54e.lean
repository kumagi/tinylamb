import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_f3cc82c54e
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem nat_cast_sum {α} (l : List α) (f : α → Nat) :
    ((l.map f).sum : Int) = (l.map (fun x => (f x : Int))).sum := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih]

theorem list_sum_congr_nat {α} (l : List α) (f g : α → Nat)
    (h : ∀ x ∈ l, f x = g x) : (l.map f).sum = (l.map g).sum := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih (fun x hx => h x (by simp [hx])), h a (by simp)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_f3cc82c54e
