
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8def89c580

namespace V1
theorem sum_map_const_of_forall (f : Nat → Nat) (c : Nat) (l : List Nat)
    (h : ∀ r ∈ l, f r = c) : (l.map f).sum = c * l.length := by
  induction l with
  | nil => simp
  | cons x xs ih =>
    simp only [List.map_cons, List.sum_cons, List.length_cons]
    have hx : f x = c := h x (by simp)
    have hxs : (xs.map f).sum = c * xs.length := ih (fun r hr => h r (by simp [hr]))
    rw [hx, hxs, Nat.mul_add, Nat.mul_one]; omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8def89c580
