
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_74cadc491a

namespace V1
theorem count_le_hash_count (b : List Nat) (h : Nat → Nat) (x : Nat) :
    b.count x ≤ (b.map h).count (h x) := by
  induction b with
  | nil => simp
  | cons y ys ih =>
      rw [List.count_cons, List.map_cons, List.count_cons]
      by_cases hyx : (y == x) = true
      · have hy : y = x := of_decide_eq_true hyx
        subst y
        simp [ih]
      · by_cases hhy : (h y == h x) = true
        · simp [hyx, hhy]
          omega
        · simp [hyx, hhy]
          exact ih

theorem sum_map_zero {α : Type} (l : List α) (f : α → Nat)
    (h : ∀ x ∈ l, f x = 0) : (l.map f).sum = 0 := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [h x (by simp)]
      simpa using ih (fun y hy => h y (by simp [hy]))

theorem sum_map_le {α : Type} (l : List α) (f g : α → Nat)
    (h : ∀ x ∈ l, f x ≤ g x) : (l.map f).sum ≤ (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      exact Nat.add_le_add (h x (by simp)) (ih (fun y hy => h y (by simp [hy])))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_74cadc491a
