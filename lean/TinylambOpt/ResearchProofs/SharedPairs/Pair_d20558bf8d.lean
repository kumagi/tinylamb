import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d20558bf8d
open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace V1
theorem find?_append_some {α} (p : α → Bool) (l₁ l₂ : List α) {y}
    (h : List.find? p l₁ = some y) : List.find? p (l₁ ++ l₂) = some y := by
  induction l₁ with
  | nil => cases h
  | cons x xs ih =>
    rw [List.cons_append, List.find?_cons]
    cases hpx : p x
    · refine ih ?_
      rw [List.find?_cons, hpx] at h
      exact h
    · rw [List.find?_cons, hpx] at h
      exact h

theorem isSome_elim {α} {o : Option α} (h : o.isSome = true) : ∃ v, o = some v := by
  cases o with
  | none => exact absurd h (by simp)
  | some v => exact ⟨v, rfl⟩

theorem takeWhile_subset {α} (p : α → Bool) (l : List α) (x : α)
    (hx : x ∈ l.takeWhile p) : x ∈ l := by
  induction l with
  | nil => cases hx
  | cons y ys ih =>
    cases hpy : p y
    · simp only [List.takeWhile, hpy] at hx
      cases hx
    · simp only [List.takeWhile, hpy] at hx
      rcases List.mem_cons.mp hx with h | h
      · subst h
        simp
      · exact List.mem_cons_of_mem y (ih h)

theorem tw_split {α} (p : α → Bool) (l : List α) (n : Nat)
    (h : ∀ x ∈ List.take n l, p x = true) :
    l.takeWhile p = List.take n l ++ (List.drop n l).takeWhile p := by
  induction n generalizing l with
  | zero => simp
  | succ n ih =>
    cases l with
    | nil => simp
    | cons x xs =>
      have ht : List.take n.succ (x :: xs) = x :: List.take n xs := rfl
      have hd : List.drop n.succ (x :: xs) = List.drop n xs := rfl
      cases hpx : p x
      · rw [List.takeWhile, hpx, ht, hd]
        exfalso
        have h1 := h x (by rw [ht]; simp)
        rw [hpx] at h1
        exact absurd h1 (by decide)
      · rw [List.takeWhile, hpx, ht, hd,
          ih xs (fun y hy => h y (by rw [ht]; simp [hy]))]
        rfl

theorem flatMap_congr {α β} (f g : α → List β) (l : List α)
    (h : ∀ x ∈ l, f x = g x) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
    rw [List.flatMap_cons, List.flatMap_cons, h x (by simp),
      ih (fun y hy => h y (by simp [hy]))]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d20558bf8d
