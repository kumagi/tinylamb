
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8270d85333

namespace V1
theorem takeWhile_append_all {α} (p : α → Bool) (l₁ l₂ : List α)
    (h : ∀ x ∈ l₁, p x = true) : (l₁ ++ l₂).takeWhile p = l₁ ++ l₂.takeWhile p := by
  induction l₁ with
  | nil => rfl
  | cons x xs ih =>
    simp [List.takeWhile, h x (by simp), ih (fun y hy => h y (by simp [hy]))]

theorem take_length_takeWhile {α} (p : α → Bool) (l : List α) :
    l.take (l.takeWhile p).length = l.takeWhile p := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.takeWhile]
    split <;> rename_i h2
    · show x :: xs.take (xs.takeWhile p).length = x :: xs.takeWhile p
      rw [ih]
    · simp

theorem takeWhile_only {α} (p : α → Bool) (l : List α) (x : α)
    (hx : x ∈ l.takeWhile p) : p x = true := by
  induction l with
  | nil => cases hx
  | cons y ys ih =>
    cases hpy : p y
    · simp only [List.takeWhile, hpy] at hx
      cases hx
    · simp only [List.takeWhile, hpy] at hx
      rcases List.mem_cons.mp hx with h | h
      · subst h
        exact hpy
      · exact ih h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8270d85333
