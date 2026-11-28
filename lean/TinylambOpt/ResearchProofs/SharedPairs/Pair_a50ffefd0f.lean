
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a50ffefd0f

namespace V1
theorem not_true_eq_false {b : Bool} (h : ¬(b = true)) : b = false := by
  cases b with
  | false => rfl
  | true => exact absurd rfl h

theorem takeWhile_pos {α : Type} {p : α → Bool} {a : α} {as : List α}
    (h : p a = true) : (a :: as).takeWhile p = a :: as.takeWhile p := by
  simp [List.takeWhile, h]

theorem takeWhile_neg {α : Type} {p : α → Bool} {a : α} {as : List α}
    (h : p a = false) : (a :: as).takeWhile p = [] := by
  simp [List.takeWhile, h]

theorem mem_takeWhile {α : Type} {p : α → Bool} {l : List α} {x}
    (h : x ∈ l.takeWhile p) : x ∈ l := by
  induction l with
  | nil => exact absurd h List.not_mem_nil
  | cons a as ih =>
    by_cases hp : p a = true
    · rw [takeWhile_pos hp] at h
      cases List.mem_cons.mp h with
      | inl he => exact List.mem_cons.mpr (Or.inl he)
      | inr h' => exact List.mem_cons_of_mem a (ih h')
    · rw [takeWhile_neg (not_true_eq_false hp)] at h
      exact absurd h List.not_mem_nil

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a50ffefd0f
