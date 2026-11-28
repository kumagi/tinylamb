import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8dd0ec73a0
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole

namespace V1
theorem takeWhile_append_true {p : Nat → Bool} (a b : List Nat)
    (h : ∀ x ∈ a, p x = true) : (a ++ b).takeWhile p = a ++ b.takeWhile p := by
  induction a with
  | nil => simp
  | cons x xs ih =>
    simp only [List.cons_append]
    have hx : p x = true := h x (by simp)
    simp [hx, ih (fun y hy => h y (by simp [hy]))]

theorem takeWhile_all_true {p : Nat → Bool} (a : List Nat)
    (h : ∀ x ∈ a, p x = true) : a.takeWhile p = a := by
  induction a with
  | nil => simp
  | cons x xs ih =>
    have hx : p x = true := h x (by simp)
    simp [hx, ih (fun y hy => h y (by simp [hy]))]

theorem mem_of_mem_takeWhile {p : Nat → Bool} {l : List Nat} {x : Nat}
    (h : x ∈ l.takeWhile p) : p x = true := by
  induction l generalizing x with
  | nil => simp at h
  | cons a as ih =>
      simp only [List.takeWhile_cons] at h
      by_cases hp : p a = true
      · simp [hp] at h
        rcases h with rfl | h
        · exact hp
        · exact ih h
      · simp [hp] at h

theorem takeWhile_append_false {p : Nat → Bool} (a b : List Nat)
    (h : ∃ x ∈ a, p x = false) : (a ++ b).takeWhile p = a.takeWhile p := by
  induction a with
  | nil => rcases h with ⟨x, hx, _⟩; simp at hx
  | cons x xs ih =>
    simp only [List.cons_append]
    by_cases hx : p x = true
    · simp [hx]
      apply ih
      rcases h with ⟨y, hy, hfy⟩
      simp at hy
      rcases hy with rfl | hy
      · simp [hx] at hfy
      · exact ⟨y, hy, hfy⟩
    · have hx' : p x = false := by cases hp : p x <;> simp_all
      simp [hx']

theorem takeWhile_eq_take_length {p : Nat → Bool} (l : List Nat) :
    l.takeWhile p = l.take (l.takeWhile p).length := by
  induction l with
  | nil => simp
  | cons a as ih =>
      by_cases hp : p a = true
      · simpa [List.takeWhile_cons, hp] using congrArg (fun t => a :: t) ih
      · simp [hp]

theorem getD_max_le {l : List Nat} {b : Nat} (h : ∀ x ∈ l, x ≤ b) : l.max?.getD 0 ≤ b := by
  cases hm : l.max? with
  | none => simp [Option.getD]
  | some m =>
      simp only [Option.getD]
      exact h m (List.max?_mem hm)

theorem le_getD_max {l : List Nat} {x : Nat} (hx : x ∈ l) :
    x ≤ l.max?.getD 0 := by
  cases hm : l.max? with
  | none => simp [List.max?_eq_none_iff.mp hm] at hx
  | some m =>
    simp only [Option.getD]
    exact (List.max?_le_iff hm).mp (Nat.le_refl _) x hx

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8dd0ec73a0
