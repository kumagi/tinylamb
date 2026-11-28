import TinylambOpt.ResearchGoals.BlockCountModel

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7e2a8fda6a
open TinylambOpt.ResearchGoals.BlockCountModel
open List

namespace V1
theorem all_eq_true_iff {α : Type} :
    ∀ (xs : List α) (p : α → Bool), (xs.all p = true) ↔ ∀ x ∈ xs, p x = true := by
  intro xs
  induction xs with
  | nil => intro p; simp [List.all_nil]
  | cons a as ih =>
      intro p
      rw [List.all_cons, Bool.and_eq_true, ih p]
      simp only [List.mem_cons]
      constructor
      · rintro ⟨h1, h2⟩ x hx
        rcases hx with rfl | hx'
        · exact h1
        · exact h2 x hx'
      · intro h
        exact ⟨h a (Or.inl rfl), fun x hx => h x (Or.inr hx)⟩

theorem all_eq_false_iff {α : Type} :
    ∀ (xs : List α) (p : α → Bool), (xs.all p = false) ↔ ∃ x ∈ xs, p x = false := by
  intro xs
  induction xs with
  | nil => intro p; simp [List.all_nil]
  | cons a as ih =>
      intro p
      rw [List.all_cons, Bool.and_eq_false_iff, ih p]
      simp only [List.mem_cons]
      constructor
      · rintro (h | h)
        · exact ⟨a, Or.inl rfl, h⟩
        · rcases h with ⟨x, hx, hpx⟩
          exact ⟨x, Or.inr hx, hpx⟩
      · rintro ⟨x, hx, hpx⟩
        rcases hx with rfl | hx'
        · exact Or.inl hpx
        · exact Or.inr ⟨x, hx', hpx⟩

theorem any_eq_true_iff {α : Type} :
    ∀ (xs : List α) (p : α → Bool), (xs.any p = true) ↔ ∃ x ∈ xs, p x = true := by
  intro xs
  induction xs with
  | nil => intro p; simp [List.any_nil]
  | cons a as ih =>
      intro p
      rw [List.any_cons, Bool.or_eq_true, ih p]
      simp only [List.mem_cons]
      constructor
      · rintro (h | h)
        · exact ⟨a, Or.inl rfl, h⟩
        · rcases h with ⟨x, hx, hpx⟩
          exact ⟨x, Or.inr hx, hpx⟩
      · rintro ⟨x, hx, hpx⟩
        rcases hx with rfl | hx'
        · exact Or.inl hpx
        · exact Or.inr ⟨x, hx', hpx⟩

theorem map_congr' {α β : Type} (f g : α → β) :
    ∀ (l : List α), (∀ x ∈ l, f x = g x) → l.map f = l.map g := by
  intro l
  induction l with
  | nil => intro _; rfl
  | cons a l ih =>
      intro h
      rw [List.map_cons, h a List.mem_cons_self,
        ih (fun x hx => h x (List.mem_cons_of_mem _ hx)), List.map_cons]

theorem foldl_add_eq_add_sum (l : List Nat) :
    ∀ acc : Nat, l.foldl (fun a x => a + x) acc = acc + l.sum := by
  induction l with
  | nil => intro acc; rfl
  | cons a l ih =>
      intro acc
      rw [List.foldl_cons, ih (acc + a), List.sum_cons, Nat.add_assoc]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7e2a8fda6a
