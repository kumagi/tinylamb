import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_89108d11b3
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem flatMap_map {α β γ : Type} (f : β → List γ) (g : α → β) (xs : List α) :
    (xs.map g).flatMap f = xs.flatMap (fun x => f (g x)) := by
  induction xs with
  | nil => rfl
  | cons a as ih => simp [ih]

theorem rp_pairs_cons (a : Int) (xs : Series) :
    pairs (a :: xs) = xs.map (fun b => (a, b)) ++ pairs xs := by
  simp only [pairs, List.zipIdx_cons', List.flatMap_cons, List.flatMap_map,
    List.drop_succ_cons, List.drop_zero]
  rfl

theorem rp_pairs_singleton (a : Int) : pairs [a] = [] := by
  simp [pairs]

theorem zipIdx_add {α : Type} (xs : List α) (n m : Nat) :
    xs.zipIdx (n + m) = (xs.zipIdx n).map (fun (v, i) => (v, i + m)) := by
  induction xs generalizing n with
  | nil => simp
  | cons a as ih =>
      simp only [List.zipIdx_cons, List.map_cons]
      congr 1
      simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using ih (n + 1)

theorem pairs_nil : pairs [] = [] := by
  unfold pairs
  rw [List.zipIdx_nil]
  rfl

theorem max_cons_eq_of_ne_nil (a : Int) {xs : Series} (hxs : xs ≠ []) :
    (a :: xs).max?.getD 0 = max a (xs.max?.getD 0) := by
  cases hm : xs.max? with
  | none => exact False.elim (hxs (List.max?_eq_none_iff.mp hm))
  | some M => simp [List.max?_cons, hm]

theorem min_cons_eq_of_ne_nil (a : Int) {xs : Series} (hxs : xs ≠ []) :
    (a :: xs).min?.getD 0 = min a (xs.min?.getD 0) := by
  cases hm : xs.min? with
  | none => exact False.elim (hxs (List.min?_eq_none_iff.mp hm))
  | some M => simp [List.min?_cons, hm]

theorem mem_flatten_replicate {a : Int} {k : Nat} {x : Series}
    (h : a ∈ (List.replicate k x).flatten) : a ∈ x := by
  induction k with
  | zero => simp at h
  | succ k ih =>
      simp only [List.replicate, List.flatten_cons, List.mem_append] at h
      rcases h with h | h
      · exact h
      · exact ih h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_89108d11b3
