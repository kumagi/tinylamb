import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9c49212edb
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

namespace V1
theorem inside_scores {f : Kernel} (hf : soundInterval f) {t p a b} (hc : covers p a b) :
    ∀ v ∈ scores f t p, inside (f.bounds t a b) v := by
  intro v hv
  obtain ⟨r, hr, hm⟩ : ∃ r ∈ p, r.map (f.score t) = some v := by
    simpa [scores] using hv
  obtain ⟨x, y, hr2, hscore⟩ : ∃ x y, some (x, y) ∈ p ∧ f.score t (x, y) = v := by
    cases r with
    | none => cases hm
    | some xy =>
      cases xy with
      | mk x y => exact ⟨x, y, hr, by simpa using hm⟩
  obtain ⟨hax, hby⟩ := hc (some (x, y)) hr2 x y rfl
  rw [← hscore]
  exact hf t a b x y hax hby

theorem length_scores {f : Kernel} {t p} : (scores f t p).length = (p.filterMap id).length := by
  induction p with
  | nil => rfl
  | cons o rest ih =>
    cases o with
    | none => simpa [scores] using ih
    | some xy => simpa [scores] using ih

theorem countP_len_of {l : List Nat} {p : Nat → Bool} (h : ∀ v ∈ l, p v) :
    l.countP p = l.length := by
  rw [List.countP_eq_length]
  exact h

theorem countP_zero_of {l : List Nat} {p : Nat → Bool} (h : ∀ v ∈ l, ¬ p v) :
    l.countP p = 0 := by
  rw [List.countP_eq_zero]
  exact h

theorem sum_le_sum_of {α : Type} (ps : List α) {g h : α → Nat} (hh : ∀ e ∈ ps, g e ≤ h e) :
    (ps.map g).sum ≤ (ps.map h).sum := by
  induction ps with
  | nil => simp
  | cons a t ih =>
    rw [List.map_cons, List.sum_cons, List.map_cons, List.sum_cons]
    exact Nat.add_le_add (hh a (List.mem_cons_self (l := t)))
      (ih (fun e he => hh e (List.mem_cons_of_mem a he)))

theorem sum_filtered_eq_if {α : Type} (ps : List α) (c : α → Prop) [DecidablePred c]
    (n : α → Nat) :
    ((ps.filter c).map n).sum = (ps.map (fun e => if c e then n e else 0)).sum := by
  induction ps with
  | nil => rfl
  | cons a t ih =>
    by_cases h : c a
    · rw [List.filter_cons_of_pos (by simpa using h), List.map_cons, List.sum_cons, ih,
        List.map_cons, List.sum_cons, if_pos h]
    · rw [List.filter_cons_of_neg (by simpa using h), List.map_cons, List.sum_cons, ih, if_neg h]
      rw [Nat.zero_add]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9c49212edb
