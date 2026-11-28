import TinylambOpt.ResearchProofs.CloudBI.Common

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_74fa5f602a

namespace V1
theorem beq_comm_bool {α : Type} [BEq α] [LawfulBEq α] (a b : α) : (a == b) = (b == a) := by
  by_cases h : (a == b) = true
  · have hab : a = b := beq_iff_eq.mp h
    subst hab
    rfl
  · have hne : ¬((b == a) = true) := fun hh => h (beq_iff_eq.mpr (Eq.symm (beq_iff_eq.mp hh)))
    rw [Bool.eq_false_of_ne_true h, Bool.eq_false_of_ne_true hne]

theorem band {a b : Bool} (h : (a && b) = true) : a = true ∧ b = true := by
  cases a <;> cases b <;> simp_all

theorem any_filter (l : List α) (p q : α → Bool) :
    (l.filter p).any q = l.any (fun x => p x && q x) := by
  induction l with
  | nil => rfl
  | cons a as ih =>
      by_cases hp : p a = true
      · rw [List.filter_cons_of_pos hp, List.any_cons, List.any_cons, ih]
        by_cases hq : q a = true <;> simp [hp, hq]
      · rw [List.filter_cons_of_neg hp, List.any_cons, ih]
        simp [hp, Bool.false_or]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_74fa5f602a
