import Std

/-!
Logical slots are projected to a compact physical row. An absent slot differs
from a present SQL NULL, modeled by instantiating the cell type with Option.
-/

namespace TinylambOpt.Optimizer.SlotRebinding

/-- Read a row through a list of logical ordinals. -/
def project {A : Type} (slots : List Nat) (row : List A) :=
  slots.map fun i => row[i]?

/-- Resolving an ordinal in a compact layout preserves the original lookup. -/
def LookupGoal : Prop :=
  ∀ (A : Type) (slots : List Nat) (row : List A) (i : Nat), i ∈ slots →
    (project slots row)[slots.idxOf i]?.join = row[i]?

/-- Rebind operands in their original order, including duplicates and hidden sort keys. -/
def ExpressionGoal : Prop :=
  ∀ (A Result : Type) (eval : List (Option A) → Result)
    (slots args : List Nat) (row : List A), (∀ i ∈ args, i ∈ slots) →
    eval (args.map fun i => (project slots row)[slots.idxOf i]?.join) =
      eval (project args row)

/-- Compact each join input independently, shifting right ordinals by the logical width. -/
def JoinGoal : Prop :=
  ∀ (A : Type) (l r : List A) (ls rs : List Nat), (∀ i ∈ ls, i < l.length) →
    project (ls ++ rs.map (l.length + ·)) (l ++ r) = project ls l ++ project rs r

/-- A lookup at the first occurrence recovers the logical ordinal. -/
theorem lookup : LookupGoal := by
  intro A slots row i hi
  simp [project, List.getElem?_eq_getElem (List.idxOf_lt_length_of_mem hi), List.getElem_idxOf]

/-- Projection commutes with evaluation by pointwise operand equality. -/
theorem expression : ExpressionGoal := by
  intro A R eval slots args row h
  apply congrArg eval
  exact List.map_congr_left fun i hi => lookup A slots row i (h i hi)

/-- Appending the right row preserves the left prefix and shifts the suffix. -/
theorem join : JoinGoal := by
  intro A l r ls rs h
  simp only [project, List.map_append, List.map_map]
  congr 1
  · exact List.map_congr_left fun i hi => List.getElem?_append_left (h i hi)
  · apply List.map_congr_left
    intro i _
    simp [List.getElem?_append_right]

end TinylambOpt.Optimizer.SlotRebinding
