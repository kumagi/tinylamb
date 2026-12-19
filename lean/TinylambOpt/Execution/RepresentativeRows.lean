import Std

/-!
PipelineStateBatch uses either one physical entry per logical row or one
representative per run. A rejected run resumes at its head in either layout.
-/

namespace TinylambOpt.Execution.RepresentativeRows

/-- Logical sequence represented by an ordered batch. -/
def expand {A : Type} (xs : List (A × Nat)) :=
  xs.flatMap fun p => List.replicate p.2 p.1

/-- The physical cursor returned by a kernel after a prefix of complete runs. -/
def cursor {A : Type} (packed : Bool) (xs : List (A × Nat)) :=
  if packed then xs.length else (xs.map Prod.snd).sum

/-- A representative advances one physical entry, an expanded run advances its weight. -/
def AdvanceGoal : Prop :=
  ∀ (A : Type) (xs : List (A × Nat)) (x : A) (w : Nat) (packed : Bool),
    cursor packed (xs ++ [(x,w)]) = cursor packed xs + (if packed then 1 else w)

/-- The suffix at a committed boundary is independent of the encoding. -/
def SuffixGoal : Prop :=
  ∀ (A : Type) (pre rest : List (A × Nat)),
    (expand (pre ++ rest)).drop (cursor false pre) =
      expand ((pre ++ rest).drop (cursor true pre))

/-- Selection is indexed by logical offset plus cursor, before physical gathering. -/
def GatherGoal : Prop :=
  ∀ (A : Type) (col : List A) (sel : List Nat) (offset i : Nat),
    ((sel.drop offset).map fun j => col[j]?)[i]?.join =
      sel[offset + i]?.bind fun j => col[j]?

/-- Cursor increments follow physical representation. -/
theorem advance : AdvanceGoal := by
  intro A xs x w packed
  cases packed <;> simp [cursor]

/-- The expanded length is the sum of run weights. -/
theorem suffix : SuffixGoal := by
  intro A pre rest
  have len : cursor false pre = (expand pre).length := by
    induction pre with
    | nil => rfl
    | cons x xs ih => simp [cursor, expand] at ih ⊢
  rw [len]
  simp [cursor, expand]

/-- Dropping the logical prefix and mapping commute with indexed lookup. -/
theorem gather : GatherGoal := by
  intro A col sel offset i
  simp only [List.getElem?_map, List.getElem?_drop]
  cases sel[offset+i]? <;> rfl

end TinylambOpt.Execution.RepresentativeRows
