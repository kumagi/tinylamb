import TinylambOpt.Optimizer.SlotRebinding

/-!
HighProgram::Propagate collects edge demands before dropping columns.
Reader demands include captures, grouping and ordering operands, and effect dependencies.
-/

namespace TinylambOpt.Optimizer.HighIrLiveness

open SlotRebinding

/-- A shared producer can use the union while each consumer keeps its own layout. -/
def SharedProducerGoal : Prop :=
  ∀ (A : Type) (row : List A) (readers : List (List Nat)) (edge : List Nat),
    edge ∈ readers →
    let live := readers.flatten.eraseDups
    (edge.map fun i => (project live row)[live.idxOf i]?.join) = project edge row

/-- A column can be released after its last reader, including correlated captures. -/
def LastUseGoal : Prop :=
  ∀ (A : Type) (old new : List A) (pending : List (List Nat)) (slot : Nat),
    slot ∉ pending.flatten → (∀ i, i ≠ slot → old[i]? = new[i]?) →
    ∀ edge ∈ pending, project edge old = project edge new

/-- Observable effects of evaluating projections in order. -/
def firstError {E A : Type} (xs : List (Except E A)) :=
  xs.findSome? fun x => match x with
    | .error e => some e
    | .ok _ => none

/-- Even a dead result must retain a potentially failing computation in position. -/
def CheckedProjectionGoal : Prop :=
  ∀ (E A : Type) (xs : List (Except E A × Bool)),
    (∀ e, (.error e, false) ∉ xs) →
    firstError ((xs.filter Prod.snd).map Prod.fst) = firstError (xs.map Prod.fst)

/-- Membership in any reader implies membership in the deduplicated union. -/
theorem sharedProducer : SharedProducerGoal := by
  intro A row readers edge he
  exact List.map_congr_left fun i hi => lookup A _ row i
    (List.mem_eraseDups.mpr (List.mem_flatten.mpr ⟨edge, he, hi⟩))

/-- No pending edge can read the released ordinal. -/
theorem lastUse : LastUseGoal := by
  intro A old new pending slot h eq edge he
  exact List.map_congr_left fun i hi => eq i fun e =>
    h (List.mem_flatten.mpr ⟨edge, he, e ▸ hi⟩)

/-- Filtering pure discarded results preserves the earliest error. -/
theorem checkedProjection : CheckedProjectionGoal := by
  intro E A xs
  induction xs with
  | nil => simp [firstError]
  | cons p xs ih =>
    intro h
    have tail := ih fun e he => h e (List.mem_cons_of_mem _ he)
    rcases p with ⟨(_|_), (_|_)⟩
    · exact (h _ (List.mem_cons_self)).elim
    all_goals simp [firstError] at tail ⊢ <;> assumption

end TinylambOpt.Optimizer.HighIrLiveness
