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

/-- Mixed projection pruning preserves the requested column sequence and the
first error in original evaluation order. Each column reads the same immutable
input. Only pure columns with a totality proof for every input may be marked
removable. Effectful columns must remain even when no reader requests them. -/
def MixedProjectionGoal : Prop :=
  ∀ (C R E A : Type) (cols : List C) (requested removable : C → Bool)
    (eval : R → C → Except E A),
    (∀ c ∈ cols, removable c = true → ∀ r, ∃ v, eval r c = .ok v) →
    ∀ r,
      let kept := cols.filter fun c => requested c || !removable c
      (kept.filter requested).map (eval r) = (cols.filter requested).map (eval r) ∧
      firstError (kept.map (eval r)) = firstError (cols.map (eval r))

/-- The stable filter keeps all requested and potentially failing columns.
An excluded column cannot change the first error because its result is ok. -/
theorem mixedProjection : MixedProjectionGoal := by
  intro C R E A cols requested removable eval
  induction cols with
  | nil => simp
  | cons c cols ih =>
    intro total r
    obtain ⟨values, errors⟩ := ih (fun k hk => total k (List.mem_cons_of_mem _ hk)) r
    dsimp only at values errors ⊢
    constructor
    · cases h : requested c <;> cases g : removable c <;> simp [h, g, values, -List.filter_filter]
    · by_cases keep : (requested c || !removable c) = true
      · cases h : eval r c <;> simp [firstError, keep, h] at errors ⊢ <;> assumption
      · have removableHead : removable c = true := by
          cases h : removable c <;> simp [h] at keep ⊢
        obtain ⟨v, hv⟩ := total c List.mem_cons_self removableHead r
        simp [firstError, keep, hv] at errors ⊢
        exact errors

/-- Pruning solely by demand hides the first failure of an unused column
and instead reports the later failure of a requested column. -/
theorem demandOnlyChangesFirstError :
    let cols : List (Except String Nat × Bool) :=
      [(.error "early", false), (.error "late", true)]
    firstError (cols.map Prod.fst) = some "early" ∧
    firstError ((cols.filter Prod.snd).map Prod.fst) = some "late" :=
  ⟨rfl, rfl⟩

end TinylambOpt.Optimizer.HighIrLiveness
