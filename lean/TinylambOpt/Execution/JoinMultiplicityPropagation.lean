import TinylambOpt.Algebra.ThreeValued

/-!
HighRepeat projects a join onto one observable payload. The match predicate
covers all key components and residual tests. Only TRUE contributes a match.
-/

namespace TinylambOpt.Execution.JoinMultiplicityPropagation

/-- NULL components do not match under ordinary equijoin semantics. -/
def keyMatches (a b : List (Option Int)) : Bool :=
  a == b && a.all Option.isSome

/-- Every key component must agree and be non-NULL. -/
def CompositeGoal : Prop :=
  ∀ a b, keyMatches a b = true ↔ ∃ xs : List Int, a = xs.map some ∧ b = xs.map some

/-- Compress the matches of each retained row, including unmatched preserved rows.
Swap inputs for the opposite orientation. No hidden-side expression may be observed. -/
def FanoutGoal : Prop :=
  ∀ (A B : Type) (l : List A) (r : List B) (onKey : A → B → SqlBool)
    (preserve : Bool),
    let hits := fun a => r.filter fun b => (onKey a b).inWhere
    (l.flatMap fun a =>
      if preserve && (hits a).isEmpty then [a] else (hits a).map fun _ => a) =
    (l.flatMap fun a => List.replicate (max (if preserve then 1 else 0)
      (hits a).length) a)

/-- Unmatched hidden-side rows contribute NULL payloads in right and full joins. -/
def HiddenUnmatchedGoal : Prop :=
  ∀ (A B : Type) (l : List A) (r : List B) (p : A → B → SqlBool),
    (r.filterMap fun b => if l.any (fun a => (p a b).inWhere)
      then none else some (none : Option A)) =
    List.replicate (r.countP fun b => !(l.any fun a => (p a b).inWhere)) none

/-- Non-NULL components can be collected without losing their positions. -/
theorem composite : CompositeGoal := by
  intro a b
  simp only [keyMatches, Bool.and_eq_true, beq_iff_eq]
  constructor
  · rintro ⟨rfl,h⟩
    suffices ∃ xs : List Int, a = xs.map some by
      obtain ⟨xs,hx⟩ := this
      exact ⟨xs,hx,hx⟩
    induction a with
    | nil => exact ⟨[],rfl⟩
    | cons v vs ih =>
      cases v with
      | none => simp at h
      | some x =>
        obtain ⟨xs,rfl⟩ := ih (by simpa using h)
        exact ⟨x::xs,rfl⟩
  · rintro ⟨xs,rfl,rfl⟩
    simp

/-- A retained row has one copy per hit or one padded copy if preserved. -/
theorem fanout : FanoutGoal := by
  intro A B l r onKey preserve hits
  apply congrArg (fun f : A → List A => l.flatMap f)
  funext a
  cases hits a <;> cases preserve <;> simp [List.map_const', List.replicate_succ]

/-- Each miss prepends exactly one NULL. -/
theorem hiddenUnmatched : HiddenUnmatchedGoal := by
  intro A B l r p
  induction r with
  | nil => simp
  | cons b bs ih =>
    cases h : l.any (fun a => (p a b).inWhere) <;>
      simp only [List.filterMap_cons, List.countP_cons, h, ih] <;> simp [List.replicate_succ]

end TinylambOpt.Execution.JoinMultiplicityPropagation
