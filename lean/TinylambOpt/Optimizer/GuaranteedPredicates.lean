import TinylambOpt.Optimizer.FilterEvalOrder

/-!
HighProgram::EliminateRedundantFilters propagates facts only from preserved inputs.
Keys must distinguish semantic domains. Volatile predicates cannot supply reusable facts.
-/

namespace TinylambOpt.Optimizer.GuaranteedPredicates

open FilterEvalOrder

/-- A sequence of conjuncts evaluated with SQL short circuiting. -/
def conjunction {E : Type} (xs : List (Except E SqlBool)) :=
  xs.foldr evalAndShort (.ok .tTrue)

/-- Deleting a guaranteed true conjunct preserves UNKNOWN and the first error. -/
def RemoveGoal : Prop :=
  ∀ (E : Type) (before after : List (Except E SqlBool)),
    conjunction (before ++ .ok .tTrue :: after) = conjunction (before ++ after)

/-- Duplicating a deterministic conjunct cannot expose or hide a later error. -/
def DuplicateGoal : Prop :=
  ∀ (E : Type) (p : Except E SqlBool) (mid rest : List (Except E SqlBool)),
    conjunction (p :: mid ++ p :: rest) = conjunction (p :: mid ++ rest)

/-- A key comparison must imply semantic identity on all rows of the bound schema. -/
def KeySoundGoal {Expr Row E : Type} (same : Expr → Expr → Bool)
    (eval : Expr → Row → Except E SqlBool) : Prop :=
  ∀ a b, same a b = true → ∀ r, eval a r = eval b r

/-- Facts for one surviving side lift through slot shifts and NULL extension of the other.
Use both orientations for inner joins and only the preserved orientation for outer joins. -/
def PropagationGoal : Prop :=
  ∀ (A B E : Type) (src : List A) (out : List B) (side : B → A)
    (p : A → Except E SqlBool) (shifted : B → Except E SqlBool),
    (∀ r ∈ src, p r = .ok .tTrue) →
    (∀ r ∈ out, side r ∈ src) → (∀ r, shifted r = p (side r)) →
    ∀ r ∈ out, shifted r = .ok .tTrue

/-- A nullable side cannot supply the same general guarantee. -/
def NullExtensionCounterexampleGoal : Prop :=
  ∃ p : Option Nat → SqlBool, (∀ n, p (some n) = .tTrue) ∧ p none ≠ .tTrue

/-- TRUE is the left identity even for error results. -/
theorem remove : RemoveGoal := by
  intro E before after
  simp only [conjunction, List.foldr_append, List.foldr_cons]
  rfl

/-- Short-circuit conjunction is associative but need not commute. -/
private theorem assoc {E : Type} (x y z : Except E SqlBool) :
    evalAndShort x (evalAndShort y z) = evalAndShort (evalAndShort x y) z := by
  rcases x with _|(_|_|_) <;> rcases y with _|(_|_|_) <;>
    rcases z with _|(_|_|_) <;> rfl

/-- Fold a suffix into the final operand without reordering evaluations. -/
private theorem append {E : Type} (l r : List (Except E SqlBool)) :
    conjunction (l ++ r) = evalAndShort (conjunction l) (conjunction r) := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
    change evalAndShort x (conjunction (xs ++ r)) = _
    rw [ih, assoc]
    rfl

/-- The first evaluation fixes the only truth values the duplicate can observe. -/
theorem duplicate : DuplicateGoal := by
  intro E p mid rest
  change evalAndShort p (conjunction (mid ++ p :: rest)) =
    evalAndShort p (conjunction (mid ++ rest))
  rw [append, append mid rest]
  change evalAndShort p (evalAndShort (conjunction mid) (evalAndShort p (conjunction rest))) = _
  rcases p with _|(_|_|_) <;> rcases conjunction mid with _|(_|_|_) <;>
    rcases conjunction rest with _|(_|_|_) <;> rfl

/-- Structural equality of fully bound expressions includes text domains and types. -/
theorem keySound {Expr Row E : Type} [BEq Expr] [LawfulBEq Expr]
    (eval : Expr → Row → Except E SqlBool) : KeySoundGoal (· == ·) eval := by
  intro a b h r
  rw [eq_of_beq h]

/-- Project a preserved input witness for each output row. -/
theorem propagation : PropagationGoal := by
  intro A B E src out side p shifted hp hs eq r hr
  exact (eq r).trans (hp _ (hs r hr))

/-- IS NOT NULL on a nonnullable input fails after NULL extension. -/
theorem nullExtensionCounterexample : NullExtensionCounterexampleGoal := by
  exact ⟨fun x => if x.isSome then .tTrue else .tFalse, fun _ => rfl, by decide⟩

end TinylambOpt.Optimizer.GuaranteedPredicates
