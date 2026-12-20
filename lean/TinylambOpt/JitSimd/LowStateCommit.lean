import TinylambOpt.Algebra.RunExpansion

/-!
CodegenBuilder::EmitGroupAgg checks all slots before committing a run. State includes
counts, tags, values and the contents of mutable exact accumulators.
-/

namespace TinylambOpt.JitSimd.LowStateCommit

open Algebra.RunExpansion

/-- A failed candidate rejects the entire write set. -/
def commit {S : Type} (old : List S) (pending : List (Option S)) :=
  if pending.all Option.isSome then pending.filterMap id else old

/-- Successful staging publishes every candidate in slot order. -/
def SuccessGoal : Prop :=
  ∀ (S : Type) (old next : List S), commit old (next.map some) = next

/-- Failure of any slot leaves all slots untouched, including earlier exact sums. -/
def FailureAtomicGoal : Prop :=
  ∀ (S : Type) (old : List S) (pending : List (Option S)),
    none ∈ pending → commit old pending = old

/-- Consume whole runs until the first rejection. -/
def pump {S A : Type} (tryRun : S → A → Nat → Option S) (s : S) :
    List (A × Nat) → S × List (A × Nat)
  | [] => (s, [])
  | (x,w) :: xs => match tryRun s x w with
    | none => (s, (x,w) :: xs)
    | some t => pump tryRun t xs

/-- Resuming at the rejected run processes each input once. S may carry a sticky error. -/
def ResumeGoal : Prop :=
  ∀ (S A : Type) (step : S → A → S) (tryRun : S → A → Nat → Option S),
    (∀ s x n t, tryRun s x n = some t → t = (List.replicate n x).foldl step s) →
    ∀ s xs, let result := pump tryRun s xs
            (expand result.2).foldl step result.1 = (expand xs).foldl step s

/-- For legacy per-row INT64 checks, slot-major checks may report a different first failure than row-major evaluation.
A rejection flag alone is safe only if replay restores the required error order. -/
def ErrorOrderCounterexampleGoal : Prop :=
  ∃ (count sum x : Int) (w : Nat),
    let limit : Int := 2^63 - 1
    let check := fun (k : Nat) =>
      if count + k > limit then some "count"
      else if sum + x * k > limit then some "sum" else none
    0 ≤ count ∧ count ≤ limit ∧ 0 ≤ sum ∧ sum ≤ limit ∧ 0 < x ∧ x ≤ limit ∧
    1 < w ∧ w < 2^32 ∧ check 1 = some "sum" ∧ check w = some "count"

/-- A fully present write set publishes exactly its payloads. -/
theorem success : SuccessGoal := by
  intro S old next
  simp [commit, List.filterMap_map, Function.comp_def]

/-- A missing candidate falsifies the common commit predicate. -/
theorem failureAtomic : FailureAtomicGoal := by
  intro S old pending h
  have bad : ¬pending.all Option.isSome = true :=
    fun good => Bool.false_ne_true (List.all_eq_true.mp good none h)
  simp [commit,bad]

/-- Each successful transition consumes a prefix, rejection consumes nothing. -/
theorem resume : ResumeGoal := by
  intro S A step tryRun h s xs
  induction xs generalizing s with
  | nil => rfl
  | cons p xs ih =>
    obtain ⟨x,w⟩ := p
    cases he : tryRun s x w with
    | none => simp [pump, he]
    | some t =>
      simp only [pump, he]
      rw [ih, h s x w t he]
      simp [expand]

/-- Legacy sequential model only. Current SUM checks INT64 at finalization. -/
theorem errorOrderCounterexample : ErrorOrderCounterexampleGoal := by
  exact ⟨2^63-2, 2^63-1, 1, 2, by decide⟩

end TinylambOpt.JitSimd.LowStateCommit
