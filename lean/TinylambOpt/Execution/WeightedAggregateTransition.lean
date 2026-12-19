import Std

/-!
Aggregate runs have equal group IDs and equal evaluated transition operands.
COUNT considers validity, extrema use a stable strict comparison, and exact sums
must consume the original sequence.
-/

namespace TinylambOpt.Execution.WeightedAggregateTransition

/-- COUNT(*) counts all rows. COUNT(expr) skips NULL. -/
def countStep (star : Bool) (n : Nat) (v : Option Int) :=
  if star || v.isSome then n + 1 else n

/-- Weighted counts agree with repeated updates before the machine range check. -/
def CountGoal : Prop :=
  ∀ star n v w, (List.replicate w v).foldl (countStep star) n =
    if star || v.isSome then n + w else n

/-- Stable MIN or MAX retains the first equal value, including signed zero. -/
def extreme {A : Type} (better : A → A → Bool) : Option A → Option A → Option A
  | old, none => old
  | none, some x => some x
  | some old, some x => some (if better x old then x else old)

/-- A positive run has the same extremum as its first row. -/
def ExtremeGoal : Prop :=
  ∀ (A : Type) (better : A → A → Bool) (old x : Option A) (w : Nat), 0 < w →
    (List.replicate w x).foldl (extreme better) old = extreme better old x

/-- Adjacent equal transitions can be folded as a run inside any ordered stream.
The state may include an absorbing first error and all group slots. -/
def RunGoal : Prop :=
  ∀ (S A : Type) (step : S → A → S) (run : S → A → Nat → S),
    (∀ s x n, run s x n = (List.replicate n x).foldl step s) →
    ∀ (s : S) (pre chunk post : List A) (x : A),
    (∀ y ∈ chunk, ∀ t, step t y = step t x) →
    (pre ++ chunk ++ post).foldl step s =
      post.foldl step (run (pre.foldl step s) x chunk.length)

/-- Each valid row increments the count exactly once. -/
theorem count : CountGoal := by
  intro star n v w
  induction w generalizing n with
  | zero => simp
  | succ w ih =>
    rw [List.replicate_succ, List.foldl_cons, ih]
    unfold countStep
    split <;> omega

/-- The transition becomes idempotent after the first input. -/
theorem extrema : ExtremeGoal := by
  intro A better old x w hw
  cases w with
  | zero => omega
  | succ n =>
    rw [List.replicate_succ, List.foldl_cons]
    have fix : extreme better (extreme better old x) x = extreme better old x := by
      cases old <;> cases x <;> simp [extreme]
      split <;> simp_all
    clear hw
    induction n with
    | zero => rfl
    | succ n ih => rw [List.replicate_succ, List.foldl_cons, fix, ih]

/-- Fold the equal segment without changing its prefix or suffix. -/
theorem runSegment : RunGoal := by
  intro S A step run h s pre chunk post x eq
  rw [List.foldl_append, List.foldl_append, h]
  suffices ∀ t, chunk.foldl step t = (List.replicate chunk.length x).foldl step t by
    rw [this]
  induction chunk with
  | nil => intro t; rfl
  | cons y ys ih =>
    intro t
    rw [List.length_cons, List.replicate_succ, List.foldl_cons, List.foldl_cons,
      eq y (by simp)]
    exact ih (fun z hz => eq z (by simp [hz])) _

end TinylambOpt.Execution.WeightedAggregateTransition
