import Std

/-!
# Client adoption of a scalar COUNT across SQL executions

One state machine belongs to one logical request. Opening a connection checks
its immutable snapshot and bound query identity. Driver events are attributed
to fresh local execution IDs and represent complete, validated pgwire frames.
Adoption and recording the result for the request are one atomic transition.
-/
namespace Flock.ClientCount

structure Request where
  key : Nat
  snapshot : Nat
  boundQuery : Nat
  deriving DecidableEq

inductive State where
  | idle (last : Nat)
  | reading (attempt : Nat) (pending : Option Nat)
  | adopted (value : Nat)
  deriving DecidableEq

inductive Event where
  | openAttempt (binding : Request) (attempt : Nat)
  | row (attempt value : Nat)
  | complete (attempt : Nat)
  | lost (attempt : Nat)
  deriving DecidableEq

/-- complete denotes successful completion of precisely SELECT 1. A second
    row or completion without a row invalidates this scalar attempt. -/
def step (r : Request) (s : State) (e : Event) : State × Option Nat :=
  match s, e with
  | .idle last, .openAttempt actual a =>
    if actual = r ∧ last < a then (.reading a none, none) else (s, none)
  | .reading a p, .row b n =>
    if a ≠ b then (s, none)
    else if p.isSome then (.idle a, none) else (.reading a (some n), none)
  | .reading a p, .complete b =>
    if a ≠ b then (s, none)
    else match p with
      | none => (.idle a, none)
      | some n => (.adopted n, some n)
  | .reading a _, .lost b => (if a = b then .idle a else s, none)
  | _, _ => (s, none)

/-- Count externally committed adoptions, excluding tentative rows. -/
def effects (r : Request) : State → List Event → List Nat
  | _, [] => []
  | s, e :: es =>
    let (next,out) := step r s e
    out.toList ++ effects r next es

theorem adopted_is_final (r : Request) (v : Nat) (es : List Event) :
    effects r (.adopted v) es = [] := by
  induction es with
  | nil => rfl
  | cons e es ih => simpa [effects,step] using ih

/-- Every adoption uses the single pending row of the same completed attempt. -/
theorem adopts_iff (r : Request) (s : State) (e : Event) (n : Nat) :
    (step r s e).2 = some n ↔ ∃ a, s = .reading a (some n) ∧ e = .complete a := by
  cases s <;> cases e <;> simp [step] <;> grind

/-- Any sequence of disconnects, late callbacks, retries and duplicate
    completions commits at most one result for this request. -/
theorem at_most_one (r : Request) (s : State) (es : List Event) :
    (effects r s es).length ≤ 1 := by
  induction es generalizing s with
  | nil => simp [effects]
  | cons e es ih =>
    cases h : (step r s e).2 with
    | none => simp [effects,h,ih]
    | some n =>
      obtain ⟨a,rfl,rfl⟩ := (adopts_iff r s e n).mp h
      simp [effects,step,adopted_is_final]

/-- Losing the first connection drops its pending value. A late success from
    that connection cannot commit the second attempt's row, even after it
    arrives. Exactly the value of the successful retry is adopted. -/
theorem retry_adopts_second (r : Request) (first second x y : Nat)
    (hf : 0 < first) (hs : first < second) (later : List Event) :
    effects r (.idle 0)
      (.openAttempt r first :: .row first x :: .lost first ::
       .openAttempt r second :: .row second y :: .complete first ::
       .complete second :: later) = [y] := by
  simp [effects,step,hf,hs,Ne.symm (Nat.ne_of_lt hs),adopted_is_final]

/-- If the retry also disconnects before its completion there is no adoption. -/
example (r : Request) :
    effects r (.idle 0) [.openAttempt r 1,.row 1 12,.lost 1,
      .openAttempt r 2,.row 2 12,.lost 2,.complete 2] = [] := by simp [effects,step]

end Flock.ClientCount
