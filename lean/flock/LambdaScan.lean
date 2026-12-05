import Std

/-!
# Retried Lambda scan groups

A slot belongs to one immutable logical assignment. Its key abstracts the
authenticated query, stage generation, group ID and work digest. A retry
advances the invocation number while preserving the work. Events for all
groups may interleave; W0 serializes each slot transition. Emitted values are
the newly accepted contributions, not the number of Lambda executions.
-/
namespace Flock.LambdaScan

structure Key where
  query : Nat
  stage : Nat
  generation : Nat
  groupId : Nat
  workDigest : Nat
  deriving DecidableEq

inductive Slot where
  | active (attempt : Nat)
  | done (attempt count : Nat)
  | failed
  deriving DecidableEq

inductive Event where
  | retry (key : Key) (expired : Nat)
  | complete (key : Key) (attempt count : Nat)
  | abort
  deriving DecidableEq

/-- A valid full response fills an active slot. An inconsistent replay from
    the winning invocation fails validation without creating a second credit. -/
def step (k : Key) (s : Slot) (e : Event) : Slot × Option Nat :=
  match s, e with
  | _, .abort => (.failed, none)
  | .active a, .retry key old =>
    (if key = k ∧ old = a then .active (a+1) else s, none)
  | .active a, .complete key b n =>
    if key = k ∧ b = a then (.done a n, some n) else (s, none)
  | .done a v, .complete key b n =>
    (if key = k ∧ b = a ∧ n ≠ v then .failed else s, none)
  | _, _ => (s, none)

/-- Count accepted transitions in an arbitrary delivery and retry history. -/
def credits (k : Key) : Slot → List Event → List Nat
  | _, [] => []
  | s, e :: es =>
    let (next, out) := step k s e
    out.toList ++ credits k next es

private theorem terminal (k : Key) (es : List Event) :
    credits k .failed es = [] ∧ ∀ a v, credits k (.done a v) es = [] := by
  induction es with
  | nil => exact ⟨rfl, fun _ _ => rfl⟩
  | cons e es ih =>
    obtain ⟨hf,hd⟩ := ih
    cases e <;> simp [credits,step,hf,hd]
    intro a v
    split <;> simp [hf,hd]

/-- Independent of reply values and timing, a group contributes at most once
    across every attempt, including duplicate timeouts and delayed successes. -/
theorem group_at_most_once (k : Key) (s : Slot) (es : List Event) :
    (credits k s es).length ≤ 1 := by
  induction es generalizing s with
  | nil => simp [credits]
  | cons e es ih =>
    cases s <;> cases e <;> simp [credits,step,terminal,ih]
    all_goals split <;> simp [terminal,ih]

/-- A late old count cannot displace the retry's result, even if unequal. -/
theorem retry_wins (k : Key) (a old fresh : Nat) (later : List Event) :
    credits k (.active a) (.retry k a :: .complete k a old ::
      .complete k (a+1) fresh :: later) = [fresh] := by
  simp [credits,step,terminal]

/-- W0 folds over its unique expected group keys, not over arriving messages.
    Incomplete or failed groups prevent publication. -/
private def finish (slots : Key → Slot) : List Key → Option Nat
  | [] => some 0
  | k :: ks => match slots k with
    | .done _ n => (finish slots ks).map (n + ·)
    | _ => none

/-- If the validating workers returned the true counts of their disjoint
    assigned ranges, the complete fold yields the sum of those counts. -/
theorem finish_exact (keys : List Key) (slots : Key → Slot) (count : Key → Nat)
    (ok : ∀ k ∈ keys, ∃ a, slots k = .done a (count k)) :
    finish slots keys = some ((keys.map count).sum) := by
  induction keys with
  | nil => rfl
  | cons k ks ih =>
    obtain ⟨a,h⟩ := ok k (by simp)
    simp [finish,h,ih (fun j hj => ok j (by simp [hj]))]

theorem missing_blocks_result (keys : List Key) (slots : Key → Slot) (k : Key)
    (mem : k ∈ keys) (missing : ∀ a n, slots k ≠ .done a n) : finish slots keys = none := by
  induction keys with
  | nil => simp at mem
  | cons j js ih =>
    rcases List.mem_cons.mp mem with eq | tail
    · subst j
      cases h : slots k <;> simp_all [finish]
    · cases h : slots j <;> simp [finish,h,ih tail]

/-- Seal the expected directory before launch. Duplicate keys cannot cause a
    completed slot to be added twice, including in a malformed directory. -/
def result (keys : List Key) (slots : Key → Slot) : Option Nat :=
  if keys.Nodup then finish slots keys else none

theorem result_exact (keys : List Key) (slots : Key → Slot) (count : Key → Nat)
    (unique : keys.Nodup) (ok : ∀ k ∈ keys, ∃ a, slots k = .done a (count k)) :
    result keys slots = some ((keys.map count).sum) := by
  simp [result,unique,finish_exact keys slots count ok]

example (k : Key) (slots : Key → Slot) : result [k,k] slots = none := by simp [result]

/-- If completion won the race, a late timeout cannot reopen that group. -/
example (k : Key) (a n : Nat) (later : List Event) :
    credits k (.active a) (.complete k a n :: .retry k a :: later) = [n] := by
  simp [credits,step,terminal]

end Flock.LambdaScan
