import flock.ClientCount

/-!
# Recovery of a business update after an ambiguous COMMIT

One durable request row is registered before execution. Its binding includes
the business destination. Transactions competing for this row serialize their
conditional update. We model the database-visible outcome: rollback exposes
neither write and commit exposes both. The client acknowledgement is not part
of that decision. Other requests' contributions to the total are held fixed.
-/
namespace Flock.DurableCount
open ClientCount (Request)

structure Binding where
  request : Request
  target : Nat
  deriving DecidableEq

structure Database where
  accepted : Option Nat
  total : Nat
  deriving DecidableEq

/-- The first matching, committed transaction with a completed COUNT writes
    both records. The optional output counts real business writes, even +0. -/
def settle (registered supplied : Binding) (value : Nat) (committed : Bool)
    (db : Database) : Database × Option Nat :=
  if registered = supplied && committed && db.accepted.isNone then
    (⟨some value, db.total + value⟩, some value)
  else (db, none)

inductive Event where
  | resolve (binding : Binding) (value : Nat) (committed : Bool)
  | restart
  | lookup
  | acknowledge

private def step (r : Binding) (db : Database) : Event → Database × Option Nat
  | .resolve b n c => settle r b n c db
  | _ => (db, none)

/-- Final durable state and the sequence of committed business additions. -/
def run (r : Binding) (db : Database) : List Event → Database × List Nat
  | [] => (db, [])
  | e :: es =>
    let (next, added) := step r db e
    let (last, adds) := run r next es
    (last, added.toList ++ adds)

theorem recorded_is_final (r : Binding) (n total : Nat) (es : List Event) :
    run r ⟨some n,total⟩ es = (⟨some n,total⟩,[]) := by
  induction es with
  | nil => rfl
  | cons e es ih => cases e <;> simp [run,step,settle,ih]

/-- Starting pending, the only reachable outcomes are no writes at all, or
    one receipt and exactly one corresponding update of the business total. -/
theorem receipt_and_effect (r : Binding) (base : Nat) (es : List Event) :
    run r ⟨none,base⟩ es = (⟨none,base⟩,[]) ∨
    ∃ n, run r ⟨none,base⟩ es = (⟨some n,base+n⟩,[n]) := by
  induction es with
  | nil => exact Or.inl rfl
  | cons e es ih =>
    rcases ih with ih | ⟨v,ih⟩ <;> cases e with
    | resolve b n c =>
      by_cases h : r = b <;> cases c <;>
        simp_all [run,step,settle,recorded_is_final]
    | _ => simp [run,step,ih]

/-- A successful retry converges to the same state whether the unacknowledged
    first transaction committed or rolled back, including all later retries. -/
theorem ambiguous_commit (r : Binding) (base n : Nat) (firstCommitted : Bool)
    (later : List Event) :
    run r ⟨none,base⟩ (.resolve r n firstCommitted :: .restart :: .lookup ::
      .resolve r n true :: later) = (⟨some n,base+n⟩,[n]) := by
  cases firstCommitted <;> simp [run,step,settle,recorded_is_final]

end Flock.DurableCount
