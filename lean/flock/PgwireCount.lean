import flock.GatherCount

/-!
# One pgwire response on one live connection

Once Gather produces its scalar, a single owner may enqueue one immutable
DataRow followed by CommandComplete. A write event records the number of
bytes accepted by the transport (zero also models would-block). Loss of the
connection is terminal. The stream sent by W0 is a prefix of the one encoded
response even with duplicate notifications, short writes, and disconnects.
This models ordered bytes accepted for sending, not application receipt.
-/
namespace Flock.PgwireCount

abbrev Bytes := List UInt8

inductive Phase where
  | waiting
  | writing (remaining : Bytes)
  | closed
  deriving DecidableEq

inductive Event where
  | enqueue (execution : Nat)
  | write (accepted : Nat)
  | disconnect
  deriving DecidableEq

/-- A sender is scoped to one connection and execution. Its fixed optional
    response is available only after Gather succeeds. Headers and Sync are
    outside the DataRow/CommandComplete segment modeled here. -/
def step (execution : Nat) (response : Option Bytes) : Phase → Event → Phase × Bytes
  | _, .disconnect => (.closed, [])
  | .waiting, .enqueue id =>
    if id = execution then
      match response with
      | some bytes => (.writing bytes, [])
      | none => (.waiting, [])
    else (.waiting, [])
  | .writing rest, .write n => (.writing (rest.drop n), rest.take n)
  | phase, _ => (phase, [])

/-- Concatenate only newly accepted bytes. A retry continues from the suffix. -/
def sent (id : Nat) (response : Option Bytes) : Phase → List Event → Bytes
  | _, [] => []
  | phase, event :: events =>
    let (next, chunk) := step id response phase event
    chunk ++ sent id response next events

private def available (response : Option Bytes) : Phase → Bytes
  | .waiting => response.getD []
  | .writing rest => rest
  | .closed => []

private theorem conserves (id : Nat) (response : Option Bytes) (s : Phase) (e : Event) :
    ∃ dropped, (step id response s e).2 ++ available response (step id response s e).1 ++ dropped =
      available response s := by
  cases s <;> cases e <;> simp [step,available,List.take_append_drop] <;>
    (try split) <;> cases response <;> simp_all

/-- There is only one prefix of one response on this connection. No event
    can rewind the byte offset to the start of a partially sent frame. -/
theorem sends_prefix (id : Nat) (response : Option Bytes) (s : Phase) (events : List Event) :
    ∃ rest, sent id response s events ++ rest = available response s := by
  induction events generalizing s with
  | nil => exact ⟨_,rfl⟩
  | cons e es ih =>
    obtain ⟨tail,ht⟩ := ih (step id response s e).1
    obtain ⟨dropped,hd⟩ := conserves id response s e
    exact ⟨tail ++ dropped, by simpa [sent,List.append_assoc,← ht] using hd⟩

/-- Frame boundaries are supplied by the pgwire encoder. From waiting, even
    arbitrary repeated enqueue/write events emit at most the bytes of this
    single DataRow and its one command terminator in their original order. -/
theorem one_response (id : Nat) (row complete : Bytes) (es : List Event) :
    ∃ rest, sent id (some (row ++ complete)) .waiting es ++ rest = row ++ complete :=
  sends_prefix ..

theorem closed_silent (id : Nat) (response : Option Bytes) (es : List Event) :
    sent id response .closed es = [] := by
  obtain ⟨_,h⟩ := sends_prefix id response .closed es
  exact (List.append_eq_nil_iff.mp h).1

/-- If W0 dies after accepting exactly the DataRow, no later events append
    CommandComplete or another DataRow to that execution. -/
theorem row_then_crash (id : Nat) (row complete : Bytes) (es : List Event) :
    sent id (some (row ++ complete)) .waiting
      (.enqueue id :: .write row.length :: .disconnect :: es) = row := by
  simp [sent,step,closed_silent]

/-- Glue the sender to the scalar output of Gather. Only a singleton result
    becomes a response. The existing Gather theorem excludes longer outputs. -/
def responseFor (encodeRow : Nat → Bytes) (complete : Bytes) : List Nat → Option Bytes
  | [n] => some (encodeRow n ++ complete)
  | _ => none

theorem from_gather (id : Nat) (c : Bool → Nat) (lim : Nat) (events : List GatherCount.Event)
    (encodeRow : Nat → Bytes) (complete : Bytes) (wireEvents : List Event) :
    let rows := GatherCount.outputs c lim (.collecting .empty .empty) events
    let wire := sent id (responseFor encodeRow complete rows) .waiting wireEvents
    (rows = [] ∧ wire = []) ∨
      ∃ n tail, rows = [n] ∧ wire ++ tail = encodeRow n ++ complete := by
  have bound := GatherCount.at_most_one c lim (.collecting .empty .empty) events
  cases h : GatherCount.outputs c lim (.collecting .empty .empty) events with
  | nil =>
    have ⟨_,hw⟩ := sends_prefix id none .waiting wireEvents
    exact Or.inl ⟨rfl,(List.append_eq_nil_iff.mp hw).1⟩
  | cons n ns =>
    cases ns with
    | nil =>
      obtain ⟨tail,ht⟩ := one_response id (encodeRow n) complete wireEvents
      exact Or.inr ⟨n,tail,rfl,ht⟩
    | cons => simp [h] at bound

/-- Text-format DataRow with one column "12", then CommandComplete "SELECT 1". -/
private def row12 : Bytes := [0x44,0,0,0,12,0,1,0,0,0,2,0x31,0x32]
private def selectOne : Bytes := [0x43,0,0,0,13,83,69,76,69,67,84,32,49,0]

example : sent 7 (some (row12 ++ selectOne)) .waiting
    [.enqueue 7,.write 5,.write 0,.enqueue 7,.write 8,.disconnect,.enqueue 7,.write 99] =
    row12 := by decide

example : sent 7 (some (row12 ++ selectOne)) .waiting
    [.enqueue 6,.enqueue 7,.write 5,.enqueue 7,.write 99,.enqueue 7,.write 99] =
    row12 ++ selectOne := by decide

end Flock.PgwireCount
