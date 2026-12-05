import flock.BuildPrepare

/-!
# Lifetime of one prepared JOIN task

An assignment is issued once to one process incarnation. A pin identifies one
immutable local build object and its validated receipt. Events may be delayed,
duplicated or lost. The worker transitions atomically before dispatching an
executor. Crash, release and completion retire the assignment permanently.
The trace records actual dispatches, not requests or acknowledgements.
-/
namespace Flock.StartFence
open BuildPrepare

/-- Immutable identity carried by Prepare, Ready and Start. The receipt binds
    the plan, task, probe descriptor, and the contents of this local build. -/
structure Ticket where
  receipt : Receipt
  taskAttempt : Nat
  boot : Nat
  pin : Nat
  deriving DecidableEq

/-- A model for the local reference held from sealing to the last executor read. -/
inductive Phase where
  | assigned
  | prepared (held : Ticket)
  | running (held : Ticket)
  | retired
  deriving DecidableEq

inductive Event where
  | seal (localBuild : Ticket)
  | start (command : Ticket)
  | crash
  | close
  deriving DecidableEq

/-- The emitted value is the object handed to the executor. Commands supply
    no fallback handle. close models completed cancellation or final release. -/
def step (assigned : Ticket) : Phase → Event → Phase × Option Ticket
  | _, .crash | _, .close => (.retired, none)
  | .assigned, .seal localBuild =>
    if localBuild = assigned then (.prepared localBuild, none) else (.assigned, none)
  | .prepared held, .start cmd =>
    if cmd = held then (.running held, some held) else (.prepared held, none)
  | phase, _ => (phase, none)

/-- Execute an arbitrary sequence of delivered events and collect dispatches. -/
def launches (assigned : Ticket) : Phase → List Event → List Ticket
  | _, [] => []
  | phase, e :: es =>
    let (next, out) := step assigned phase e
    out.toList ++ launches assigned next es

private def Safe (assigned : Ticket) (phase : Phase) (outs : List Ticket) : Prop :=
  match phase with
  | .assigned => outs = [] ∨ outs = [assigned]
  | .prepared held => outs = [] ∨ outs = [held]
  | .running _ | .retired => outs = []

private theorem suffix_safe (a : Ticket) (es : List Event) (s : Phase) :
    Safe a s (launches a s es) := by
  induction es generalizing s with
  | nil => cases s <;> simp [launches,Safe]
  | cons e es ih =>
    have retired := ih .retired
    have idle := ih .assigned
    have prepared := fun held => ih (.prepared held)
    have running := fun held => ih (.running held)
    simp only [Safe] at retired idle prepared running
    cases s <;> cases e <;> simp only [launches,step] <;>
      (try split) <;> simp_all [Safe] <;> exact prepared _

/-- Over the entire lifetime, at most one launch occurs, with exactly the
    assigned pin and validated build. This includes replay after retirement. -/
theorem at_most_once_same_build (a : Ticket) (es : List Event) :
    launches a .assigned es = [] ∨ launches a .assigned es = [a] :=
  suffix_safe a es .assigned

/-- Once the process dies, delivery order and replay cannot revive its slot. -/
theorem crash_fences (a : Ticket) (s : Phase) (es : List Event) :
    launches a s (.crash :: es) = [] := by
  simpa [launches,step,Safe] using suffix_safe a es .retired

/-- A replacement process cannot accept an old Start for a prepared build,
    even if both builds contain equal rows or reuse a local handle number. -/
theorem other_boot_fenced (a held old : Ticket) (h : old.boot ≠ held.boot) :
    step a (.prepared held) (.start old) = (.prepared held,none) := by
  have ne : old ≠ held := fun eq => h (congrArg Ticket.boot eq)
  simp [step,ne]

/-- One coordinator slot per assigned worker. Adoption is irreversible for
    this query attempt. Failure closes both slots and stops retransmission. -/
inductive Barrier where
  | waiting (ready0 ready1 : Bool)
  | chosen
  | failed
  deriving DecidableEq

/-- Route an authenticated Ready by query, generation, task attempt and boot.
    A conflicting receipt for the current assignment invalidates the barrier. -/
def slotId (t : Ticket) :=
  (t.receipt.attempt.query,t.receipt.attempt.generation,t.receipt.worker1,t.taskAttempt,t.boot)

def record (a0 a1 : Ticket) (source1 : Bool) (msg : Ticket) : Barrier → Barrier
  | .waiting r0 r1 =>
    let expected := if source1 then a1 else a0
    if slotId msg ≠ slotId expected then .waiting r0 r1
    else if msg ≠ expected then .failed
    else if source1 then .waiting r0 true else .waiting true r1
  | b => b

/-- The external gate includes BuildPrepare.canStart and the downstream slots.
    Start retransmission from chosen uses only its original tickets. -/
def choose (gate : Bool) : Barrier → Barrier
  | .waiting true true => if gate then .chosen else .waiting true true
  | b => b

theorem stale_ready (a0 a1 old : Ticket) (src : Bool) (b : Barrier)
    (h : slotId old ≠ slotId (if src then a1 else a0)) : record a0 a1 src old b = b := by
  cases b <;> cases src <;> simp_all [record]

theorem failed_stays_closed (a0 a1 msg : Ticket) (src gate : Bool) :
    choose gate (record a0 a1 src msg .failed) = .failed := rfl

/-- Once W0 detects loss, retire the barrier even if Start was already sent. -/
def lost (_ : Barrier) : Barrier := .failed

/-- Initial sends and retransmits are addressed to the same immutable ticket. -/
def command (a0 a1 : Ticket) (dest1 : Bool) : Barrier → Option Ticket
  | .chosen => some (if dest1 then a1 else a0)
  | _ => none

theorem after_loss_no_send (a0 a1 msg : Ticket) (src dest gate : Bool) (b : Barrier) :
    command a0 a1 dest (choose gate (record a0 a1 src msg (lost b))) = none := rfl

theorem waiting_requires_both (gate r0 r1 : Bool) :
    choose gate (.waiting r0 r1) = .chosen ↔ gate = true ∧ r0 = true ∧ r1 = true := by
  cases gate <;> cases r0 <;> cases r1 <;> decide

/-- The race in which g1 was chosen just before W0 learns that W1 died. -/
example (a : Ticket) : launches a .assigned
    [.seal a,.crash,.start a,.seal a,.start a] = [] := by
  simp [launches,step]

example (a : Ticket) : launches a .assigned
    [.seal a,.start a,.start a,.close,.start a] = [a] := by
  simp [launches,step]

end Flock.StartFence
