import flock.SkewCutover

/-!
# Receiving a scalar partial COUNT on E3

Each selected task sends one typed value in Batch 0 and End 1. A receiver
retains the value through completion to compare retransmissions. Only a
successful finalization emits a SQL row. Stream identity and frame decoding
are supplied by the authenticated Open and the type checker. A natural-number
limit models the greatest representable SQL result.
-/
namespace Flock.GatherCount

inductive Frame where
  | batch (seq value : Nat)
  | finish (nextSeq : Nat)
  deriving DecidableEq

inductive Slot where
  | empty
  | pending (value : Nat)
  | complete (value : Nat)
  deriving DecidableEq

/-- A conflicting retransmission or a gap fails the entire attempt. -/
def ingest (s : Slot) : Frame → Option Slot
  | .batch 0 n => match s with
    | .empty => some (.pending n)
    | .pending m | .complete m => if n = m then some s else none
  | .finish 1 => match s with
    | .pending n | .complete n => some (.complete n)
    | .empty => none
  | _ => none

/-- A replay even after End can only confirm the original scalar. -/
theorem replay_batch (s : Slot) (n : Nat) :
    (ingest s (.batch 0 n)).bind (ingest · (.batch 0 n)) = ingest s (.batch 0 n) := by
  cases s <;> simp [ingest] <;> split <;> simp_all

theorem replay_end (s : Slot) :
    (ingest s (.finish 1)).bind (ingest · (.finish 1)) = ingest s (.finish 1) := by
  cases s <;> rfl

private def committed : Slot → Option Nat
  | .complete n => some n
  | _ => none

inductive State where
  | collecting (j0 j1 : Slot)
  | published
  | failed
  deriving DecidableEq

inductive Event where
  | recv (j1 : Bool) (stream : Nat) (frame : Frame)
  | finalize
  | abort
  deriving DecidableEq

/-- Stream tokens stand for the full chosen Open identities of the two slots.
    Closing the attempt drops both slots. Only finalize can emit a row. -/
def step (chosen : Bool → Nat) (limit : Nat) :
    State → Event → State × Option Nat
  | .published, _ => (.published, none)
  | .failed, _ => (.failed, none)
  | .collecting _ _, .abort => (.failed, none)
  | .collecting a b, .recv w token f =>
    if token ≠ chosen w then (.collecting a b, none)
    else match ingest (if w then b else a) f with
      | none => (.failed, none)
      | some s => (if w then .collecting a s else .collecting s b, none)
  | .collecting a b, .finalize =>
    match SkewCutover.finish ⟨committed a, committed b⟩ with
    | none => (.collecting a b, none)
    | some n => if n ≤ limit then (.published, some n) else (.failed, none)

/-- A row can be emitted precisely when both selected slots have valid Ends
    and the sum fits. A staged scalar alone cannot contribute to publication. -/
theorem publish_iff (c : Bool → Nat) (lim : Nat) (a b : Slot) (n : Nat) :
    (step c lim (.collecting a b) .finalize).2 = some n ↔
      ∃ x y, a = .complete x ∧ b = .complete y ∧ x+y = n ∧ n ≤ lim := by
  cases a <;> cases b <;> simp [step,committed,SkewCutover.finish]
  split <;> simp_all [eq_comm]

/-- Actual SQL rows emitted along a sequence, including repeated finalization. -/
def outputs (c : Bool → Nat) (lim : Nat) : State → List Event → List Nat
  | _, [] => []
  | s, e :: es =>
    let (next,out) := step c lim s e
    out.toList ++ outputs c lim next es

private theorem terminal (c : Bool → Nat) (lim : Nat) (es : List Event) :
    outputs c lim .published es = [] ∧ outputs c lim .failed es = [] := by
  induction es with
  | nil => exact ⟨rfl,rfl⟩
  | cons e es ih => simpa [outputs,step] using ih

/-- Even delayed frames and repeated finalization after publication produce
    at most one SQL row over the entire trace. -/
theorem at_most_one (c : Bool → Nat) (lim : Nat) (s : State) (es : List Event) :
    (outputs c lim s es).length ≤ 1 := by
  induction es generalizing s with
  | nil => simp [outputs]
  | cons e es ih =>
    cases s with
    | failed => simp [outputs,step,terminal]
    | published => simp [outputs,step,terminal]
    | collecting a b =>
      cases e with
      | abort => simp [outputs,step,terminal]
      | recv w token f =>
        by_cases ht : token = c w
        · cases hv : ingest (if w then b else a) f <;> simp [outputs,step,ht,hv,ih]
        · simp [outputs,step,ht,ih]
      | finalize =>
        cases hv : SkewCutover.finish ⟨committed a, committed b⟩ with
        | none => simp [outputs,step,hv,ih]
        | some n => by_cases h : n ≤ lim <;> simp [outputs,step,hv,h,terminal]

private def slotAt (w : Bool) (a b : Slot) := if w then b else a

private def waiting (w : Bool) : State → Prop
  | .collecting a b => committed (slotAt w a b) = none
  | .failed => True
  | .published => False

private def requiredEnd (c : Bool → Nat) (w : Bool) : Event → Bool
  | .recv sender token (.finish 1) => sender == w && token == c w
  | _ => false

private theorem keep_waiting (c : Bool → Nat) (lim : Nat) (w : Bool) (s : State)
    (e : Event) (h : waiting w s) (missing : requiredEnd c w e = false) :
    waiting w (step c lim s e).1 ∧ (step c lim s e).2 = none := by
  cases s with
  | failed => simp [step,waiting]
  | published => exact False.elim h
  | collecting a b =>
    cases e with
    | abort => simp [step,waiting]
    | finalize =>
      cases w <;> cases a <;> cases b <;>
        simp_all [waiting,slotAt,step,committed,SkewCutover.finish]
    | recv sender token f =>
      by_cases ht : token = c sender
      · cases w <;> cases sender <;> cases f with
        | batch seq n =>
          cases seq <;> cases a <;> cases b <;>
            simp_all [waiting,slotAt,step,ingest,committed] <;> grind [waiting,slotAt,committed]
        | finish k =>
          cases k with
          | zero => simp_all [step,ingest,waiting]
          | succ k =>
            cases k <;> cases a <;> cases b <;>
              simp_all [waiting,slotAt,step,ingest,committed,requiredEnd]
      · simp [step,ht,h]

/-- Missing one task's accepted End prevents every SQL row, regardless of
    what the other task sends, stale frames, aborts or finalize requests. -/
theorem no_end_no_row (c : Bool → Nat) (lim : Nat) (w : Bool) (es : List Event)
    (missing : ∀ e ∈ es, requiredEnd c w e = false) :
    outputs c lim (.collecting .empty .empty) es = [] := by
  suffices ∀ s, waiting w s → outputs c lim s es = [] by
    apply this
    cases w <;> rfl
  induction es with
  | nil => intros; rfl
  | cons e es ih =>
    intro s hw
    obtain ⟨hn,ho⟩ := keep_waiting c lim w s e hw (missing e (by simp))
    simp [outputs,ho,ih (fun x hx => missing x (by simp [hx])) _ hn]

/-- J0 finishes, then J1 sends its scalar and dies before its End. A finalizer
    poll, a duplicate scalar and even a late End after failure produce no row. -/
private def streamId (j1 : Bool) := if j1 then 17 else 11
private def batch (w : Bool) (n : Nat) := Event.recv w (streamId w) (.batch 0 n)
private def done (w : Bool) := Event.recv w (streamId w) (.finish 1)
private def fresh := State.collecting .empty .empty

example : outputs streamId 100 fresh
    [batch false 6, done false, batch true 6, .finalize, batch true 6,
     .abort, done true, .finalize] = [] := by decide

example : outputs streamId 100 fresh
    [batch false 6, done false, done false, batch false 6, batch true 6,
     batch true 6, done true, .finalize, done true, .finalize] = [12] := by decide

example : outputs streamId 100 fresh
    [batch false 6, done false, batch true 6, batch true 7, done true, .finalize] = [] := by decide

example : outputs streamId 100 fresh
    [batch false 0, done false, batch true 0, done true, .finalize] = [0] := by decide

end Flock.GatherCount
