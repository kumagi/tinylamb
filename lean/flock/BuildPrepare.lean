import flock.StreamingReplay

/-!
# Replicated build receipts at the hot-key Prepare barrier

A receipt names the immutable attempt and its task. Its transcript models the
preimage of the digest computed from the local sealed build input, in insertion
order. A position and its projected bytes identify an occurrence even when SQL
values are equal. Digest equality is modeled by exact equality of preimages.
The transport authenticates the sender and a successful worker retains and uses
the same sealed input at Start. Crashes, cryptography and storage are outside
this model.
-/
namespace Flock.BuildPrepare
open ReplayWire SkewCutover StreamingReplay

/-- Common immutable Prepare identity, including the query-scoped task attempt. -/
structure Attempt where
  query : Nat
  generation : Nat
  probeManifest : Vector UInt8 32
  buildManifest : Vector UInt8 32
  plan : Vector UInt8 32
  buildSelection : Bytes
  deriving DecidableEq

/-- Abstract receipt fields. The descriptor and transcript stand for their
    content digests, with exact equality of the committed contents. -/
structure Receipt where
  attempt : Attempt
  worker1 : Bool
  probeFrame : Bytes
  staged : List (Position × Bytes)
  deriving DecidableEq

/-- Scan the sealed build keys and bind each occurrence to the projected row
    read from that position in the same immutable build manifest. -/
def expectedBuild (blocks : Blocks) (rowAt : Position → Bytes) :=
  (reference blocks).map fun p => (p, rowAt p)

/-- Only a completed and pinned local build issues Ready. The receipt commits
    the actual rows admitted to the local build, preserving duplicates. -/
def prepare (a : Attempt) (worker1 : Bool) (frame : Bytes)
    (actual : List (Position × Bytes)) (ready : Bool) : Option Receipt :=
  if ready then some ⟨a,worker1,frame,actual⟩ else none

private def context (a : Attempt) : Context := ⟨a.probeManifest,a.plan,false⟩

/-- W0 checks the probe partition and both separately addressed Ready slots.
    Equality of two worker receipts alone cannot authorize Start. -/
def canStart (a : Attempt) (probe build : Blocks) (rowAt : Position → Bytes)
    (cut : Nat) (h0 h1 : Bytes) (ack0 ack1 : Option Receipt) : Bool :=
  let expected := expectedBuild build rowAt
  streamCheck (context a) probe cut h0 h1 &&
    decide (ack0 = some ⟨a,false,h0,expected⟩) &&
    decide (ack1 = some ⟨a,true,h1,expected⟩)

/-- Any admitted pair of locally prepared builds contains exactly the
    reference occurrences. Together the decoded probes and the two actual
    builds produce the unsplit list of pairs, hence the same SQL bag. -/
theorem started_join (a a0 a1 : Attempt) (probe build : Blocks) (rowAt : Position → Bytes)
    (cut : Nat) (h0 h1 f0 f1 : Bytes) (w0 w1 ready0 ready1 : Bool)
    (actual0 actual1 : List (Position × Bytes))
    (ok : canStart a probe build rowAt cut h0 h1
      (prepare a0 w0 f0 actual0 ready0) (prepare a1 w1 f1 actual1 ready1) = true) :
    actual0 = expectedBuild build rowAt ∧ actual1 = expectedBuild build rowAt ∧
    ∃ e0 e1, decode {context a with owner1 := false} (probe.map List.length) h0 = some e0 ∧
      decode {context a with owner1 := true} (probe.map List.length) h1 = some e1 ∧
      hotJoin (positions e0) actual0 ++ hotJoin (positions e1) actual1 =
        hotJoin (reference probe) (expectedBuild build rowAt) := by
  simp only [canStart,Bool.and_eq_true,decide_eq_true_eq] at ok
  obtain ⟨⟨hp,hA⟩,hB⟩ := ok
  cases ready0 <;> cases ready1 <;> simp [prepare] at hA hB
  obtain ⟨_,_,_,rfl⟩ := hA
  obtain ⟨_,_,_,rfl⟩ := hB
  rw [start_equiv] at hp
  cases d0 : decode {context a with owner1 := false} (probe.map List.length) h0 with
  | none => simp [d0] at hp
  | some e0 =>
    cases d1 : decode {context a with owner1 := true} (probe.map List.length) h1 with
    | none => simp [d0,d1] at hp
    | some e1 =>
      simp [d0,d1] at hp
      exact ⟨rfl,rfl,e0,e1,rfl,rfl,accepted_join hp _⟩

/-- Four probes and three build occurrences, two with identical payloads. -/
private def demo : Attempt :=
  ⟨7,1,Vector.replicate 32 1,Vector.replicate 32 2,Vector.replicate 32 3,[9]⟩

private def probes : Blocks := [[some 42,some 7,some 42,none,some 42,some 42]]
private def builds : Blocks := [[some 42,none,some 42],[some 7,some 42]]
private def payload (p : Position) : Bytes := if p.1 = 0 then [65] else [66]
private def h0 := encode (context demo) [.selection 0 [0,2]]
private def h1 := encode {context demo with owner1 := true} [.span 0 4 6]
private def full := expectedBuild builds payload
private def ready (w : Bool) (xs : List (Position × Bytes)) :=
  prepare demo w (if w then h1 else h0) xs true
private def gate := canStart demo probes builds payload 2 h0 h1

example : gate (ready false full) (ready true full) = true := by decide
example : (hotJoin (reference probes) full).length = 12 := by decide
example : gate (ready false full) none = false := by decide
example : gate (ready false full) (ready false full) = false := by decide
example : gate (ready false full)
    (prepare {demo with generation := 0} true h1 full true) = false := by decide
example : gate (ready false full)
    (ready true [((0,0),[65]),((0,0),[65]),((1,1),[66])]) = false := by decide
example : gate (ready false full) (ready true (full.take 2)) = false := by decide
example : gate (ready false full)
    (ready true [((0,0),[65]),((0,2),[65]),((1,1),[65])]) = false := by decide
end Flock.BuildPrepare
