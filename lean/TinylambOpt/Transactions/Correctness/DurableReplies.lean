import Std

/-! Irrevocable publication and a successful durability reply are distinct.
Ends are exclusive WAL offsets. A read or chain dependency contributes its
producer's required end. The modeled writer has a page manager. An interrupted
installation can leave visibility uncertain while the transaction is irrevocable. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

structure Ticket where
  ownEnd : Nat
  sync : Bool
  observed : List Nat
  deriving DecidableEq, Repr

def target (t : Ticket) := max (if t.sync then t.ownEnd else 0) (t.observed.max?.getD 0)
def sequentialWaits (t : Ticket) (durable : Nat) :=
  (!t.sync || t.ownEnd ≤ durable) && t.observed.all (· ≤ durable)

/-- Moving two synchronous barriers to one deferred reply ticket preserves the set of admissible acknowledgements. -/
def InlineAndDeferredBarrierAgreement.Goal : Prop := ∀ t d, sequentialWaits t d = decide (target t ≤ d)

/-- An asynchronous writer may skip its own wait but cannot acknowledge a result that depends on an undurable observed writer. -/
def AsyncCommitKeepsReadBarrier.Goal : Prop := ∀ (t : Ticket) d x, x ∈ t.observed → d < x →
  sequentialWaits {t with sync := false} d = false

/-- A read-only ticket waits for exactly the maximum of the ends it observed, including an empty dependency set. -/
def EmptyWriterDependencyCut.Goal : Prop := ∀ seen d sync,
  (target ⟨0,sync,seen⟩ ≤ d ↔ ∀ endPos ∈ seen, endPos ≤ d)

/-- When a dependency already subsumes its predecessors, flattening their transitive ends cannot delay the reply. -/
def ChainedObservationBarrier.Goal : Prop := ∀ (t : Ticket) producer (inherited : List Nat), producer ∈ t.observed →
  (∀ x ∈ inherited, x ≤ producer) →
  target {t with observed := inherited++t.observed} = target t

inductive Phase where | running | aborted | interruptedInstall | published
  deriving DecidableEq, Repr
inductive Reply where | success | failure | waiting
  deriving DecidableEq, Repr
structure Outcome where
  phase : Phase
  managerStopped : Bool
  reply : Reply
  deriving DecidableEq, Repr
def launch (appendOK installOK : Bool) : Outcome :=
  if !appendOK then ⟨.aborted,true,.failure⟩ else
  if !installOK then ⟨.interruptedInstall,true,.failure⟩ else ⟨.published,false,.waiting⟩
def complete (s : Outcome) (t : Ticket) (durable : Nat) (ioOK : Bool) :=
  if s.reply != .waiting then s else
  if !ioOK then {s with reply := .failure} else
  if target t ≤ durable then {s with reply := .success} else s
def abort (s : Outcome) := if s.phase == .running then {s with phase := .aborted} else s

/-- An observed success identifies a published writer and a durable prefix covering its required ends. -/
def WriteReplyRequiresPublicationAndBarrier.Goal : Prop := ∀ a p t d ok,
  (complete (launch a p) t d ok).reply = .success →
  a = true ∧ p = true ∧ ok = true ∧ sequentialWaits t d = true

/-- Abort after a failed post-publication wait cannot rewind data already visible to another transaction. -/
def AbortAfterDurabilityFailureIsIrrevocable.Goal : Prop := ∀ t d,
  let s := abort (complete (launch true true) t d false)
  s.phase = .published ∧ s.reply = .failure

/-- A late successful wakeup cannot turn a previously failed write into a success notification. -/
def TerminalReplyCannotBeUpgraded.Goal : Prop := ∀ a p t d future,
  let s := complete (launch a p) t d false
  (complete s t future true).reply = .failure

/-- A gap between the commit record's first and last bytes must still block its synchronous reply. -/
def PartialCommitRecordCannotAcknowledge.Goal : Prop := ∀ start size observed d, 0 < size →
  start ≤ d → d < start+size → (complete (launch true true) ⟨start+size,true,observed⟩ d true).reply = .waiting

#guard (complete (launch true true) ⟨10,false,[14]⟩ 10 true).reply == .waiting

end TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_AbortAfterDurabilityFailureIsIrrevocable

open TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

theorem sound : AbortAfterDurabilityFailureIsIrrevocable.Goal := by
  intro t d
  simp [launch, complete, abort]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_AbortAfterDurabilityFailureIsIrrevocable

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_AsyncCommitKeepsReadBarrier

open TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

theorem sound : AsyncCommitKeepsReadBarrier.Goal := by
  intro t d x hx hdx
  have hall : t.observed.all (fun y => decide (y ≤ d)) = false := by
    rw [List.all_eq_false]
    refine ⟨x, hx, ?_⟩
    simp
    omega
  simp [sequentialWaits, hall]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_AsyncCommitKeepsReadBarrier

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_ChainedObservationBarrier

open TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

private theorem maxD_le_iff (l : List Nat) (d : Nat) :
    l.max?.getD 0 ≤ d ↔ ∀ x ∈ l, x ≤ d := by
  cases hm : l.max? with
  | none =>
      have hl : l = [] := List.max?_eq_none_iff.mp hm
      simp [hl]
  | some a =>
      simp only [Option.getD_some]
      exact List.max?_le_iff hm

private theorem le_maxD_of_mem {l : List Nat} {x : Nat} (h : x ∈ l) : x ≤ l.max?.getD 0 := by
  cases hm : l.max? with
  | none =>
      have hl : l = [] := List.max?_eq_none_iff.mp hm
      subst l
      simp at h
  | some a =>
      simp only [Option.getD_some]
      exact (List.max?_eq_some_iff.mp hm).2 x h

theorem sound : ChainedObservationBarrier.Goal := by
  intro t producer inherited hmem hle
  apply Nat.le_antisymm
  · dsimp [target]
    apply Nat.max_le.mpr
    constructor
    · exact Nat.le_max_left _ _
    · rw [maxD_le_iff]
      intro x hx
      simp only [List.mem_append] at hx
      rcases hx with hx | hx
      · exact Nat.le_trans (Nat.le_trans (hle x hx) (le_maxD_of_mem hmem)) (Nat.le_max_right _ _)
      · exact Nat.le_trans (le_maxD_of_mem hx) (Nat.le_max_right _ _)
  · dsimp [target]
    apply Nat.max_le.mpr
    constructor
    · exact Nat.le_max_left _ _
    · rw [maxD_le_iff]
      intro x hx
      exact Nat.le_trans (le_maxD_of_mem (by simp [hx])) (Nat.le_max_right _ _)

end TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_ChainedObservationBarrier

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_EmptyWriterDependencyCut

open TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

private theorem maxD_le_iff (l : List Nat) (d : Nat) :
    l.max?.getD 0 ≤ d ↔ ∀ x ∈ l, x ≤ d := by
  cases hm : l.max? with
  | none =>
      have hl : l = [] := List.max?_eq_none_iff.mp hm
      simp [hl]
  | some a =>
      simp only [Option.getD_some]
      exact List.max?_le_iff hm

theorem sound : EmptyWriterDependencyCut.Goal := by
  intro seen d sync
  change max (if sync then 0 else 0) (seen.max?.getD 0) ≤ d ↔ ∀ endPos ∈ seen, endPos ≤ d
  simpa using maxD_le_iff seen d

end TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_EmptyWriterDependencyCut

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_InlineAndDeferredBarrierAgreement

open TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

private theorem maxD_le_iff (l : List Nat) (d : Nat) :
    l.max?.getD 0 ≤ d ↔ ∀ x ∈ l, x ≤ d := by
  cases hm : l.max? with
  | none =>
      have hl : l = [] := List.max?_eq_none_iff.mp hm
      simp [hl]
  | some a =>
      simp only [Option.getD_some]
      exact List.max?_le_iff hm

theorem sound : InlineAndDeferredBarrierAgreement.Goal := by
  intro t d
  by_cases hs : t.sync <;>
    apply Bool.eq_iff_iff.mpr <;>
    simp [sequentialWaits, target, hs, List.all_eq, maxD_le_iff, Nat.max_le,
      decide_eq_true_eq, Bool.and_eq_true]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_InlineAndDeferredBarrierAgreement

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_PartialCommitRecordCannotAcknowledge

open TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

theorem sound : PartialCommitRecordCannotAcknowledge.Goal := by
  intro start size observed d hsize hsd hds
  have hnle : ¬ target ⟨start + size, true, observed⟩ ≤ d := by
    dsimp [target]
    omega
  simp [launch, complete, hnle]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_PartialCommitRecordCannotAcknowledge

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_TerminalReplyCannotBeUpgraded

open TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

theorem sound : TerminalReplyCannotBeUpgraded.Goal := by
  intro a p t d future
  cases a <;> cases p <;> simp [launch, complete]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_TerminalReplyCannotBeUpgraded

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_WriteReplyRequiresPublicationAndBarrier

open TinylambOpt.ResearchGoals.DatabaseCorrectness.DurableReplies

private theorem maxD_le_iff (l : List Nat) (d : Nat) :
    l.max?.getD 0 ≤ d ↔ ∀ x ∈ l, x ≤ d := by
  cases hm : l.max? with
  | none =>
      have hl : l = [] := List.max?_eq_none_iff.mp hm
      simp [hl]
  | some a =>
      simp only [Option.getD_some]
      exact List.max?_le_iff hm

private theorem seq_wait_eq (t : Ticket) (d : Nat) :
    sequentialWaits t d = decide (target t ≤ d) := by
  by_cases hs : t.sync <;>
    apply Bool.eq_iff_iff.mpr <;>
    simp [sequentialWaits, target, hs, List.all_eq, maxD_le_iff, Nat.max_le,
      decide_eq_true_eq, Bool.and_eq_true]

theorem sound : WriteReplyRequiresPublicationAndBarrier.Goal := by
  intro a p t d ok hsucc
  by_cases ha : a = true
  · by_cases hp : p = true
    · by_cases hok : ok = true
      · have htarget : target t ≤ d := by
          by_cases ht : target t ≤ d
          · exact ht
          · exfalso
            simp [launch, complete, ha, hp, hok, ht] at hsucc
        refine ⟨ha, hp, hok, ?_⟩
        rw [seq_wait_eq t d]
        simp [htarget]
      · exfalso
        simp [launch, complete, ha, hp, hok] at hsucc
    · exfalso
      simp [launch, complete, ha, hp] at hsucc
  · exfalso
    simp [launch, complete, ha] at hsucc

end TinylambOpt.ResearchProofs.DatabaseCorrectness.DurableReplies.Goal_WriteReplyRequiresPublicationAndBarrier
