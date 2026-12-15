import Std

/-! Simple Query message boundaries. DML is modeled as a uniquely observable
row emission; COMMIT or ROLLBACK closes the current block. BEGIN adopts prior
implicit work in the same message. The wire model retains bytes belonging to
earlier messages when discarding a withheld reply after a durability failure. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery
abbrev Frames := List (List Nat)
def remaining : Nat → Frames → Frames
  | _, [] => []
  | n, f::fs => if n < f.length then (f.drop n)::fs else remaining (n-f.length) fs

inductive Mode where | idle | explicitTxn | failedTxn
  deriving Repr, DecidableEq
inductive Cmd where | write (row : Nat) | beginTxn | commit | rollback | fail
  deriving Repr, DecidableEq
structure Client where
  committedRows : List Nat
  staged : List Nat
  mode : Mode
  deriving DecidableEq, Repr
def clear (c : Client) := {c with staged := [], mode := .idle}
def flush (c : Client) := {clear c with committedRows := c.committedRows ++ c.staged}
def message (c : Client) : List Cmd → Client
  | [] => if c.mode == .idle then flush c else c
  | cmd::rest => match cmd with
    | .commit => message (if c.mode == .failedTxn then clear c else flush c) rest
    | .rollback => message (clear c) rest
    | .fail => if c.mode == .idle then clear c else {c with mode := .failedTxn}
    | .beginTxn => if c.mode == .failedTxn then c else message {c with mode := .explicitTxn} rest
    | .write r => if c.mode == .failedTxn then c else message {c with staged := c.staged++[r]} rest

def empty (rows : List Nat) : Client := ⟨rows,[],.idle⟩
def writes (xs : List Nat) := xs.map Cmd.write

/-- A late statement error discards the current implicit block, stops the message, and leaves a prior explicit COMMIT intact. -/
def ErrorAfterCommitRollsBackOnlyNewBlock.Goal : Prop := ∀ prior a b tail,
  message (empty prior) (writes a ++ [.commit] ++ writes b ++ .fail::tail) = empty (prior++a)

/-- BEGIN after an implicit write adopts it, allowing a later message to roll it back with the explicit block. -/
def BeginAdoptsImplicitMessagePrefix.Goal : Prop := ∀ prior a b,
  let c := message (empty prior) (writes a ++ [.beginTxn] ++ writes b)
  c = ⟨prior,a++b,.explicitTxn⟩ ∧ message c [.rollback] = empty prior

/-- End of a successful Simple Query message commits its implicit block independently of an error in the next message. -/
def ReadyBoundarySeparatesImplicitTransactions.Goal : Prop := ∀ prior a b,
  message (message (empty prior) (writes a)) (writes b ++ [.fail]) = empty (prior++a)

/-- An error inside an explicit transaction suppresses later commands of this message and cannot be turned into a commit by the next one. -/
def FailedExplicitCommitDiscardsStaging.Goal : Prop := ∀ prior a tail,
  let c := message ⟨prior,[],.explicitTxn⟩ (writes a ++ .fail::tail)
  c.mode = .failedTxn ∧ message c [.commit] = empty prior

/-- A rollback embedded in a multi-statement message permits a fresh implicit block for following writes. -/
def RollbackStartsFreshImplicitBlock.Goal : Prop := ∀ prior a b,
  message (empty prior) (writes a ++ [.rollback] ++ writes b) = empty (prior++b)

def discard (buf : List Nat) (sent earlierPending : Nat) :=
  let offset := min sent buf.length
  buf.take (offset + min (buf.length-offset) earlierPending)

/-- A durability failure removes only the withheld message even if earlier DataRows are partly sent. -/
def DiscardUnconfirmedReplyAtWireCut.Goal : Prop := ∀ (old hidden : Frames) n, n ≤ old.flatten.length →
  old.flatten.take n ++ (discard ((old++hidden).flatten) n (remaining n old).flatten.length).drop n = old.flatten

/-- Buffer compaction and cancellation of a withheld reply commute at any valid sent cursor. -/
def WireCompactionPreservesEarlierPending.Goal : Prop := ∀ buf n earlier, n ≤ buf.length →
  (discard buf n earlier).drop n = discard (buf.drop n) 0 earlier

#guard message (empty []) [.write 4,.commit,.write 5,.fail,.write 6] == empty [4]

end TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.SimpleQueryCommon

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery

theorem message_writes_then (committed staged xs : List Nat) (rest : List Cmd) :
    message ⟨committed, staged, .idle⟩ (writes xs ++ rest) =
      message ⟨committed, staged ++ xs, .idle⟩ rest := by
  induction xs generalizing staged with
  | nil => simp [writes]
  | cons x xs ih =>
      change message ⟨committed, staged, .idle⟩ (Cmd.write x :: (writes xs ++ rest)) =
        message ⟨committed, staged ++ (x :: xs), .idle⟩ rest
      simp only [message]
      rw [ih (staged ++ [x])]
      simp [List.append_assoc]

theorem message_writes_then_explicit (committed staged xs : List Nat) (rest : List Cmd) :
    message ⟨committed, staged, .explicitTxn⟩ (writes xs ++ rest) =
      message ⟨committed, staged ++ xs, .explicitTxn⟩ rest := by
  induction xs generalizing staged with
  | nil => simp [writes]
  | cons x xs ih =>
      change message ⟨committed, staged, .explicitTxn⟩ (Cmd.write x :: (writes xs ++ rest)) =
        message ⟨committed, staged ++ (x :: xs), .explicitTxn⟩ rest
      simp only [message]
      rw [ih (staged ++ [x])]
      simp [List.append_assoc]

theorem message_writes_idle (committed staged xs : List Nat) :
    message ⟨committed, staged, .idle⟩ (writes xs) =
      ⟨committed ++ staged ++ xs, [], .idle⟩ := by
  simpa [message, flush, clear, List.append_assoc] using message_writes_then committed staged xs []

theorem message_writes_explicit (committed staged xs : List Nat) :
    message ⟨committed, staged, .explicitTxn⟩ (writes xs) =
      ⟨committed, staged ++ xs, .explicitTxn⟩ := by
  simpa [message] using message_writes_then_explicit committed staged xs []

theorem remaining_flatten : ∀ (fs : Frames) (n : Nat),
    (remaining n fs).flatten = fs.flatten.drop n
  | [], _ => by simp [remaining]
  | f :: fs, n => by
      by_cases h : n < f.length
      · have hle : n ≤ f.length := Nat.le_of_lt h
        simp [remaining, h, List.drop_append, hle]
      · have hle : f.length ≤ n := Nat.le_of_not_gt h
        have ih := remaining_flatten fs (n - f.length)
        simp [remaining, h, List.drop_append, ih, hle]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.SimpleQueryCommon

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_BeginAdoptsImplicitMessagePrefix

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SimpleQueryCommon

theorem sound : BeginAdoptsImplicitMessagePrefix.Goal := by
  intro prior a b
  dsimp
  have h : message ⟨prior, [], .idle⟩ (writes a ++ [.beginTxn] ++ writes b) =
      ⟨prior, a ++ b, .explicitTxn⟩ := by
    rw [show writes a ++ [.beginTxn] ++ writes b =
        writes a ++ (Cmd.beginTxn :: writes b) by simp [List.append_assoc]]
    rw [message_writes_then prior [] a (Cmd.beginTxn :: writes b)]
    simp [message]
    exact message_writes_explicit prior a b
  constructor
  · exact h
  · change message (message ⟨prior, [], .idle⟩ (writes a ++ [.beginTxn] ++ writes b)) [Cmd.rollback] =
      ⟨prior, [], .idle⟩
    rw [h]
    simp [message, clear, flush, empty]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_BeginAdoptsImplicitMessagePrefix

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_DiscardUnconfirmedReplyAtWireCut

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SimpleQueryCommon

theorem sound : DiscardUnconfirmedReplyAtWireCut.Goal := by
  intro old hidden n hn
  have hbuf : n ≤ ((old ++ hidden).flatten).length := by
    simp only [List.flatten_append, List.length_append]
    omega
  have hmin : min n ((old ++ hidden).flatten).length = n := Nat.min_eq_left hbuf
  have hearlier : (remaining n old).flatten.length = old.flatten.length - n := by
    rw [remaining_flatten]
    simp
  have hlen : ((old ++ hidden).flatten).length - n =
      (old.flatten.length - n) + hidden.flatten.length := by
    simp only [List.flatten_append, List.length_append]
    omega
  have hm : min (((old ++ hidden).flatten).length - n) ((remaining n old).flatten.length) =
      old.flatten.length - n := by
    rw [hearlier, hlen]
    omega
  simp only [TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery.discard, hmin, hm]
  have hsum : n + (old.flatten.length - n) = old.flatten.length := by omega
  rw [hsum]
  simp [List.flatten_append, List.take_append_of_le_length (Nat.le_refl old.flatten.length)]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_DiscardUnconfirmedReplyAtWireCut

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_ErrorAfterCommitRollsBackOnlyNewBlock

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SimpleQueryCommon

theorem sound : ErrorAfterCommitRollsBackOnlyNewBlock.Goal := by
  intro prior a b tail
  change message ⟨prior, [], .idle⟩ (writes a ++ [.commit] ++ writes b ++ Cmd.fail :: tail) = ⟨prior ++ a, [], .idle⟩
  rw [show writes a ++ [.commit] ++ writes b ++ .fail :: tail =
      writes a ++ (Cmd.commit :: (writes b ++ Cmd.fail :: tail)) by simp [List.append_assoc]]
  rw [message_writes_then prior [] a (Cmd.commit :: (writes b ++ Cmd.fail :: tail))]
  simp [message, flush, clear, empty]
  rw [message_writes_then (prior ++ a) [] b (Cmd.fail :: tail)]
  simp [message, clear, empty]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_ErrorAfterCommitRollsBackOnlyNewBlock

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_FailedExplicitCommitDiscardsStaging

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SimpleQueryCommon

theorem sound : FailedExplicitCommitDiscardsStaging.Goal := by
  intro prior a tail
  dsimp
  rw [message_writes_then_explicit prior [] a (Cmd.fail :: tail)]
  simp only [message]
  constructor
  · rfl
  · simp [message, clear, flush, empty]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_FailedExplicitCommitDiscardsStaging

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_ReadyBoundarySeparatesImplicitTransactions

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SimpleQueryCommon

theorem sound : ReadyBoundarySeparatesImplicitTransactions.Goal := by
  intro prior a b
  have hfirst : message ⟨prior, [], .idle⟩ (writes a) = ⟨prior ++ a, [], .idle⟩ := by
    simpa using message_writes_idle prior [] a
  change message (message ⟨prior, [], .idle⟩ (writes a)) (writes b ++ [Cmd.fail]) = ⟨prior ++ a, [], .idle⟩
  rw [hfirst]
  rw [message_writes_then (prior ++ a) [] b [Cmd.fail]]
  simp [message, clear, empty]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_ReadyBoundarySeparatesImplicitTransactions

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_RollbackStartsFreshImplicitBlock

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SimpleQueryCommon

theorem sound : RollbackStartsFreshImplicitBlock.Goal := by
  intro prior a b
  change message ⟨prior, [], .idle⟩ (writes a ++ [.rollback] ++ writes b) = ⟨prior ++ b, [], .idle⟩
  rw [show writes a ++ [.rollback] ++ writes b =
      writes a ++ (Cmd.rollback :: writes b) by simp [List.append_assoc]]
  rw [message_writes_then prior [] a (Cmd.rollback :: writes b)]
  simp [message, clear]
  change message ⟨prior, [], .idle⟩ (writes b) = ⟨prior ++ b, [], .idle⟩
  simpa using message_writes_idle prior [] b

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_RollbackStartsFreshImplicitBlock

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_WireCompactionPreservesEarlierPending

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery

theorem sound : WireCompactionPreservesEarlierPending.Goal := by
  intro buf n earlier hn
  have hmin : min n buf.length = n := Nat.min_eq_left hn
  have hm : min (buf.length - n) earlier = min ((buf.drop n).length) earlier := by simp
  simp [TinylambOpt.ResearchGoals.DatabaseCorrectness.SimpleQuery.discard, hmin]
  have hsub : n + min (buf.length - n) earlier - n = min (buf.length - n) earlier := by omega
  rw [List.drop_take]
  rw [hsub]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SimpleQuery_WireCompactionPreservesEarlierPending
