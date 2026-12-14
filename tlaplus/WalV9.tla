------------------------------- MODULE WalV9 -------------------------------
(***************************************************************************)
(* WAL v9 out-of-line value chunking, sealing, checkpoint anchor, and      *)
(* segment recycling (docs/wal_format.md, recovery/logger.cpp,             *)
(* recovery/checkpoint_manager.cpp).                                       *)
(*                                                                         *)
(* Design:                                                                 *)
(*  1. A transaction writes 1..MaxChunks kValueChunk records into WAL,     *)
(*     appends kValueSeal once all chunks are written, and commits after   *)
(*     WaitForDurable (kCommit).                                           *)
(*  2. WriteCheckpoint persists committed intact blobs up to durableLsn    *)
(*     into ckptBlobs and saves ckptAnchor = min(durableLsn, min active    *)
(*     startLsn - 1) captured at checkpoint time.                          *)
(*  3. WAL recycling only advances recycledLsn up to ckptAnchor so neither *)
(*     in-flight value chunks nor uncheckpointed committed blobs are lost. *)
(*  4. Crash recovery restores ckptBlobs plus durable WAL records above    *)
(*     recycledLsn that are sealed, complete, and committed.               *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
    Txns, MaxChunks, MaxCrashes,
    RequireSealBeforeCommit,  \* FALSE lets CommitTxn commit without kValueSeal
    RequireAllChunksOnSeal,   \* FALSE lets WriteSeal accept incomplete chunks
    RecyclePastAnchor         \* FALSE clamps WAL recycle to checkpoint anchor

VARIABLES
    wal, recycledLsn, durableLsn,
    txn, acked, ackedAtCrash, ckptAnchor, ckptBlobs, recovered, crashes

vars == <<wal, recycledLsn, durableLsn, txn, acked, ackedAtCrash, ckptAnchor, ckptBlobs, recovered, crashes>>

Min2(a, b) == IF a < b THEN a ELSE b
MinSet(S) == CHOOSE x \in S : \A y \in S : x <= y

Init ==
    /\ wal = << >>
    /\ recycledLsn = 0
    /\ durableLsn = 0
    /\ txn = [t \in Txns |-> [state |-> "active", chunks |-> 0, sealed |-> FALSE, startLsn |-> 0]]
    /\ acked = {}
    /\ ackedAtCrash = {}
    /\ ckptAnchor = 0
    /\ ckptBlobs = {}
    /\ recovered = {}
    /\ crashes = 0

LiveRecords(t, kind, maxLsn) ==
    {i \in 1..Len(wal) : i > recycledLsn /\ i <= maxLsn /\ wal[i].txn = t /\ wal[i].kind = kind}

HasAllChunksInWal(t, maxLsn) ==
    \A c \in 1..MaxChunks :
        \E i \in LiveRecords(t, "chunk", maxLsn) : wal[i].idx = c

HasValidSealInWal(t, maxLsn) ==
    \E i \in LiveRecords(t, "seal", maxLsn) : wal[i].idx = MaxChunks

HasCommitInWal(t, maxLsn) ==
    LiveRecords(t, "commit", maxLsn) /= {}

RecoverableFromWal(t, maxLsn) ==
    HasAllChunksInWal(t, maxLsn) /\ HasValidSealInWal(t, maxLsn) /\ HasCommitInWal(t, maxLsn)

BlobIntact(t) ==
    t \in ckptBlobs \/ RecoverableFromWal(t, durableLsn)

WriteChunk(t) ==
    /\ txn[t].state = "active"
    /\ ~txn[t].sealed
    /\ txn[t].chunks < MaxChunks
    /\ LET nextLsn == Len(wal) + 1
           nextIdx == txn[t].chunks + 1
           start == IF txn[t].startLsn = 0 THEN nextLsn ELSE txn[t].startLsn
       IN /\ wal' = Append(wal, [kind |-> "chunk", txn |-> t, idx |-> nextIdx])
          /\ txn' = [txn EXCEPT ![t].chunks = nextIdx, ![t].startLsn = start]
    /\ UNCHANGED <<recycledLsn, durableLsn, acked, ackedAtCrash, ckptAnchor, ckptBlobs, recovered, crashes>>

WriteSeal(t) ==
    /\ txn[t].state = "active"
    /\ ~txn[t].sealed
    /\ txn[t].chunks > 0
    /\ (RequireAllChunksOnSeal => txn[t].chunks = MaxChunks)
    /\ wal' = Append(wal, [kind |-> "seal", txn |-> t, idx |-> txn[t].chunks])
    /\ txn' = [txn EXCEPT ![t].sealed = TRUE]
    /\ UNCHANGED <<recycledLsn, durableLsn, acked, ackedAtCrash, ckptAnchor, ckptBlobs, recovered, crashes>>

CommitTxn(t) ==
    /\ txn[t].state = "active"
    /\ txn[t].chunks > 0
    /\ (RequireSealBeforeCommit => txn[t].sealed)
    /\ LET nextLsn == Len(wal) + 1
       IN /\ wal' = Append(wal, [kind |-> "commit", txn |-> t, idx |-> 0])
          /\ durableLsn' = nextLsn
          /\ txn' = [txn EXCEPT ![t].state = "committed"]
          /\ acked' = acked \cup {t}
    /\ UNCHANGED <<recycledLsn, ackedAtCrash, ckptAnchor, ckptBlobs, recovered, crashes>>

AbortTxn(t) ==
    /\ txn[t].state = "active"
    /\ txn[t].startLsn > 0
    /\ wal' = Append(wal, [kind |-> "abort", txn |-> t, idx |-> 0])
    /\ txn' = [txn EXCEPT ![t].state = "aborted"]
    /\ UNCHANGED <<recycledLsn, durableLsn, acked, ackedAtCrash, ckptAnchor, ckptBlobs, recovered, crashes>>

FlushWal ==
    /\ durableLsn < Len(wal)
    /\ durableLsn' = Len(wal)
    /\ UNCHANGED <<wal, recycledLsn, txn, acked, ackedAtCrash, ckptAnchor, ckptBlobs, recovered, crashes>>

ActiveStarts ==
    {txn[t].startLsn : t \in {x \in Txns : txn[x].state = "active" /\ txn[x].startLsn > 0}}

Checkpoint ==
    /\ durableLsn > ckptAnchor
    /\ LET newlyPersisted == {t \in acked : BlobIntact(t)}
           newAnchor == IF ActiveStarts = {} THEN durableLsn ELSE Min2(durableLsn, MinSet(ActiveStarts) - 1)
       IN /\ newAnchor >= ckptAnchor
          /\ ckptAnchor' = newAnchor
          /\ ckptBlobs' = ckptBlobs \cup newlyPersisted
    /\ UNCHANGED <<wal, recycledLsn, durableLsn, txn, acked, ackedAtCrash, recovered, crashes>>

RecycleWal ==
    /\ LET limit == IF RecyclePastAnchor THEN durableLsn ELSE ckptAnchor
       IN /\ limit > recycledLsn
          /\ recycledLsn' = limit
    /\ UNCHANGED <<wal, durableLsn, txn, acked, ackedAtCrash, ckptAnchor, ckptBlobs, recovered, crashes>>

Crash ==
    /\ crashes < MaxCrashes
    /\ LET keptWal == SubSeq(wal, 1, durableLsn)
           restored == ckptBlobs \cup {t \in Txns : RecoverableFromWal(t, durableLsn)}
       IN /\ wal' = keptWal
          /\ recovered' = restored
          /\ ackedAtCrash' = acked
          /\ txn' = [t \in Txns |->
                       IF txn[t].state = "active"
                       THEN [state |-> "aborted", chunks |-> 0, sealed |-> FALSE, startLsn |-> 0]
                       ELSE txn[t]]
          /\ crashes' = crashes + 1
    /\ UNCHANGED <<recycledLsn, durableLsn, acked, ckptAnchor, ckptBlobs>>

Next ==
    \/ FlushWal \/ Checkpoint \/ RecycleWal \/ Crash
    \/ \E t \in Txns : WriteChunk(t) \/ WriteSeal(t) \/ CommitTxn(t) \/ AbortTxn(t)

Spec == Init /\ [][Next]_vars

CommittedBlobsIntact ==
    /\ (\A t \in acked : BlobIntact(t))
    /\ (\A t \in ackedAtCrash : t \in recovered)

NoUncommittedBlobs ==
    \A t \in (recovered \cup ckptBlobs) : t \in acked
=============================================================================
