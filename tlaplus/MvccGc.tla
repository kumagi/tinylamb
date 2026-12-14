------------------------------- MODULE MvccGc -------------------------------
(***************************************************************************)
(* MVCC version-chain garbage collection vs concurrent readers & WAL flush *)
(* (transaction/transaction_manager.cpp: RegisterVersionWrite +            *)
(*  GarbageCollectVersions, TXN-002).                                      *)
(*                                                                         *)
(* Readers capture stable_ts at Begin(). Writers advance stable_ts on     *)
(* commit publication before Logger::Flush advances durable_lsn.           *)
(* When RegisterVersionWrite inserts into an empty committed chain, it     *)
(* seeds base.begin_ts = 0 carrying the pre-overwrite heap image           *)
(* (before_copy) so active snapshots <= stable_ts remain resolvable once   *)
(* older chains were dropped.                                              *)
(*                                                                         *)
(* Design: GarbageCollectVersions captures active_snapshots_, stable_ts,   *)
(* and durable_lsn atomically under transaction_table_lock, uses           *)
(* min(active_snapshots_ U {stable_ts}) as gc_horizon, and drops a whole   *)
(* chain only when its newest committed version is both <= gc_horizon and  *)
(* durable (commit_lsn <= durable_lsn).                                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
    Keys, MaxTs, MaxReaders,
    CaptureUnderLock,  \* FALSE models TXN-002: empty active_snapshots_ skips stable_ts clamp
    CheckDurableLsn    \* FALSE drops undurable chains before commit_lsn <= durable_lsn

VARIABLES nextTs, stableTs, durableLsn, versions, heap, hist, readers, gc

vars == <<nextTs, stableTs, durableLsn, versions, heap, hist, readers, gc>>

ReaderIds == 1..MaxReaders

Init ==
    /\ nextTs = 1
    /\ stableTs = 0
    /\ durableLsn = 0
    /\ versions = [k \in Keys |-> << >>]
    /\ heap = [k \in Keys |-> [val |-> 0, lsn |-> 0]]
    /\ hist = [k \in Keys |-> << >>]
    /\ readers = [r \in ReaderIds |-> [active |-> FALSE, snap |-> 0]]
    /\ gc = [phase |-> "idle", horizon |-> 0, durable |-> 0]

CommitWrite(k) ==
    /\ nextTs <= MaxTs
    /\ LET entry == [ts |-> nextTs, val |-> nextTs, lsn |-> nextTs]
           base == IF Len(versions[k]) = 0
                   THEN << [ts |-> 0, val |-> heap[k].val, lsn |-> 0] >>
                   ELSE versions[k]
       IN /\ versions' = [versions EXCEPT ![k] = Append(base, entry)]
          /\ hist' = [hist EXCEPT ![k] = Append(@, entry)]
          /\ heap' = [heap EXCEPT ![k] = [val |-> nextTs, lsn |-> nextTs]]
          /\ stableTs' = nextTs
          /\ nextTs' = nextTs + 1
    /\ UNCHANGED <<durableLsn, readers, gc>>

FlushWal ==
    /\ durableLsn < nextTs - 1
    /\ durableLsn' = durableLsn + 1
    /\ UNCHANGED <<nextTs, stableTs, versions, heap, hist, readers, gc>>

StartReader(r) ==
    /\ ~readers[r].active
    /\ readers' = [readers EXCEPT ![r] = [active |-> TRUE, snap |-> stableTs]]
    /\ UNCHANGED <<nextTs, stableTs, durableLsn, versions, heap, hist, gc>>

EndReader(r) ==
    /\ readers[r].active
    /\ readers' = [readers EXCEPT ![r] = [active |-> FALSE, snap |-> 0]]
    /\ UNCHANGED <<nextTs, stableTs, durableLsn, versions, heap, hist, gc>>

ActiveSnaps == {readers[r].snap : r \in {x \in ReaderIds : readers[x].active}}

MinSet(S) == CHOOSE s \in S : \A t \in S : s <= t

GcCapture ==
    /\ gc.phase = "idle"
    /\ LET snaps == ActiveSnaps
           horizon == IF snaps = {}
                      THEN IF CaptureUnderLock THEN stableTs ELSE MaxTs
                      ELSE IF CaptureUnderLock
                           THEN IF MinSet(snaps) < stableTs THEN MinSet(snaps) ELSE stableTs
                           ELSE MinSet(snaps)
       IN gc' = [phase |-> "captured", horizon |-> horizon, durable |-> durableLsn]
    /\ UNCHANGED <<nextTs, stableTs, durableLsn, versions, heap, hist, readers>>

TrimChain(seq, horizon, dur) ==
    IF Len(seq) = 0 THEN << >>
    ELSE LET last == seq[Len(seq)]
             canDropWhole == (last.ts <= horizon) /\ (~CheckDurableLsn \/ last.lsn <= dur)
         IN IF canDropWhole THEN << >>
            ELSE LET eligible == {i \in 1..Len(seq) : seq[i].ts <= horizon}
                 IN IF eligible = {} THEN seq
                    ELSE LET keepFrom == CHOOSE i \in eligible : \A j \in eligible : j <= i
                         IN SubSeq(seq, keepFrom, Len(seq))

GcCollect ==
    /\ gc.phase = "captured"
    /\ versions' = [k \in Keys |-> TrimChain(versions[k], gc.horizon, gc.durable)]
    /\ gc' = [phase |-> "idle", horizon |-> 0, durable |-> 0]
    /\ UNCHANGED <<nextTs, stableTs, durableLsn, heap, hist, readers>>

Next ==
    \/ FlushWal \/ GcCapture \/ GcCollect
    \/ \E k \in Keys : CommitWrite(k)
    \/ \E r \in ReaderIds : StartReader(r) \/ EndReader(r)

Spec == Init /\ [][Next]_vars

ExpectedVal(k, s) ==
    LET idxs == {i \in 1..Len(hist[k]) : hist[k][i].ts <= s} IN
    IF idxs = {} THEN 0
    ELSE hist[k][CHOOSE i \in idxs : \A j \in idxs : j <= i].val

SnapshotConsistent ==
    \A r \in ReaderIds : readers[r].active =>
        \A k \in Keys :
            LET want == ExpectedVal(k, readers[r].snap)
                chain == versions[k]
                vis == {i \in 1..Len(chain) : chain[i].ts <= readers[r].snap}
            IN IF Len(chain) = 0
               THEN heap[k].val = want
               ELSE vis /= {} /\ chain[CHOOSE i \in vis : \A j \in vis : j <= i].val = want

UndurableChainRetained ==
    \A k \in Keys :
        (Len(hist[k]) > 0 /\ hist[k][Len(hist[k])].lsn > durableLsn) =>
            Len(versions[k]) > 0
=============================================================================
