------------------------------- MODULE PageEvict -------------------------------
(***************************************************************************)
(* Eviction without writing to S3, checkpoints that write only changed     *)
(* pages, and instant restart (docs/primary-s3.md, section 10.1 L9 and     *)
(* L10, section 9.2 and section 11.5).                                     *)
(*                                                                         *)
(* One primary writes pages.  Every write is a committed WAL record whose  *)
(* value is unique.  The WAL is uploaded in order; the S3-durable prefix   *)
(* is the official history that a restart reads.  A page is resident,     *)
(* evicted ("out"), or pending redo after an instant restart.  An evicted  *)
(* page is rebuilt from the valid checkpoint's image plus its records      *)
(* after the reference LSN; a copy kept in local blocks may be used while  *)
(* the process lives.  A checkpoint captures every page as of its covered  *)
(* LSN and is published only when the WAL up to that LSN is S3-durable;    *)
(* publication may fail.  A crash loses memory and the unsent WAL tail;    *)
(* the local disk may survive.                                             *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Pages, MaxWrites, MaxCrashes,
    ResetIndexEarly,    \* the reference LSN moves when a checkpoint starts
    OmitEvicted,        \* a checkpoint reuses old images of evicted pages
    TrustLocal,         \* restart uses the local checkpoint and blocks copies
    NoGate,             \* instant restart serves pending pages unredone
    CkptWhilePending,   \* a checkpoint is taken while pages are pending
    EvictBeforeDurable  \* changed pages are evicted before their WAL is durable

NoVal == -1

VARIABLES wal, durable, valid, building, localCkpt, refCov, res, mem, local,
          alive, crashes, badRead

vars == <<wal, durable, valid, building, localCkpt, refCov, res, mem, local,
          alive, crashes, badRead>>

Max(S) == CHOOSE m \in S : \A x \in S : x <= m

Genesis == [cov |-> 0, img |-> [p \in Pages |-> 0]]
NoCkpt == [cov |-> NoVal, img |-> [p \in Pages |-> 0]]

\* Page p from base b: the image, then the records of p after b.cov.
FromBase(b, p) ==
    LET idx == {i \in (b.cov + 1)..Len(wal) : wal[i].page = p}
    IN IF idx = {} THEN b.img[p] ELSE wal[Max(idx)].val

ValAt(p, n) ==
    LET idx == {i \in 1..n : wal[i].page = p}
    IN IF idx = {} THEN 0 ELSE wal[Max(idx)].val

Truth(p) == ValAt(p, Len(wal))

\* How the primary rebuilds an evicted page: the valid image, then the
\* records after the reference LSN (which the design keeps at valid.cov).
Rebuild(p) == FromBase([cov |-> refCov, img |-> valid.img], p)

Init ==
    /\ wal = <<>>
    /\ durable = 0
    /\ valid = Genesis
    /\ building = NoCkpt
    /\ localCkpt = NoCkpt
    /\ refCov = 0
    /\ res = [p \in Pages |-> "mem"]
    /\ mem = [p \in Pages |-> 0]
    /\ local = [p \in Pages |-> NoVal]
    /\ alive = TRUE
    /\ crashes = 0
    /\ badRead = FALSE

Write(p) ==
    /\ alive /\ res[p] = "mem" /\ Len(wal) < MaxWrites
    /\ wal' = Append(wal, [page |-> p, val |-> Len(wal) + 1])
    /\ mem' = [mem EXCEPT ![p] = Len(wal) + 1]
    /\ UNCHANGED <<durable, valid, building, localCkpt, refCov, res, local,
                   alive, crashes, badRead>>

Upload ==
    /\ alive /\ durable < Len(wal)
    /\ durable' = durable + 1
    /\ UNCHANGED <<wal, valid, building, localCkpt, refCov, res, mem, local,
                   alive, crashes, badRead>>

\* Evict without writing to S3; optionally keep a local copy in blocks.
Evict(p) ==
    /\ alive /\ res[p] = "mem"
    /\ EvictBeforeDurable \/ \A i \in 1..Len(wal) : wal[i].page = p => i <= durable
    /\ res' = [res EXCEPT ![p] = "out"]
    /\ \E keep \in BOOLEAN :
           local' = [local EXCEPT ![p] = IF keep THEN mem[p] ELSE NoVal]
    /\ UNCHANGED <<wal, durable, valid, building, localCkpt, refCov, mem,
                   alive, crashes, badRead>>

\* Read a page, loading it if needed.
Read(p) ==
    /\ alive
    /\ LET v == CASE res[p] = "mem" -> mem[p]
                  [] res[p] = "out" ->
                       IF local[p] # NoVal THEN local[p] ELSE Rebuild(p)
                  [] OTHER -> IF NoGate THEN valid.img[p] ELSE Rebuild(p)
       IN /\ mem' = [mem EXCEPT ![p] = v]
          /\ badRead' = (badRead \/ v # Truth(p))
    /\ res' = [res EXCEPT ![p] = "mem"]
    /\ local' = [local EXCEPT ![p] = NoVal]
    /\ UNCHANGED <<wal, durable, valid, building, localCkpt, refCov, alive,
                   crashes>>

\* Instant restart: redo a pending page in the background.
RedoPending(p) ==
    /\ alive /\ res[p] = "pending"
    /\ res' = [res EXCEPT ![p] = "mem"]
    /\ mem' = [mem EXCEPT ![p] = Rebuild(p)]
    /\ UNCHANGED <<wal, durable, valid, building, localCkpt, refCov, local,
                   alive, crashes, badRead>>

\* Build the next checkpoint from changed pages: resident pages as they are,
\* evicted pages from blocks or rebuilt from the log.
CkptBegin ==
    /\ alive /\ building.cov = NoVal
    /\ CkptWhilePending \/ \A p \in Pages : res[p] # "pending"
    /\ LET img == [p \in Pages |->
                     CASE res[p] = "mem" -> mem[p]
                       [] res[p] = "out" ->
                            IF OmitEvicted THEN valid.img[p]
                            ELSE IF local[p] # NoVal THEN local[p] ELSE Rebuild(p)
                       \* a pending page's buffer still holds the base image
                       [] OTHER -> mem[p]]
           c == [cov |-> Len(wal), img |-> img]
       IN /\ building' = c
          /\ localCkpt' = c
          /\ refCov' = IF ResetIndexEarly THEN Len(wal) ELSE refCov
    /\ UNCHANGED <<wal, durable, valid, res, mem, local, alive, crashes, badRead>>

\* Publish (the writer.json CAS succeeds) once the WAL is durable to cov.
CkptPublish ==
    /\ alive /\ building.cov # NoVal /\ durable >= building.cov
    /\ valid' = building
    /\ refCov' = building.cov
    /\ building' = NoCkpt
    /\ UNCHANGED <<wal, durable, localCkpt, res, mem, local, alive, crashes,
                   badRead>>

\* Publication fails (lost CAS); the candidate is dropped.
CkptFail ==
    /\ alive /\ building.cov # NoVal
    /\ building' = NoCkpt
    /\ UNCHANGED <<wal, durable, valid, localCkpt, refCov, res, mem, local,
                   alive, crashes, badRead>>

\* The process dies: memory and the unsent WAL tail are lost, the local disk
\* (local checkpoint and blocks copies) may survive.
Crash ==
    /\ alive /\ crashes < MaxCrashes
    /\ wal' = SubSeq(wal, 1, durable)
    /\ alive' = FALSE
    /\ building' = NoCkpt
    /\ res' = [p \in Pages |-> "down"]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<durable, valid, localCkpt, refCov, mem, local, badRead>>

\* Restart from S3 (the valid checkpoint and the official WAL), fully or
\* instantly.  The design discards the local disk (L1, L5).
Restart ==
    /\ ~alive
    /\ alive' = TRUE
    /\ refCov' = valid.cov
    /\ IF TrustLocal
       THEN LET base == IF localCkpt.cov > valid.cov THEN localCkpt ELSE valid
            IN /\ res' = [p \in Pages |-> "mem"]
               /\ mem' = [p \in Pages |->
                            IF local[p] # NoVal THEN local[p] ELSE FromBase(base, p)]
               /\ UNCHANGED <<local, localCkpt>>
       ELSE /\ local' = [p \in Pages |-> NoVal]
            /\ localCkpt' = NoCkpt
            /\ \E instant \in BOOLEAN :
                 /\ res' = [p \in Pages |-> IF instant THEN "pending" ELSE "mem"]
                 /\ mem' = [p \in Pages |->
                              IF instant THEN valid.img[p] ELSE FromBase(valid, p)]
    /\ UNCHANGED <<wal, durable, valid, building, crashes, badRead>>

Next ==
    \/ \E p \in Pages : Write(p) \/ Evict(p) \/ Read(p) \/ RedoPending(p)
    \/ Upload \/ CkptBegin \/ CkptPublish \/ CkptFail \/ Crash \/ Restart

Spec == Init /\ [][Next]_vars

\* Every resident page holds the latest committed value.
MemCorrect == alive => \A p \in Pages : res[p] = "mem" => mem[p] = Truth(p)
\* No read ever returned a stale value.
ReadCorrect == ~badRead
\* The valid checkpoint is the state of the official history at its LSN.
CkptCorrect ==
    /\ valid.cov <= Len(wal)
    /\ \A p \in Pages : valid.img[p] = ValAt(p, valid.cov)
=============================================================================
