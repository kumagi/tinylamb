------------------------------- MODULE BranchTxn -------------------------------
(***************************************************************************)
(* Transactions that span a branch point (docs/s3-branching.md, sections   *)
(* 7.1 and 7.3).                                                           *)
(*                                                                         *)
(* Parent transactions each write one key and commit; two of them never    *)
(* hold the same key at once (the write lock).  The parent takes           *)
(* checkpoints; each yields a snapshot of kind checkpoint: the committed   *)
(* state at its position, and a replay start at the first record of the    *)
(* oldest active transaction.  A child branch is created at a commit end T *)
(* from either the latest checkpoint snapshot or a snapshot synthesized at *)
(* T (committed state, replay start just after T).                         *)
(* The child runs one transaction of its own.  Replay is the recovery's:   *)
(* the commit set is the transaction IDs with a commit record on the       *)
(* replay path, and the writes of those transactions are applied in order. *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS ParentTxns,
    TxnFromBase,     \* the child's first transaction ID comes from the base's
                     \* ID bound, not from the IDs seen up to T
    ExactForParent   \* the parent later restarts from the snapshot synthesized
                     \* at T (named exact_point in earlier drafts)

PKeys == {"x", "y"}
Keys == PKeys \cup {"c"}
NoPos == 0

VARIABLES pwal, began, done, ckpt, snap, forked, T, cbase, childId, cwal

vars == <<pwal, began, done, ckpt, snap, forked, T, cbase, childId, cwal>>

WRec(t, k, v) == [kind |-> "w", txn |-> t, key |-> k, val |-> v]
CRec(t) == [kind |-> "c", txn |-> t, key |-> "-", val |-> 0]

Zero == [k \in Keys |-> 0]

\* Recovery's replay: commit set from the path itself, writes in order.
ReplayFrom(st, path) ==
    LET C == {path[i].txn : i \in {j \in 1..Len(path) : path[j].kind = "c"}}
        F[i \in 0..Len(path)] ==
            IF i = 0 THEN st
            ELSE IF path[i].kind = "w" /\ path[i].txn \in C
                 THEN [F[i - 1] EXCEPT ![path[i].key] = path[i].val]
                 ELSE F[i - 1]
    IN F[Len(path)]

CommittedAt(n) == ReplayFrom(Zero, SubSeq(pwal, 1, n))

Wrote(t) == \E i \in 1..Len(pwal) : pwal[i].kind = "w" /\ pwal[i].txn = t
FirstRec(t) == CHOOSE i \in 1..Len(pwal) : pwal[i].kind = "w" /\ pwal[i].txn = t
Active == {t \in began \ done : Wrote(t)}
\* Replay start of a checkpoint at the current end.
RsNow == IF Active = {} THEN Len(pwal) + 1
         ELSE CHOOSE r \in {FirstRec(t) : t \in Active} :
                \A t \in Active : r <= FirstRec(t)
MaxSeen(n) == LET ids == {pwal[i].txn : i \in 1..n} IN
              IF ids = {} THEN 0 ELSE CHOOSE m \in ids : \A x \in ids : x <= m

Init ==
    /\ pwal = <<>>
    /\ began = {}
    /\ done = {}
    /\ ckpt = [pos |-> 0, state |-> Zero, rs |-> 1, bound |-> 0]
    /\ snap = [pos |-> NoPos, state |-> Zero, rs |-> 1, bound |-> 0]
    /\ forked = FALSE
    /\ T = 0
    /\ cbase = ckpt
    /\ childId = 0
    /\ cwal = <<>>

PBegin ==
    /\ Cardinality(began) < ParentTxns
    /\ began' = began \cup {Cardinality(began) + 1}
    /\ UNCHANGED <<pwal, done, ckpt, snap, forked, T, cbase, childId, cwal>>

PWrite(t, k) ==
    /\ t \in began \ done /\ ~Wrote(t)
    /\ ~\E u \in Active : pwal[FirstRec(u)].key = k
    /\ pwal' = Append(pwal, WRec(t, k, Len(pwal) + 1))
    /\ UNCHANGED <<began, done, ckpt, snap, forked, T, cbase, childId, cwal>>

PCommit(t) ==
    /\ t \in Active
    /\ pwal' = Append(pwal, CRec(t))
    /\ done' = done \cup {t}
    /\ UNCHANGED <<began, ckpt, snap, forked, T, cbase, childId, cwal>>

PCkpt ==
    /\ ckpt' = [pos |-> Len(pwal), state |-> CommittedAt(Len(pwal)),
                rs |-> RsNow, bound |-> Cardinality(began)]
    /\ ckpt' # ckpt
    /\ UNCHANGED <<pwal, began, done, snap, forked, T, cbase, childId, cwal>>

\* Create the child at the commit end T = Len(pwal).
Fork ==
    /\ ~forked /\ Len(pwal) > 0 /\ pwal[Len(pwal)].kind = "c"
    /\ forked' = TRUE
    /\ T' = Len(pwal)
    /\ \E exact \in BOOLEAN :
         LET b == IF exact
                  THEN [pos |-> Len(pwal), state |-> CommittedAt(Len(pwal)),
                        rs |-> Len(pwal) + 1, bound |-> Cardinality(began)]
                  ELSE ckpt
         IN /\ cbase' = b
            /\ snap' = IF exact THEN b ELSE snap
            /\ childId' = IF TxnFromBase THEN b.bound + 1
                          ELSE MaxSeen(Len(pwal)) + 1
    /\ UNCHANGED <<pwal, began, done, ckpt, cwal>>

CWrite ==
    /\ forked /\ cwal = <<>>
    /\ cwal' = <<WRec(childId, "c", 100)>>
    /\ UNCHANGED <<pwal, began, done, ckpt, snap, forked, T, cbase, childId>>

CCommit ==
    /\ forked /\ Len(cwal) = 1
    /\ cwal' = Append(cwal, CRec(childId))
    /\ UNCHANGED <<pwal, began, done, ckpt, snap, forked, T, cbase, childId>>

Next ==
    \/ PBegin \/ PCkpt \/ Fork \/ CWrite \/ CCommit
    \/ \E t \in 1..ParentTxns : PCommit(t) \/ \E k \in PKeys : PWrite(t, k)

Spec == Init /\ [][Next]_vars

ChildCommitted == Len(cwal) = 2

\* The child's recovery from its base sees the parent's committed state at T
\* and its own committed write, nothing else.
ChildCorrect ==
    forked =>
      ReplayFrom(cbase.state, SubSeq(pwal, cbase.rs, T) \o cwal) =
        (IF ChildCommitted THEN [CommittedAt(T) EXCEPT !["c"] = 100]
         ELSE CommittedAt(T))

\* The parent's recovery from its base sees its committed state.
ParentBases ==
    {ckpt} \cup (IF ExactForParent /\ snap.pos # NoPos THEN {snap} ELSE {})
ParentCorrect ==
    \A b \in ParentBases :
      b.pos <= Len(pwal) =>
        ReplayFrom(b.state, SubSeq(pwal, b.rs, Len(pwal))) = CommittedAt(Len(pwal))
=============================================================================
