--------------------------- MODULE RestoreCutover ---------------------------
(***************************************************************************)
(* Restoring a connection name (binding) to a point                        *)
(* (docs/s3-branching.md, section 6.3).                                    *)
(*                                                                         *)
(* Each restore operation o was requested against the binding generation  *)
(* the client saw (If-Match).  It reserves the binding, prepares its new   *)
(* branch o, closes the old branch, and publishes: the binding then points *)
(* to o and its generation goes up.  Operations can be cancelled or fail   *)
(* while preparing, and steps of different operations interleave.          *)
(*                                                                         *)
(* Design: the reservation is a CAS in project.json that names the         *)
(* operation and the branch it will close (the one bound at the expected   *)
(* generation).  Cancel and the move to "closing" compete on that          *)
(* reservation, so nothing is cancelled once closing started, and only the *)
(* reserving operation publishes, checking the generation again.           *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Ops,
    NoReservation,     \* no exclusive reservation: an operation closes what
                       \* the binding points to when it starts closing
    CancelAfterClose   \* cancel is accepted after closing started

None == "none"
Branches == {"b0"} \cup Ops
Gens == 0..Cardinality(Ops)

VARIABLES bindTo, bindGen, boundAt, closed, resv, opState, expGen, target

vars == <<bindTo, bindGen, boundAt, closed, resv, opState, expGen, target>>

Free == [op |-> None, phase |-> None]

Init ==
    /\ bindTo = "b0"
    /\ bindGen = 0
    /\ boundAt = [g \in Gens |-> IF g = 0 THEN "b0" ELSE None]
    /\ closed = [b \in Branches |-> FALSE]
    /\ resv = Free
    /\ opState = [o \in Ops |-> "init"]
    /\ expGen = [o \in Ops |-> 0]
    /\ target = [o \in Ops |-> None]

\* The client read the binding and sent the request with If-Match.
Submit(o) ==
    /\ opState[o] = "init"
    /\ expGen' = [expGen EXCEPT ![o] = bindGen]
    /\ opState' = [opState EXCEPT ![o] = "submitted"]
    /\ UNCHANGED <<bindTo, bindGen, boundAt, closed, resv, target>>

Reserve(o) ==
    /\ opState[o] = "submitted"
    /\ NoReservation \/ resv.op = None
    /\ IF bindGen /= expGen[o]
       THEN /\ opState' = [opState EXCEPT ![o] = "failed"]      \* 412
            /\ UNCHANGED <<resv, target>>
       ELSE /\ opState' = [opState EXCEPT ![o] = "reserved"]
            /\ resv' = IF NoReservation THEN resv ELSE [op |-> o, phase |-> "prep"]
            /\ target' = IF NoReservation THEN target
                         ELSE [target EXCEPT ![o] = bindTo]
    /\ UNCHANGED <<bindTo, bindGen, boundAt, closed, expGen>>

Prepare(o) ==
    /\ opState[o] = "reserved"
    /\ opState' = [opState EXCEPT ![o] = "preparing"]
    /\ UNCHANGED <<bindTo, bindGen, boundAt, closed, resv, expGen, target>>

\* Opening the new branch failed: give up before closing anything.
Fail(o) ==
    /\ opState[o] \in {"reserved", "preparing"}
    /\ opState' = [opState EXCEPT ![o] = "failed"]
    /\ resv' = IF resv.op = o THEN Free ELSE resv
    /\ UNCHANGED <<bindTo, bindGen, boundAt, closed, expGen, target>>

BeginClose(o) ==
    /\ opState[o] = "preparing"
    /\ NoReservation \/ (resv.op = o /\ resv.phase = "prep")
    /\ resv' = IF NoReservation THEN resv ELSE [resv EXCEPT !.phase = "closing"]
    /\ target' = IF NoReservation THEN [target EXCEPT ![o] = bindTo] ELSE target
    /\ opState' = [opState EXCEPT ![o] = "closing"]
    /\ UNCHANGED <<bindTo, bindGen, boundAt, closed, expGen>>

Close(o) ==
    /\ opState[o] = "closing"
    /\ ~closed[target[o]]
    /\ closed' = [closed EXCEPT ![target[o]] = TRUE]
    /\ UNCHANGED <<bindTo, bindGen, boundAt, resv, opState, expGen, target>>

Publish(o) ==
    /\ opState[o] = "closing"
    /\ closed[target[o]]
    /\ NoReservation \/ (resv.op = o /\ resv.phase = "closing" /\ bindGen = expGen[o])
    /\ bindGen < Cardinality(Ops)
    /\ bindTo' = o
    /\ bindGen' = bindGen + 1
    /\ boundAt' = [boundAt EXCEPT ![bindGen + 1] = o]
    /\ resv' = IF NoReservation THEN resv ELSE Free
    /\ opState' = [opState EXCEPT ![o] = "published"]
    /\ UNCHANGED <<closed, expGen, target>>

Cancel(o) ==
    /\ opState[o] \in {"submitted", "reserved", "preparing"}
                     \cup (IF CancelAfterClose THEN {"closing"} ELSE {})
    /\ opState' = [opState EXCEPT ![o] = "cancelled"]
    /\ resv' = IF resv.op = o THEN Free ELSE resv
    /\ UNCHANGED <<bindTo, bindGen, boundAt, closed, expGen, target>>

Next ==
    \E o \in Ops :
        \/ Submit(o) \/ Reserve(o) \/ Prepare(o) \/ Fail(o)
        \/ BeginClose(o) \/ Close(o) \/ Publish(o) \/ Cancel(o)

Spec == Init /\ [][Next]_vars

\* An operation closes only the branch bound at the generation it expected.
ClosesExpected ==
    \A o \in Ops : target[o] /= None /\ opState[o] \in {"closing", "published"}
        => target[o] = boundAt[expGen[o]]
\* When no operation is in flight, the name points to an open branch.
QuiescentOpen ==
    (\A o \in Ops : opState[o] \notin {"reserved", "preparing", "closing"})
        => ~closed[bindTo]
=============================================================================
