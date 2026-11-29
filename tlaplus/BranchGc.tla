------------------------------ MODULE BranchGc ------------------------------
(***************************************************************************)
(* Branches sharing data objects versus the project GC                     *)
(* (docs/s3-branching.md, sections 7.1 and 9).                             *)
(*                                                                         *)
(* A parent branch p references objects and later drops some of them (a    *)
(* superseded object leaves its history window).  A child c is created     *)
(* from a base the creator read earlier: any set of objects p referenced   *)
(* at some time.  Creation writes the branch record and registers it with  *)
(* a CAS on gc.json, then checks that every base object is outside the     *)
(* recorded delete set and still exists; if not, the creation is          *)
(* abandoned.  The project GC marks, records the delete set with a CAS,    *)
(* and sends DELETEs that may arrive at any later time, even after the GC  *)
(* died; another GC can take over.  Branches can be deleted.               *)
(*                                                                         *)
(* Design: the GC roots are the union over all branches that are created   *)
(* or open, the record excludes roots registered since the mark, and the   *)
(* child checks its base after the registration.                           *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Objs, MaxCrashes,
    OwnerRootsOnly,  \* GC roots are those of the branch that created the
                     \* objects (the parent) only
    StaleMark,       \* the recorded set is the mark as taken, ignoring
                     \* branches registered after the mark
    NoVerify         \* the child opens without checking its base

Branches == {"p", "c"}

VARIABLES exists, state, refs, ever, mark, pend, gcset, net, alive, crashes

vars == <<exists, state, refs, ever, mark, pend, gcset, net, alive, crashes>>

Live == {b \in Branches : state[b] \in {"created", "open"}}

GcRoots ==
    IF OwnerRootsOnly
    THEN (IF "p" \in Live THEN refs["p"] ELSE {})
    ELSE UNION {refs[b] : b \in Live}

Init ==
    /\ exists = [o \in Objs |-> TRUE]
    /\ state = [b \in Branches |-> IF b = "p" THEN "open" ELSE "none"]
    /\ refs = [b \in Branches |-> IF b = "p" THEN Objs ELSE {}]
    /\ ever = Objs
    /\ mark = {}
    /\ pend = {}
    /\ gcset = {}
    /\ net = {}
    /\ alive = TRUE
    /\ crashes = 0

\* An open branch stops referencing o.
Drop(b, o) ==
    /\ state[b] = "open"
    /\ o \in refs[b]
    /\ refs' = [refs EXCEPT ![b] = refs[b] \ {o}]
    /\ UNCHANGED <<exists, state, ever, mark, pend, gcset, net, alive, crashes>>

\* Write the branch record and register it (one CAS on gc.json).
Create(base) ==
    /\ state["c"] = "none"
    /\ base \subseteq ever
    /\ state' = [state EXCEPT !["c"] = "created"]
    /\ refs' = [refs EXCEPT !["c"] = base]
    /\ UNCHANGED <<exists, ever, mark, pend, gcset, net, alive, crashes>>

BaseOk == \A o \in refs["c"] : exists[o] /\ o \notin pend

\* Check the base after the registration; abandon the creation if it fails.
Verify ==
    /\ state["c"] = "created"
    /\ IF NoVerify \/ BaseOk
       THEN /\ state' = [state EXCEPT !["c"] = "open"]
            /\ UNCHANGED refs
       ELSE /\ state' = [state EXCEPT !["c"] = "deleted"]
            /\ refs' = [refs EXCEPT !["c"] = {}]
    /\ UNCHANGED <<exists, ever, mark, pend, gcset, net, alive, crashes>>

DeleteBranch(b) ==
    /\ state[b] = "open"
    /\ state' = [state EXCEPT ![b] = "deleted"]
    /\ refs' = [refs EXCEPT ![b] = {}]
    /\ UNCHANGED <<exists, ever, mark, pend, gcset, net, alive, crashes>>

Mark ==
    /\ alive
    /\ pend = {}
    /\ gcset = {}
    /\ mark' = {o \in Objs : exists[o] /\ o \notin GcRoots}
    /\ UNCHANGED <<exists, state, refs, ever, pend, gcset, net, alive, crashes>>

Record ==
    /\ alive
    /\ pend = {}
    /\ gcset = {}
    /\ LET set == IF StaleMark THEN mark ELSE mark \ GcRoots IN
       /\ set /= {}
       /\ gcset' = set
       /\ pend' = set
    /\ mark' = {}
    /\ UNCHANGED <<exists, state, refs, ever, net, alive, crashes>>

Send(o) ==
    /\ alive
    /\ o \in gcset
    /\ net' = net \cup {o}
    /\ UNCHANGED <<exists, state, refs, ever, mark, pend, gcset, alive, crashes>>

Deliver(o) ==
    /\ o \in net
    /\ exists' = [exists EXCEPT ![o] = FALSE]
    /\ net' = net \ {o}
    /\ UNCHANGED <<state, refs, ever, mark, pend, gcset, alive, crashes>>

Complete ==
    /\ alive
    /\ gcset /= {}
    /\ \A o \in gcset : ~exists[o]
    /\ gcset' = {}
    /\ pend' = {}
    /\ UNCHANGED <<exists, state, refs, ever, mark, net, alive, crashes>>

Crash ==
    /\ alive
    /\ crashes < MaxCrashes
    /\ alive' = FALSE
    /\ crashes' = crashes + 1
    /\ gcset' = {}
    /\ mark' = {}
    /\ UNCHANGED <<exists, state, refs, ever, pend, net>>

Takeover ==
    /\ ~alive
    /\ alive' = TRUE
    /\ gcset' = pend
    /\ UNCHANGED <<exists, state, refs, ever, mark, pend, net, crashes>>

Next ==
    \/ Verify \/ Mark \/ Record \/ Complete \/ Crash \/ Takeover
    \/ \E base \in SUBSET Objs : Create(base)
    \/ \E b \in Branches : DeleteBranch(b)
    \/ \E b \in Branches, o \in Objs : Drop(b, o)
    \/ \E o \in Objs : Send(o) \/ Deliver(o)

Spec == Init /\ [][Next]_vars

\* Every object an open branch references exists.
OpenResolves == \A b \in Branches : state[b] = "open" => \A o \in refs[b] : exists[o]
\* Probes for non-vacuity (expected to be violated in the design).
NoSharedAfterDrop == ~(state["c"] = "open" /\ refs["c"] \ refs["p"] /= {})
NothingDeleted == \A o \in Objs : exists[o]
=============================================================================
