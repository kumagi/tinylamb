----------------------------- MODULE GcHandover -----------------------------
(***************************************************************************)
(* Moving protection between S3 keys versus the project GC                 *)
(* (docs/s3-branching.md, section 9.2).                                    *)
(*                                                                         *)
(* A child branch c is created from its parent p.  Its bootstrap           *)
(* registration in gc.json protects the base objects.  The child then      *)
(* publishes its first manifest (its writer.json head now references the   *)
(* base objects) and removes the registration.  The parent drops the       *)
(* objects from its own roots, a reader may register and verify an object, *)
(* and the child may later stop using an object.                           *)
(*                                                                         *)
(* The GC reads the keys one at a time: the root revision of gc.json, the  *)
(* parent head, the child head, the registrations, then records the delete *)
(* set with a CAS on gc.json and deletes it.  A CAS on gc.json fails when  *)
(* anything changed since the GC read the registrations; the GC then       *)
(* re-reads them and recomputes the set.                                   *)
(*                                                                         *)
(* Design: every CAS that removes or narrows a protection raises the root  *)
(* revision, the GC reads the revision before any head, and the record     *)
(* CAS restarts the mark if the revision moved.  Adding a registration     *)
(* only forces the recomputation.  Protection is moved make-before-break.  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Objs,
    NoRootRev,        \* the record CAS ignores the root revision
    LateRev,          \* the GC reads the root revision after the heads
    BreakBeforeMake   \* the child removes its registration before publishing

VARIABLES exists, headP, headC, regC, regR, uses, child, holds,
          phase, regDirty, revDirty, seenP, seenC, seenReg, pend

vars == <<exists, headP, headC, regC, regR, uses, child, holds,
          phase, regDirty, revDirty, seenP, seenC, seenReg, pend>>

\* GC phases in reading order.
Order == IF LateRev THEN <<"p", "c", "rev", "reg", "rec">>
                    ELSE <<"rev", "p", "c", "reg", "rec">>
First == Order[1]
NextPhase(ph) == CHOOSE q \in {Order[i + 1] : i \in {j \in 1..4 : Order[j] = ph}} : TRUE

Init ==
    /\ exists = [o \in Objs |-> TRUE]
    /\ headP = Objs
    /\ headC = {}
    /\ regC = {}
    /\ regR = {}
    /\ uses = {}
    /\ child = "none"          \* none | created | open | gone
    /\ holds = {}
    /\ phase = "idle"
    /\ regDirty = FALSE
    /\ revDirty = FALSE
    /\ seenP = {}
    /\ seenC = {}
    /\ seenReg = {}
    /\ pend = {}

gcVars == <<phase, seenP, seenC, seenReg, pend>>

\* ---- the child -----------------------------------------------------------

\* Write the branch record and register the base (an added protection).
Create ==
    /\ child = "none"
    /\ child' = "created"
    /\ regC' = headP
    /\ regDirty' = TRUE
    /\ UNCHANGED <<exists, headP, headC, regR, uses, holds, revDirty, gcVars>>

\* Check the base after the registration; give up if it fails.
Verify ==
    /\ child = "created"
    /\ IF \A o \in regC : exists[o] /\ o \notin pend
       THEN /\ child' = "open"
            /\ uses' = regC
            /\ UNCHANGED <<regC, regDirty, revDirty>>
       ELSE /\ child' = "gone"
            /\ uses' = {}
            /\ regC' = {}
            /\ regDirty' = TRUE
            /\ revDirty' = TRUE
    /\ UNCHANGED <<exists, headP, headC, regR, holds, gcVars>>

\* The first manifest of the child references what it uses.
Publish ==
    /\ child = "open"
    /\ ~(uses \subseteq headC)
    /\ headC' = uses
    /\ UNCHANGED <<exists, headP, regC, regR, uses, child, holds,
                   regDirty, revDirty, gcVars>>

\* Remove the bootstrap registration (a removed protection).
Unregister ==
    /\ child = "open"
    /\ regC /= {}
    /\ BreakBeforeMake \/ uses \subseteq headC
    /\ regC' = {}
    /\ regDirty' = TRUE
    /\ revDirty' = TRUE
    /\ UNCHANGED <<exists, headP, headC, regR, uses, child, holds, gcVars>>

\* The child stops using o (after the handover).
ChildDrop(o) ==
    /\ child = "open"
    /\ regC = {}
    /\ o \in uses
    /\ uses' = uses \ {o}
    /\ headC' = headC \ {o}
    /\ UNCHANGED <<exists, headP, regC, regR, child, holds, regDirty,
                   revDirty, gcVars>>

\* ---- the parent and a reader ---------------------------------------------

ParentDrop(o) ==
    /\ o \in headP
    /\ headP' = headP \ {o}
    /\ UNCHANGED <<exists, headC, regC, regR, uses, child, holds,
                   regDirty, revDirty, gcVars>>

ReaderRegister(o) ==
    /\ regR = {}
    /\ regR' = {o}
    /\ regDirty' = TRUE
    /\ UNCHANGED <<exists, headP, headC, regC, uses, child, holds,
                   revDirty, gcVars>>

ReaderVerify ==
    /\ \E o \in regR : o \notin holds /\ exists[o] /\ o \notin pend
    /\ holds' = regR
    /\ UNCHANGED <<exists, headP, headC, regC, regR, uses, child,
                   regDirty, revDirty, gcVars>>

ReaderUnregister ==
    /\ regR /= {}
    /\ regR' = {}
    /\ holds' = {}
    /\ regDirty' = TRUE
    /\ revDirty' = TRUE
    /\ UNCHANGED <<exists, headP, headC, regC, uses, child, gcVars>>

\* ---- the GC --------------------------------------------------------------

Start ==
    /\ phase = "idle"
    /\ pend = {}
    /\ phase' = First
    /\ UNCHANGED <<exists, headP, headC, regC, regR, uses, child, holds,
                   regDirty, revDirty, seenP, seenC, seenReg, pend>>

ReadRev ==
    /\ phase = "rev"
    /\ revDirty' = FALSE
    /\ phase' = NextPhase("rev")
    /\ UNCHANGED <<exists, headP, headC, regC, regR, uses, child, holds,
                   regDirty, seenP, seenC, seenReg, pend>>

ReadP ==
    /\ phase = "p"
    /\ seenP' = headP
    /\ phase' = NextPhase("p")
    /\ UNCHANGED <<exists, headP, headC, regC, regR, uses, child, holds,
                   regDirty, revDirty, seenC, seenReg, pend>>

ReadC ==
    /\ phase = "c"
    /\ seenC' = headC
    /\ phase' = NextPhase("c")
    /\ UNCHANGED <<exists, headP, headC, regC, regR, uses, child, holds,
                   regDirty, revDirty, seenP, seenReg, pend>>

ReadReg ==
    /\ phase = "reg"
    /\ seenReg' = regC \cup regR
    /\ regDirty' = FALSE
    /\ phase' = "rec"
    /\ UNCHANGED <<exists, headP, headC, regC, regR, uses, child, holds,
                   revDirty, seenP, seenC, pend>>

\* The record CAS on gc.json.
Record ==
    /\ phase = "rec"
    /\ IF revDirty /\ ~NoRootRev
       THEN \* a protection was removed since the revision was read: restart
            /\ phase' = "idle"
            /\ UNCHANGED <<regDirty, seenReg, pend>>
       ELSE IF regDirty
       THEN \* registrations changed: re-read them and recompute
            /\ seenReg' = regC \cup regR
            /\ regDirty' = FALSE
            /\ UNCHANGED <<phase, pend>>
       ELSE /\ pend' = {o \in Objs : exists[o] /\ o \notin (seenP \cup seenC \cup seenReg)}
            /\ phase' = "sweep"
            /\ UNCHANGED <<regDirty, seenReg>>
    /\ UNCHANGED <<exists, headP, headC, regC, regR, uses, child, holds,
                   revDirty, seenP, seenC>>

Sweep(o) ==
    /\ phase = "sweep"
    /\ o \in pend
    /\ exists' = [exists EXCEPT ![o] = FALSE]
    /\ pend' = pend \ {o}
    /\ UNCHANGED <<headP, headC, regC, regR, uses, child, holds, phase,
                   regDirty, revDirty, seenP, seenC, seenReg>>

Done ==
    /\ phase = "sweep"
    /\ pend = {}
    /\ phase' = "idle"
    /\ UNCHANGED <<exists, headP, headC, regC, regR, uses, child, holds,
                   regDirty, revDirty, seenP, seenC, seenReg, pend>>

Next ==
    \/ Create \/ Verify \/ Publish \/ Unregister
    \/ ReaderVerify \/ ReaderUnregister
    \/ Start \/ ReadRev \/ ReadP \/ ReadC \/ ReadReg \/ Record \/ Done
    \/ \E o \in Objs : ChildDrop(o) \/ ParentDrop(o) \/ ReaderRegister(o) \/ Sweep(o)

Spec == Init /\ [][Next]_vars

\* What the open child uses, and what a verified reader holds, exists.
ChildSafe == child = "open" => \A o \in uses : exists[o]
ReaderSafe == \A o \in holds : exists[o]
\* Probe for non-vacuity (expected to be violated in the design).
NothingDeleted == \A o \in Objs : exists[o]
=============================================================================
