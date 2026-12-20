-------------------------- MODULE LambHashBuild --------------------------
(***************************************************************************)
(* P3a hash-build publication for one statically verified writer/probe pair. *)
(* Workers contribute zero or one distinct row, identified by worker id.    *)
(* gen identifies a fresh execution context, even with identical IR ids.     *)
(* published is a ghost history, not a cache or ownership of old contexts.  *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS Workers, MaxGeneration, Fault
ASSUME /\ Workers # {} /\ MaxGeneration \in Nat /\ MaxGeneration > 0
       /\ Fault \in {"none", "early_done", "failed_worker", "lost_spill",
                      "cancel", "early_publish", "duplicate", "early_read", "stale",
                      "publish_failed", "probe_build"}

VARIABLES gen, ctx, published
vars == <<gen, ctx, published>>

Fresh(input) ==
    [input |-> input, worker |-> [w \in Workers |-> "running"],
     phase |-> "build", resident |-> {}, pending |-> {}, sealed |-> {},
     cancelled |-> FALSE, failed |-> FALSE, read |-> 0]

Init ==
    /\ gen = 1
    /\ \E input \in SUBSET Workers : ctx = Fresh(input)
    /\ published = [g \in 1..MaxGeneration |-> [count |-> 0, image |-> {}]]

WithStatus(status) == {w \in Workers : ctx.worker[w] = status}
Ready(g) == published[g].count > 0
Active == ~ctx.cancelled /\ ~ctx.failed /\ ctx.read = 0
Image == ctx.resident \cup ctx.sealed

\* A worker can return successfully with private spill buffers still owned
\* by the sink. A failed pull/consume cannot contribute a successful kDone.
Return(w) ==
    /\ Active /\ ctx.phase = "build" /\ ctx.worker[w] = "running"
    /\ \E result \in (IF w \in ctx.input THEN {"resident", "pending", "error"}
                                         ELSE {"empty", "error"}) :
          ctx' = [ctx EXCEPT !.worker[w] = result]
    /\ UNCHANGED <<gen, published>>

JoinWorkers ==
    /\ Active /\ ctx.phase = "build"
    /\ WithStatus("running") = {} \/
       (Fault = "early_done" /\ WithStatus("running") # Workers)
    /\ ctx' = IF WithStatus("error") # {} /\ Fault # "failed_worker"
              THEN [ctx EXCEPT !.failed = TRUE]
              ELSE [ctx EXCEPT !.phase = "done"]
    /\ UNCHANGED <<gen, published>>

Combine ==
    /\ Active /\ ctx.phase = "done"
    /\ ctx' = [ctx EXCEPT !.phase = "combined",
                          !.resident = WithStatus("resident"),
                          !.pending = WithStatus("pending")]
    /\ UNCHANGED <<gen, published>>

\* Grant pressure can still move a resident partition to spill during
\* Finalize. Finishing a bucket transfers ownership to the probe image.
Spill(w) ==
    /\ Active /\ ctx.phase = "combined" /\ w \in ctx.resident
    /\ ctx' = [ctx EXCEPT !.resident = @ \ {w}, !.pending = @ \cup {w}]
    /\ UNCHANGED <<gen, published>>

FinishBucket(w) ==
    /\ Active /\ ctx.phase = "combined" /\ w \in ctx.pending
    /\ ctx' = [ctx EXCEPT !.pending = @ \ {w}, !.sealed = @ \cup {w}]
    /\ UNCHANGED <<gen, published>>

Finalize ==
    /\ Active /\ ctx.phase = "combined"
    /\ ctx.pending = {} \/ Fault = "lost_spill"
    /\ ctx' = [ctx EXCEPT !.phase = "finalized"]
    /\ UNCHANGED <<gen, published>>

\* Failed Combine, bucket I/O or Finalize. No retry on partially merged state.
Fail ==
    /\ Active /\ ctx.phase \in {"done", "combined"} /\ ~Ready(gen)
    /\ ctx' = [ctx EXCEPT !.failed = TRUE]
    /\ UNCHANGED <<gen, published>>

\* Cancellation observed by the executor, including its last check after
\* Finalize. This is not an asynchronous revocation of published state.
Cancel ==
    /\ Active /\ ~Ready(gen)
    /\ ctx' = [ctx EXCEPT !.cancelled = TRUE]
    /\ UNCHANGED <<gen, published>>

Publish ==
    /\ (~ctx.failed \/ Fault = "publish_failed") /\ ctx.read = 0
    /\ ~ctx.cancelled \/ Fault = "cancel"
    /\ \/ ctx.phase = "finalized"
       \/ (Fault = "early_publish" /\ ctx.phase = "combined" /\ ctx.input = {})
       \/ (Fault = "publish_failed" /\ ctx.failed)
    /\ ~Ready(gen) \/ (Fault = "duplicate" /\ published[gen].count = 1)
    /\ published' = [published EXCEPT ![gen].count = @ + 1, ![gen].image = Image]
    /\ UNCHANGED <<gen, ctx>>

\* Serial open, parallel probe and multiplicity preparation share this gate.
Probe(g) ==
    /\ Active
    /\ ctx.phase = "finalized" \/ (Fault = "probe_build" /\ ctx.phase = "build")
    /\ g = gen \/ Fault = "stale"
    /\ Ready(g) \/ Fault = "early_read" \/ (Fault = "probe_build" /\ ctx.phase = "build")
    /\ ctx' = [ctx EXCEPT !.read = g]
    /\ UNCHANGED <<gen, published>>

\* Re-enter the same region after all old tasks have joined or been stopped.
Reenter ==
    /\ ~Active /\ gen < MaxGeneration
    /\ gen' = gen + 1
    /\ \E input \in SUBSET Workers : ctx' = Fresh(input)
    /\ UNCHANGED published

Finished == ~Active /\ gen = MaxGeneration
Next ==
    \/ \E w \in Workers : Return(w) \/ Spill(w) \/ FinishBucket(w)
    \/ JoinWorkers \/ Combine \/ Finalize \/ Fail \/ Cancel \/ Publish
    \/ \E g \in 1..gen : Probe(g)
    \/ Reenter
    \/ Finished /\ UNCHANGED vars

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

\* All successful paths are bounded: each worker returns once, each
\* bucket spills at most once and each generation advances only forward.
\* Exclude the failure actions, then separately exclude worker errors.
NoAbort == Next /\ ~Cancel /\ ~Fail
Success == NoAbort /\ (WithStatus("error")' = {})
NoAbortSpec == Init /\ [][NoAbort]_vars /\ WF_vars(NoAbort)
SuccessSpec == Init /\ [][Success]_vars /\ WF_vars(Success)
FinalRead == <>(gen = MaxGeneration /\ ctx.read = gen /\ Ready(gen))

DoneAfterSuccess ==
    ctx.phase # "build" => WithStatus("running") = {} /\ WithStatus("error") = {}
FinalizedBeforeReady == Ready(gen) => ctx.phase = "finalized"
NoFailedPublication == (ctx.cancelled \/ ctx.failed) => ~Ready(gen)
PublishedOnce == \A g \in 1..MaxGeneration : published[g].count <= 1
CompleteImage ==
    Ready(gen) => /\ ctx.pending = {}
                  /\ ctx.resident \cap ctx.sealed = {}
                  /\ Image = ctx.input /\ published[gen].image = Image
ReadyBeforeProbe == ctx.read = 0 \/ Ready(ctx.read)
SameGeneration == ctx.read = 0 \/ ctx.read = gen
EventuallyFinished == <>Finished
=============================================================================
