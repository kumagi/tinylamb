-------------------------- MODULE JitAsyncTierUp --------------------------
(***************************************************************************)
(* M12 asynchronous JIT tier-up protocol for a single lazy variant slot    *)
(* (`expression/jit.cpp` `JitInt64Kernels::Impl` +                         *)
(*  `common/parallel_work.cpp` `BackgroundTaskPool`).                      *)
(*                                                                         *)
(* Design:                                                                 *)
(*  1. Query threads missing a compiled variant execute Tier C0            *)
(*     immediately and submit at most one in-flight background job via     *)
(*     atomic `inFlight` (`variant_in_flight`).                            *)
(*  2. Compilation runs under `variant_mu_` with double-checked            *)
(*     `fnPublished`, `exiting`, and `failedEpoch` (epoch sampled BEFORE   *)
(*     compile so a concurrent `g_jit_reclaim_epoch` bump never latches a  *)
(*     stale transient failure at the newer epoch).                        *)
(*  3. The owning `CompiledModuleHandle` (`handleReady`) is stored BEFORE  *)
(*     `fnPublished` (`release` store), so every reader observing a        *)
(*     non-null function pointer sees an intact backing handle.            *)
(*  4. `inFlight` is cleared only AFTER the background worker finishes     *)
(*     `EnsureVariant` and releases `variant_mu_`.                         *)
(*  5. Process shutdown sets `exiting`, drops unstarted queued tasks, and  *)
(*     joins all active background workers (`stopped`) before flushing     *)
(*     `JitStatsRegistry`.                                                 *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    QueryThreads,
    BgWorkers,
    MaxEpoch,
    Fault

VARIABLES
    epoch, handleReady, fnPublished, inFlight, failedEpoch,
    queued, bgState, bgEpoch, qState, mutexOwner,
    exiting, stopped, badStaleLatch, successCompiles

vars == <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
          queued, bgState, bgEpoch, qState, mutexOwner,
          exiting, stopped, badStaleLatch, successCompiles>>

PermFail == MaxEpoch + 1

BgStates == {"idle", "popped", "locked", "compiled", "failed", "done"}
QueryStates == {"idle", "running_jit", "sync_locked", "sync_compiled"}

FailureSuppressed == failedEpoch = PermFail \/ failedEpoch = epoch

ActiveBg == {b \in BgWorkers : bgState[b] /= "idle"}

TypeOK ==
    /\ epoch \in 1..MaxEpoch
    /\ handleReady \in BOOLEAN
    /\ fnPublished \in BOOLEAN
    /\ inFlight \in BOOLEAN
    /\ failedEpoch \in 0..PermFail
    /\ queued \in 0..2
    /\ bgState \in [BgWorkers -> BgStates]
    /\ bgEpoch \in [BgWorkers -> 0..MaxEpoch]
    /\ qState \in [QueryThreads -> QueryStates]
    /\ mutexOwner \in ({0} \cup QueryThreads \cup BgWorkers)
    /\ exiting \in BOOLEAN
    /\ stopped \in BOOLEAN
    /\ badStaleLatch \in BOOLEAN
    /\ successCompiles \in 0..4

Init ==
    /\ epoch = 1
    /\ handleReady = FALSE
    /\ fnPublished = FALSE
    /\ inFlight = FALSE
    /\ failedEpoch = 0
    /\ queued = 0
    /\ bgState = [b \in BgWorkers |-> "idle"]
    /\ bgEpoch = [b \in BgWorkers |-> 0]
    /\ qState = [q \in QueryThreads |-> "idle"]
    /\ mutexOwner = 0
    /\ exiting = FALSE
    /\ stopped = FALSE
    /\ badStaleLatch = FALSE
    /\ successCompiles = 0

QueryStartExec(q) ==
    /\ qState[q] = "idle"
    /\ fnPublished
    /\ qState' = [qState EXCEPT ![q] = "running_jit"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgState, bgEpoch, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

QueryEndExec(q) ==
    /\ qState[q] = "running_jit"
    /\ qState' = [qState EXCEPT ![q] = "idle"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgState, bgEpoch, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

QueryScheduleAsync(q) ==
    /\ qState[q] = "idle"
    /\ ~exiting
    /\ ~fnPublished
    /\ ~FailureSuppressed
    /\ (Fault /= "duplicate_submit" => ~inFlight)
    /\ queued < 2
    /\ inFlight' = TRUE
    /\ queued' = queued + 1
    /\ UNCHANGED <<epoch, handleReady, fnPublished, failedEpoch,
                   bgState, bgEpoch, qState, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

QuerySyncLock(q) ==
    /\ qState[q] = "idle"
    /\ ~exiting
    /\ ~fnPublished
    /\ ~FailureSuppressed
    /\ mutexOwner = 0
    /\ mutexOwner' = q
    /\ qState' = [qState EXCEPT ![q] = "sync_locked"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgState, bgEpoch,
                   exiting, stopped, badStaleLatch, successCompiles>>

QuerySyncCompileOk(q) ==
    /\ qState[q] = "sync_locked"
    /\ ~exiting
    /\ ~fnPublished
    /\ ~FailureSuppressed
    /\ qState' = [qState EXCEPT ![q] = "sync_compiled"]
    /\ successCompiles' = successCompiles + 1
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgState, bgEpoch, mutexOwner,
                   exiting, stopped, badStaleLatch>>

QuerySyncPublish(q) ==
    /\ qState[q] = "sync_compiled"
    /\ handleReady' = TRUE
    /\ fnPublished' = TRUE
    /\ failedEpoch' = 0
    /\ mutexOwner' = 0
    /\ qState' = [qState EXCEPT ![q] = "idle"]
    /\ UNCHANGED <<epoch, inFlight, queued, bgState, bgEpoch,
                   exiting, stopped, badStaleLatch, successCompiles>>

QuerySyncBail(q) ==
    /\ qState[q] = "sync_locked"
    /\ (exiting \/ fnPublished \/ FailureSuppressed)
    /\ mutexOwner' = 0
    /\ qState' = [qState EXCEPT ![q] = "idle"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgState, bgEpoch,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgPop(b) ==
    /\ bgState[b] = "idle"
    /\ ~exiting
    /\ queued > 0
    /\ queued' = queued - 1
    /\ bgState' = [bgState EXCEPT ![b] = "popped"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   bgEpoch, qState, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgSkipExiting(b) ==
    /\ bgState[b] = "popped"
    /\ exiting
    /\ bgState' = [bgState EXCEPT ![b] = "done"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgEpoch, qState, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgLock(b) ==
    /\ bgState[b] = "popped"
    /\ ~exiting
    /\ mutexOwner = 0
    /\ mutexOwner' = b
    /\ bgState' = [bgState EXCEPT ![b] = "locked"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgEpoch, qState,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgBailLocked(b) ==
    /\ bgState[b] = "locked"
    /\ (exiting \/ fnPublished \/ FailureSuppressed)
    /\ mutexOwner' = 0
    /\ bgState' = [bgState EXCEPT ![b] = "done"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgEpoch, qState,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgCompileOk(b) ==
    /\ bgState[b] = "locked"
    /\ ~exiting
    /\ ~fnPublished
    /\ ~FailureSuppressed
    /\ bgEpoch' = [bgEpoch EXCEPT ![b] = epoch]
    /\ bgState' = [bgState EXCEPT ![b] = "compiled"]
    /\ successCompiles' = successCompiles + 1
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, qState, mutexOwner,
                   exiting, stopped, badStaleLatch>>

BgCompileTransientFail(b) ==
    /\ bgState[b] = "locked"
    /\ ~exiting
    /\ ~fnPublished
    /\ ~FailureSuppressed
    /\ bgEpoch' = [bgEpoch EXCEPT ![b] = epoch]
    /\ bgState' = [bgState EXCEPT ![b] = "failed"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, qState, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgClearEarly(b) ==
    /\ Fault = "reenter_before_clear"
    /\ bgState[b] = "locked"
    /\ inFlight
    /\ inFlight' = FALSE
    /\ UNCHANGED <<epoch, handleReady, fnPublished, failedEpoch,
                   queued, bgState, bgEpoch, qState, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgStoreHandle(b) ==
    /\ bgState[b] = "compiled"
    /\ ~handleReady
    /\ handleReady' = TRUE
    /\ UNCHANGED <<epoch, fnPublished, inFlight, failedEpoch,
                   queued, bgState, bgEpoch, qState, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgPublishFn(b) ==
    /\ bgState[b] = "compiled"
    /\ (Fault /= "publish_before_handle" => handleReady)
    /\ fnPublished' = TRUE
    /\ failedEpoch' = 0
    /\ mutexOwner' = 0
    /\ bgState' = [bgState EXCEPT ![b] = "done"]
    /\ UNCHANGED <<epoch, handleReady, inFlight, queued, bgEpoch, qState,
                   exiting, stopped, badStaleLatch, successCompiles>>

BgRecordTransientFail(b) ==
    /\ bgState[b] = "failed"
    /\ LET written == IF Fault = "stale_failure_latch" THEN epoch ELSE bgEpoch[b]
       IN /\ failedEpoch' = written
          /\ badStaleLatch' = (badStaleLatch \/ written > bgEpoch[b])
    /\ mutexOwner' = 0
    /\ bgState' = [bgState EXCEPT ![b] = "done"]
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight,
                   queued, bgEpoch, qState,
                   exiting, stopped, successCompiles>>

BgFinish(b) ==
    /\ bgState[b] = "done"
    /\ bgState' = [bgState EXCEPT ![b] = "idle"]
    /\ bgEpoch' = [bgEpoch EXCEPT ![b] = 0]
    /\ inFlight' = FALSE
    /\ UNCHANGED <<epoch, handleReady, fnPublished, failedEpoch,
                   queued, qState, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

BumpEpoch ==
    /\ epoch < MaxEpoch
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgState, bgEpoch, qState, mutexOwner,
                   exiting, stopped, badStaleLatch, successCompiles>>

BeginShutdown ==
    /\ ~exiting
    /\ exiting' = TRUE
    /\ queued' = 0
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   bgState, bgEpoch, qState, mutexOwner,
                   stopped, badStaleLatch, successCompiles>>

FinishShutdown ==
    /\ exiting
    /\ ~stopped
    /\ (Fault /= "shutdown_race" => ActiveBg = {})
    /\ stopped' = TRUE
    /\ UNCHANGED <<epoch, handleReady, fnPublished, inFlight, failedEpoch,
                   queued, bgState, bgEpoch, qState, mutexOwner,
                   exiting, badStaleLatch, successCompiles>>

Terminated ==
    /\ stopped
    /\ ActiveBg = {}
    /\ \A q \in QueryThreads : qState[q] = "idle"
    /\ UNCHANGED vars

Next ==
    \/ BumpEpoch
    \/ BeginShutdown
    \/ FinishShutdown
    \/ Terminated
    \/ \E q \in QueryThreads :
        \/ QueryStartExec(q)
        \/ QueryEndExec(q)
        \/ QueryScheduleAsync(q)
        \/ QuerySyncLock(q)
        \/ QuerySyncCompileOk(q)
        \/ QuerySyncPublish(q)
        \/ QuerySyncBail(q)
    \/ \E b \in BgWorkers :
        \/ BgPop(b)
        \/ BgSkipExiting(b)
        \/ BgLock(b)
        \/ BgBailLocked(b)
        \/ BgCompileOk(b)
        \/ BgCompileTransientFail(b)
        \/ BgClearEarly(b)
        \/ BgStoreHandle(b)
        \/ BgPublishFn(b)
        \/ BgRecordTransientFail(b)
        \/ BgFinish(b)

Spec == Init /\ [][Next]_vars

HandleBeforeFn == fnPublished => handleReady

ExecUsesPublishedFn ==
    \A q \in QueryThreads :
        qState[q] = "running_jit" => (fnPublished /\ handleReady)

SingleFlightQueue == queued + Cardinality(ActiveBg) <= 1

InFlightCoversWork == (queued > 0 \/ ActiveBg /= {}) => inFlight

CompiledAtMostOnce == successCompiles <= 1

NoStaleFailureLatch == ~badStaleLatch

QuiescentShutdown == stopped => (ActiveBg = {} /\ queued = 0)
=============================================================================
