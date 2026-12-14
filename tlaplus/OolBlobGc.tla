------------------------------ MODULE OolBlobGc ------------------------------
(***************************************************************************)
(* Out-of-line blob store GC vs concurrent MVCC writers, readers & crashes *)
(* (database/database.cpp: CollectOutOfLineGarbage, DB-01, STOR-001/002).  *)
(*                                                                         *)
(* Writers stage values into unsealed segments, advance commit_epoch_, and *)
(* promote prior heap references into MVCC version chains.                 *)
(*                                                                         *)
(* Design: CollectOutOfLineGarbage captures gc_cutoff_epoch before         *)
(* scanning heap tables (CommittedPacked), scans live MVCC version images  *)
(* AFTER the table scan (PostScanMvcc = TRUE, closing DB-01 TOCTOU),       *)
(* preserves any blob created after cutoff_epoch (UseCutoffEpoch = TRUE),  *)
(* seals segments before CompactForGc evaluates them, writes a durable     *)
(* checkpoint before unlinking dead segments (UnlinkAfterCkpt = TRUE), and *)
(* never unlinks any pinned segment (CheckPins = TRUE).                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Keys, Vals, Segs, MaxEpoch,
    PostScanMvcc,     \* FALSE scans MVCC only before heap scan (DB-01 TOCTOU)
    UseCutoffEpoch,   \* FALSE ignores gc_cutoff_epoch during CompactForGc
    UnlinkAfterCkpt,  \* FALSE unlinks dead segments before WriteCheckpoint
    CheckPins         \* FALSE unlinks segments still held by generation pins

VARIABLES epoch, segs, valEpoch, heap, mvcc, ckptVals, pins, gc

vars == <<epoch, segs, valEpoch, heap, mvcc, ckptVals, pins, gc>>

AllLiveVals ==
    ({heap[k] : k \in Keys} \ {"none"}) \cup UNION {mvcc[k] : k \in Keys}

InAnyExistingSeg(v) == \E s \in Segs : segs[s].exists /\ v \in segs[s].vals

FreeSegs == {s \in Segs : ~segs[s].exists /\ segs[s].vals = {}}

Init ==
    /\ epoch = 1
    /\ segs = [s \in Segs |-> [exists |-> FALSE, sealed |-> FALSE, vals |-> {}]]
    /\ valEpoch = [v \in Vals |-> 0]
    /\ heap = [k \in Keys |-> "none"]
    /\ mvcc = [k \in Keys |-> {}]
    /\ ckptVals = {}
    /\ pins = {}
    /\ gc = [phase |-> "idle", cutoff |-> 0, live |-> {}, reclaimable |-> {}]

(* Concurrent writer appends blob v to an unsealed or fresh segment s,
   moving any prior heap blob into mvcc[k] and advancing commit_epoch_. *)
WriterUpdate(k, v, s) ==
    /\ epoch < MaxEpoch
    /\ valEpoch[v] = 0
    /\ ((segs[s].exists /\ ~segs[s].sealed) \/ s \in FreeSegs)
    /\ LET old == heap[k] IN
       /\ heap' = [heap EXCEPT ![k] = v]
       /\ mvcc' = IF old = "none" THEN mvcc ELSE [mvcc EXCEPT ![k] = @ \cup {old}]
    /\ segs' = [segs EXCEPT ![s] = [exists |-> TRUE, sealed |-> FALSE, vals |-> @.vals \cup {v}]]
    /\ valEpoch' = [valEpoch EXCEPT ![v] = epoch + 1]
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<ckptVals, pins, gc>>

(* MVCC version GC retires an old blob reference once no reader needs it. *)
DropMvccRef(k, v) ==
    /\ v \in mvcc[k]
    /\ mvcc' = [mvcc EXCEPT ![k] = @ \ {v}]
    /\ UNCHANGED <<epoch, segs, valEpoch, heap, ckptVals, pins, gc>>

(* Reader pins all currently existing segments while reading blobs. *)
AcquirePin ==
    /\ LET active == {s \in Segs : segs[s].exists} IN
       /\ active /= {}
       /\ pins' = pins \cup active
    /\ UNCHANGED <<epoch, segs, valEpoch, heap, mvcc, ckptVals, gc>>

ReleasePin(s) ==
    /\ s \in pins
    /\ pins' = pins \ {s}
    /\ UNCHANGED <<epoch, segs, valEpoch, heap, mvcc, ckptVals, gc>>

GcBegin ==
    /\ gc.phase = "idle"
    /\ gc' = [phase |-> IF PostScanMvcc THEN "captured" ELSE "pre_mvcc",
              cutoff |-> epoch, live |-> {}, reclaimable |-> {}]
    /\ UNCHANGED <<epoch, segs, valEpoch, heap, mvcc, ckptVals, pins>>

GcPreScanMvcc ==
    /\ gc.phase = "pre_mvcc"
    /\ gc' = [gc EXCEPT !.phase = "captured", !.live = UNION {mvcc[k] : k \in Keys}]
    /\ UNCHANGED <<epoch, segs, valEpoch, heap, mvcc, ckptVals, pins>>

GcScanTables ==
    /\ gc.phase = "captured"
    /\ gc' = [gc EXCEPT
              !.phase = IF PostScanMvcc THEN "scanned_tables" ELSE "ready_compact",
              !.live = @ \cup ({heap[k] : k \in Keys} \ {"none"})]
    /\ UNCHANGED <<epoch, segs, valEpoch, heap, mvcc, ckptVals, pins>>

GcPostScanMvcc ==
    /\ gc.phase = "scanned_tables"
    /\ gc' = [gc EXCEPT
              !.phase = "ready_compact",
              !.live = @ \cup UNION {mvcc[k] : k \in Keys}]
    /\ UNCHANGED <<epoch, segs, valEpoch, heap, mvcc, ckptVals, pins>>

(* CompactForGc seals current segments, preserves gc.live and blobs committed
   after gc.cutoff, and marks dead sealed segments as reclaimable. *)
GcCompact ==
    /\ gc.phase = "ready_compact"
    /\ LET keep == gc.live \cup (IF UseCutoffEpoch
                                 THEN {v \in Vals : valEpoch[v] > gc.cutoff}
                                 ELSE {})
           deadSegs == {s \in Segs : segs[s].exists /\ (\A v \in segs[s].vals : v \notin keep)}
       IN /\ segs' = [s \in Segs |-> IF segs[s].exists THEN [segs[s] EXCEPT !.sealed = TRUE] ELSE segs[s]]
          /\ gc' = [gc EXCEPT !.phase = IF UnlinkAfterCkpt THEN "compacted" ELSE "unlinking",
                              !.reclaimable = deadSegs]
    /\ UNCHANGED <<epoch, valEpoch, heap, mvcc, ckptVals, pins>>

GcCheckpoint ==
    /\ gc.phase \in {"compacted", "done_unlink"}
    /\ ckptVals' = ({heap[k] : k \in Keys} \ {"none"})
    /\ gc' = [gc EXCEPT !.phase = IF UnlinkAfterCkpt THEN "unlinking" ELSE "idle",
                        !.reclaimable = IF UnlinkAfterCkpt THEN @ ELSE {}]
    /\ UNCHANGED <<epoch, segs, valEpoch, heap, mvcc, pins>>

GcUnlink ==
    /\ gc.phase = "unlinking"
    /\ LET toDrop == IF CheckPins THEN gc.reclaimable \ pins ELSE gc.reclaimable IN
       /\ segs' = [s \in Segs |-> IF s \in toDrop
                                   THEN [exists |-> FALSE, sealed |-> FALSE, vals |-> {}]
                                   ELSE segs[s]]
       /\ gc' = [gc EXCEPT !.phase = IF UnlinkAfterCkpt THEN "idle" ELSE "done_unlink",
                           !.reclaimable = {}]
    /\ UNCHANGED <<epoch, valEpoch, heap, mvcc, ckptVals, pins>>

Next ==
    \/ AcquirePin \/ GcBegin \/ GcPreScanMvcc \/ GcScanTables
    \/ GcPostScanMvcc \/ GcCompact \/ GcCheckpoint \/ GcUnlink
    \/ \E k \in Keys, v \in Vals, s \in Segs : WriterUpdate(k, v, s)
    \/ \E k \in Keys, v \in Vals : DropMvccRef(k, v)
    \/ \E s \in Segs : ReleasePin(s)

Spec == Init /\ [][Next]_vars

LiveBlobsExist == \A v \in AllLiveVals : InAnyExistingSeg(v)
CkptBlobsExist == \A v \in ckptVals : InAnyExistingSeg(v)
PinnedSegsExist == \A s \in pins : segs[s].exists
=============================================================================
