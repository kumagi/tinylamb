--------------------------- MODULE FlockExchange ---------------------------
(***************************************************************************)
(* Distributed gRPC shuffle/exchange coordination and attempt fencing      *)
(* (cloud/flock/flock_coordinator.cpp, cloud/flock/flock_node.cpp,         *)
(* cloud/flock/flock_exchange.cpp).                                        *)
(*                                                                         *)
(* Design:                                                                 *)
(*  1. Coordinator pushes SetTopology to all ranks before dispatching any  *)
(*     ExecuteQuery RPC (RequireTopologySync = TRUE).                      *)
(*  2. Each query attempt allocates a fresh monotonic attempt id. Every    *)
(*     ExchangePacket carries (attempt, src_rank, is_end, payload), and    *)
(*     FlockExchange routes packets into ChannelKey{attempt, channel} boxes*)
(*     so late packets from an aborted/retried attempt never contaminate   *)
(*     a newer attempt (FenceByAttempt = TRUE).                            *)
(*  3. A rank succeeds only after receiving END markers from every peer    *)
(*     rank (RequireAllRanks = TRUE).                                      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Ranks, MaxAttempt,
    FenceByAttempt,       \* FALSE lets stale packets enter the active attempt box
    RequireTopologySync,  \* FALSE dispatches ExecuteQuery before SetTopology completes
    RequireAllRanks       \* FALSE lets a rank finish without all peers' END markers

VARIABLES
    topoReady, curAttempt, coordState,
    rankAttempt, rankDone, net, delivered, endedFrom,
    badAttemptPkt, badTopoStart

vars == <<topoReady, curAttempt, coordState, rankAttempt, rankDone, net, delivered, endedFrom, badAttemptPkt, badTopoStart>>

ExpectedPeers(r) == Ranks \ {r}

Init ==
    /\ topoReady = [r \in Ranks |-> FALSE]
    /\ curAttempt = 0
    /\ coordState = [a \in 1..MaxAttempt |-> "idle"]
    /\ rankAttempt = [r \in Ranks |-> 0]
    /\ rankDone = [r \in Ranks |-> FALSE]
    /\ net = {}
    /\ delivered = [r \in Ranks |-> [a \in 1..MaxAttempt |-> {}]]
    /\ endedFrom = [r \in Ranks |-> [a \in 1..MaxAttempt |-> {}]]
    /\ badAttemptPkt = FALSE
    /\ badTopoStart = FALSE

SyncTopology(r) ==
    /\ ~topoReady[r]
    /\ topoReady' = [topoReady EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<curAttempt, coordState, rankAttempt, rankDone, net, delivered, endedFrom, badAttemptPkt, badTopoStart>>

AllTopoReady == \A r \in Ranks : topoReady[r]

StartQuery ==
    /\ curAttempt < MaxAttempt
    /\ IF curAttempt = 0 THEN TRUE ELSE coordState[curAttempt] \in {"aborted", "ok"}
    /\ (RequireTopologySync => AllTopoReady)
    /\ LET nextA == curAttempt + 1
       IN /\ curAttempt' = nextA
          /\ coordState' = [coordState EXCEPT ![nextA] = "running"]
          /\ rankAttempt' = [r \in Ranks |-> nextA]
          /\ rankDone' = [r \in Ranks |-> FALSE]
          /\ badTopoStart' = (badTopoStart \/ ~AllTopoReady)
    /\ UNCHANGED <<topoReady, net, delivered, endedFrom, badAttemptPkt>>

CancelOrTimeoutAttempt ==
    /\ curAttempt > 0
    /\ coordState[curAttempt] = "running"
    /\ coordState' = [coordState EXCEPT ![curAttempt] = "aborted"]
    /\ UNCHANGED <<topoReady, curAttempt, rankAttempt, rankDone, net, delivered, endedFrom, badAttemptPkt, badTopoStart>>

SendDataPacket(src, dst) ==
    /\ src /= dst
    /\ rankAttempt[src] > 0
    /\ ~rankDone[src]
    /\ LET a == rankAttempt[src]
           pkt == [attempt |-> a, src |-> src, dst |-> dst, isEnd |-> FALSE]
       IN /\ pkt \notin net
          /\ net' = net \cup {pkt}
    /\ UNCHANGED <<topoReady, curAttempt, coordState, rankAttempt, rankDone, delivered, endedFrom, badAttemptPkt, badTopoStart>>

AllDataQueuedBy(src, a) ==
    \A dst \in Ranks \ {src} :
        [attempt |-> a, src |-> src, dst |-> dst, isEnd |-> FALSE] \in net

SendEndMarkers(src) ==
    /\ rankAttempt[src] > 0
    /\ ~rankDone[src]
    /\ LET a == rankAttempt[src]
       IN /\ AllDataQueuedBy(src, a)
          /\ LET ends == {[attempt |-> a, src |-> src, dst |-> dst, isEnd |-> TRUE] : dst \in ExpectedPeers(src)}
             IN /\ ~(ends \subseteq net)
                /\ net' = net \cup ends
    /\ UNCHANGED <<topoReady, curAttempt, coordState, rankAttempt, rankDone, delivered, endedFrom, badAttemptPkt, badTopoStart>>

DeliverPacket(pkt) ==
    /\ pkt \in net
    \* A gRPC ExchangeStream preserves FIFO order per (attempt, src, dst) stream:
    \* END arrives only after earlier data packets on that same stream.
    /\ (pkt.isEnd => ~(\E d \in net :
            d.attempt = pkt.attempt /\ d.src = pkt.src /\ d.dst = pkt.dst /\ ~d.isEnd))
    /\ LET targetBoxAttempt == IF FenceByAttempt THEN pkt.attempt ELSE rankAttempt[pkt.dst]
       IN /\ targetBoxAttempt > 0
          /\ net' = net \ {pkt}
          /\ IF targetBoxAttempt /= pkt.attempt
             THEN /\ badAttemptPkt' = TRUE
                  /\ UNCHANGED <<delivered, endedFrom>>
             ELSE IF pkt.isEnd
             THEN /\ endedFrom' = [endedFrom EXCEPT ![pkt.dst][targetBoxAttempt] = @ \cup {pkt.src}]
                  /\ UNCHANGED <<delivered, badAttemptPkt>>
             ELSE /\ delivered' = [delivered EXCEPT ![pkt.dst][targetBoxAttempt] = @ \cup {pkt.src}]
                  /\ UNCHANGED <<endedFrom, badAttemptPkt>>
    /\ UNCHANGED <<topoReady, curAttempt, coordState, rankAttempt, rankDone, badTopoStart>>

FinishRank(r) ==
    /\ rankAttempt[r] > 0
    /\ ~rankDone[r]
    /\ LET a == rankAttempt[r]
           peers == ExpectedPeers(r)
       IN /\ AllDataQueuedBy(r, a)
          /\ (\A dst \in peers : [attempt |-> a, src |-> r, dst |-> dst, isEnd |-> TRUE] \in net \/ r \in endedFrom[dst][a])
          /\ (RequireAllRanks => endedFrom[r][a] = peers)
          /\ rankDone' = [rankDone EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<topoReady, curAttempt, coordState, rankAttempt, net, delivered, endedFrom, badAttemptPkt, badTopoStart>>

CompleteQuery ==
    /\ curAttempt > 0
    /\ coordState[curAttempt] = "running"
    /\ \A r \in Ranks : rankDone[r] /\ rankAttempt[r] = curAttempt
    /\ coordState' = [coordState EXCEPT ![curAttempt] = "ok"]
    /\ UNCHANGED <<topoReady, curAttempt, rankAttempt, rankDone, net, delivered, endedFrom, badAttemptPkt, badTopoStart>>

Next ==
    \/ StartQuery \/ CancelOrTimeoutAttempt \/ CompleteQuery
    \/ \E r \in Ranks : SyncTopology(r) \/ SendEndMarkers(r) \/ FinishRank(r)
    \/ \E src, dst \in Ranks : SendDataPacket(src, dst)
    \/ \E pkt \in net : DeliverPacket(pkt)

Spec == Init /\ [][Next]_vars

TopologyReadyBeforeQuery == ~badTopoStart

NoAttemptContamination == ~badAttemptPkt

ShuffleConservation ==
    \A a \in 1..MaxAttempt :
        coordState[a] = "ok" =>
            \A dst \in Ranks :
                delivered[dst][a] = ExpectedPeers(dst) /\ endedFrom[dst][a] = ExpectedPeers(dst)
=============================================================================
