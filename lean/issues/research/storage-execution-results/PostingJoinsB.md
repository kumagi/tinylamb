# PostingJoinsB results

Scope: the 50 fixed Goals in `PostingJoins` for `SharedPrefix`, `Submask`, `ReciprocalPrice`, `ScaledFloor`, `Apart`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_PostingJoins_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **34 PROVEN, 16 REFUTED**.

## SharedPrefix

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.SplitSubtrees.Goal` | PROVEN | Proved in `Goal_PostingJoins_SharedPrefix_SplitSubtrees.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_SharedPrefix_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.OffsetCount.Goal` | PROVEN | Proved in `Goal_PostingJoins_SharedPrefix_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_SharedPrefix_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.LeftMultiplicity.Goal` | PROVEN | Proved in `Goal_PostingJoins_SharedPrefix_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.RepeatedProbe.Goal` | REFUTED | Refuted in `Goal_PostingJoins_SharedPrefix_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.KthMatch.Goal` | REFUTED | Refuted in `Goal_PostingJoins_SharedPrefix_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_SharedPrefix_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.MaskedJoin.Goal` | PROVEN | Proved in `Goal_PostingJoins_SharedPrefix_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.ExactAtLeaf.Goal` | PROVEN | Proved in `Goal_PostingJoins_SharedPrefix_ExactAtLeaf.lean` (registered in `AllGoalProofs.lean`). |

## Submask

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.DistinctPostings.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_DistinctPostings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.OffsetCount.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.LeftMultiplicity.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.RepeatedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.KthMatch.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.MaskedJoin.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.ZeroMask.Goal` | PROVEN | Proved in `Goal_PostingJoins_Submask_ZeroMask.lean` (registered in `AllGoalProofs.lean`). |

## ReciprocalPrice

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.MonotoneProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_ReciprocalPrice_MonotoneProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_ReciprocalPrice_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.OffsetCount.Goal` | REFUTED | Refuted in `Goal_PostingJoins_ReciprocalPrice_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_ReciprocalPrice_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.LeftMultiplicity.Goal` | PROVEN | Proved in `Goal_PostingJoins_ReciprocalPrice_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.RepeatedProbe.Goal` | REFUTED | Refuted in `Goal_PostingJoins_ReciprocalPrice_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.KthMatch.Goal` | REFUTED | Refuted in `Goal_PostingJoins_ReciprocalPrice_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_ReciprocalPrice_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.MaskedJoin.Goal` | REFUTED | Refuted in `Goal_PostingJoins_ReciprocalPrice_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.FreeItem.Goal` | REFUTED | Refuted in `Goal_PostingJoins_ReciprocalPrice_FreeItem.lean` (registered in `AllGoalProofs.lean`). |

## ScaledFloor

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.PartitionDomain.Goal` | PROVEN | Proved in `Goal_PostingJoins_ScaledFloor_PartitionDomain.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_ScaledFloor_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.OffsetCount.Goal` | REFUTED | Refuted in `Goal_PostingJoins_ScaledFloor_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_ScaledFloor_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.LeftMultiplicity.Goal` | PROVEN | Proved in `Goal_PostingJoins_ScaledFloor_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.RepeatedProbe.Goal` | REFUTED | Refuted in `Goal_PostingJoins_ScaledFloor_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.KthMatch.Goal` | REFUTED | Refuted in `Goal_PostingJoins_ScaledFloor_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_ScaledFloor_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.MaskedJoin.Goal` | PROVEN | Proved in `Goal_PostingJoins_ScaledFloor_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor.BucketWidth.Goal` | PROVEN | Proved in `Goal_PostingJoins_ScaledFloor_BucketWidth.lean` (registered in `AllGoalProofs.lean`). |

## Apart

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.ZeroSlack.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Apart_ZeroSlack.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.OrderedProbe.Goal` | PROVEN | Proved in `Goal_PostingJoins_Apart_OrderedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.OffsetCount.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Apart_OffsetCount.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.IntegralSum.Goal` | PROVEN | Proved in `Goal_PostingJoins_Apart_IntegralSum.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.LeftMultiplicity.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Apart_LeftMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.RepeatedProbe.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Apart_RepeatedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.KthMatch.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Apart_KthMatch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.PruneExtent.Goal` | PROVEN | Proved in `Goal_PostingJoins_Apart_PruneExtent.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.MaskedJoin.Goal` | PROVEN | Proved in `Goal_PostingJoins_Apart_MaskedJoin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.ComplementMass.Goal` | REFUTED | Refuted in `Goal_PostingJoins_Apart_ComplementMass.lean` (registered in `AllGoalProofs.lean`). |
