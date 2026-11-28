# BagKernelsB results

Scope: the 50 fixed Goals in `BagKernels` for `RotationCycle`, `EdgeDegrees`, `RepeatedSlices`, `DeletedOrdinals`, `CoGroup`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_BagKernels_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **49 PROVEN, 1 REFUTED**.

## RotationCycle

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.RangePerCycle.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_RangePerCycle.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.DistinctOutput.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_DistinctOutput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.FilteredMoment.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_FilteredMoment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.OrderStatistic.Goal` | REFUTED | Refuted in `Goal_BagKernels_RotationCycle_OrderStatistic.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.JoinFanout.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_JoinFanout.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.AntiRevenue.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_AntiRevenue.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.SelfPairs.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_SelfPairs.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.IntersectAll.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_IntersectAll.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.OuterWeight.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_OuterWeight.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle.CompleteTurns.Goal` | PROVEN | Proved in `Goal_BagKernels_RotationCycle_CompleteTurns.lean` (registered in `AllGoalProofs.lean`). |

## EdgeDegrees

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.CutWeight.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_CutWeight.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.DistinctOutput.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_DistinctOutput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.FilteredMoment.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_FilteredMoment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.OrderStatistic.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_OrderStatistic.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.JoinFanout.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_JoinFanout.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.AntiRevenue.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_AntiRevenue.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.SelfPairs.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_SelfPairs.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.IntersectAll.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_IntersectAll.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.OuterWeight.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_OuterWeight.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees.LoopDegree.Goal` | PROVEN | Proved in `Goal_BagKernels_EdgeDegrees_LoopDegree.lean` (registered in `AllGoalProofs.lean`). |

## RepeatedSlices

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.AppendedSuffixes.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_AppendedSuffixes.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.DistinctOutput.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_DistinctOutput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.FilteredMoment.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_FilteredMoment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.OrderStatistic.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_OrderStatistic.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.JoinFanout.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_JoinFanout.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.AntiRevenue.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_AntiRevenue.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.SelfPairs.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_SelfPairs.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.IntersectAll.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_IntersectAll.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.OuterWeight.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_OuterWeight.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices.TriangularSize.Goal` | PROVEN | Proved in `Goal_BagKernels_RepeatedSlices_TriangularSize.lean` (registered in `AllGoalProofs.lean`). |

## DeletedOrdinals

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.PrefixOfLive.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_PrefixOfLive.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.DistinctOutput.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_DistinctOutput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.FilteredMoment.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_FilteredMoment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.OrderStatistic.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_OrderStatistic.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.JoinFanout.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_JoinFanout.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.AntiRevenue.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_AntiRevenue.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.SelfPairs.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_SelfPairs.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.IntersectAll.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_IntersectAll.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.OuterWeight.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_OuterWeight.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals.DeleteFootprint.Goal` | PROVEN | Proved in `Goal_BagKernels_DeletedOrdinals_DeleteFootprint.lean` (registered in `AllGoalProofs.lean`). |

## CoGroup

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.SharedProbe.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_SharedProbe.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.DistinctOutput.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_DistinctOutput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.FilteredMoment.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_FilteredMoment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.OrderStatistic.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_OrderStatistic.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.JoinFanout.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_JoinFanout.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.AntiRevenue.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_AntiRevenue.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.SelfPairs.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_SelfPairs.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.IntersectAll.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_IntersectAll.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.OuterWeight.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_OuterWeight.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup.BuildSwap.Goal` | PROVEN | Proved in `Goal_BagKernels_CoGroup_BuildSwap.lean` (registered in `AllGoalProofs.lean`). |
