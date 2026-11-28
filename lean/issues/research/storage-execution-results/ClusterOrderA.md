# ClusterOrderA results

Scope: the 50 fixed Goals in `ClusterOrder` for `Lexicographic`, `AttributeFirst`, `Interleaved`, `GrayPair`, `Diagonal`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_ClusterOrder_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **45 PROVEN, 5 REFUTED**.

## Lexicographic

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.StreamingFrequency.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_StreamingFrequency.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_Lexicographic_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.PrimaryRuns.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Lexicographic_PrimaryRuns.lean` (registered in `AllGoalProofs.lean`). |

## AttributeFirst

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.AttributeCut.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_AttributeCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_AttributeFirst_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.AttributeRuns.Goal` | PROVEN | Proved in `Goal_ClusterOrder_AttributeFirst_AttributeRuns.lean` (registered in `AllGoalProofs.lean`). |

## Interleaved

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.SquareTile.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_SquareTile.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_Interleaved_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved.QuadrantPrefix.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Interleaved_QuadrantPrefix.lean` (registered in `AllGoalProofs.lean`). |

## GrayPair

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.NeighborMask.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_NeighborMask.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_GrayPair_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.GrayPair.AdjacentGray.Goal` | PROVEN | Proved in `Goal_ClusterOrder_GrayPair_AdjacentGray.lean` (registered in `AllGoalProofs.lean`). |

## Diagonal

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.TriangularPrefix.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_TriangularPrefix.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_Diagonal_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Diagonal.EqualSumRuns.Goal` | PROVEN | Proved in `Goal_ClusterOrder_Diagonal_EqualSumRuns.lean` (registered in `AllGoalProofs.lean`). |
