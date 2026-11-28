# ClusterOrderB results

Scope: the 50 fixed Goals in `ClusterOrder` for `UnorderedPair`, `RatioClass`, `PowerBucket`, `DyadicTile`, `XorClass`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_ClusterOrder_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **45 PROVEN, 5 REFUTED**.

## UnorderedPair

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.SymmetricMultiplicity.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_SymmetricMultiplicity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_UnorderedPair_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair.OrientationTies.Goal` | PROVEN | Proved in `Goal_ClusterOrder_UnorderedPair_OrientationTies.lean` (registered in `AllGoalProofs.lean`). |

## RatioClass

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.EquivalentDenominators.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_EquivalentDenominators.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_RatioClass_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.RatioClass.Reconstruction.Goal` | PROVEN | Proved in `Goal_ClusterOrder_RatioClass_Reconstruction.lean` (registered in `AllGoalProofs.lean`). |

## PowerBucket

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.DenseBitBounds.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_DenseBitBounds.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_PowerBucket_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket.WidthRunCount.Goal` | PROVEN | Proved in `Goal_ClusterOrder_PowerBucket_WidthRunCount.lean` (registered in `AllGoalProofs.lean`). |

## DyadicTile

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.TileBijection.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_TileBijection.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_DyadicTile_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.DyadicTile.TileDecode.Goal` | PROVEN | Proved in `Goal_ClusterOrder_DyadicTile_TileDecode.lean` (registered in `AllGoalProofs.lean`). |

## XorClass

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.ZeroClass.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_ZeroClass.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.LateGather.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_LateGather.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.StableLimit.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_StableLimit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.SharedDelete.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_SharedDelete.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.PayloadAlignment.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_PayloadAlignment.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.SidecarBudget.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_SidecarBudget.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.PatchByOrdinal.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_PatchByOrdinal.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.MergeShards.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_MergeShards.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.TwoColumnWin.Goal` | REFUTED | Refuted in `Goal_ClusterOrder_XorClass_TwoColumnWin.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.XorClass.DecodeRight.Goal` | PROVEN | Proved in `Goal_ClusterOrder_XorClass_DecodeRight.lean` (registered in `AllGoalProofs.lean`). |
