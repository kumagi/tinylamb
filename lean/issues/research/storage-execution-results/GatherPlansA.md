# GatherPlansA results

Scope: the 50 fixed Goals in `GatherPlans` for `Contiguous`, `Sector`, `MirrorZones`, `CodecRestarts`, `TwoTier`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_GatherPlans_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **50 PROVEN, 0 REFUTED**.

## Contiguous

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.PositiveGapRule.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_PositiveGapRule.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous.BridgeGap.Goal` | PROVEN | Proved in `Goal_GatherPlans_Contiguous_BridgeGap.lean` (registered in `AllGoalProofs.lean`). |

## Sector

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.DistinctSectorFloor.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_DistinctSectorFloor.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector.OneSector.Goal` | PROVEN | Proved in `Goal_GatherPlans_Sector_OneSector.lean` (registered in `AllGoalProofs.lean`). |

## MirrorZones

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.JumpUnprofitable.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_JumpUnprofitable.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.MirrorZones.BoundaryTax.Goal` | PROVEN | Proved in `Goal_GatherPlans_MirrorZones_BoundaryTax.lean` (registered in `AllGoalProofs.lean`). |

## CodecRestarts

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.SharedRestart.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_SharedRestart.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts.PointDecode.Goal` | PROVEN | Proved in `Goal_GatherPlans_CodecRestarts_PointDecode.lean` (registered in `AllGoalProofs.lean`). |

## TwoTier

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.SplitAtTemperature.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_SplitAtTemperature.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TwoTier.HotTail.Goal` | PROVEN | Proved in `Goal_GatherPlans_TwoTier_HotTail.lean` (registered in `AllGoalProofs.lean`). |
