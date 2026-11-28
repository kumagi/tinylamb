# GatherPlansB results

Scope: the 50 fixed Goals in `GatherPlans` for `ObjectRanges`, `StripedWorkers`, `QuadraticDecode`, `DictionaryFault`, `TieredPrefetch`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_GatherPlans_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **50 PROVEN, 0 REFUTED**.

## ObjectRanges

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.CoalescePaidTail.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_CoalescePaidTail.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges.MinimumBill.Goal` | PROVEN | Proved in `Goal_GatherPlans_ObjectRanges_MinimumBill.lean` (registered in `AllGoalProofs.lean`). |

## StripedWorkers

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.ActivationCeiling.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_ActivationCeiling.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers.AllWorkers.Goal` | PROVEN | Proved in `Goal_GatherPlans_StripedWorkers_AllWorkers.lean` (registered in `AllGoalProofs.lean`). |

## QuadraticDecode

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.EqualLengthSplit.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_EqualLengthSplit.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.QuadraticDecode.MergeNeighbors.Goal` | PROVEN | Proved in `Goal_GatherPlans_QuadraticDecode_MergeNeighbors.lean` (registered in `AllGoalProofs.lean`). |

## DictionaryFault

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.ColdBucketGap.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_ColdBucketGap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault.WithinDictionary.Goal` | PROVEN | Proved in `Goal_GatherPlans_DictionaryFault_WithinDictionary.lean` (registered in `AllGoalProofs.lean`). |

## TieredPrefetch

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.LeastCost.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_LeastCost.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.GatherOrder.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_GatherOrder.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.SparseOrDense.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_SparseOrDense.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.SeekTariff.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_SeekTariff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.ReadAmplification.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_ReadAmplification.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.ShardBoundary.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_ShardBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.LatencyCap.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_LatencyCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.TwoRequests.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_TwoRequests.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.AvoidSpill.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_AvoidSpill.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch.FirstOverflow.Goal` | PROVEN | Proved in `Goal_GatherPlans_TieredPrefetch_FirstOverflow.lean` (registered in `AllGoalProofs.lean`). |
