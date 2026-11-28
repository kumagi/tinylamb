# FrameSelectionB results

Scope: the 50 fixed Goals in `FrameSelection` for `OrdinalResidual`, `SplitHigh`, `MinimumDelta`, `SparsePlanes`, `SharedDivisor`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_FrameSelection_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **42 PROVEN, 8 REFUTED**.

## OrdinalResidual

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.ShiftedShard.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_ShiftedShard.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.BoundedRaw.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_OrdinalResidual_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual.ConsecutiveKeys.Goal` | PROVEN | Proved in `Goal_FrameSelection_OrdinalResidual_ConsecutiveKeys.lean` (registered in `AllGoalProofs.lean`). |

## SplitHigh

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_SplitHigh_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_SplitHigh_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_SplitHigh_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_SplitHigh_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_SplitHigh_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.HighRunMerge.Goal` | PROVEN | Proved in `Goal_FrameSelection_SplitHigh_HighRunMerge.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_SplitHigh_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.BoundedRaw.Goal` | PROVEN | Proved in `Goal_FrameSelection_SplitHigh_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_SplitHigh_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh.CommonUpper.Goal` | REFUTED | Refuted in `Goal_FrameSelection_SplitHigh_CommonUpper.lean` (registered in `AllGoalProofs.lean`). |

## MinimumDelta

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_MinimumDelta_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_MinimumDelta_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_MinimumDelta_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_MinimumDelta_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_MinimumDelta_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.ConstantAmbiguity.Goal` | PROVEN | Proved in `Goal_FrameSelection_MinimumDelta_ConstantAmbiguity.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_MinimumDelta_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.BoundedRaw.Goal` | REFUTED | Refuted in `Goal_FrameSelection_MinimumDelta_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_MinimumDelta_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta.ArithmeticKeys.Goal` | PROVEN | Proved in `Goal_FrameSelection_MinimumDelta_ArithmeticKeys.lean` (registered in `AllGoalProofs.lean`). |

## SparsePlanes

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_SparsePlanes_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_SparsePlanes_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_SparsePlanes_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_SparsePlanes_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_SparsePlanes_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.ShiftedOutlier.Goal` | PROVEN | Proved in `Goal_FrameSelection_SparsePlanes_ShiftedOutlier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_SparsePlanes_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.BoundedRaw.Goal` | REFUTED | Refuted in `Goal_FrameSelection_SparsePlanes_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_SparsePlanes_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes.OneHotOutlier.Goal` | PROVEN | Proved in `Goal_FrameSelection_SparsePlanes_OneHotOutlier.lean` (registered in `AllGoalProofs.lean`). |

## SharedDivisor

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.ScaleInvariance.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_ScaleInvariance.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.BoundedRaw.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_SharedDivisor_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.ScaledBinary.Goal` | PROVEN | Proved in `Goal_FrameSelection_SharedDivisor_ScaledBinary.lean` (registered in `AllGoalProofs.lean`). |
