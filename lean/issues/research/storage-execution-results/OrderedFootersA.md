# OrderedFootersA results

Scope: the 50 fixed Goals in `OrderedFooters` for `LongestHole`, `Drawdown`, `MonotoneBreaks`, `DeltaBytes`, `PairSubsequence`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_OrderedFooters_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **49 PROVEN, 1 REFUTED**.

## LongestHole

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.Stitch.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_Stitch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.TreeReduce.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_TreeReduce.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.RepeatPower.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_RepeatPower.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.FrameSlice.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_FrameSlice.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.PrefixCheckpoint.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_PrefixCheckpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.BridgeRun.Goal` | REFUTED | Refuted in `Goal_OrderedFooters_LongestHole_BridgeRun.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.AmendLeaf.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_AmendLeaf.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.RunInput.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_RunInput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.ReorderNeighbors.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_ReorderNeighbors.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole.ZeroFill.Goal` | PROVEN | Proved in `Goal_OrderedFooters_LongestHole_ZeroFill.lean` (registered in `AllGoalProofs.lean`). |

## Drawdown

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.Stitch.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_Stitch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.TreeReduce.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_TreeReduce.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.RepeatPower.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_RepeatPower.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.FrameSlice.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_FrameSlice.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.PrefixCheckpoint.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_PrefixCheckpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.PeakRecovery.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_PeakRecovery.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.AmendLeaf.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_AmendLeaf.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.RunInput.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_RunInput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.ReorderNeighbors.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_ReorderNeighbors.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown.AscendingPage.Goal` | PROVEN | Proved in `Goal_OrderedFooters_Drawdown_AscendingPage.lean` (registered in `AllGoalProofs.lean`). |

## MonotoneBreaks

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.Stitch.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_Stitch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.TreeReduce.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_TreeReduce.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.RepeatPower.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_RepeatPower.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.FrameSlice.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_FrameSlice.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.PrefixCheckpoint.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_PrefixCheckpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.ParallelMergeFree.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_ParallelMergeFree.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.AmendLeaf.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_AmendLeaf.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.RunInput.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_RunInput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.ReorderNeighbors.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_ReorderNeighbors.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks.SortingCertificate.Goal` | PROVEN | Proved in `Goal_OrderedFooters_MonotoneBreaks_SortingCertificate.lean` (registered in `AllGoalProofs.lean`). |

## DeltaBytes

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.Stitch.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_Stitch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.TreeReduce.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_TreeReduce.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.RepeatPower.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_RepeatPower.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.FrameSlice.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_FrameSlice.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.PrefixCheckpoint.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_PrefixCheckpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.ReverseResidualCliff.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_ReverseResidualCliff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.AmendLeaf.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_AmendLeaf.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.RunInput.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_RunInput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.ReorderNeighbors.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_ReorderNeighbors.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes.RepeatedConstant.Goal` | PROVEN | Proved in `Goal_OrderedFooters_DeltaBytes_RepeatedConstant.lean` (registered in `AllGoalProofs.lean`). |

## PairSubsequence

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.Stitch.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_Stitch.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.TreeReduce.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_TreeReduce.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.RepeatPower.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_RepeatPower.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.FrameSlice.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_FrameSlice.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.PrefixCheckpoint.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_PrefixCheckpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.ReversalComplement.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_ReversalComplement.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.AmendLeaf.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_AmendLeaf.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.RunInput.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_RunInput.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.ReorderNeighbors.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_ReorderNeighbors.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence.BatchedMarkers.Goal` | PROVEN | Proved in `Goal_OrderedFooters_PairSubsequence_BatchedMarkers.lean` (registered in `AllGoalProofs.lean`). |
