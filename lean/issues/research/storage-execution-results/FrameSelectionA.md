# FrameSelectionA results

Scope: the 50 fixed Goals in `FrameSelection` for `SeparatedLengths`, `ConstantExceptions`, `DictionaryRuns`, `PatchedOctet`, `XorPredecessor`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_FrameSelection_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **44 PROVEN, 6 REFUTED**.

## SeparatedLengths

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.FourControls.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_FourControls.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.BoundedRaw.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_SeparatedLengths_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths.ControlBytes.Goal` | PROVEN | Proved in `Goal_FrameSelection_SeparatedLengths_ControlBytes.lean` (registered in `AllGoalProofs.lean`). |

## ConstantExceptions

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.ModalBeatsFirst.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_ModalBeatsFirst.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.BoundedRaw.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_ConstantExceptions_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions.ConstantCharge.Goal` | PROVEN | Proved in `Goal_FrameSelection_ConstantExceptions_ConstantCharge.lean` (registered in `AllGoalProofs.lean`). |

## DictionaryRuns

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.DictionaryBoundary.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_DictionaryBoundary.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.BoundedRaw.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_DictionaryRuns_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns.RepeatCliff.Goal` | PROVEN | Proved in `Goal_FrameSelection_DictionaryRuns_RepeatCliff.lean` (registered in `AllGoalProofs.lean`). |

## PatchedOctet

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_PatchedOctet_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_PatchedOctet_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_PatchedOctet_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_PatchedOctet_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_PatchedOctet_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.EscapeCliff.Goal` | PROVEN | Proved in `Goal_FrameSelection_PatchedOctet_EscapeCliff.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_PatchedOctet_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.BoundedRaw.Goal` | REFUTED | Refuted in `Goal_FrameSelection_PatchedOctet_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_PatchedOctet_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet.EscapeCost.Goal` | PROVEN | Proved in `Goal_FrameSelection_PatchedOctet_EscapeCost.lean` (registered in `AllGoalProofs.lean`). |

## XorPredecessor

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.ByteFrontier.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_ByteFrontier.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.StrictSavings.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_StrictSavings.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.HotPointReads.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_HotPointReads.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.SeekCap.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_SeekCap.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.ParallelEncode.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_ParallelEncode.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.JoinCorrection.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_JoinCorrection.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.MandatoryCuts.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_MandatoryCuts.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.BoundedRaw.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_BoundedRaw.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.GreedyCut.Goal` | REFUTED | Refuted in `Goal_FrameSelection_XorPredecessor_GreedyCut.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor.EqualTail.Goal` | PROVEN | Proved in `Goal_FrameSelection_XorPredecessor_EqualTail.lean` (registered in `AllGoalProofs.lean`). |
