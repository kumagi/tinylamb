# GrammarScansB results

Scope: the 50 fixed Goals in `GrammarScans` for `AsciiOnly`, `SlashDepth`, `DecimalMod`, `EscapedTail`, `CStringEnd`.

Proof aggregator:
`lean/TinylambOpt/ResearchProofs/StorageExecution/AllGoalProofs.lean`.
Each Goal is verified in its corresponding `Goal_GrammarScans_*.lean` module and
audited by `lean/CheckStorageExecutionProofs.lean` without `sorry` or extra axioms.

Result: **50 PROVEN, 0 REFUTED**.

## AsciiOnly

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.RejectEarly.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_RejectEarly.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.RepeatedState.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_RepeatedState.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.PrefixSeek.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_PrefixSeek.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.Checkpoint.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_Checkpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.ReverseScan.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_ReverseScan.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.DictionaryMask.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_DictionaryMask.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.ContextReuse.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_ContextReuse.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.PeriodJump.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_PeriodJump.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.TableBytes.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_TableBytes.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly.SevenBitFastPath.Goal` | PROVEN | Proved in `Goal_GrammarScans_AsciiOnly_SevenBitFastPath.lean` (registered in `AllGoalProofs.lean`). |

## SlashDepth

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.RepeatedDelimiter.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_RepeatedDelimiter.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.RepeatedState.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_RepeatedState.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.PrefixSeek.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_PrefixSeek.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.Checkpoint.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_Checkpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.ReverseScan.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_ReverseScan.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.DictionaryMask.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_DictionaryMask.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.ContextReuse.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_ContextReuse.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.PeriodJump.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_PeriodJump.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.TableBytes.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_TableBytes.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.TwoDelimiters.Goal` | PROVEN | Proved in `Goal_GrammarScans_SlashDepth_TwoDelimiters.lean` (registered in `AllGoalProofs.lean`). |

## DecimalMod

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.DecimalSuffix.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_DecimalSuffix.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.RepeatedState.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_RepeatedState.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.PrefixSeek.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_PrefixSeek.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.Checkpoint.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_Checkpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.ReverseScan.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_ReverseScan.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.DictionaryMask.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_DictionaryMask.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.ContextReuse.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_ContextReuse.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.PeriodJump.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_PeriodJump.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.TableBytes.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_TableBytes.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod.LeadingZero.Goal` | PROVEN | Proved in `Goal_GrammarScans_DecimalMod_LeadingZero.lean` (registered in `AllGoalProofs.lean`). |

## EscapedTail

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.ResetAtDelimiter.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_ResetAtDelimiter.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.RepeatedState.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_RepeatedState.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.PrefixSeek.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_PrefixSeek.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.Checkpoint.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_Checkpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.ReverseScan.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_ReverseScan.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.DictionaryMask.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_DictionaryMask.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.ContextReuse.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_ContextReuse.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.PeriodJump.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_PeriodJump.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.TableBytes.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_TableBytes.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail.TrailingRun.Goal` | PROVEN | Proved in `Goal_GrammarScans_EscapedTail_TrailingRun.lean` (registered in `AllGoalProofs.lean`). |

## CStringEnd

| Full Goal declaration | Status | Note |
|---|---|---|
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.TruncateAtTerminator.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_TruncateAtTerminator.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.RepeatedState.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_RepeatedState.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.PrefixSeek.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_PrefixSeek.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.Checkpoint.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_Checkpoint.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.ReverseScan.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_ReverseScan.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.DictionaryMask.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_DictionaryMask.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.ContextReuse.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_ContextReuse.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.PeriodJump.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_PeriodJump.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.TableBytes.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_TableBytes.lean` (registered in `AllGoalProofs.lean`). |
| `TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd.OneTerminator.Goal` | PROVEN | Proved in `Goal_GrammarScans_CStringEnd_OneTerminator.lean` (registered in `AllGoalProofs.lean`). |
