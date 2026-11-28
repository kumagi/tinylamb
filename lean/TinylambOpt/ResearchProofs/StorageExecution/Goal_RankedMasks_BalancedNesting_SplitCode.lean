import TinylambOpt.ResearchProofs.SharedPairs.Pair_bdf8a529ac
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `BalancedNesting.SplitCode` — Encode a suffix from a restart state and shift it by
  the prefix interval.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_BalancedNesting_SplitCode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bdf8a529ac.V1 (rank_cons splitCode_of)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.BalancedNesting



theorem sound_SplitCode : BalancedNesting.SplitCode.Goal := by
  exact splitCode_of model

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_BalancedNesting_SplitCode
