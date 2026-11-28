import TinylambOpt.ResearchProofs.SharedPairs.Pair_bdf8a529ac
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `FixedPopcount.SplitCode` — Encode a suffix from a restart state and shift it by the
  prefix interval.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_FixedPopcount_SplitCode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bdf8a529ac.V1 (rank_cons splitCode_of)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.FixedPopcount



theorem sound_SplitCode : FixedPopcount.SplitCode.Goal := by
  exact splitCode_of model

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_FixedPopcount_SplitCode
