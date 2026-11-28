import TinylambOpt.ResearchProofs.SharedPairs.Pair_bdf8a529ac
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `SingleIsland.SplitCode` — Encode a suffix from a restart state and shift it by the
  prefix interval.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_SingleIsland_SplitCode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bdf8a529ac.V1 (rank_cons splitCode_of)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.SingleIsland



theorem sound_SplitCode : SingleIsland.SplitCode.Goal := by
  exact splitCode_of model

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_SingleIsland_SplitCode
