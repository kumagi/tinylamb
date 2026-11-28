import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SharedDivisor.HotPointReads` — Raising point-read cost can only reduce the squared
  decoded lengths of optimal pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SharedDivisor_HotPointReads
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (hotPointReads_holds mergeSort_head_min objective parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection







theorem sound_HotPointReads :
    TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.HotPointReads.Goal :=
  hotPointReads_holds TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor.write

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SharedDivisor_HotPointReads
