import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SplitHigh.HotPointReads` — Raising point-read cost can only reduce the squared
  decoded lengths of optimal pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_HotPointReads
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (hotPointReads_holds mergeSort_head_min objective parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh







theorem sound_HotPointReads : SplitHigh.HotPointReads.Goal :=
  hotPointReads_holds SplitHigh.write

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_HotPointReads
