import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `MinimumDelta.ParallelEncode` — Independent workers may force a boundary; global
  optimum is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_MinimumDelta_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (charge_append mergeSort_head_min objective parts_append parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection








private theorem parallelEncode_holds (f : Writer) : parallelEncode f := by
  intro a b fee
  have hp := plan_min f fee 0 (a ++ b) (plan f fee 0 a ++ plan f fee 0 b)
    (parts_append a b _ _ (plan_mem_parts f fee 0 a) (plan_mem_parts f fee 0 b))
  simpa [objective, charge_append, Nat.zero_mul, Nat.add_zero] using hp

theorem sound_ParallelEncode : MinimumDelta.ParallelEncode.Goal :=
  parallelEncode_holds MinimumDelta.write

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_MinimumDelta_ParallelEncode
