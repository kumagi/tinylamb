import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0fa8499d41

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SharedDivisor.ParallelEncode` — Independent workers may force a boundary; global
  optimum is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SharedDivisor_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0fa8499d41.V1 (plan_min)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (charge_append mergeSort_head_min objective parts_append parts_ne_nil plan_mem_parts)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor







-- Appending two partitions of consecutive lists is a partition of the concatenation.

theorem sound_ParallelEncode : SharedDivisor.ParallelEncode.Goal := by
  unfold SharedDivisor.ParallelEncode.Goal parallelEncode
  intro a b fee
  have hp := plan_min write fee 0 (a ++ b)
      (plan write fee 0 a ++ plan write fee 0 b)
      (parts_append a b _ _ (plan_mem_parts write fee 0 a)
        (plan_mem_parts write fee 0 b))
  simpa [objective, charge_append, Nat.zero_mul, Nat.add_zero] using hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SharedDivisor_ParallelEncode
