import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_7a28641168
import TinylambOpt.ResearchProofs.SharedPairs.Sig_93b2cd7eda

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SparsePlanes.ParallelEncode` — Independent workers may force a boundary; global
  optimum is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SparsePlanes_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Sig_93b2cd7eda.V1 (charge_append parts_append)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_7a28641168.V1 (mergeSort_head_min objective parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes

-- Joining two partitions of adjacent chunks gives a partition of the concatenation.





-- The head of the sorted partition list is an optimum (the cost order is total).


-- Concatenating the two independent optimal plans is a valid plan for the
-- whole stream, so the global optimum cannot cost more than their sum.
theorem sound_ParallelEncode : SparsePlanes.ParallelEncode.Goal := by
  unfold SparsePlanes.ParallelEncode.Goal parallelEncode
  intro a b fee
  have hp := plan_min write fee 0 (a ++ b) (plan write fee 0 a ++ plan write fee 0 b)
    (parts_append a b _ _ (plan_mem_parts write fee 0 a) (plan_mem_parts write fee 0 b))
  simpa [objective, charge_append, Nat.zero_mul, Nat.add_zero] using hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SparsePlanes_ParallelEncode
