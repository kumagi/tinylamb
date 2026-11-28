import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `DictionaryRuns.ParallelEncode` — Independent workers may force a boundary; global
  optimum is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_DictionaryRuns_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (charge_append mergeSort_head_min objective parts_append parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns








theorem sound_ParallelEncode : DictionaryRuns.ParallelEncode.Goal := by
  unfold DictionaryRuns.ParallelEncode.Goal parallelEncode
  intro a b fee
  have hp := plan_min DictionaryRuns.write fee 0 (a ++ b)
      (plan DictionaryRuns.write fee 0 a ++ plan DictionaryRuns.write fee 0 b)
      (parts_append a b _ _ (plan_mem_parts DictionaryRuns.write fee 0 a)
        (plan_mem_parts DictionaryRuns.write fee 0 b))
  simpa [objective, charge_append, Nat.zero_mul, Nat.add_zero] using hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_DictionaryRuns_ParallelEncode
