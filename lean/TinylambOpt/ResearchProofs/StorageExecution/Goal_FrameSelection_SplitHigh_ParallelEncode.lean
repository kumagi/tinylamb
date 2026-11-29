import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0fa8499d41

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SplitHigh.ParallelEncode` — Independent workers may force a boundary; global optimum
  is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0fa8499d41.V1 (plan_min)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (charge_append mergeSort_head_min objective parts_append parts_ne_nil plan_mem_parts)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh

-- Small-instance sanity checks for the statement (verified true before proving).
#eval (let a := [0, 2]; let b := [3, 9, 12]; let fee := 7;
  charge write fee (plan write fee 0 (a ++ b)) ≤
    charge write fee (plan write fee 0 a) + charge write fee (plan write fee 0 b))
#eval (let a := [1, 2, 4]; let b := [8, 16, 32]; let fee := 13;
  charge write fee (plan write fee 0 (a ++ b)) ≤
    charge write fee (plan write fee 0 a) + charge write fee (plan write fee 0 b))
#eval (let a := ([] : List Nat); let b := [5, 10, 15]; let fee := 3;
  charge write fee (plan write fee 0 (a ++ b)) ≤
    charge write fee (plan write fee 0 a) + charge write fee (plan write fee 0 b))
#eval (let a := [7, 14]; let b := ([] : List Nat); let fee := 11;
  charge write fee (plan write fee 0 (a ++ b)) ≤
    charge write fee (plan write fee 0 a) + charge write fee (plan write fee 0 b))







-- Appending two partitions of consecutive lists is a partition of the concatenation.

theorem sound_ParallelEncode : SplitHigh.ParallelEncode.Goal := by
  unfold SplitHigh.ParallelEncode.Goal parallelEncode
  intro a b fee
  have hp := plan_min write fee 0 (a ++ b)
      (plan write fee 0 a ++ plan write fee 0 b)
      (parts_append a b _ _ (plan_mem_parts write fee 0 a)
        (plan_mem_parts write fee 0 b))
  simpa [objective, charge_append, Nat.zero_mul, Nat.add_zero] using hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_ParallelEncode
