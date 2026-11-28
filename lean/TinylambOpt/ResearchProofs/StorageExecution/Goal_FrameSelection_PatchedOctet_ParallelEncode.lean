import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `PatchedOctet.ParallelEncode` — Independent workers may force a boundary; global
  optimum is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_PatchedOctet_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (charge_append mergeSort_head_min objective parts_append parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet

-- truth check: exhaustive over small inputs, all true.
private def check (a b : List Nat) (fee : Nat) : Bool :=
  decide (charge write fee (plan write fee 0 (a ++ b)) ≤
    charge write fee (plan write fee 0 a) + charge write fee (plan write fee 0 b))

#eval (List.range 5).all (fun i => (List.range 5).all (fun j =>
  (List.range 4).all (fun fee =>
    check ((List.range i).map (fun k => k % 3)) ((List.range j).map (fun k => (k + 1) % 4)) fee)))








theorem sound_ParallelEncode : PatchedOctet.ParallelEncode.Goal := by
  intro a b fee
  have hp := plan_min write fee 0 (a ++ b) (plan write fee 0 a ++ plan write fee 0 b)
    (parts_append a b _ _ (plan_mem_parts write fee 0 a) (plan_mem_parts write fee 0 b))
  simpa [objective, charge_append, Nat.zero_mul, Nat.add_zero] using hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_PatchedOctet_ParallelEncode
