import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `XorPredecessor.ParallelEncode` — Independent workers may force a boundary; global
  optimum is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_XorPredecessor_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (charge_append mergeSort_head_min objective parts_append parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor

-- Bounded sanity check (no violation on length <= 3 lists over these values).
private def vals : List Nat := [0, 1, 255]

private def gen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => (gen n).flatMap (fun xs => vals.map (fun v => v :: xs))

private def foundViolation : Bool :=
  (gen 3).any (fun a => (gen 3).any (fun b =>
    [0, 1, 2, 5].any (fun fee =>
      decide (charge write fee (plan write fee 0 (a ++ b)) >
        charge write fee (plan write fee 0 a) + charge write fee (plan write fee 0 b)))))

private example : foundViolation = false := by native_decide








-- Splitting a stream into two independently planned halves is an admissible
-- plan for the whole stream, so the global optimum is at most its charge.
theorem sound_ParallelEncode : XorPredecessor.ParallelEncode.Goal := by
  unfold ParallelEncode.Goal parallelEncode
  intro a b fee
  have hp := plan_min write fee 0 (a ++ b) (plan write fee 0 a ++ plan write fee 0 b)
    (parts_append a b _ _ (plan_mem_parts write fee 0 a) (plan_mem_parts write fee 0 b))
  simpa [objective, charge_append, Nat.zero_mul, Nat.add_zero] using hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_XorPredecessor_ParallelEncode
