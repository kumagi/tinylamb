import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SparsePlanes.HotPointReads` — Raising point-read cost can only reduce the squared
  decoded lengths of optimal pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SparsePlanes_HotPointReads
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (hotPointReads_holds mergeSort_head_min objective parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes

private def vals : List Nat := [0, 1, 2, 3, 7, 8, 15]

private def gen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => (gen n).flatMap (fun xs => vals.map (fun v => v :: xs))

private def counterexampleFound : Bool :=
  (gen 4).any (fun xs =>
    [0, 1, 2, 10].any (fun fee =>
      (List.range 5).any (fun p =>
        (List.range 6).any (fun q =>
          decide (p < q) && decide (seekWork (plan write fee q xs) > seekWork (plan write fee p xs))))))

-- A bounded exhaustive check of the claim on small inputs finds no counterexample.
#eval counterexampleFound







theorem sound_HotPointReads : SparsePlanes.HotPointReads.Goal :=
  hotPointReads_holds write

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SparsePlanes_HotPointReads
