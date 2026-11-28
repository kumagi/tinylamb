import TinylambOpt.ResearchProofs.SharedPairs.Pair_83ef4bbf26
import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `MinimumDelta.HotPointReads` — Raising point-read cost can only reduce the squared
  decoded lengths of optimal pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_MinimumDelta_HotPointReads
open TinylambOpt.ResearchProofs.SharedPairs.Pair_83ef4bbf26.V1 (plan_mem_parts plan_min)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (mergeSort_head_min objective parts_ne_nil)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta






theorem sound_HotPointReads : MinimumDelta.HotPointReads.Goal := by
  intro xs fee p q hpq
  let A := plan write fee p xs
  let B := plan write fee q xs
  have hA : objective write fee p A ≤ objective write fee p B :=
    plan_min write fee p xs B (plan_mem_parts write fee q xs)
  have hB : objective write fee q B ≤ objective write fee q A :=
    plan_min write fee q xs A (plan_mem_parts write fee p xs)
  change seekWork B ≤ seekWork A
  apply Nat.le_of_not_gt
  intro hBA
  change seekWork A < seekWork B at hBA
  let r := q - p
  have hq : q = p + r := by dsimp [r]; omega
  have hpos : 0 < r := by dsimp [r]; omega
  have hr : r * seekWork A < r * seekWork B :=
    Nat.mul_lt_mul_of_pos_left hBA hpos
  have hqB : q * seekWork B = p * seekWork B + r * seekWork B := by
    rw [hq, Nat.add_mul]
  have hqA : q * seekWork A = p * seekWork A + r * seekWork A := by
    rw [hq, Nat.add_mul]
  simp only [objective] at hA hB
  omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_MinimumDelta_HotPointReads
