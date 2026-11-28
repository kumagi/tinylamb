import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SeparatedLengths.HotPointReads` — Raising point-read cost can only reduce the
  squared decoded lengths of optimal pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SeparatedLengths_HotPointReads
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (mergeSort_head_min objective parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SeparatedLengths






theorem sound_HotPointReads : SeparatedLengths.HotPointReads.Goal := by
  intro xs fee p q hpq
  let A := plan write fee p xs
  let B := plan write fee q xs
  have hA : objective write fee p A ≤ objective write fee p B :=
    plan_min write fee p xs B (plan_mem_parts write fee q xs)
  have hB : objective write fee q B ≤ objective write fee q A :=
    plan_min write fee q xs A (plan_mem_parts write fee p xs)
  change seekWork B ≤ seekWork A
  apply Nat.le_of_not_gt
  intro hnot
  have hBA : seekWork A < seekWork B := by omega
  have hq : q = p + (q - p) := by omega
  have hpos : 0 < q - p := by omega
  have hr : (q - p) * seekWork A < (q - p) * seekWork B :=
    Nat.mul_lt_mul_of_pos_left hBA hpos
  have hqB : q * seekWork B = p * seekWork B + (q - p) * seekWork B := by
    have heq : q * seekWork B = (p + (q - p)) * seekWork B :=
      congrArg (fun z => z * seekWork B) hq
    rw [Nat.add_mul] at heq
    exact heq
  have hqA : q * seekWork A = p * seekWork A + (q - p) * seekWork A := by
    have heq : q * seekWork A = (p + (q - p)) * seekWork A :=
      congrArg (fun z => z * seekWork A) hq
    rw [Nat.add_mul] at heq
    exact heq
  simp only [objective] at hA hB
  rw [hqB, hqA] at hB
  omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SeparatedLengths_HotPointReads
