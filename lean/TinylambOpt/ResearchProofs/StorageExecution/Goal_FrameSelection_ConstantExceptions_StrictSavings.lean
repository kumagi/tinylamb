import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_10b38472aa

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `ConstantExceptions.StrictSavings` — Sum net page gains after counting the
  fixed-width alternative and each restart entry.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_ConstantExceptions_StrictSavings
open TinylambOpt.ResearchProofs.SharedPairs.Sig_10b38472aa.V1 (chosen_add_saved min_add_sub_eq)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions



theorem sound_StrictSavings : ConstantExceptions.StrictSavings.Goal := by
  intro ps fee
  unfold charge
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      have hmul : fee * (ps.length + 1) = fee * ps.length + fee := by
        rw [Nat.mul_add, Nat.mul_one]
      have hp := chosen_add_saved ConstantExceptions.write p
      omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_ConstantExceptions_StrictSavings
