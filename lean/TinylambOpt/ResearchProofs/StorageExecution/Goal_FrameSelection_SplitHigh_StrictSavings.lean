import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_10b38472aa
import TinylambOpt.ResearchProofs.SharedPairs.Sig_62bd42e107

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SplitHigh.StrictSavings` — Sum net page gains after counting the fixed-width
  alternative and each restart entry.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_StrictSavings
open TinylambOpt.ResearchProofs.SharedPairs.Sig_62bd42e107.V1 (charge_add_saved)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_10b38472aa.V1 (chosen_add_saved min_add_sub_eq)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh

-- 小さい入力で実際の符号化・計算により真偽を確認する。
#guard (charge write 3 [[1,2,3],[256,257]] +
          ([[1,2,3],[256,257]].map (saved write)).sum =
        ([[1,2,3],[256,257]].map (fun p => (raw p).length)).sum + 3*2)
#guard (charge write 0 [[],[0],[1,1,1],[65536,0,255]] +
          ([[],[0],[1,1,1],[65536,0,255]].map (saved write)).sum =
        ([[],[0],[1,1,1],[65536,0,255]].map (fun p => (raw p).length)).sum)




theorem sound_StrictSavings : SplitHigh.StrictSavings.Goal := by
  intro ps fee
  rw [charge_add_saved]
  have hpoint : ∀ p : List Nat, fee + chosen write p + saved write p = (raw p).length + fee := by
    intro p
    have hp := chosen_add_saved write p
    omega
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      rw [hpoint p, ih]
      simp [Nat.mul_succ, Nat.add_assoc, Nat.add_left_comm, Nat.add_comm]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_StrictSavings
