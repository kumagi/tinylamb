import TinylambOpt.ResearchProofs.SharedPairs.Pair_983a583296
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_f96da4828a

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SplitHigh.MandatoryCuts` — A page budget must cover at least the required number of
  tags and restart entries.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_MandatoryCuts
open TinylambOpt.ResearchProofs.SharedPairs.Sig_f96da4828a.V1 (charge_ge chosen_ge_two frame_len_ge_two raw_len_ge_two uleb_len_pos)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_983a583296.V1 (pageLimit_le_of_cover parts_flatten parts_length_sum)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh

-- 小さい入力で実際の符号化・計算により真偽を確認する。
#guard [[1,2,3],[256,257],[258]] ∈ parts [1,2,3,256,257,258]
#guard (3 + 2) * pageLimit 6 3 ≤ charge write 3 [[1,2,3],[256,257],[258]]
#guard (0 + 2) * pageLimit 4 2 ≤ charge write 0 [[0,0],[0,0]]









theorem sound_MandatoryCuts : SplitHigh.MandatoryCuts.Goal := by
  intro xs cap fee ps hcap hps hall
  have hsum : (ps.map List.length).sum = xs.length := parts_length_sum xs ps hps
  have hle : xs.length ≤ ps.length * cap := by
    rw [← hsum]
    clear hsum hps
    induction ps with
    | nil => simp
    | cons p ps ih =>
        simp only [List.map_cons, List.sum_cons, List.length_cons]
        have hp := hall p (by simp)
        have ih' := ih (fun q hq => hall q (by simp [hq]))
        have hmul : (ps.length + 1) * cap = ps.length * cap + cap := by
          simp [Nat.add_mul, Nat.one_mul]
        omega
  have hpl : pageLimit xs.length cap ≤ ps.length :=
    pageLimit_le_of_cover xs.length cap ps.length hcap hle
  have hch : (fee + 2) * ps.length ≤ charge write fee ps :=
    charge_ge write fee ps
  exact Nat.le_trans (Nat.mul_le_mul_left _ hpl) hch

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_MandatoryCuts
