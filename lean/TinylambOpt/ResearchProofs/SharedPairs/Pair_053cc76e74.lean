import TinylambOpt.ResearchProofs.SharedPairs.Pair_e067ad7294
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.Compression.Wire
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_053cc76e74
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e067ad7294.V1 (pageLimit_succ_chunk pageLimit_zero parts_flatten parts_prepend)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem uleb_len_eq_ubytes (n : Nat) : (uleb n).length = ubytes n :=
  TinylambOpt.ResearchProofs.Compression.Wire.sound_VarintCharge n

theorem ubytes_mono {a b : Nat} (h : a ≤ b) : ubytes a ≤ ubytes b := by
  have hbpos : 0 < ubytes b := by unfold ubytes; omega
  exact (TinylambOpt.ResearchProofs.Compression.Wire.sound_WidthCliff a (ubytes b) hbpos).mpr
    (Nat.lt_of_le_of_lt h
      ((TinylambOpt.ResearchProofs.Compression.Wire.sound_WidthCliff b (ubytes b) hbpos).mp
        (Nat.le_refl _)))

theorem raw_len (xs : List Nat) :
    (raw xs).length = 1 + ubytes xs.length + 4 * xs.length := by
  simp [raw, fixed, little, uleb_len_eq_ubytes]
  have hsum : (List.map (fun _ : Nat => 4) xs).sum = 4 * xs.length := by
    induction xs with
    | nil => simp
    | cons a as ih =>
        simp only [List.map_cons, List.sum_cons, List.length_cons]
        omega
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_053cc76e74
