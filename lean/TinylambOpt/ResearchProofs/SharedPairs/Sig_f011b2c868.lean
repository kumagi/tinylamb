import TinylambOpt.ResearchProofs.SharedPairs.Pair_6bd62cb858
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_f011b2c868
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6bd62cb858.V1 (dpStep foldl_range_suffixAt min?_getD_le_mem_nat seg seg_succ suffixAt suffixAt_size)
open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem seg_shift (edge : Nat → Nat → Nat) (n off : Nat) :
    seg n off edge = seg n 0 (fun a b => edge (off + a) (off + b)) := by
  revert edge off
  induction n using Nat.strongRecOn with
  | ind n ih =>
    intro edge off
    cases n with
    | zero => simp [seg]
    | succ m =>
      simp only [seg]
      apply congrArg (fun l : List Nat => l.min?.getD 0)
      apply List.map_congr_left
      intro d hd
      have hd' : d ≤ m := by
        have hmem := hd
        simp [List.mem_range] at hmem
        omega
      rw [ih (m - d) (by omega) edge (off + d + 1)]
      simp only [Nat.zero_add]
      rw [ih (m - d) (by omega) (fun a b => edge (off + a) (off + b)) (d + 1)]
      simp [Nat.add_assoc]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_f011b2c868
