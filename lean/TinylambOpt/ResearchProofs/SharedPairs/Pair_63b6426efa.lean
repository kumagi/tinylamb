import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_63b6426efa
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem eraseDups_pair_of_lt (x y : Nat) (hxy : x < y) :
    [x, y].eraseDups = [x, y] := by
  simp [List.eraseDups_cons, Nat.ne_of_gt hxy]

theorem mergeSort_pair_of_lt (x y : Nat) (hxy : x < y) :
    [x, y].mergeSort (fun u v => decide (u ≤ v)) = [x, y] := by
  have hnot : ¬ y < x := by omega
  simp [hnot]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_63b6426efa
