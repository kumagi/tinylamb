import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8023f5aa59
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices

namespace V1
theorem expand_cons (x : Nat) (xs : List Nat) :
    bag.expand (x :: xs) = (x :: xs) ++ bag.expand xs := by
  unfold bag
  simp only [List.length_cons]
  rw [List.range_succ_eq_map, List.flatMap_cons]
  congr 1
  rw [List.flatMap_map]
  simp [List.drop_succ_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8023f5aa59
