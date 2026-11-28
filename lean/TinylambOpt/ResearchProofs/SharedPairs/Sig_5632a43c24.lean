import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_5632a43c24
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices

namespace V1
theorem expand_cons (a : Nat) (t : List Nat) :
    bag.expand (a :: t) = (a :: t) ++ bag.expand t := by
  change (List.range ((a :: t).length)).flatMap (fun i => (a :: t).drop i) =
    (a :: t) ++ (List.range t.length).flatMap (fun i => t.drop i)
  simp only [List.length_cons]
  rw [List.range_succ_eq_map]
  rw [List.flatMap_cons]
  simp only [List.drop_zero]
  congr 1
  rw [List.flatMap_map]
  simp only [Nat.succ_eq_add_one, List.drop_succ_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_5632a43c24
