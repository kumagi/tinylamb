import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_94e4d848c0
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem sum_replicate (n c : Nat) : (List.replicate n c).sum = n * c := by
  induction n with
  | zero => simp
  | succ n ih => simp [Nat.succ_mul]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_94e4d848c0
