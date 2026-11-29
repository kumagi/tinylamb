import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_dec41f4222
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.ExceptionOverlay

namespace V1
theorem filter_false_eq_nil (l : List Nat) : l.filter (fun _ => false) = [] := by
  induction l with
  | nil => simp
  | cons a as ih => simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_dec41f4222
