import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6ad5c2cfbd
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem sum_filter_partition (l : List Nat) (p : Nat → Bool) (f : Nat → Nat) :
    (l.map f).sum = ((l.filter p).map f).sum + ((l.filter (fun x => !p x)).map f).sum := by
  induction l with
  | nil => simp
  | cons a t ih =>
      by_cases h : p a
      · simp [h, ih]
        omega
      · simp [h, ih]
        omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6ad5c2cfbd
