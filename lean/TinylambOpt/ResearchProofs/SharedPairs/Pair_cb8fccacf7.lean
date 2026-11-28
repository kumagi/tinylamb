import TinylambOpt.ResearchGoals.JitKernels.PlanePredicates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_cb8fccacf7
open TinylambOpt.ResearchGoals.JitKernels.PlanePredicates

namespace V1
theorem foldBits_succ (x c w : Nat) :
    foldBits x c (w + 1) =
      (if bit x w == bit c w then foldBits x c w else bit c w) := by
  unfold foldBits
  rw [List.range_succ, List.foldl_append]
  rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_cb8fccacf7
