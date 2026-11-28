import TinylambOpt.ResearchGoals.JitKernels.ConflictScatter

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ba95ea6547
open TinylambOpt.ResearchGoals.JitKernels.ConflictScatter

namespace V1
theorem delta_append (a b : Updates) (k : Nat) :
    delta (a ++ b) k = delta a k + delta b k := by
  unfold delta
  rw [List.filter_append, List.map_append, List.sum_append]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ba95ea6547
