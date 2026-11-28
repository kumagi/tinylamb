import TinylambOpt.ResearchGoals.JitKernels.PredicatedStores

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3f2d0bb923
open TinylambOpt.ResearchGoals.JitKernels.PredicatedStores

namespace V1
theorem masked_apply (m : Mem) (a : Nat) (xs : List (Option UInt8)) (i : Nat) :
    masked m a xs i = if a ≤ i then xs[i - a]?.join.getD (m i) else m i := rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3f2d0bb923
