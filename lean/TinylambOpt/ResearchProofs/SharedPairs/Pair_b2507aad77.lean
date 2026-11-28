import TinylambOpt.ResearchGoals.JitKernels.PredicatedStores

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b2507aad77
open TinylambOpt.ResearchGoals.JitKernels.PredicatedStores

namespace V1
theorem store_apply (m : Mem) (base : Nat) (bs : List UInt8) (i : Nat) :
    store m base bs i = if base ≤ i then bs[i - base]?.getD (m i) else m i := rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b2507aad77
