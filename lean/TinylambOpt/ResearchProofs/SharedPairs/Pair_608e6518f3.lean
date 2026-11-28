import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_608e6518f3
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

namespace V1
theorem bind_cons_isNone (o : Option (List Bool)) (b : Bool) :
    (o.bind fun bs => some (b :: bs)).isNone = o.isNone := by
  cases o <;> simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_608e6518f3
