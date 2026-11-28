import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3ecc10d1a4
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
def bin (db : DB) : DB := fun r x y => if db r x y == 0 then 0 else 1

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3ecc10d1a4
