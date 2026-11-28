import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_34f2c1da43
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V2 (coord)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn prefixMass_append prefixMass_cons pts sum_indicator_any_zero sum_indicator_nonneg)
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
def probeSets : List (List Point) :=
  [[]] ++ pts.map (fun p => [p]) ++ pts.flatMap (fun p => pts.map (fun q => [p, q]))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_34f2c1da43
