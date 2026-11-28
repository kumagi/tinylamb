import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1fedfa3b73
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace V1
def AA : List Symbol := [] :: (List.range 64).map (fun i => [i])

def BB : List Symbol := [] :: (List.range 64).map (fun i => [i + 64])

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1fedfa3b73
