import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_fbe615cb59
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.Gather

namespace V1
def runCostAfter (S P prev : Nat) : List Nat → Nat
  | [] => 0
  | q :: qs => P + min S (P * (q - prev - 1)) + runCostAfter S P q qs

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_fbe615cb59
