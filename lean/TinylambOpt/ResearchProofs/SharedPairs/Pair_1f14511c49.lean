import TinylambOpt.ResearchGoals.Atlas.PlanSearch

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1f14511c49
open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.PredicateOrder

namespace V1
def good (d : Nat) (t : Test) : Prop := t.pass ≤ d ∧ (0 < t.price ∨ t.pass < d)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1f14511c49
