import TinylambOpt.ResearchGoals.November26.Tpcds

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1b80ff0533
open TinylambOpt.ResearchGoals.November26.Tpcds

namespace V1
def comb (a b : Option Int) : Option Int :=
  match a, b with
  | some x, some y => some (x + y)
  | some x, none => some x
  | none, some y => some y
  | none, none => none

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1b80ff0533
