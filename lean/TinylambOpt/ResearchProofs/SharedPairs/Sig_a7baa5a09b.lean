import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a7baa5a09b
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
def rowsOf : Nat → List Int → List (List Int)
  | 0, _ => [[]]
  | n + 1, pool => pool.flatMap (fun v => (rowsOf n pool).map (v :: ·))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a7baa5a09b
