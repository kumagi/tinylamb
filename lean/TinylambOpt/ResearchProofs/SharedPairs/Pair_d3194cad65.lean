import TinylambOpt.ResearchGoals.Atlas.TextExecution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d3194cad65
open TinylambOpt.ResearchGoals.Atlas.TextExecution

namespace V1
def genWords (n : Nat) : List Word :=
  match n with
  | 0 => [[]]
  | k + 1 => List.flatMap (fun w => (List.range 4).map (fun x => w ++ [x])) (genWords k)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d3194cad65
