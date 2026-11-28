import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_05e7b3d245
open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews

namespace V1
def elems : List (Nat × Int) :=
  [(0,-2),(0,-1),(0,0),(0,1),(0,2),(1,-1),(1,1)]

def bagsUpTo : Nat → List Bag
  | 0 => [[]]
  | n+1 => bagsUpTo n ++ (bagsUpTo n).flatMap (fun xs => elems.map (fun e => e :: xs))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_05e7b3d245
