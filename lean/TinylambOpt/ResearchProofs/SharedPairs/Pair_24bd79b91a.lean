import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_24bd79b91a
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

namespace V1
def genRows : Nat → List (List Row)
  | 0 => [[]]
  | n + 1 => (genRows n).flatMap (fun xs => [(0, 0), (1, 0), (0, 1), (2, 3), (7, 7)].map (fun r => r :: xs))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_24bd79b91a
