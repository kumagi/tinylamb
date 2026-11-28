import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_24d89a8786
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.IndexWeighted

namespace V1
def wsum (xs : List Nat) : Nat :=
  (xs.zipIdx.map (fun (v, i) => i * v)).sum

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_24d89a8786
