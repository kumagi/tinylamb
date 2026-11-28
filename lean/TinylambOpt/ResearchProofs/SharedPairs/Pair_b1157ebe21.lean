import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b1157ebe21
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

namespace V1
def sublists : List Nat → List (List Nat)
  | [] => [[]]
  | a :: as => sublists as ++ (sublists as).map (a :: ·)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b1157ebe21
