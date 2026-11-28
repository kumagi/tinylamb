import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b78eea7a8b
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
def sampleGen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => let p := sampleGen n; p ++ p.flatMap (fun xs => [0 :: xs, 1 :: xs, 2 :: xs])

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b78eea7a8b
