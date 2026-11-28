import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7db31694ae
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
def genRuns : Nat → List (List (Nat × Nat))
  | 0 => [[]]
  | n + 1 =>
      let p := genRuns n
      p ++ p.flatMap (fun rs =>
        [(0, 0) :: rs, (0, 1) :: rs, (1, 2) :: rs, (2, 1) :: rs, (7, 3) :: rs, (3, 4) :: rs])

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7db31694ae
