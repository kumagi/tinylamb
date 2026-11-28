import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_20a6d16cd4
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
def minFrom (start : Int) : List Int → Int
  | [] => start
  | x :: xs => min start (minFrom (start + x) xs)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_20a6d16cd4
