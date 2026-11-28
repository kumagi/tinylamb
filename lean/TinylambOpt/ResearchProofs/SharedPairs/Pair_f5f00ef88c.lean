import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f5f00ef88c
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly

namespace V1
def samples : List Rope :=
  [ .lit [], .lit [65], .lit [200], .lit [65, 200], .lit [200, 65],
    .cat (.lit [65]) (.lit [200]), .cat (.lit [200]) (.lit [65]),
    .rep 0 (.lit [200]), .rep 2 (.lit [65]), .rep 3 (.lit []),
    .rep 2 (.lit [65, 200]), .cat (.rep 2 (.lit [65])) (.lit [200]) ]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f5f00ef88c
