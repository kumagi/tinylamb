import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_706ad708f5
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.PercentEscape

namespace V1
def samples : List Rope :=
  [ .lit [], .lit [37], .lit [37, 52], .lit [37, 70, 65], .lit [37, 52, 70],
    .lit [65, 37, 102], .lit [37, 37], .lit [37, 52, 70, 37],
    .cat (.lit [37]) (.lit [52, 70]), .cat (.lit [65]) (.lit [37, 70]),
    .rep 0 (.lit [37]), .rep 2 (.lit [37, 52]), .rep 3 (.lit []),
    .rep 2 (.lit [37, 52, 70]), .rep 3 (.lit [37, 37]),
    .cat (.rep 2 (.lit [37, 52])) (.lit [70]) ]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_706ad708f5
