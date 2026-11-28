import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5a5f8e1221
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentinePlane

namespace V1
def tpos (n : Nat) (c r : Nat) : Nat := if c % 2 = 0 then r else n - 1 - r

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5a5f8e1221
