import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3dbe829758
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.NetworkBitOrder

namespace V1
def rev8 (p : Nat) : Nat := p / 8 * 8 + (7 - p % 8)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3dbe829758
