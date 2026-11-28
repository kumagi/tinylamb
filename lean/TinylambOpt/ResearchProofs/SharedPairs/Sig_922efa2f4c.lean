import TinylambOpt.ResearchProofs.SharedPairs.Pair_1f7432fc64
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_922efa2f4c
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1f7432fc64.V1 (step_false)
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.Cooldown

namespace V1
theorem lowCount_eq (n q : Nat) : lowCount model n q = count model n (q - 1) := by
  simp [lowCount, model]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_922efa2f4c
