import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1f7432fc64
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.Cooldown

namespace V1
theorem step_false (q : Nat) : model.step q false = some (q - 1) := by
  simp [model]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1f7432fc64
