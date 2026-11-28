import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6a24e35918
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem succ_mul (k w : Nat) : (k + 1) * w = k * w + w := by
  rw [Nat.add_mul, Nat.one_mul]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6a24e35918
