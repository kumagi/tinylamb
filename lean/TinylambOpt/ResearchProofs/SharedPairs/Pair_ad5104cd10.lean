import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ad5104cd10
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem uleb_length_pos (n : Nat) : 0 < (uleb n).length := by
  unfold uleb
  split <;> simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ad5104cd10
