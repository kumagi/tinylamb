import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_14960c88cb
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem chosen_le_raw (f : Writer) (xs : List Nat) : chosen f xs ≤ (raw xs).length := by
  unfold chosen
  exact Nat.min_le_right _ _

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_14960c88cb
