import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_59f6bbf559
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem unzig_zig (z : Int) : unzig (zig z) = z := by
  cases z with
  | ofNat n => simp [zig, unzig]
  | negSucc n =>
      simp [zig, unzig]
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_59f6bbf559
