import TinylambOpt.ResearchProofs.SharedPairs.Pair_9d0a557b92
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_016b677676
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9d0a557b92.V1 (unzig_zig)
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem unzig_zero : unzig 0 = 0 := by simp [unzig]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_016b677676
