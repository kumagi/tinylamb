import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_fc4a73c083
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem ubytes_pos (n : Nat) : 0 < ubytes n := Nat.le_max_left _ _

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_fc4a73c083
