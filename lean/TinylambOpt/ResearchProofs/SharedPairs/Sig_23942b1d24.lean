import TinylambOpt.ResearchProofs.SharedPairs.Pair_28cc636c08
import TinylambOpt.ResearchProofs.SharedPairs.Pair_bf03e87bf9
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_23942b1d24
open TinylambOpt.ResearchProofs.SharedPairs.Pair_28cc636c08.V1 (width_mono)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bf03e87bf9.V1 (log2_mono)
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem byteCount_mono {a b : Nat} (h : a ≤ b) : byteCount a ≤ byteCount b := by
  unfold byteCount
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_23942b1d24
