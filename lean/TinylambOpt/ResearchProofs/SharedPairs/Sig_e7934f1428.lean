import TinylambOpt.ResearchProofs.SharedPairs.Pair_3dbe829758
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_e7934f1428
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3dbe829758.V1 (rev8)
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.NetworkBitOrder

namespace V1
theorem rev8_rev8 (p : Nat) : rev8 (rev8 p) = p := by
  unfold rev8
  have hlt : p % 8 < 8 := Nat.mod_lt p (by decide)
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_e7934f1428
