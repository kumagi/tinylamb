import TinylambOpt.ResearchProofs.SharedPairs.Pair_608e6518f3
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_bbc5f551fe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_608e6518f3.V1 (bind_cons_isNone)
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

namespace V1
theorem count_succ (m : Machine) (n q : Nat) :
    count m (n + 1) q = lowCount m n q + ((m.step q true).map (count m n)).getD 0 := by
  rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_bbc5f551fe
