import TinylambOpt.ResearchProofs.SharedPairs.Pair_8881bf04a7
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_444e93332d
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8881bf04a7.V1 (baseCost choose_mem choose_min covers_nonempty sum_pair_map)
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

namespace V1
theorem cost_decomp (c : Nat) (f : Price) (ps : List Extent) :
    cost (fun l r => c * span l r + f l r) ps = baseCost f ps + c * used ps := by
  unfold cost baseCost used
  simpa [Nat.add_comm] using sum_pair_map c f ps

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_444e93332d
