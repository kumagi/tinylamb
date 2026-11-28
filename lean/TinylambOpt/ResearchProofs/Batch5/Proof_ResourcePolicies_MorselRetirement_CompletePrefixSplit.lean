import TinylambOpt.ResearchProofs.SharedPairs.Pair_b89e726586
import Std
import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.MorselRetirement.Goal_CompletePrefixSplit
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b89e726586.V1 (readyIds_append_of_complete readyIds_eq_takeWhile_range')

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement


/-!
Once the first window has a complete contiguous prefix of reports, its output can be published and the next window resumed at the retirement frontier without changing the ordered result.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement



theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement.CompletePrefixSplit.Goal := by
  intro rs start a b h
  unfold emit
  rw [readyIds_append_of_complete rs start a b h, List.flatMap_append]
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.MorselRetirement.Goal_CompletePrefixSplit
