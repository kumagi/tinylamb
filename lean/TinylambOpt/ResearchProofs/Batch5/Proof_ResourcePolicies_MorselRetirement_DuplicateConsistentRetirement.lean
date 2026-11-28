import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc74e92200
import Std
import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.MorselRetirement.Goal_DuplicateConsistentRetirement
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc74e92200.V1 (lookup_eq_of_perm_of_consistent lookup_eq_some_of_mem)

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement


/-!
Reordering completion messages cannot change ordered output: with consistent duplicate reports, find? yields the same rows for each id under any permutation of the report list.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement



theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement.DuplicateConsistentRetirement.Goal := by
  intro a b start count hc hp
  have hl := lookup_eq_of_perm_of_consistent a b hc hp
  unfold emit readyIds
  simp [hl]
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.MorselRetirement.Goal_DuplicateConsistentRetirement
