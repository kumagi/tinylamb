import TinylambOpt.ResearchProofs.SharedPairs.Pair_8897337930
import Std
import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace TinylambOpt.ResearchProofs.ResourcePolicies.MorselRetirement.Goal_LimitCancellationFrontier
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8897337930.V1 (emit_prefix flatMap_lookup_eq_on lookup_append_of_isSome lookup_isSome_of_readyIds_mem readyIds_cons readyIds_nil_of_none readyIds_prefix_append)

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement


/-!
LIMIT may cancel later morsels once a contiguous completed prefix already supplies enough rows: appending future reports only extends that prefix, so the first k rows are unaffected.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement








theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement.LimitCancellationFrontier.Goal := by
  intro rs start count k future hc hk
  rcases emit_prefix rs future start count with ⟨u, hu⟩
  rw [← hu, List.take_append]
  simp [hk]
end TinylambOpt.ResearchProofs.ResourcePolicies.MorselRetirement.Goal_LimitCancellationFrontier
