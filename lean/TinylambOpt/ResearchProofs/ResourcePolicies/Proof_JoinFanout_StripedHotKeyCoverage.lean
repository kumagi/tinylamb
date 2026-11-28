import TinylambOpt.ResearchProofs.SharedPairs.Pair_05dd7106fe
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

/-!
Proof contribution for ResourcePolicies_JoinFanout_StripedHotKeyCoverage. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_StripedHotKeyCoverage
open TinylambOpt.ResearchProofs.SharedPairs.Pair_05dd7106fe.V1 (count_filter_false count_group_range flatMap_flatMap grouped_rows_perm indicator_sum perm_flatMap_right sum_indicator_mul)

open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout









theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.StripedHotKeyCoverage.Goal := by
  intro rows probes stripes hu
  rw [flatMap_flatMap]
  exact perm_flatMap_right (grouped_rows_perm rows stripes hu)
    (fun i => (List.range probes).map (fun j => (i, j)))

end TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_StripedHotKeyCoverage
