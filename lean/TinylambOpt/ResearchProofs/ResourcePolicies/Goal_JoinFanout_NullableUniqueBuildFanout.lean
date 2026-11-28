import TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.NullableUniqueBuildFanout.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_NullableUniqueBuildFanout
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010.V1 (freq_sum_weighted)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06.V1 (bcount_some nodup_count_le_one nodup_eraseDups2 nodup_filterMap_eraseDups sum_congr2 sum_ite_count sum_ite_mul sum_le' sum_map_add' sum_one_eq_length)
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
open TinylambOpt.ResearchGoals.QueryRewrites












/--
Unique build keys bound fanout on the inner path: with a duplicate-free
non-NULL synopsis on the build side, every non-NULL probe key matches at most
one build row, so the exact product is capped by the probe-side row count.
-/
theorem sound : NullableUniqueBuildFanout.Goal := by
  intro a b hnd
  have hprod : product a b = ((a.filterMap id).map fun y => (b.filterMap id).count y).sum := by
    have h1 : product a b =
        ((frequency (a.filterMap id)).map (fun p => p.2 * List.count (some p.1) b)).sum := by
      simp [product, hist]
    have h2 : ((frequency (a.filterMap id)).map (fun p => p.2 * List.count (some p.1) b)).sum =
        ((a.filterMap id).map fun y => List.count (some y) b).sum :=
      freq_sum_weighted (g := fun y => List.count (some y) b) (a.filterMap id)
    have h3 : ((a.filterMap id).map fun y => List.count (some y) b).sum =
        ((a.filterMap id).map fun y => (b.filterMap id).count y).sum :=
      sum_congr2 (a.filterMap id) (fun y _ => bcount_some b y)
    rw [h1, h2, h3]
  have hb1 : ((a.filterMap id).map fun y => (b.filterMap id).count y).sum ≤
      ((a.filterMap id).map fun _ => 1).sum :=
    sum_le' (a.filterMap id) (fun y _ => nodup_count_le_one _ hnd y)
  rw [hprod, ← sum_one_eq_length (a.filterMap id)]
  exact hb1

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_NullableUniqueBuildFanout
