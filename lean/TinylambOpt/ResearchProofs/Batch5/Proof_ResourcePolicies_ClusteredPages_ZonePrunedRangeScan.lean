import TinylambOpt.ResearchProofs.SharedPairs.Pair_1cb708a485
import TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

/-!
Proof contribution for ResourcePolicies_ClusteredPages_ZonePrunedRangeScan. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ClusteredPages.Goal_ZonePrunedRangeScan
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1cb708a485.V1 (candidate_of_range rangeRows_append)

open TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages




theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages.ZonePrunedRangeScan.Goal := by
  intro ps lo hi
  induction ps with
  | nil => simp [rangeRows]
  | cons p ps ih =>
      rw [List.filter_cons]
      by_cases hc : candidate lo hi p = true
      · simp [hc, ih, rangeRows_append]
      · have hfilter : rangeRows lo hi p.keys = [] := by
          unfold rangeRows
          apply (List.filter_eq_nil_iff).mpr
          intro k hk hrange
          simp only [Bool.and_eq_true, decide_eq_true_iff] at hrange
          exact hc (candidate_of_range hk hrange.1 hrange.2)
        simp [hc, ih, hfilter, rangeRows_append]

end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ClusteredPages.Goal_ZonePrunedRangeScan
