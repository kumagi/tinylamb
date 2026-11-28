import TinylambOpt.ResearchProofs.SharedPairs.Pair_43bb46c2d6
import TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

/-!
Proof contribution for ResourcePolicies_ClusteredPages_UnpaddedSplitScanCost. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ClusteredPages.Goal_UnpaddedSplitScanCost
open TinylambOpt.ResearchProofs.SharedPairs.Pair_43bb46c2d6.V1 (candidate_merge_left candidate_merge_right max?_le_max?_append_left max?_le_max?_append_right min?_le_min?_append_left min?_le_min?_append_right)

open TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

open TinylambOpt.ResearchGoals.Compression.Wire







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages.UnpaddedSplitScanCost.Goal := by
  intro a b lo hi
  unfold readBytes
  simp only [List.filter_cons, List.filter_nil, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
  by_cases hca : candidate lo hi a = true
  · have hcm := candidate_merge_left (a := a) (b := b) (lo := lo) (hi := hi) hca
    by_cases hcb : candidate lo hi b = true <;> simp [hca, hcb, hcm]
  · by_cases hcb : candidate lo hi b = true
    · have hcm := candidate_merge_right (a := a) (b := b) (lo := lo) (hi := hi) hcb
      simp [hca, hcb, hcm]
    · by_cases hcm : candidate lo hi ⟨a.keys ++ b.keys, a.bytes + b.bytes⟩ = true <;> simp [hca, hcb, hcm]

end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ClusteredPages.Goal_UnpaddedSplitScanCost
