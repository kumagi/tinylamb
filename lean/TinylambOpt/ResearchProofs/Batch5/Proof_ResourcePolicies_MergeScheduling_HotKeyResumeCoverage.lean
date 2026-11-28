import TinylambOpt.ResearchProofs.SharedPairs.Pair_4a0f42600e
import TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.MergeScheduling.Goal_HotKeyResumeCoverage
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4a0f42600e.V1 (div_mod_tile range_mul_map_div_mod rankPairs_split)

open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling


/-! Soundness of `HotKeyResumeCoverage`: rank tiling from 0 and from any spill
    cut concatenates to the full left-to-right hot-key cross product. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling




theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling.HotKeyResumeCoverage.Goal := by
  intro l r cut hr hcut
  rw [rankPairs_split l r cut hcut]
  exact range_mul_map_div_mod l r hr
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.MergeScheduling.Goal_HotKeyResumeCoverage
