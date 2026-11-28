import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b7a1083561
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (lane_slice_sum partialSum_eq_sum slice_from_rows_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V2 (choose2_succ sum_map_sub)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (beforePos_eq_min countP_eq_sum countP_sum_indicator decide_eq_of_iff filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_snd flatMap_congr_left flatMap_filter_length flatMap_filter_snd_sum lanePoints list_sum_perm map_pair_filter partialSum_succ perm_length pos_lt_iff range_count_between range_count_lt range_filterMap_all range_sum_between rows_range_map sum_map_add sum_map_mul_int tri_succ)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter

namespace V1
theorem rows_map (c : Config) :
    rows layout c = (List.range c.n).map (fun i =>
      (i, if i < c.split then c.base + c.step * (i : Int)
        else c.base + c.step * (c.split : Int))) := by
  apply rows_range_map
  intro i _
  by_cases h : i < c.split <;> simp [layout, h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b7a1083561
