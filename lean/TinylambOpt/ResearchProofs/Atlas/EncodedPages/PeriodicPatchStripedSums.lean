import TinylambOpt.ResearchProofs.SharedPairs.Pair_85b6bd523a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

The modeled inputs and results come from `TinylambOpt.ResearchGoals.Atlas.EncodedPages`.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.PeriodicPatchStripedSums
open TinylambOpt.ResearchProofs.SharedPairs.Pair_85b6bd523a.V1 (contains_bounds contains_dvd intersection_contains)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6.V1 (common_gap_dvd)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V2 (choose2_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (beforePos_eq_min bezout_reduced_inverse bezout_spec ceilDiv_eq contains_const_iff contains_iff_mem contains_one_iff contains_span_iff contains_span_nat_iff countP_between_eq_sub countP_eq_sum decide_eq_of_iff div_eq_one_of_bounds filterMap_congr' filterMap_some_eq_map filter_congr_bool first_le_of_congruence first_root_dvd flatMap_filter_length flatMap_filter_snd_sum lanePoints lanePoints_filter_eq lane_filter_indices_eq lane_slice_count lane_slice_sum lcm_dvd_of_dvd list_map_append list_sum_append_int list_sum_perm map_pair_filter mem_of_bounds_dvd mod_step_count partialSum_eq_sum partialSum_succ perm_length pos_lt_iff progMem progVal range_count_between range_count_lt range_filterMap_all range_filter_mod_eq range_sum_between reduced_coprime root_dvd slice_from_perm span_contains_iff squares_succ striped_sum_partition succ_div_step succ_mod_step sum_map_add_int sum_map_add_nat sum_map_const_int sum_map_ite_zero sum_map_le_nat sum_map_sub sum_map_sub_nat sum_map_zero sum_natCast_eq sum_range_succ sum_update tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PeriodicPatch

/-! # Generic list and lane algebra -/







































/-! # Arithmetic progressions and their intersection -/




































end TinylambOpt.ResearchProofs.Atlas.EncodedPages.PeriodicPatchStripedSums
