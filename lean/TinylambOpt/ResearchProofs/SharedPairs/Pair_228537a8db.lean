import TinylambOpt.ResearchProofs.SharedPairs.Pair_70a625d18c
import TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights
import TinylambOpt.ResearchGoals.RecursiveDelta

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_228537a8db
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70a625d18c.V1 (allPos_foldl_hist any_id_eq_false_of_not_mem any_id_eq_iff_mem_map any_id_false_of_not_mem arrive_inv_years arrive_years beq_comm_nat beq_false_symm block cons_getElem_map_fst countP_congr countP_map countP_or_disjoint count_flatMap_add_head count_flatMap_flip count_map_fst count_of_mem_nodup count_pos_of_mem feed feed_getD filter_key_eq filter_key_eq_left filter_key_eq_single filter_map_const_eq_replicate find_append_single find_none_of_not_mem find_some_mem find_some_of_mem flatMap_congr flatMap_count_congr flatMap_length_congr flatMap_nil_eq_nil flatlen_eraseDups_perm flatlen_perm fold_getD_eq fold_snd_eq histogram_getD_general_nat index_getD_general_count index_getD_general_length kids kids_append map_const_sum mem_foldl_hist nodup_filter nodup_flatMap_filter_length passes pendList pendList_append pos probeAux probeAux_cons probeAux_none probeFold_aux range_eq_rng ref_terms_append rng rng_true_iff toList_nodup toList_value wOf wcount wcount_cons wcount_perm weighted_fold_getD years_insert_get_ne zipIdx_add)
open TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights
open TinylambOpt.ResearchGoals.RecursiveDelta (index)

namespace V1
theorem index_getD_count (es : List Edge) (x k : Nat) :
    ((index es).getD x []).count k = ((es.filter fun e => e.1 == x).map Prod.snd).count k := by
  simpa [index] using index_getD_general_count es ({} : Std.HashMap Nat (List Nat)) x k

theorem index_getD_length (es : List Edge) (x : Nat) :
    ((index es).getD x []).length = ((es.filter fun e => e.1 == x).map Prod.snd).length := by
  simpa [index] using index_getD_general_length es ({} : Std.HashMap Nat (List Nat)) x

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_228537a8db
