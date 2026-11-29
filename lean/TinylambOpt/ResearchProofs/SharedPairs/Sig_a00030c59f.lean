import TinylambOpt.ResearchProofs.SharedPairs.Pair_221b3c9bf9
import TinylambOpt.ResearchProofs.QueryRewrites.DictionaryFiltersAndRanking.TimestampTieBoundaryForSecondarySort
import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a00030c59f
open TinylambOpt.ResearchProofs.SharedPairs.Pair_221b3c9bf9.V1 (cmpAntisym cmpTotal cmpTrans count_filter_of_pred_false count_filter_of_pred_true map_eq_self_of_fst_eq partition_perm)
open TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates
open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ResearchProofs.QueryRewrites.DictionaryFiltersAndRanking
open TinylambOpt.ResearchProofs.QueryRewrites.DictionaryFiltersAndRanking.TimestampTieBoundaryForSecondarySort

namespace V1
theorem tiedRows_perm (rs : List (Nat × Nat)) time :
    (rs.filter (fun r => r.1 == time)).Perm
      ((forKey rs time).map (fun k => (time, k))) := by
  unfold forKey
  simp only [List.map_map, Function.comp_apply]
  change (rs.filter (fun r => r.1 == time)).Perm
    ((rs.filter (fun r => r.1 == time)).map (fun r => (time, r.2)))
  rw [map_eq_self_of_fst_eq (rs.filter (fun r => r.1 == time)) time (by
    intro r hr
    exact (List.mem_filter.mp hr).2)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a00030c59f
