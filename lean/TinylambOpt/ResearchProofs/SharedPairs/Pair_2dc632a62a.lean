import TinylambOpt.ResearchProofs.SharedPairs.Pair_2d899ea9b2
import TinylambOpt.ResearchGoals.AnalyticsWorkloads.HotKeyAndEpochAggregates
import TinylambOpt.ResearchGoals.BilateralEagerAggJoinPushdown

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2dc632a62a
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2d899ea9b2.V1 (beq_int_comm_h5 cons_append_perm_h2 filterMap_none_nil if_beq_zero_eq nnCount nnCount_eq_length nnSum nnSum_eq_sum nnSum_eq_zero_of_nnCount_eq_zero split_filter_perm_h2 sumOptListAux sumStep)
open TinylambOpt.ResearchGoals.AnalyticsWorkloads.HotKeyAndEpochAggregates
open TinylambOpt.ResearchGoals.BilateralEagerAggJoinPushdown (LRow PreAgg RRow refGroup refJoinedPairs sumOptList)

namespace V1
theorem sumOptList_char (xs : List (Option Int)) :
    sumOptList xs = if nnCount xs = 0 then none else some (nnSum xs) := by
  change xs.foldl sumStep none = if nnCount xs = 0 then none else some (nnSum xs)
  exact sumOptListAux none xs

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2dc632a62a
