import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_59cf3677b1
open TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation.RollupParentTotalsFromLeafPartitions

namespace V1
theorem perm_sum_eq {l1 l2 : List Int} (h : l1.Perm l2) : l1.sum = l2.sum := by
  induction h with
  | nil => rfl
  | cons x h ih => simp [List.sum_cons, ih]
  | swap x y l => simp [List.sum_cons]; omega
  | trans h1 h2 ih1 ih2 => exact ih1.trans ih2

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_59cf3677b1
