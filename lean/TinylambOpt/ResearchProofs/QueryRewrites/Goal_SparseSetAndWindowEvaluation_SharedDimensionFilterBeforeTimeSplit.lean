import TinylambOpt.ResearchProofs.SharedPairs.Pair_de5905871e
import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation

set_option linter.unusedSimpArgs false
set_option linter.deprecated false


/-!
# SharedDimensionFilterBeforeTimeSplit
-/

set_option maxHeartbeats 0

namespace TinylambOpt.ResearchProofs.QueryRewrites.SparseSetAndWindowEvaluation.Goal_SharedDimensionFilterBeforeTimeSplit
open TinylambOpt.ResearchProofs.SharedPairs.Pair_de5905871e.V1 (countWhere_shared)
open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation.SharedDimensionFilterBeforeTimeSplit


theorem sound : Goal := by
  intro facts hour
  simp only [countWhere_shared]

end TinylambOpt.ResearchProofs.QueryRewrites.SparseSetAndWindowEvaluation.Goal_SharedDimensionFilterBeforeTimeSplit
