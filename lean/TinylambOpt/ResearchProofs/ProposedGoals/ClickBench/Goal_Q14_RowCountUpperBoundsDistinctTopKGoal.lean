import TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a563c451ea

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.Goal_Q14_RowCountUpperBoundsDistinctTopKGoal
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a563c451ea.V1 (eraseDups_length_le)

open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench


theorem sound : Q14_RowCountUpperBoundsDistinctTopKGoal := by
  intro users tau h
  exact Nat.lt_of_le_of_lt (eraseDups_length_le users) h

end TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.Goal_Q14_RowCountUpperBoundsDistinctTopKGoal
