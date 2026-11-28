import TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a563c451ea

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.Goal_Q42_RowCountBoundsDistinctOffsetEmptyGoal
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a563c451ea.V1 (eraseDups_length_le)

open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench


theorem sound : Q42_RowCountBoundsDistinctOffsetEmptyGoal := by
  intro pairs off h
  apply List.drop_eq_nil_iff.mpr
  exact Nat.le_trans (eraseDups_length_le pairs) h

end TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.Goal_Q42_RowCountBoundsDistinctOffsetEmptyGoal
