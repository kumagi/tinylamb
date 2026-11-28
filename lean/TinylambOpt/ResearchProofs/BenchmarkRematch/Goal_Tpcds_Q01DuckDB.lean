import TinylambOpt.ResearchProofs.SharedPairs.Pair_f8c4c29683
import TinylambOpt.ResearchGoals.BenchmarkRematch.Tpcds

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.BenchmarkRematch.Tpcds_Q01DuckDB
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f8c4c29683.V1 (filter_subset)

open TinylambOpt.ResearchGoals.BenchmarkRematch
open TinylambOpt.ResearchGoals.BenchmarkRematch.Tpcds


theorem sound : Q01DuckDB.Goal := by
  intro returns tn store htn
  refine filter_subset (fun r => tn r.1) (fun r => r.1 == store) returns ?_
  intro r _ hq
  have : r.1 = store := by simpa using hq
  subst this
  exact htn

end TinylambOpt.ResearchProofs.BenchmarkRematch.Tpcds_Q01DuckDB
