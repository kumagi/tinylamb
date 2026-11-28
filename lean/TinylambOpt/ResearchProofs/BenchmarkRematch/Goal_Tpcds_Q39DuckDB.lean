import TinylambOpt.ResearchProofs.SharedPairs.Pair_f8c4c29683
import TinylambOpt.ResearchGoals.BenchmarkRematch.Tpcds

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.BenchmarkRematch.Tpcds_Q39DuckDB
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f8c4c29683.V1 (filter_subset)

open TinylambOpt.ResearchGoals.BenchmarkRematch
open TinylambOpt.ResearchGoals.BenchmarkRematch.Tpcds


theorem sound : Q39DuckDB.Goal := by
  intro xs m hm
  refine filter_subset (fun r => r.1 == 1 || r.1 == 2) (fun r => r.1 == m) xs ?_
  intro r _ hq
  have hr : r.1 = m := by simpa using hq
  rcases hm with rfl | rfl <;> simp [hr]

end TinylambOpt.ResearchProofs.BenchmarkRematch.Tpcds_Q39DuckDB
