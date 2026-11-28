import TinylambOpt.ResearchProofs.SharedPairs.Pair_f8c4c29683
import TinylambOpt.ResearchGoals.BenchmarkRematch.Tpcds

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.BenchmarkRematch.Tpcds_Q30DuckDB
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f8c4c29683.V1 (filter_subset)

open TinylambOpt.ResearchGoals.BenchmarkRematch
open TinylambOpt.ResearchGoals.BenchmarkRematch.Tpcds


theorem sound : Q30DuckDB.Goal := by
  intro states returns k hk
  refine filter_subset (fun r => states.eraseDups.contains r.1) (fun r => r.1 == k) returns ?_
  intro r _ hq
  have : r.1 = k := by simpa using hq
  subst this
  simpa using List.mem_eraseDups.mpr hk

end TinylambOpt.ResearchProofs.BenchmarkRematch.Tpcds_Q30DuckDB
