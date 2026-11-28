import TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench
import TinylambOpt.ResearchGoals.QueryRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d038ebd65c
open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench

namespace V1
theorem countWhere_filter_and {α : Type} (xs : List α) (p q : α → Bool) :
    countWhere (xs.filter p) q = countWhere xs (fun x => p x && q x) := by
  simp [countWhere, List.filter_filter, Bool.and_comm]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d038ebd65c
