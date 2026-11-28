import TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench
import TinylambOpt.ResearchGoals.QueryRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d5f6ee5260
open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench

namespace V1
theorem countWhere_flatten {α : Type} (blocks : List (List α)) (p : α → Bool) :
    countWhere blocks.flatten p = (blocks.map (fun b => countWhere b p)).sum := by
  induction blocks with
  | nil => simp [countWhere]
  | cons b bs ih =>
      simp only [List.flatten_cons, countWhere, List.filter_append, List.length_append,
        List.map_cons, List.sum_cons]
      have ih' : (bs.flatten.filter p).length = (bs.map (fun x => (x.filter p).length)).sum := by
        simpa [countWhere] using ih
      rw [ih']

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d5f6ee5260
