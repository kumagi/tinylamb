import TinylambOpt.ResearchProofs.SharedPairs.Pair_85331bf085
import TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics

/-!
Join summaries and statistics must retain the multiplicity or bounds that the SQL
planner derives from them.

Refuted by counterexample

- `UniformUpper` — A proposed NDV-based estimate used as an upper bound for an inner
  join.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_JoinStatistics_UniformUpper
open TinylambOpt.ResearchProofs.SharedPairs.Pair_85331bf085.V1 (count_filterMap_some)

open TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics
open TinylambOpt.ResearchGoals.SearchBounds (fanout)


theorem refute : ¬ UniformUpper.Goal := by
  intro h
  have hh := h [0] [0,0,1]
  have hbad : ¬ fanout [0] [0,0,1] * max [0].eraseDups.length [0,0,1].eraseDups.length ≤
      [0].length * [0,0,1].length := by native_decide
  exact hbad hh

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_JoinStatistics_UniformUpper
