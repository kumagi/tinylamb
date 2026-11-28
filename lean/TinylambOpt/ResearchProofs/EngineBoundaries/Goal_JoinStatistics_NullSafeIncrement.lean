import TinylambOpt.ResearchProofs.SharedPairs.Pair_85331bf085
import TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics

/-!
Join summaries and statistics must retain the multiplicity or bounds that the SQL
planner derives from them.

Proved

- `NullSafeIncrement` — An equality join's NULL-safe variant adds precisely the
  NULL-by-NULL rectangle.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_JoinStatistics_NullSafeIncrement
open TinylambOpt.ResearchProofs.SharedPairs.Pair_85331bf085.V1 (count_filterMap_some)

open TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics
open TinylambOpt.ResearchGoals.SearchBounds (fanout)


theorem sound : NullSafeIncrement.Goal := by
  intro a b
  induction a with
  | nil => simp [fanout]
  | cons x xs ih =>
      cases x with
      | none =>
          simp [fanout, ih, Nat.add_mul, Nat.one_mul, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
      | some k =>
          simp [fanout, ih, count_filterMap_some, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_JoinStatistics_NullSafeIncrement
