import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `MergeWatermarks` — Combining two eviction batches requires just their two upper
  timestamps.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_MergeWatermarks
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : MergeWatermarks.Goal := by
  intro a b
  unfold latest
  rw [maxList_eq (List.map Change.ts a), maxList_eq (List.map Change.ts b),
      maxList_eq (List.map Change.ts (a ++ b))]
  rw [List.map_append, maxList_append]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_MergeWatermarks
