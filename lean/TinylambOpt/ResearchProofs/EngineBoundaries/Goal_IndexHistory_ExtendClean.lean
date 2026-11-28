import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `ExtendClean` — Reusing a clean result after new commits requires checking only the
  appended suffix.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_ExtendClean
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : ExtendClean.Goal := by
  intro q old delta h
  rw [exact] at h
  change (old ++ delta).any (touches q) = delta.any (touches q)
  rw [List.any_append]
  simp [h]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_ExtendClean
