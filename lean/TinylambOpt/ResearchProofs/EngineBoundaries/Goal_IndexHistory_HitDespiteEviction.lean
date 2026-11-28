import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `HitDespiteEviction` — An observed hit settles the query even when older evidence was
  discarded.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_HitDespiteEviction
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : HitDespiteEviction.Goal := by
  intro q kept lost h
  rw [exact] at h ⊢
  apply List.any_eq_true.mpr
  rcases List.any_eq_true.mp h with ⟨c, hc, ht⟩
  exact ⟨c, by simp [hc], ht⟩

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_HitDespiteEviction
