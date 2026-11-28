import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Refuted by counterexample

- `EarliestEviction` — Taking the minimum forgotten timestamp instead is an aggressive
  precision shortcut.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_EarliestEviction
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem refute : ¬ EarliestEviction.Goal := by
  intro h
  have hans : answer ⟨0,1,2,5⟩ ((List.map Change.ts [⟨0,0,0⟩,⟨0,1,9⟩]).min?.getD 0) [] = some false := by native_decide
  have hh := h ⟨0,1,2,5⟩ [⟨0,0,0⟩,⟨0,1,9⟩] [] false hans
  have hbad : ¬ exact ⟨0,1,2,5⟩ ([⟨0,0,0⟩,⟨0,1,9⟩] ++ ([] : List Change)) = false := by native_decide
  exact hbad hh

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_EarliestEviction
