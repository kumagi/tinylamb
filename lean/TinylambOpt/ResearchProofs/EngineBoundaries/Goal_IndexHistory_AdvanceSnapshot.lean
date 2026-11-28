import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `AdvanceSnapshot` — A clean range for an old snapshot is also clean for later
  snapshots.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_AdvanceSnapshot
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : AdvanceSnapshot.Goal := by
  intro q t cs hsnap hclean
  have hc : ∀ c, touches {q with snap := t} c = true → touches q c = true := by
    intro c ht
    simp only [touches, Bool.and_eq_true, decide_eq_true_eq] at ht ⊢
    exact ⟨⟨⟨ht.1.1.1, ht.1.1.2⟩, ht.1.2⟩, by omega⟩
  rw [exact] at hclean ⊢
  apply List.any_eq_false.mpr
  intro c hcmem htrue
  exact (List.any_eq_false.mp hclean c hcmem) (hc c htrue)

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_AdvanceSnapshot
