import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `EvictionFence` — Every precise answer from a bounded journal matches the complete
  history.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_EvictionFence
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : EvictionFence.Goal := by
  intro q lost kept b hans
  unfold answer at hans
  by_cases hlo : q.lo ≥ q.hi
  · have hb : b = false := by simpa [hlo] using hans
    subst b
    have hf1 : lost.any (touches q) = false := by
      apply List.any_eq_false.mpr
      intro c hc
      simpa [impossibleTouch q c hlo]
    have hf2 : kept.any (touches q) = false := by
      apply List.any_eq_false.mpr
      intro c hc
      simpa [impossibleTouch q c hlo]
    simp [exact, List.any_append, hf1, hf2]
  · by_cases hsnap : q.snap < latest lost
    · simp [hlo, hsnap] at hans
    · have hb : b = exact q kept := by
        have := hans
        simpa [hlo, hsnap] using this.symm
      subst b
      have hf : lost.any (touches q) = false := by
        apply noTouch q (latest lost)
        · omega
        · intro c hc ht
          exact ts_le_latest c lost hc
      simp [exact, List.any_append, hf]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_EvictionFence
