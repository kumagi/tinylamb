import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `RootLocalFence` — Per-root watermarks avoid fallback for evictions on another root.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_RootLocalFence
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : RootLocalFence.Goal := by
  intro q lost kept b hans
  unfold answer at hans
  by_cases hlo : q.lo ≥ q.hi
  · have hb : b = false := by simpa [hlo] using hans
    subst b
    apply List.any_eq_false.mpr
    intro c hc
    simp only [List.mem_append] at hc
    rcases hc with hc | hc
    · simpa [impossibleTouch q c hlo]
    · simpa [impossibleTouch q c hlo]
  · by_cases hsnap : q.snap < latest (relevant q lost)
    · simp [hlo, hsnap] at hans
    · have hb : b = exact q kept := by
        have := hans
        simpa [hlo, hsnap] using this.symm
      subst b
      have hf : lost.any (touches q) = false := by
        apply noTouch q (latest (relevant q lost))
        · omega
        · intro c hc ht
          have hrel : c ∈ relevant q lost := by
            unfold relevant
            apply List.mem_filter.mpr
            refine ⟨hc, ?_⟩
            have ht' := ht
            simp only [touches, Bool.and_eq_true, decide_eq_true_eq] at ht'
            exact ht'.1.1.1
          exact ts_le_latest c (relevant q lost) hrel
      simp [exact, List.any_append, hf]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_RootLocalFence
