import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `RangeFence` — An interval-specific eviction summary can recover precision on cold
  keys.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_RangeFence
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : RangeFence.Goal := by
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
  · let water := latest ((relevant q lost).filter (overlaps q))
    by_cases hsnap : q.snap < water
    · simp [hlo, hsnap, water] at hans
    · have hb : b = exact q kept := by
        have := hans
        simpa [hlo, hsnap, water] using this.symm
      subst b
      have hf : lost.any (touches q) = false := by
        apply noTouch q water
        · omega
        · intro c hc ht
          have ht' := ht
          simp only [touches, Bool.and_eq_true, decide_eq_true_eq] at ht'
          have hrel : c ∈ relevant q lost := by
            unfold relevant
            apply List.mem_filter.mpr
            exact ⟨hc, ht'.1.1.1⟩
          have hov : overlaps q c = true := by
            unfold overlaps
            simp [ht'.1.1.2, ht'.1.2]
          have hmem : c ∈ (relevant q lost).filter (overlaps q) := by
            exact List.mem_filter.mpr ⟨hrel, hov⟩
          exact ts_le_latest c ((relevant q lost).filter (overlaps q)) hmem
      simp [exact, List.any_append, hf]

example : ¬ EarliestEviction.Goal := by
  intro h
  have hans : answer ⟨0,1,2,5⟩ ((List.map Change.ts [⟨0,0,0⟩,⟨0,1,9⟩]).min?.getD 0) [] = some false := by native_decide
  have hh := h ⟨0,1,2,5⟩ [⟨0,0,0⟩,⟨0,1,9⟩] [] false hans
  have hbad : ¬ exact ⟨0,1,2,5⟩ ([⟨0,0,0⟩,⟨0,1,9⟩] ++ ([] : List Change)) = false := by native_decide
  exact hbad hh

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_RangeFence
