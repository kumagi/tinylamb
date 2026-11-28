import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation
import TinylambOpt.ResearchGoals.QueryRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_de5905871e
open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation.SharedDimensionFilterBeforeTimeSplit

namespace V1
theorem countWhere_shared (facts : List (Nat × Bool)) (hour : Nat → Nat) (lo : Nat) :
    countWhere ((facts.filter Prod.snd).map Prod.fst) (fun k => decide (lo ≤ hour k ∧ hour k ≤ lo + 1)) =
      countWhere facts (fun x => x.2 && decide (lo ≤ hour x.1 ∧ hour x.1 ≤ lo + 1)) := by
  unfold countWhere
  have h :
      ((facts.filter Prod.snd).map Prod.fst).filter (fun k => decide (lo ≤ hour k ∧ hour k ≤ lo + 1))
      =
      (facts.filter (fun x => x.2 && decide (lo ≤ hour x.1 ∧ hour x.1 ≤ lo + 1))).map Prod.fst := by
    rw [List.filter_map]
    simp only [Function.comp, List.filter_filter]
    congr 1
    apply List.filter_congr
    intro x hx
    cases hs : x.2 <;> simp [hs]
  rw [h, List.length_map]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_de5905871e
