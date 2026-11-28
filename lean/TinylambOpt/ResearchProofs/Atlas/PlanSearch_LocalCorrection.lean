import TinylambOpt.ResearchProofs.SharedPairs.Pair_9bb0462d77
import TinylambOpt.ResearchGoals.Atlas.PlanSearch

/-!
The SQL optimizer can prune or reorganize its plan search only under the relevant
ordering and cost assumptions.

Proved

- `ParallelCuts.LocalCorrection` — `∀ xs cs i d, peak (groups (xs.modify i (·+d)) cs) ≤
  peak (groups xs cs)+d`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.PlanSearch_LocalCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9bb0462d77.V1 (drop_modify peak_cons sum_modify_le)

open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.ParallelCuts

/-! ### Small lemmas about `List.modify`, `List.drop` and `peak` -/




theorem sound_LocalCorrection : ParallelCuts.LocalCorrection.Goal := by
  intro xs cs
  induction cs generalizing xs with
  | nil =>
      intro i d
      simpa [groups, peak] using sum_modify_le xs i d
  | cons c cs ih =>
      intro i d
      simp only [groups]
      rw [peak_cons, peak_cons]
      have hhead : ((xs.modify i (· + d)).take c).sum ≤ (xs.take c).sum + d := by
        rw [List.take_modify]
        exact sum_modify_le (xs.take c) i d
      by_cases hic : i < c
      · rw [drop_modify]
        simp [hic]
        have htail : peak (groups (xs.drop c) cs) ≤ peak (groups (xs.drop c) cs) + d := by
          omega
        exact Nat.max_le.mpr
          ⟨Nat.le_trans hhead (Nat.add_le_add_right (Nat.le_max_left _ _) d),
           Nat.le_trans htail (Nat.add_le_add_right (Nat.le_max_right _ _) d)⟩
      · rw [drop_modify]
        simp [hic]
        have htail := ih (xs.drop c) (i - c) d
        exact Nat.max_le.mpr
          ⟨Nat.le_trans hhead (Nat.add_le_add_right (Nat.le_max_left _ _) d),
           Nat.le_trans htail (Nat.add_le_add_right (Nat.le_max_right _ _) d)⟩

end TinylambOpt.ResearchProofs.Atlas.PlanSearch_LocalCorrection
