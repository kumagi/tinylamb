import TinylambOpt.ResearchProofs.SharedPairs.Pair_a97ba11cff
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a3eaf7bdfa
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a97ba11cff.V1 (step_false)
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.PrefixOnes

namespace V1
theorem step_true (q : Nat) : model.step q true = if q == 1 then none else some 0 := by
  simp [model]

theorem count_formula : ∀ n q : Nat, count model n q = if q == 1 then 1 else n + 1 := by
  intro n
  induction n with
  | zero =>
      intro q
      simp [count, model]
  | succ n ih =>
      intro q
      change ((model.step q false).map (count model n)).getD 0 +
          ((model.step q true).map (count model n)).getD 0 =
        (if q == 1 then 1 else (n + 1) + 1)
      rw [step_false, step_true]
      by_cases hq : q == 1 <;> simp [hq, ih] <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a3eaf7bdfa
