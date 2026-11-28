import TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_87249f2e4c
open TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e.V1 (alt alt_append alt_cons measure_alt neg_one_pow_succ)
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem alt_shift (k : Nat) (x : Series) : alt k x = (-1 : Int) ^ k * alt 0 x := by
  induction x generalizing k with
  | nil => simp [alt]
  | cons a xs ih =>
      rw [alt_cons, ih (k + 1), alt_cons, ih 1]
      rw [neg_one_pow_succ]
      simp only [Int.pow_zero]
      grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_87249f2e4c
