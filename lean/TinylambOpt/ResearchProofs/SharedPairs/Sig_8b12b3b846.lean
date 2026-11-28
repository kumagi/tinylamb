import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8b12b3b846
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem intersection_step_pos (a b : Progression) :
    0 < (intersection a b).step := by
  unfold intersection
  by_cases h1 : a.n == 0 <;> by_cases h2 : b.n == 0 <;>
    by_cases h3 : a.step == 0 <;> by_cases h4 : b.step == 0 <;>
    by_cases h5 : (b.lo - a.lo) % ((a.step.gcd b.step : Nat) : Int) != 0 <;>
    simp [h1, h2, h3, h4, h5]
  all_goals
    have ha : 0 < a.step := Nat.pos_of_ne_zero (by simpa using h3)
    have hb : 0 < b.step := Nat.pos_of_ne_zero (by simpa using h4)
    exact Nat.mul_pos (Nat.div_gcd_pos_of_pos_left b.step ha) hb

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8b12b3b846
