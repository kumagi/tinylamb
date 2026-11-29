import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b41d90c06e
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
theorem sum_map_left_mul (rs : Rows) (c : Int) :
    (rs.map (fun r => c * r.2)).sum = c * (rs.map Prod.snd).sum := by
  induction rs with
  | nil => simp
  | cons r rs ih => simp [ih, Int.mul_add]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b41d90c06e
