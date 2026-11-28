import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0ac9a00cd2
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
theorem sum_filter_eq_sum_if (rs : Rows) (f : Point × Int → Bool) (g : Point × Int → Int) :
    ((rs.filter f).map g).sum = (rs.map (fun r => if f r then g r else 0)).sum := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
      by_cases h : f r = true <;> simp [h, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0ac9a00cd2
