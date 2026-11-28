import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_385b98671f
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
theorem sum_filter_eq_sum_if (rs : Rows) (f : Point × Int → Bool) :
    ((rs.filter f).map Prod.snd).sum =
      (rs.map (fun r => if f r then r.2 else 0)).sum := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
    by_cases h : f r = true <;> simp [h, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_385b98671f
