import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8762d4e70a
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
theorem sum_map_sub {β : Type} (bs : List β) (f g : β → Int) :
    (bs.map (fun b => f b - g b)).sum = (bs.map f).sum - (bs.map g).sum := by
  induction bs with
  | nil => simp
  | cons b bs ih => simp [ih]; omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8762d4e70a
