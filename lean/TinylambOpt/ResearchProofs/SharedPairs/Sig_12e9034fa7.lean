import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_12e9034fa7
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem delta_sum (x : Series) : (delta x).sum = x.getLast?.getD 0 - x.head?.getD 0 := by
  induction x with
  | nil => simp [delta, adj]
  | cons a xs ih =>
      cases xs with
      | nil => simp [delta, adj]
      | cons b bs =>
          simp [delta, adj] at ih ⊢
          omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_12e9034fa7
