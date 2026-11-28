import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_fe4468e57e
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Samples

namespace V1
theorem countP_const_false {α : Type} (ss : List α) :
    ss.countP (fun _ => false) = 0 := by
  induction ss with
  | nil => rfl
  | cons s ss ih => simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_fe4468e57e
