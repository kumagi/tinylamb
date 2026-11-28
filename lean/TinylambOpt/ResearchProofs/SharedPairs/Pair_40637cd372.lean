import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_40637cd372
open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

namespace V1
theorem floorAt_min_start (ps : List Nat) (a b : Nat) :
    floorAt (min a b) ps = min a (floorAt b ps) := by
  simpa [floorAt] using
    (List.foldl_assoc (op := min) (l := ps) (a₁ := a) (a₂ := b))

theorem floorAt_cons (cp x : Nat) (pins : List Nat) :
    floorAt cp (x :: pins) = min x (floorAt cp pins) := by
  cases pins with
  | nil => simp [floorAt, Nat.min_comm]
  | cons p ps =>
      change floorAt (min (min cp x) p) ps = min x (floorAt (min cp p) ps)
      rw [show min (min cp x) p = min x (min cp p) by omega]
      exact floorAt_min_start ps x (min cp p)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_40637cd372
