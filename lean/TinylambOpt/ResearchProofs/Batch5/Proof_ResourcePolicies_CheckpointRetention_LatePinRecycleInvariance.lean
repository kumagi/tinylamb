import TinylambOpt.ResearchProofs.SharedPairs.Pair_40637cd372
import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_LatePinRecycleInvariance
open TinylambOpt.ResearchProofs.SharedPairs.Pair_40637cd372.V1 (floorAt_cons floorAt_min_start)

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention


/-! Adding a pin that starts not before the current floor cannot lower the
floor. The fold over pins is a commutative/associative minimum, so prepending
the pin merely inserts `min` into an already smaller accumulator. -/

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention



theorem sound :
    TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention.LatePinRecycleInvariance.Goal := by
  intro segs cp pins x hx
  rw [floorAt_cons]
  rw [Nat.min_eq_right hx]
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_LatePinRecycleInvariance
