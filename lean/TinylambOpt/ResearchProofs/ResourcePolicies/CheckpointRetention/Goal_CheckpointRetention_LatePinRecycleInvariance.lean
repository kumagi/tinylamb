import TinylambOpt.ResearchProofs.SharedPairs.Pair_501c5a5220
import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_CheckpointRetention_LatePinRecycleInvariance
open TinylambOpt.ResearchProofs.SharedPairs.Pair_501c5a5220.V1 (foldl_min_eq_of_le)
open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention


theorem sound : LatePinRecycleInvariance.Goal := by
  intro segs cp pins x hfloor
  have heq := foldl_min_eq_of_le pins cp hfloor
  simp only [retained, floorAt, List.foldl_cons, heq]
  rfl
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_CheckpointRetention_LatePinRecycleInvariance
