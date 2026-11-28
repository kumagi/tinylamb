import TinylambOpt.ResearchProofs.SharedPairs.Pair_a41cedac49
import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_CheckpointRetention_RetiredPinRetentionMonotonicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a41cedac49.V1 (foldl_min_eq_of_mem foldl_min_le_init foldl_min_le_of_mem foldl_min_le_of_subset)
open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention





theorem sound : RetiredPinRetentionMonotonicity.Goal := by
  intro segs cp old fresh hsub seg hseg
  simp only [retained, List.mem_filter, decide_eq_true_eq] at hseg ⊢
  refine ⟨hseg.1, ?_⟩
  have hle : floorAt cp old ≤ floorAt cp fresh :=
    foldl_min_le_of_subset fresh old cp hsub
  exact Nat.lt_of_le_of_lt hle hseg.2
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_CheckpointRetention_RetiredPinRetentionMonotonicity
