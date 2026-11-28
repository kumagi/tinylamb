import TinylambOpt.ResearchProofs.SharedPairs.Pair_db1f02b5c5
import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_RetiredPinRetentionMonotonicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_db1f02b5c5.V1 (floorAt_cons floorAt_le_of_mem floorAt_le_start floorAt_min_start floorAt_subset_le)

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention


/-! Removing reader pins cannot lower the recycle floor. Every retained
segment at the larger (post-removal) floor also clears the smaller floor of
the superset of pins, so retirement never loses a needed segment. -/

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention






theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention.RetiredPinRetentionMonotonicity.Goal := by
  intro segs cp old fresh hfresh seg hseg
  have hle : floorAt cp old ≤ floorAt cp fresh := floorAt_subset_le old fresh cp hfresh
  simp only [retained, List.mem_filter] at hseg ⊢
  exact ⟨hseg.1, by simp [Nat.lt_of_le_of_lt hle (of_decide_eq_true hseg.2)]⟩
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_RetiredPinRetentionMonotonicity
