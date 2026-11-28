import TinylambOpt.ResearchProofs.SharedPairs.Pair_e6682a099b
import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_SharedFileIncrementalCharge
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e6682a099b.V1 (count_eraseDups count_filter_mem eraseDups_union_perm mem_removeAll not_contains_eraseDups perm_sum)

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention


set_option maxHeartbeats 0

/-! Deduplicating the union of a new generation's files and the live roots is
a permutation of (live root files) followed by (new files absent from live).
Since list sums are permutation invariant, the incremental bytes charge adds
up without double-counting a shared file id. -/

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention.SharedFileIncrementalCharge.Goal := by
  intro roots g bytes
  have hperm := eraseDups_union_perm g.files (roots.flatMap Generation.files)
  have hsum := perm_sum (hperm.map bytes)
  simpa using hsum
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_SharedFileIncrementalCharge
