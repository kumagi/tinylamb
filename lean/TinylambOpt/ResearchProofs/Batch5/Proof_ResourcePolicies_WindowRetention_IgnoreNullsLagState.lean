import TinylambOpt.ResearchProofs.SharedPairs.Pair_af83dae375
import TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.WindowRetention.Goal_IgnoreNullsLagState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_af83dae375.V1 (halo_compose)

open TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention


/-!
IGNORE NULLS lag state keeps only the last `k` non-NULL payloads. Because
filtering NULLs distributes over append, replacing the old morsel's kept payloads
by their trailing halo yields the same kept payloads as filtering the combined
stream, so a fixed-width non-NULL state suffices across a boundary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000


theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention.IgnoreNullsLagState.Goal := by
  intro a b k
  simpa [List.filterMap_append] using (halo_compose (a.filterMap id) (b.filterMap id) k)
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.WindowRetention.Goal_IgnoreNullsLagState
