import TinylambOpt.ResearchProofs.SharedPairs.Pair_bd314b81f9
import TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SpillExtents.Goal_ScatterReadSlice
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bd314b81f9.V1 (drop_take_append scatter_slice_aux take_append_prefix)

open TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents


/-! Scratch proof: a scatter read selects exactly the byte slice of the
    flattened extents. Prefix bases from scanl give each chunk's global start,
    and the auxiliary theorem splices the per-chunk slices across the boundary. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

open TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents




theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents.ScatterReadSlice.Goal := by
  intro chunks start len
  simpa using scatter_slice_aux chunks 0 start len
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SpillExtents.Goal_ScatterReadSlice
