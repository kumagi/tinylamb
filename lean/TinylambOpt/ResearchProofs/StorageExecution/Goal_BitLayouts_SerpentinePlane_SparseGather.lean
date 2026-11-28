import TinylambOpt.ResearchProofs.SharedPairs.Pair_cb963cbdc1
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `SerpentinePlane.SparseGather` — Only source bytes requested by selected ordinals
  need to survive cache eviction.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_SparseGather
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cb963cbdc1.V1 (sparseGather_of_layout)

open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentinePlane


theorem sound_SparseGather : SerpentinePlane.SparseGather.Goal := by
  exact sparseGather_of_layout SerpentinePlane.layout

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_SparseGather
