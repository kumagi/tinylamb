import TinylambOpt.ResearchProofs.SharedPairs.Pair_cb963cbdc1
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `RotatedPlane.SparseGather` — Only source bytes requested by selected ordinals need
  to survive cache eviction.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_RotatedPlane_SparseGather
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cb963cbdc1.V1 (sparseGather_of_layout)

open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.RotatedPlane


theorem sound_SparseGather : RotatedPlane.SparseGather.Goal := by
  exact sparseGather_of_layout RotatedPlane.layout

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_RotatedPlane_SparseGather
