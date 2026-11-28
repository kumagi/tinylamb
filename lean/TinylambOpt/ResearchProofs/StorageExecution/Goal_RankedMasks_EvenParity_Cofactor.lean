import TinylambOpt.ResearchProofs.SharedPairs.Pair_0ba8d982fb
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `EvenParity.Cofactor` — Compute a parallel shard count by conditioning on its prefix
  state.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_EvenParity_Cofactor
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0ba8d982fb.V1 (cofactor_all sum_map_zero)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.EvenParity

-- Truth check on small inputs (including states outside the usual range).
private def check : Bool :=
  (List.range 9).all fun a =>
  (List.range 4).all fun b =>
  (List.range 4).all fun q =>
    decide (count model (a + b) q =
      ((words a).map (fun pre => ((run model q pre).map (count model b)).getD 0)).sum)

#eval check


-- The cofactor decomposition holds for every machine, not just EvenParity.

theorem sound_Cofactor : EvenParity.Cofactor.Goal := by
  intro q a b
  exact cofactor_all model a b q

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_EvenParity_Cofactor
