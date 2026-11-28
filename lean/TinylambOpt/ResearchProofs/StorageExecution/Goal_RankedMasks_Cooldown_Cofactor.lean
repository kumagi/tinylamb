import TinylambOpt.ResearchProofs.SharedPairs.Pair_0ba8d982fb
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `Cooldown.Cofactor` — Compute a parallel shard count by conditioning on its prefix
  state.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_Cooldown_Cofactor
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0ba8d982fb.V1 (cofactor_all sum_map_zero)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.Cooldown

-- Truth check on small inputs, including states the machine rarely reaches.
private def check : Bool :=
  (List.range 10).all fun a =>
  (List.range 5).all fun b =>
  (List.range 5).all fun q =>
    decide (count model (a + b) q =
      ((words a).map (fun pre => ((run model q pre).map (count model b)).getD 0)).sum)

#eval check


-- Splitting a count at every length-`a` prefix is machine-independent:
-- `run` is deterministic, so a prefix either dies (contributing 0) or lands in a
-- unique state whose continuation count is given by the induction hypothesis.

theorem sound_Cofactor : Cooldown.Cofactor.Goal := by
  intro q a b
  exact cofactor_all model a b q

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_Cooldown_Cofactor
