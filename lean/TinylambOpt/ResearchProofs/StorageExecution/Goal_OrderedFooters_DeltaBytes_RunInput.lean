import TinylambOpt.ResearchProofs.SharedPairs.Pair_833ed6e7ea
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7db31694ae
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `DeltaBytes.RunInput` — Consume the lengths on a run-encoded column directly.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_DeltaBytes_RunInput
open TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d.V1 (repeatPower_of_stitch runInput_of_stitch)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_833ed6e7ea.V1 (edges_append getLast?_append_right getLast_cons_eq_getD stitch_agg)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7db31694ae.V1 (genRuns)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes

/-! ## Small-input truth checks -/


private def probe (n : Nat) : Bool :=
  (genRuns n).all (fun rs =>
    (rs.map (fun (v, k) => repeatState agg (agg.reference [v]) k)).foldl agg.join
        (agg.reference []) ==
      agg.reference (rs.flatMap (fun (v, k) => List.replicate k v)))

#eval probe 2
#eval probe 3

/-! ## Binary powering of a fold is correct whenever `stitch` holds. -/


/-! ## Supporting list facts for the predecessor-coded byte summary. -/





/-! ## `stitch` implies that a run-encoded column can be consumed directly. -/


/-! ## The goal -/

theorem sound_RunInput : DeltaBytes.RunInput.Goal := by
  exact runInput_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_DeltaBytes_RunInput
