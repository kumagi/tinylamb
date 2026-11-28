import TinylambOpt.ResearchProofs.SharedPairs.Pair_ec5d06dd3f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_2127b47d97
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `FirstLastChange.RepeatPower` — Evaluate grammar repetition by binary powers of the
  summary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_FirstLastChange_RepeatPower
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ec5d06dd3f.V1 (edges_append gen getLast?_append_right getLast_cons_eq_getD stitch_agg)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2127b47d97.V1 (repeatPower_of_stitch)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.FirstLastChange

/-! ## Small-input truth checks -/


private def probe (n k : Nat) : Bool :=
  (gen n).all (fun xs =>
    repeatState agg (agg.reference xs) k == agg.reference (List.replicate k xs).flatten)

#eval probe 3 5
#eval probe 4 7
#eval probe 5 9

/-! ## `agg` stitches arbitrary lists -/





/-! ## Generic binary-power derivation from a stitching fold -/


/-! ## Goal -/

theorem sound_RepeatPower : FirstLastChange.RepeatPower.Goal :=
  repeatPower_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_FirstLastChange_RepeatPower
