import TinylambOpt.ResearchProofs.SharedPairs.Pair_833ed6e7ea
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `DeltaBytes.RepeatPower` — Evaluate grammar repetition by binary powers of the
  summary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_DeltaBytes_RepeatPower
open TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d.V1 (repeatPower_of_stitch)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_833ed6e7ea.V1 (edges_append getLast?_append_right getLast_cons_eq_getD stitch_agg)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.DeltaBytes

-- Binary powering of a fold is correct whenever `join` extends `reference` on
-- concatenated lists (i.e. whenever `stitch` holds).

-- Supporting list facts for the predecessor-coded byte summary.




theorem sound_RepeatPower : DeltaBytes.RepeatPower.Goal := repeatPower_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_DeltaBytes_RepeatPower
