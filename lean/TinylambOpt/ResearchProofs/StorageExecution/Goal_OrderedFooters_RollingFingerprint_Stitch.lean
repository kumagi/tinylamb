import TinylambOpt.ResearchProofs.SharedPairs.Pair_04c0c5fa1c
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `RollingFingerprint.Stitch` — Compute a page boundary correction using only the two
  serialized states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_RollingFingerprint_Stitch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_04c0c5fa1c.V1 (fold_mod fpHash fpHash_append fpHash_eq_raw_mod fpPow fpPow_append modulus rawHash raw_append raw_fold stitch_agg)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.RollingFingerprint









theorem sound_Stitch : Stitch.Goal := stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_RollingFingerprint_Stitch
