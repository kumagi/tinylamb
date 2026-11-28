import TinylambOpt.ResearchProofs.SharedPairs.Pair_993ad43e60
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `BitOccupancy.Stitch` — Compute a page boundary correction using only the two
  serialized states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_Stitch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_993ad43e60.V1 (fold_or_shift gen mask mask_append)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BitOccupancy


private def probe (n : Nat) : Bool :=
  let ls := gen n
  ls.all (fun a => ls.all (fun b =>
    agg.join (agg.reference a) (agg.reference b) == agg.reference (a ++ b)))

-- Small-input truth check: both enumerations return `true`.
#eval probe 2
#eval probe 3




theorem sound_Stitch : BitOccupancy.Stitch.Goal := by
  intro a b
  simp only [agg, List.length_append]
  exact Prod.ext rfl (mask_append a b).symm

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_Stitch
