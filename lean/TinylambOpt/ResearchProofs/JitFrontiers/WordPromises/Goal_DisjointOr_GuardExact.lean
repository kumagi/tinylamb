import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
import TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.BV64

/-!
A fixed-width SQL expression fast path depends on the integer range and representation
facts used to justify its machine operations.

Proved

- `DisjointOr.GuardExact` — A concrete machine-bit test recognizes precisely the
  defined domain.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_DisjointOr_GuardExact
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (floorMask_toNat signed_not_overflow)

open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.DisjointOr




theorem sound : DisjointOr.GuardExact.Goal :=
  fun x y => BV64.and_eq_zero_iff_beq (x := x) (y := y)

end TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_DisjointOr_GuardExact
