import TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59
import TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic

/-!
A merge or compaction can reorganize its input streams subject to the modeled ordering,
traffic, and retention constraints.

Proved

- `RootPeak` — Peak scratch space with both inputs retained depends only on the
  combined root size.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_RootPeak
open TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59.V1 (alignedTree depthBytes_succ mass_dvd pages_mono pages_mul peak_le_twice_mass)

open TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic







theorem sound : RootPeak.Goal := by
  intro a b
  simp only [peak]
  have ha := peak_le_twice_mass a
  have hb := peak_le_twice_mass b
  omega

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_RootPeak
