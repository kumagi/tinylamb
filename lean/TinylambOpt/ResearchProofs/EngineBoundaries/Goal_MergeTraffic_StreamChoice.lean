import TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59
import TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic

/-!
A merge or compaction can reorganize its input streams subject to the modeled ordering,
traffic, and retention constraints.

Proved

- `StreamChoice` — Streaming the root changes no cost ordering among plans for the same
  non-leaf input.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_StreamChoice
open TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59.V1 (alignedTree depthBytes_succ mass_dvd pages_mono pages_mul peak_le_twice_mass)

open TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic







theorem sound : StreamChoice.Goal := by
  intro a b c d h
  simp [stream, io]
  omega

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_StreamChoice
