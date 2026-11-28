import TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59
import TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic

/-!
A merge or compaction can reorganize its input streams subject to the modeled ordering,
traffic, and retention constraints.

Proved

- `WeightedDepth` — A weighted external path length prices all intermediate read/write
  traffic.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_WeightedDepth
open TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59.V1 (alignedTree depthBytes_succ mass_dvd pages_mono pages_mul peak_le_twice_mass)

open TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic







theorem sound : WeightedDepth.Goal := by
  intro t
  induction t with
  | leaf n => simp [io, depthBytes]
  | merge a b iha ihb =>
      rw [io, depthBytes, depthBytes_succ, depthBytes_succ, iha, ihb]
      omega

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_WeightedDepth
