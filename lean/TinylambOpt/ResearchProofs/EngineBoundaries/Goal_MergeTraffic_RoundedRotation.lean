import TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59
import TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic

/-!
A merge or compaction can reorganize its input streams subject to the modeled ordering,
traffic, and retention constraints.

Proved

- `RoundedRotation` — Choosing a rotation by page-rounded traffic still admits the
  byte-optimal orientation.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_RoundedRotation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59.V1 (alignedTree depthBytes_succ mass_dvd pages_mono pages_mul peak_le_twice_mass)

open TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic







theorem sound : RoundedRotation.Goal := by
  intro p a b c hp hma
  simp only [pageIO]
  simp [mass]
  have hassoc1 : mass a + mass b + mass c = mass a + (mass b + mass c) := by omega
  rw [hassoc1]
  have hle : pages p (mass a + mass b) ≤ pages p (mass b + mass c) := by
    apply pages_mono
    omega
  omega

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_RoundedRotation
