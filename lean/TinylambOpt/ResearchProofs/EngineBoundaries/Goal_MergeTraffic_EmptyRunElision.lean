import TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59
import TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic

/-!
A merge or compaction can reorganize its input streams subject to the modeled ordering,
traffic, and retention constraints.

Refuted by counterexample

- `EmptyRunElision` — Pre-merging a zero-byte run is free even if the other input is
  large.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_EmptyRunElision
open TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59.V1 (alignedTree depthBytes_succ mass_dvd pages_mono pages_mul peak_le_twice_mass)

open TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic







theorem refute : ¬ EmptyRunElision.Goal := by
  intro h
  have hh := h (.leaf 1 : Tree)
  have hbad : ¬ io (.merge (.leaf 0) (.leaf 1) : Tree) = io (.leaf 1 : Tree) := by native_decide
  exact hbad hh

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_EmptyRunElision
