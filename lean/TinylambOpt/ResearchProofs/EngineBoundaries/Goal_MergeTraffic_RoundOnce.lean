import TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59
import TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic

/-!
A merge or compaction can reorganize its input streams subject to the modeled ordering,
traffic, and retention constraints.

Refuted by counterexample

- `RoundOnce` — Summing byte costs then rounding once can undercount per-run transfers.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_RoundOnce
open TinylambOpt.ResearchProofs.SharedPairs.Pair_455963ed59.V1 (alignedTree depthBytes_succ mass_dvd pages_mono pages_mul peak_le_twice_mass)

open TinylambOpt.ResearchGoals.EngineBoundaries.MergeTraffic







theorem refute : ¬ RoundOnce.Goal := by
  intro h
  have hh := h 2 (.merge (.leaf 1) (.leaf 1)) (by decide)
  have hbad : ¬ pages 2 (io (.merge (.leaf 1) (.leaf 1) : Tree)) = pageIO 2 (.merge (.leaf 1) (.leaf 1) : Tree) := by native_decide
  exact hbad hh

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_MergeTraffic_RoundOnce
