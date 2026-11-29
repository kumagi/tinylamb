import TinylambOpt.ResearchProofs.SharedPairs.Pair_6cfb5e36c2
import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6a72ad9e75

/-!
Scan pruning can exploit derived bounds only when every matching row remains covered by
the block summary.

Proved

- `CappedPair.SkipRange` — Drop a whole page for a range test, preserving empty and
  NULL pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_CappedPair_SkipRange
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6a72ad9e75.V1 (soundInterval_capped)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6cfb5e36c2.V1 (skipRange_of_sound)

open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones.CappedPair

/-- `min` is monotone in both arguments, so capping a monotone derived key
    keeps it inside the rectangle's certified interval. -/


theorem sound_SkipRange : CappedPair.SkipRange.Goal :=
  skipRange_of_sound soundInterval_capped

#guard selected kernel 0 [some (0, 3), none, some (3, 0)] 2 3 == []

end TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_CappedPair_SkipRange
