import TinylambOpt.ResearchProofs.SharedPairs.Pair_6cfb5e36c2
import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d884dd8806

/-!
Scan pruning can exploit derived bounds only when every matching row remains covered by
the block summary.

Proved

- `QuadraticGap.SkipRange` — Drop a whole page for a range test, preserving empty and
  NULL pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_QuadraticGap_SkipRange
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d884dd8806.V1 (soundInterval_kernel)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6cfb5e36c2.V1 (skipRange_of_sound)

open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones.QuadraticGap

/-- Squaring is monotone on naturals, so the separated-interval bounds certify
    an interval for `(gap x y)^2 + t` whenever `x` and `y` lie in their
    respective column intervals. -/


theorem sound_SkipRange : QuadraticGap.SkipRange.Goal :=
  skipRange_of_sound soundInterval_kernel

#guard selected kernel 0 [some (1, 8), none, some (8, 1)] 50 100 == []

end TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_QuadraticGap_SkipRange
