import TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9148b6b8
import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Proved

- `PowerRemainder.ZeroBits` — `∀ c x, c.slot=0 → c.scale=0 → shape.code c [some x]=.val
  0`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_PowerRemainder_ZeroBits
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9148b6b8.V1 (get0 get0none)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.PowerRemainder
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites



theorem sound : PowerRemainder.ZeroBits.Goal := by
  intro c x hs hl
  simp [PowerRemainder.shape, hs, hl, get0, mapV]

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_PowerRemainder_ZeroBits
