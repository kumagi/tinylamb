import TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9148b6b8
import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Proved

- `CheckedAffine.GuardPriority` — `∀ c x, c.slot=0 → fits 64 (x*c.scale)=false →
  shape.reference c [some x]=.fault`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_CheckedAffine_GuardPriority
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9148b6b8.V1 (get0 get0none)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.CheckedAffine
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites



theorem sound : CheckedAffine.GuardPriority.Goal := by
  intro c x hs hbad
  unfold CheckedAffine.shape
  dsimp
  simp [hs, hbad, get0]

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_CheckedAffine_GuardPriority
