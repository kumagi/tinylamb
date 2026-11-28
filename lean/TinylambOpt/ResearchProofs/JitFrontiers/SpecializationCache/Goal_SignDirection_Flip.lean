import TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9148b6b8
import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Proved

- `SignDirection.Flip` — `∀ c x, c.slot=0 → x≠c.literal → shape.code {c with
  mode:=!c.mode} [some x]≠shape.code c [some x]`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_SignDirection_Flip
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9148b6b8.V1 (get0 get0none)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.SignDirection
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites



theorem sound : SignDirection.Flip.Goal := by
  intro c x hs hx
  unfold SignDirection.shape
  dsimp
  by_cases hlt : x < c.literal
  · have hgt : ¬ c.literal < x := by omega
    by_cases hm : c.mode <;> simp [mapV, hs, hm, hlt, hgt, get0]
  · have hgt : c.literal < x := by omega
    by_cases hm : c.mode <;> simp [mapV, hs, hm, hlt, hgt, get0]

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_SignDirection_Flip
