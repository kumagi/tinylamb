import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a9c3e219d9

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Proved

- `SignDirection.EvictWhileHeld` — A retained artifact and a fresh lookup after
  eviction agree on a guarded call.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_SignDirection_EvictWhileHeld
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a9c3e219d9.V1 (hone)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.SignDirection
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

private theorem hsu : substitute SignDirection.shape := by
  apply substitute_of SignDirection.shape
  · exact hone
  ·
    intro a b hk r
    cases a with | mk al asc as am ae atab =>
    cases b with | mk bl bsc bs bm be btab =>
    unfold SignDirection.shape at hk ⊢
    dsimp at hk ⊢
    simp at hk
    rcases hk with ⟨hs, hl, hm⟩
    have hs' : as = bs := by omega
    have hm' : am = bm := by
      cases am <;> cases bm <;> simp at hm ⊢
    subst bs
    subst bl
    subst bm
    rfl
private theorem hcall : ∀ pool c r, call SignDirection.shape pool c r = SignDirection.shape.reference c r := by
  exact call_eq_reference SignDirection.shape hone hsu

theorem sound : SignDirection.EvictWhileHeld.Goal := by
  exact evictWhileHeld_of SignDirection.shape hcall hsu

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_SignDirection_EvictWhileHeld
