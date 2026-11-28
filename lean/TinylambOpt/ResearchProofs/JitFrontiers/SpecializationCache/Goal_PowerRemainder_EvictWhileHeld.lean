import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache
import TinylambOpt.ResearchProofs.SharedPairs.Sig_61f6a5d584

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Proved

- `PowerRemainder.EvictWhileHeld` — A retained artifact and a fresh lookup after
  eviction agree on a guarded call.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_PowerRemainder_EvictWhileHeld
open TinylambOpt.ResearchProofs.SharedPairs.Sig_61f6a5d584.V1 (hone)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.PowerRemainder
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

private theorem hsu : substitute PowerRemainder.shape := by
  apply substitute_of PowerRemainder.shape
  · exact hone
  ·
    intro a b hk r
    cases a with | mk al asc as am ae atab =>
    cases b with | mk bl bsc bs bm be btab =>
    unfold PowerRemainder.shape at hk ⊢
    dsimp at hk ⊢
    simp at hk
    rcases hk with ⟨hs, hsc⟩
    have hs' : as = bs := by omega
    subst bs
    subst bsc
    rfl
private theorem hcall : ∀ pool c r, call PowerRemainder.shape pool c r = PowerRemainder.shape.reference c r := by
  exact call_eq_reference PowerRemainder.shape hone hsu

theorem sound : PowerRemainder.EvictWhileHeld.Goal := by
  exact evictWhileHeld_of PowerRemainder.shape hcall hsu

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_PowerRemainder_EvictWhileHeld
