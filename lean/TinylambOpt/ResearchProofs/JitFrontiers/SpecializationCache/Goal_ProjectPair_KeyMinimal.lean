import TinylambOpt.ResearchProofs.SharedPairs.Pair_09f847b7a9
import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Proved

- `ProjectPair.KeyMinimal` — Aggressive claim: different keys have distinguishable
  behavior on a mutually eligible row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_ProjectPair_KeyMinimal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_09f847b7a9.V1 (get_left get_pickLeft_left get_pickLeft_right get_right get_self pickLeft pickRow)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.ProjectPair
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites








theorem sound : ProjectPair.KeyMinimal.Goal := by
  intro a b hkey
  unfold ProjectPair.shape at hkey ⊢
  dsimp at hkey ⊢
  simp at hkey
  have hidx : a.slot + a.mode.toNat ≠ b.slot + b.mode.toNat := by exact_mod_cast hkey
  let r : Row := pickRow (a.slot + a.mode.toNat) (b.slot + b.mode.toNat) 0 1
  refine ⟨r, by simp, by simp, ?_⟩
  rw [get_left (a.slot+a.mode.toNat) (b.slot+b.mode.toNat) 0 1 hidx]
  rw [get_right (a.slot+a.mode.toNat) (b.slot+b.mode.toNat) 0 1 hidx]
  native_decide

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_ProjectPair_KeyMinimal
