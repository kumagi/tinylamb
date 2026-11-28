import TinylambOpt.ResearchProofs.SharedPairs.Pair_09f847b7a9
import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Proved

- `BoundComparison.KeyMinimal` — Aggressive claim: different keys have distinguishable
  behavior on a mutually eligible row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_BoundComparison_KeyMinimal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_09f847b7a9.V1 (get_left get_pickLeft_left get_pickLeft_right get_right get_self pickLeft pickRow)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.BoundComparison
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites








theorem sound : BoundComparison.KeyMinimal.Goal := by
  intro a b hkey
  unfold BoundComparison.shape at hkey ⊢
  dsimp at hkey ⊢
  simp at hkey
  by_cases hs : a.slot = b.slot
  · have hl : a.literal ≠ b.literal := hkey (by omega)
    let x := min a.literal b.literal
    let r : Row := (List.replicate (a.slot+1) none).set a.slot (some x)
    refine ⟨r, by simp, by simp, ?_⟩
    rw [get_self a.slot x]
    rw [← hs, get_self a.slot x]
    dsimp [x]
    by_cases hlt : min a.literal b.literal < a.literal
    · have hb : min a.literal b.literal = b.literal := by omega
      simp [mapV, hlt, hb]
      omega
    · have ha : min a.literal b.literal = a.literal := by omega
      have hltb : a.literal < b.literal := by omega
      simp [mapV, hlt, ha, hltb]
  · let r : Row := pickRow a.slot b.slot (a.literal - 1) b.literal
    refine ⟨r, by simp, by simp, ?_⟩
    rw [get_left a.slot b.slot (a.literal - 1) b.literal hs]
    rw [get_right a.slot b.slot (a.literal - 1) b.literal hs]
    simp [mapV]
    omega

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_BoundComparison_KeyMinimal
