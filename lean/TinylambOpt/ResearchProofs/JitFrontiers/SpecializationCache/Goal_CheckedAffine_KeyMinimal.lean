import TinylambOpt.ResearchProofs.SharedPairs.Pair_09f847b7a9
import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Refuted by counterexample

- `CheckedAffine.KeyMinimal` — Aggressive claim: different keys have distinguishable
  behavior on a mutually eligible row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_CheckedAffine_KeyMinimal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_09f847b7a9.V1 (get_left get_pickLeft_left get_pickLeft_right get_right get_self pickLeft pickRow)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.CheckedAffine
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites








theorem refute : ¬ CheckedAffine.KeyMinimal.Goal := by
  let A : Cfg := ⟨0, 1, 0, false, 0, []⟩
  let B : Cfg := {A with scale := 18446744073709551617}
  apply not_keyMinimal_of CheckedAffine.shape A B
  · native_decide
  · intro r ha hb
    cases hget : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r A.slot with
    | null =>
        have hg : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r 0 = Out.null := by simpa [A] using hget
        simp [CheckedAffine.shape, A, B, hg, mapV]
    | fault =>
        have hg : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r 0 = Out.fault := by simpa [A] using hget
        simp [CheckedAffine.shape, A, B, hg, mapV]
    | val x =>
        have hg : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r 0 = Out.val x := by simpa [A] using hget
        unfold CheckedAffine.shape at hb
        dsimp at hb
        simp [A, B] at hb
        rw [hg] at hb
        simp only [fits, Bool.and_eq_true, decide_eq_true_eq] at hb
        have hlim : limit 64 = 9223372036854775808 := by native_decide
        rw [hlim] at hb
        have hx : x = 0 := by omega
        subst x
        simp [CheckedAffine.shape, A, B, hg, mapV]

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_CheckedAffine_KeyMinimal
