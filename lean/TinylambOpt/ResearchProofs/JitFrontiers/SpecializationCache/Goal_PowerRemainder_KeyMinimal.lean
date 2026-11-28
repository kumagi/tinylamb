import TinylambOpt.ResearchProofs.SharedPairs.Pair_09f847b7a9
import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache

/-!
Reusing compiled SQL expressions depends on which specialization inputs preserve the
same observable behavior.

Refuted by counterexample

- `PowerRemainder.KeyMinimal` — Aggressive claim: different keys have distinguishable
  behavior on a mutually eligible row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_PowerRemainder_KeyMinimal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_09f847b7a9.V1 (get_left get_pickLeft_left get_pickLeft_right get_right get_self pickLeft pickRow)

open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.PowerRemainder
open TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites








theorem refute : ¬ PowerRemainder.KeyMinimal.Goal := by
  let A : Cfg := ⟨0, 0, 0, false, 0, []⟩
  let B : Cfg := {A with scale := 64}
  apply not_keyMinimal_of PowerRemainder.shape A B
  · native_decide
  · intro r ha hb
    unfold PowerRemainder.shape at hb
    dsimp at hb
    simp [B] at hb

end TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Goal_PowerRemainder_KeyMinimal
