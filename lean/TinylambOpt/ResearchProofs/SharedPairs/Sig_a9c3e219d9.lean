import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache
import TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a9c3e219d9
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.SignDirection
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

namespace V1
theorem hone : oneVersion SignDirection.shape := by
  intro c r hacc
  unfold SignDirection.shape
  dsimp
  cases h : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r c.slot <;> simp [mapV]
  rename_i x
  by_cases hx : x = c.literal
  · subst x
    simp
  · by_cases hm : c.mode
    · by_cases hlt : x < c.literal
      · simp [hm, hlt]
        omega
      · have hgt : c.literal < x := by omega
        have hltb : decide (x < c.literal) = false := by simp [hlt]
        simp [hm, hgt, hltb, hx]
    · by_cases hlt : x < c.literal
      · have hltb : decide (x < c.literal) = true := by simp [hlt]
        simp [hm, hltb, hx]
      · have hltb : decide (x < c.literal) = false := by simp [hlt]
        simp [hm, hltb]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a9c3e219d9
