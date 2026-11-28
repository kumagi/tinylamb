import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache
import TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_81d9898ead
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.NullPolicy
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

namespace V1
theorem hone : oneVersion NullPolicy.shape := by
  intro c r hacc
  unfold NullPolicy.shape
  dsimp
  cases h : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r c.slot with
  | null =>
      have hnn : (Out.null == Out.null) = true := by rfl
      by_cases hm : c.mode = true <;> simp [h, hm, hnn]
  | fault =>
      have hfn : (Out.fault == Out.null) = false := by rfl
      by_cases hm : c.mode = true <;> simp [h, hm, hfn]
  | val n =>
      have hvn : (Out.val n == Out.null) = false := by rfl
      by_cases hm : c.mode = true <;> simp [h, hm, hvn]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_81d9898ead
