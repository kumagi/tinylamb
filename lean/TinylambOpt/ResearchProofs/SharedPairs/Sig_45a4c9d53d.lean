import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache
import TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_45a4c9d53d
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.ConstantLane
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

namespace V1
theorem hone : oneVersion ConstantLane.shape := by
  intro c r hacc
  unfold ConstantLane.shape at hacc ⊢
  dsimp at hacc ⊢
  cases h : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r c.slot with
  | null =>
      rw [h] at hacc
      have hf : (Out.null == Out.val c.literal) = false := by rfl
      rw [hf] at hacc
      cases hacc
  | fault =>
      rw [h] at hacc
      have hf : (Out.fault == Out.val c.literal) = false := by rfl
      rw [hf] at hacc
      cases hacc
  | val n =>
      rw [h] at hacc
      have hb : (Out.val n == Out.val c.literal) = (n == c.literal) := by rfl
      rw [hb] at hacc
      have hnl : n = c.literal := beq_iff_eq.mp hacc
      rw [hnl]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_45a4c9d53d
