import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache
import TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_61f6a5d584
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.PowerRemainder
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

namespace V1
theorem hone : oneVersion PowerRemainder.shape := by
  intro c r hacc
  unfold PowerRemainder.shape at hacc ⊢
  dsimp at hacc ⊢
  cases h : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r c.slot <;> simp [mapV]
  rename_i x
  rw [h] at hacc
  simp only [Bool.and_eq_true, decide_eq_true_eq] at hacc
  have hx0 : 0 ≤ x := hacc.2
  have hmax : max x 0 = x := by omega
  rw [hmax]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_61f6a5d584
