import TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
import TinylambOpt.ResearchProofs.JitFrontiers.SpecializationCache.Common_SpecializationCache
import TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_04918fcc4c
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache
open TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.TruncateKey
open TinylambOpt.ResearchGoals.JitFrontiers.CheckedRewrites

namespace V1
theorem hone : oneVersion TruncateKey.shape := by
  intro c r hacc
  unfold TruncateKey.shape
  dsimp
  cases h : TinylambOpt.ResearchGoals.JitFrontiers.SpecializationCache.get r c.slot <;> simp [mapV, Int.add_emod]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_04918fcc4c
