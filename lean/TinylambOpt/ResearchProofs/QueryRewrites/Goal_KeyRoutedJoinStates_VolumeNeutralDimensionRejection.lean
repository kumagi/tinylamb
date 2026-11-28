import TinylambOpt.ResearchProofs.SharedPairs.Pair_f4a16f6a84
import TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates

/-!
# Goal_KeyRoutedJoinStates_VolumeNeutralDimensionRejection

Registers the proof of the VolumeNeutralDimensionRejection goal in KeyRoutedJoinStates: the modeled rewrite
preserves the exact result, so SQL execution may apply it.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.QueryRewrites.Goal_KeyRoutedJoinStates_VolumeNeutralDimensionRejection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f4a16f6a84.V1 (total_filter_zero)
open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates.VolumeNeutralDimensionRejection


theorem sound : Goal := by
  intro rs factor peru
  simp only [Goal]
  apply Prod.ext
  · apply total_filter_zero
    intro r hr
    have hne : (factor r.1 != 0) = false := by
      revert hr; cases h : (factor r.1 != 0) <;> simp
    have h0 : factor r.1 = 0 := by simpa [bne_iff_ne, ne_eq] using hne
    simp [h0]
  · apply total_filter_zero
    intro r hr
    have hne : (factor r.1 != 0) = false := by
      revert hr; cases h : (factor r.1 != 0) <;> simp
    have h0 : factor r.1 = 0 := by simpa [bne_iff_ne, ne_eq] using hne
    simp [h0]

end TinylambOpt.ResearchProofs.QueryRewrites.Goal_KeyRoutedJoinStates_VolumeNeutralDimensionRejection
