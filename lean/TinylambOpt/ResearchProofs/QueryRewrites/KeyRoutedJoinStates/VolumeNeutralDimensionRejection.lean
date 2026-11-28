import TinylambOpt.ResearchProofs.SharedPairs.Pair_f4a16f6a84
import TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates

/-!
# VolumeNeutralDimensionRejection

A rejected key contributes zero to both volume states; guarding the country
lookup by exact join membership preserves both sums.
-/

set_option maxHeartbeats 0

namespace TinylambOpt.ResearchProofs.QueryRewrites.KeyRoutedJoinStates.VolumeNeutralDimensionRejection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f4a16f6a84.V1 (total_filter_zero)
open TinylambOpt.ResearchGoals.QueryRewrites


theorem sound : TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates.VolumeNeutralDimensionRejection.Goal := by
  intro rs factor peru
  dsimp only [TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates.VolumeNeutralDimensionRejection.Goal]
  apply Prod.ext
  · apply total_filter_zero
    intro r hr
    have h0 : factor r.1 = 0 := by
      revert hr; simp [bne]
    simp [h0]
  · apply total_filter_zero
    intro r hr
    have h0 : factor r.1 = 0 := by
      revert hr; simp [bne]
    simp [h0]

end TinylambOpt.ResearchProofs.QueryRewrites.KeyRoutedJoinStates.VolumeNeutralDimensionRejection

#print axioms TinylambOpt.ResearchProofs.QueryRewrites.KeyRoutedJoinStates.VolumeNeutralDimensionRejection.sound
