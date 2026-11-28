import TinylambOpt.ResearchProofs.SharedPairs.Pair_bf03e87bf9
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_28cc636c08
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bf03e87bf9.V1 (log2_mono)
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem width_mono {a b : Nat} (h : a ≤ b) : width a ≤ width b := by
  by_cases ha : a = 0
  · subst a
    simp [width]
  · simp [width, ha]
    by_cases hb : b = 0
    · subst b
      omega
    · simp [hb]
      have := log2_mono h
      omega

theorem ubytes_mono {a b : Nat} (h : a ≤ b) : ubytes a ≤ ubytes b := by
  unfold ubytes
  apply Nat.max_le.mpr
  constructor
  · omega
  · have hw := width_mono h
    apply Nat.le_trans (Nat.div_le_div_right (by omega : width a + 6 ≤ width b + 6))
    exact Nat.le_max_right _ _

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_28cc636c08
