import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_049e221655
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem width_mono : ∀ a b : Nat, a ≤ b → width a ≤ width b := by
  intro a b hab
  by_cases ha : a = 0
  · simp [width, ha]
  · have hb : b ≠ 0 := by omega
    simp [width, ha, hb]
    have hpow : 2 ^ a.log2 ≤ a := (Nat.le_log2 ha).mp (Nat.le_refl _)
    have hpowb : 2 ^ a.log2 ≤ b := Nat.le_trans hpow hab
    have hlog : a.log2 ≤ b.log2 := (Nat.le_log2 hb).mpr hpowb
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_049e221655
