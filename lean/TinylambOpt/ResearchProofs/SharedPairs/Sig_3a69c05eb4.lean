
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_3a69c05eb4

namespace V1
theorem decideToNat_eq (p : Prop) [Decidable p] : (decide p).toNat = if p then 1 else 0 := by
  by_cases h : p <;> simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_3a69c05eb4
