
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b498b77fb6

namespace V1
theorem boolLe_total (a b : Nat) : (decide (a ≤ b) || decide (b ≤ a)) = true := by
  by_cases h : a ≤ b
  · simp [h]
  · have hba : b ≤ a := by omega
    simp [h, hba]

theorem leBool_trans (a b c : Nat) (hab : decide (a ≤ b) = true)
    (hbc : decide (b ≤ c) = true) : decide (a ≤ c) = true := by
  simp at hab hbc ⊢
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b498b77fb6
