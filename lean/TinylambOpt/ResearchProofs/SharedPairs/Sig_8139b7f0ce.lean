
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8139b7f0ce

namespace V1
theorem beq_comm (a b : Nat) : (a == b) = (b == a) := by
  cases hab : (a == b) <;> cases hba : (b == a) <;> simp_all

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8139b7f0ce
