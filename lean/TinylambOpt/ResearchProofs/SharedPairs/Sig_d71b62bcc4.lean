
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_d71b62bcc4

namespace V1
theorem bool_ne_false (b : Bool) (h : ¬ b = true) : b = false := by
  cases b <;> simp_all

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_d71b62bcc4
