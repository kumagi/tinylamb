
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1d5b8ff3cb

namespace V1
theorem dfalse {b : Bool} (h : ¬ b = true) : b = false := by
  cases b <;> simp_all

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1d5b8ff3cb
