
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_36813116b8

namespace V1
theorem bool_eq_false_of_not {b : Bool} (h : ¬(b = true)) : b = false := by
  cases b <;> simp_all

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_36813116b8
