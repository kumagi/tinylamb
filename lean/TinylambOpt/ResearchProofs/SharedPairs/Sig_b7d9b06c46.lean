
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b7d9b06c46

namespace V1
theorem natbeq_true {a b : Nat} (h : (a == b) = true) : a = b := by simpa using h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b7d9b06c46
