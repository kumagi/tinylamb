
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_c8c2520767

namespace V1
theorem xor_eq_zero {a b : Nat} (h : a ^^^ b = 0) : a = b := by
  have hh := congrArg (fun x => x ^^^ b) h
  simpa [Nat.xor_assoc] using hh

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_c8c2520767
