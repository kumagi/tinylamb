
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0ba339cc19

namespace V1
def M : Nat := 65521

theorem mr (a b : Nat) : (a * (b % M)) % M = (a * b) % M := by
  simp only [Nat.mul_mod, Nat.mod_mod]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0ba339cc19
