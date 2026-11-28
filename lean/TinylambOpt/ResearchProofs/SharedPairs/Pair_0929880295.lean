import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0929880295
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.RollingFingerprint

namespace V1
def M : Nat := 65521

def B : Nat := 257

def hpow (xs : List Nat) : Nat := B ^ xs.length % M

theorem hpow_append (a b : List Nat) : hpow (a ++ b) = hpow a * hpow b % M := by
  simp [hpow, List.length_append, Nat.pow_add, Nat.mul_mod]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0929880295
