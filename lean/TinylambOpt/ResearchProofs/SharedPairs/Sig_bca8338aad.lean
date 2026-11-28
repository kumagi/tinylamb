import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_bca8338aad
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (chain_length)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EndsInDigit

namespace V1
theorem power_length (n : Nat) (t : Table) : (power n t).length = t.length := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
      unfold power
      split
      · simp
      · split
        · simp [chain_length, ih (n / 2) (Nat.div_lt_self (by omega) (by decide))]
        · simp [chain_length, ih (n / 2) (Nat.div_lt_self (by omega) (by decide))]

theorem expand_length (x : Rope) : (expand x).length = extent x := by
  induction x with
  | lit s => simp [expand, extent]
  | cat a b ihA ihB => simp [expand, extent, ihA, ihB]
  | rep k a ihA => simp [expand, extent, ihA]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_bca8338aad
