import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6185328acd
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (applyT_chain chain_length power_zero)
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem power_length (n : Nat) (t : Table) : (power n t).length = t.length := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
      unfold power
      by_cases hn : n = 0
      · simp [hn]
      · simp only [hn, dite_false]
        by_cases heven : n % 2 == 0
        · simp [heven, chain_length, ih (n / 2) (by omega)]
        · simp [heven, chain_length, ih (n / 2) (by omega)]

theorem applyT_power_zero (t : Table) (q : Nat) (hq : q < t.length) :
    applyT (power 0 t) q = q := by
  rw [power_zero]
  simp [applyT, List.getElem?_range hq]

theorem replicate_succ_eq_append (n : Nat) (xs : Bytes) :
    List.replicate (n + 1) xs = List.replicate n xs ++ [xs] := by
  induction n with
  | zero => simp
  | succ n ih => simpa [List.replicate_succ] using ih

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6185328acd
