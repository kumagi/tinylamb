import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1c7d34f3e4
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (applyT_power_zero chain_length getD_range)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
theorem power_length (n : Nat) (t : Table) : (power n t).length = t.length := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
      unfold power
      by_cases hn : n = 0
      · simp [hn]
      · simp only [hn, dite_false]
        have hlt : n / 2 < n := Nat.div_lt_self (Nat.pos_of_ne_zero hn) (by decide)
        have ihh := ih (n / 2) hlt
        by_cases he : n % 2 == 0 <;> simp [he, chain_length, ihh]

theorem replicate_succ_append (n : Nat) (xs : Bytes) :
    List.replicate (n + 1) xs = List.replicate n xs ++ [xs] := by
  simpa using (List.replicate_append_replicate (n := n) (a := xs) (m := 1)).symm

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1c7d34f3e4
