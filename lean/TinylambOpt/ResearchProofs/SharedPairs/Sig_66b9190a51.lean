import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_66b9190a51
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
theorem power_id : ∀ n : Nat, power n [0, 1] = [0, 1] := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      unfold power
      split
      · decide
      · rename_i hn
        have hlt : n / 2 < n := Nat.div_lt_self (by omega) (by decide)
        have hh := ih (n / 2) hlt
        simp [hh, chain, applyT]

theorem power_const : ∀ n : Nat, power n [1, 1] = if n = 0 then [0, 1] else [1, 1] := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      unfold power
      split
      · rename_i hn
        subst n
        decide
      · rename_i hn
        have hlt : n / 2 < n := Nat.div_lt_self (by omega) (by decide)
        have hh := ih (n / 2) hlt
        by_cases hhalf : n / 2 = 0
        · have hn1 : n = 1 := by omega
          subst n
          simp [hh, chain, applyT]
        · have hh' : power (n / 2) [1, 1] = [1, 1] := by simpa [hhalf] using hh
          simp [hh', chain, applyT]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_66b9190a51
