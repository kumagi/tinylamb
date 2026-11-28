import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.Compression.Wire
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_45848e41c0
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (chain_length power_unfold)
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem applyT_chain (a b : Table) (q : Nat) (hq : q < a.length) :
    applyT (chain a b) q = applyT b (applyT a q) := by
  have hq' : q < (chain a b).length := by simpa [chain_length] using hq
  simp [applyT, List.getElem?_eq_getElem hq, chain]

theorem power_length (n : Nat) (t : Table) : (power n t).length = t.length := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
      by_cases hn : n = 0
      · subst n
        simp [power]
      · rw [power_unfold n t hn]
        have hhalf := ih (n / 2) (Nat.div_lt_self (by omega) (by decide))
        dsimp
        split <;> simp [chain_length, hhalf]

theorem power_entry_lt_two (n : Nat) (t : Table) (htlen : t.length = 2)
    (ht : ∀ r, r < 2 → applyT t r < 2) : ∀ q, q < 2 → applyT (power n t) q < 2 := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
      intro q hq
      by_cases hzero : n = 0
      · subst n
        simp [power, applyT, htlen, hq]
      · have hhalf : n / 2 < n := Nat.div_lt_self (by omega) (by decide)
        have hboundHalf : ∀ r, r < 2 → applyT (power (n / 2) t) r < 2 := ih (n / 2) hhalf
        have hlenHalf : (power (n / 2) t).length = 2 := by
          simpa [htlen] using power_length (n / 2) t
        have hlenSq : (chain (power (n / 2) t) (power (n / 2) t)).length = 2 := by
          rw [chain_length, hlenHalf]
        have hboundSq : ∀ r, r < 2 →
            applyT (chain (power (n / 2) t) (power (n / 2) t)) r < 2 := by
          intro r hr
          rw [applyT_chain _ _ r (by simpa [hlenHalf] using hr)]
          have hr' : applyT (power (n / 2) t) r < 2 := hboundHalf r hr
          exact hboundHalf _ hr'
        by_cases heven : n % 2 == 0
        · rw [power_unfold n t hzero]
          dsimp
          simp [heven]
          exact hboundSq q hq
        · rw [power_unfold n t hzero]
          dsimp
          simp [heven]
          rw [applyT_chain _ _ q (by simpa [hlenSq] using hq)]
          exact ht _ (hboundSq q hq)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_45848e41c0
