import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b015ee1372
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray take_filter_prefix)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

namespace V1
theorem width_pow_bound (n : Nat) : n < 2 ^ (width n + 1) := by
  unfold width
  by_cases h : n == 0
  · have hn : n = 0 := by simpa using h
    subst hn
    simp
  · have hne : n ≠ 0 := by intro hz; simp [hz] at h
    simp [h]
    have hlt : n < 2 ^ (n.log2 + 1) :=
      (Nat.log2_lt hne).mp (Nat.lt_succ_self _)
    have hpow : (2 : Nat) ^ (n.log2 + 1 + 1) = 2 * 2 ^ (n.log2 + 1) := by
      rw [Nat.pow_succ]; omega
    rw [hpow]
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b015ee1372
