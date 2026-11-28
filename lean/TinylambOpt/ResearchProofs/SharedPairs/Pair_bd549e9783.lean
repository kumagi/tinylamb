import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_bd549e9783
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (filter_lt_prefix_filter_lt opt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut cut_unique div_eq_iff_in_bucket filter_length_ge_succ_of_sorted_lt filter_prefix getD_eq_getElem)
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem fuel_bound (n : Nat) : n < 2 ^ (width n + 1) := by
  unfold width
  by_cases h : (n == 0) = true
  · have hn : n = 0 := by simpa using h
    subst n
    simp
  · have hn : n ≠ 0 := by simpa using h
    simp [h]
    have hlt : n < 2 ^ (n.log2 + 1) := (Nat.log2_lt hn).mp (Nat.lt_succ_self _)
    rw [show n.log2 + 1 + 1 = (n.log2 + 1).succ by omega, Nat.pow_succ]
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_bd549e9783
