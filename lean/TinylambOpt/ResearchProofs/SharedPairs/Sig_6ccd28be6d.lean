import TinylambOpt.ResearchProofs.SharedPairs.Pair_51470e1668
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_6ccd28be6d
open TinylambOpt.ResearchProofs.SharedPairs.Pair_51470e1668.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (getD_eq_getElem getD_toArray optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart

namespace V1
theorem lower_zero {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) : lower ys 0 = 0 := by
  rw [lower_eq_filter_lt_length hs 0]
  simp

theorem lower_domain {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {u : Nat}
    (hv : ∀ y ∈ ys, y < u) : lower ys u = ys.length := by
  rw [lower_eq_filter_lt_length hs u]
  have hself : ys.filter (fun x => decide (x < u)) = ys := by
    rw [List.filter_eq_self]
    intro y hy
    simp [hv y hy]
  rw [hself]

theorem fan_right_part {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {u x : Nat} :
    ((optional (x + 1) u).map (fun (a, b) => lower ys b - lower ys a)).sum =
      lower ys u - lower ys (x + 1) := by
  by_cases h : x + 1 < u
  · rw [optional_some h]
    simp
  · rw [optional_none h]
    have hle : lower ys u ≤ lower ys (x + 1) := lower_mono hs (Nat.le_of_not_gt h)
    simp
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_6ccd28be6d
