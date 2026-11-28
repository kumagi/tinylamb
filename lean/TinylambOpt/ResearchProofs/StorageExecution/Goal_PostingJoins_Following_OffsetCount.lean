import TinylambOpt.ResearchProofs.SharedPairs.Pair_24b023efa4
import TinylambOpt.ResearchProofs.SharedPairs.Pair_f5f103f666
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Following.OffsetCount` — Two lower-bound offsets per interval compute the exact join
  multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_OffsetCount
open TinylambOpt.ResearchProofs.SharedPairs.Pair_24b023efa4.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f5f103f666.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (getD_eq_getElem getD_toArray optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut filter_lt_prefix_filter_lt)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following














theorem sound_OffsetCount : Following.OffsetCount.Goal := by
  intro u t x ys hv
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  unfold fan
  change ((optional (x + 1) (min u (x + t + 1))).map
      (fun (a, b) => lower ys b - lower ys a)).sum = ys.countP (fun y => x < y && y ≤ x + t)
  by_cases hlt : x + 1 < min u (x + t + 1)
  · rw [optional_some hlt]
    simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
    rw [lower_eq_filter_lt_length hs (min u (x + t + 1)), lower_eq_filter_lt_length hs (x + 1)]
    have hab : x + 1 ≤ min u (x + t + 1) := Nat.le_of_lt hlt
    rw [filter_lt_prefix_filter_lt hs hab]
    rw [List.countP_eq_length_filter]
    simp only [List.length_append, Nat.add_sub_cancel_left]
    apply congrArg List.length
    apply List.filter_congr
    intro y hy
    by_cases hxy : x < y
    · by_cases hyl : y ≤ x + t
      · have hleft : x + 1 ≤ y ∧ y < min u (x + t + 1) := by
          constructor
          · omega
          · have hylt : y < u := hv.2 y hy
            omega
        simp [hleft, hxy, hyl]
      · have hleft : ¬ (x + 1 ≤ y ∧ y < min u (x + t + 1)) := by
          intro h
          have hylt : y < u := hv.2 y hy
          omega
        simp [hleft, hxy, hyl]
    · have hleft : ¬ (x + 1 ≤ y ∧ y < min u (x + t + 1)) := by
        intro h
        omega
      simp [hleft, hxy]
  · rw [optional_none hlt]
    simp only [List.map_nil, List.sum_nil]
    rw [List.countP_eq_length_filter]
    have hnil : ys.filter (fun y => decide (x < y) && decide (y ≤ x + t)) = [] := by
      rw [List.filter_eq_nil_iff]
      intro y hy hpred
      simp only [Bool.and_eq_true, decide_eq_true_eq] at hpred
      have hylt : y < u := hv.2 y hy
      omega
    rw [hnil]
    simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_OffsetCount
