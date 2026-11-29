import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e5645eefe9
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ff69aef859

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Following.KthMatch` — Top offset within the matching postings preserves tie
  multiplicity and right ordering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_KthMatch
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ff69aef859.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono nth_single slice_eq_filter slice_length)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e5645eefe9.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray member_optional_iff optional_none optional_ordered optional_some searchBound_cut valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following
open TinylambOpt.ResearchGoals.Compression.Wire




























theorem sound_KthMatch : Following.KthMatch.Goal := by
  intro u t x ys k hv
  have hs := valid_pairwise hv
  change nth ys (optional (x + 1) (min u (x + t + 1))) k =
    (ys.filter (fun y => x < y && y ≤ x + t))[k]?
  by_cases h : x + 1 < min u (x + t + 1)
  · rw [optional_some h]
    rw [nth_single hs (x + 1) (min u (x + t + 1)) k]
    have hf : List.filter (fun y => decide (x + 1 ≤ y) && decide (y < min u (x + t + 1))) ys =
        List.filter (fun y => decide (x < y) && decide (y ≤ x + t)) ys := by
      apply List.filter_congr
      intro y hy
      have hyu := valid_lt hv hy
      by_cases hmin : x + t + 1 ≤ u
      · rw [Nat.min_eq_right hmin]
        by_cases h1 : x < y <;> by_cases h2 : y ≤ x + t <;> simp [h1, h2] <;> omega
      · have hum : u ≤ x + t + 1 := by omega
        rw [Nat.min_eq_left hum]
        by_cases h1 : x < y <;> by_cases h2 : y ≤ x + t <;> simp [h1, h2] <;> omega
    rw [hf]
  · rw [optional_none h]
    simp only [nth]
    have hfilter : ys.filter (fun y => decide (x < y) && decide (y ≤ x + t)) = [] := by
      rw [List.filter_eq_nil_iff]
      intro y hy
      intro hp
      have hp' := Bool.and_eq_true_iff.mp hp
      have hxylt : x < y := of_decide_eq_true hp'.1
      have hyb : y ≤ x + t := of_decide_eq_true hp'.2
      have hyu := valid_lt hv hy
      have hyb' : y < min u (x + t + 1) := by
        by_cases hmin : x + t + 1 ≤ u
        · rw [Nat.min_eq_right hmin]
          omega
        · have hum : u ≤ x + t + 1 := by omega
          rw [Nat.min_eq_left hum]
          exact hyu
      omega
    rw [hfilter]
    simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_KthMatch
