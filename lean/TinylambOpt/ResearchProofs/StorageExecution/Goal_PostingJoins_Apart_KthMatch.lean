import TinylambOpt.ResearchProofs.SharedPairs.Pair_7bae490965
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Apart.KthMatch` — Top offset within the matching postings preserves tie multiplicity
  and right ordering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_KthMatch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7bae490965.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono nth_eq_flatMap nth_single opt_slice slice_eq_filter slice_length width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (filter_lt_prefix_filter_lt opt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop filter_two_intervals getD_eq_getElem getD_toArray member_optional_iff optional_none optional_ordered optional_some searchBound_cut valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart
open TinylambOpt.ResearchGoals.Compression.Wire
































private theorem test_iff {u t x y : Nat} (hyu : y < u) :
    search.test t x y = true ↔
      (0 ≤ y ∧ y < min u (x - t)) ∨
      (x + t + 1 ≤ y ∧ y < u) := by
  dsimp [search]
  constructor
  · intro h
    simp only [Bool.or_eq_true, decide_eq_true_eq] at h
    rcases h with h | h
    · right
      exact ⟨by omega, hyu⟩
    · left
      exact ⟨Nat.zero_le _, Nat.lt_min.mpr ⟨hyu, by omega⟩⟩
  · intro h
    simp only [Bool.or_eq_true, decide_eq_true_eq]
    rcases h with ⟨_, hmin⟩ | ⟨hlo, _⟩
    · right
      have hylt : y < x - t := Nat.lt_of_lt_of_le hmin (Nat.min_le_right u (x - t))
      omega
    · left
      omega

private theorem seek_eq_filter_apart {u t x : Nat} {ys : List Nat} (hv : valid u ys) :
    (search.spans u t x).flatMap (fun (a, b) => slice ys a b) =
      ys.filter (search.test t x) := by
  let b := min u (x - t)
  let c := x + t + 1
  have hs := valid_pairwise hv
  have hbc : b ≤ c := by
    dsimp [b, c]
    omega
  have hspans : search.spans u t x = opt 0 b ++ opt c u := by
    dsimp [b, c]
    rfl
  rw [hspans, List.flatMap_append]
  rw [opt_slice hs 0 b, opt_slice hs c u]
  rw [slice_eq_filter hs 0 b, slice_eq_filter hs c u]
  symm
  calc
    ys.filter (search.test t x)
        = ys.filter (fun y => (decide (0 ≤ y) && decide (y < b)) ||
                              (decide (c ≤ y) && decide (y < u))) := by
          apply List.filter_congr
          intro y hy
          have hyu : y < u := valid_lt hv hy
          have hiff := test_iff (u := u) (t := t) (x := x) (y := y) hyu
          change search.test t x y =
            ((decide (0 ≤ y) && decide (y < min u (x - t))) ||
             (decide (x + t + 1 ≤ y) && decide (y < u)))
          apply Bool.eq_iff_iff.mpr
          rw [hiff]
          simp [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq]
    _ = ys.filter (fun y => decide (0 ≤ y) && decide (y < b)) ++
        ys.filter (fun y => decide (c ≤ y) && decide (y < u)) := by
          exact filter_two_intervals hs hbc

theorem sound_KthMatch : Apart.KthMatch.Goal := by
  intro u t x ys k hv
  have hs := valid_pairwise hv
  rw [nth_eq_flatMap hs (search.spans u t x) k]
  rw [seek_eq_filter_apart hv]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_KthMatch
