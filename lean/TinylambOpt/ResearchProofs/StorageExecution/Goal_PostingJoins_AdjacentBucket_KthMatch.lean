import TinylambOpt.ResearchProofs.SharedPairs.Pair_7bae490965
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `AdjacentBucket.KthMatch` — Top offset within the matching postings preserves tie
  multiplicity and right ordering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_KthMatch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7bae490965.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono nth_eq_flatMap nth_single opt_slice slice_eq_filter slice_length width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (filter_lt_prefix_filter_lt opt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop filter_two_intervals getD_eq_getElem getD_toArray member_optional_iff optional_none optional_ordered optional_some searchBound_cut valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket
open TinylambOpt.ResearchGoals.Compression.Wire
































private theorem test_iff {u t x y : Nat} (hyu : y < u) :
    search.test t x y = true ↔
      (x / (t + 1) * (t + 1) - (t + 1) ≤ y ∧ y < min u (x / (t + 1) * (t + 1))) ∨
      (x / (t + 1) * (t + 1) + (t + 1) ≤ y ∧
        y < min u (x / (t + 1) * (t + 1) + 2 * (t + 1))) := by
  dsimp [search]
  let w : Nat := t + 1
  let q : Nat := x / w
  let a : Nat := q * w
  change (q + 1 == y / w || y / w + 1 == q) = true ↔
      (a - w ≤ y ∧ y < min u a) ∨ (a + w ≤ y ∧ y < min u (a + 2 * w))
  have hw : 0 < w := by dsimp [w]; omega
  constructor
  · intro h
    simp only [Bool.or_eq_true, beq_iff_eq] at h
    rcases h with h | h
    · right
      have hdiv : y / w = q + 1 := h.symm
      have hlo : (q + 1) * w ≤ y := by
        have hdm := Nat.div_mul_le_self y w
        rwa [hdiv] at hdm
      have hi : y < (q + 2) * w := by
        rw [← Nat.div_lt_iff_lt_mul hw]
        omega
      constructor
      · simpa [a, Nat.succ_mul] using hlo
      · have hahi : y < a + 2 * w := by
          simpa [a, Nat.add_mul] using hi
        by_cases hle : a + 2 * w ≤ u
        · rw [Nat.min_eq_right hle]
          exact hahi
        · rw [Nat.min_eq_left (by omega : u ≤ a + 2 * w)]
          exact hyu
    · left
      have hdiv : y / w = q - 1 := by
        rw [← h]
        simp
      have hlo : (q - 1) * w ≤ y := by
        have hdm := Nat.div_mul_le_self y w
        rwa [hdiv] at hdm
      have hi : y < q * w := by
        rw [← Nat.div_lt_iff_lt_mul hw]
        omega
      constructor
      · simpa [a, Nat.sub_mul] using hlo
      · have hahi : y < a := by
          simpa [a] using hi
        by_cases hle : a ≤ u
        · rw [Nat.min_eq_right hle]
          exact hahi
        · rw [Nat.min_eq_left (by omega : u ≤ a)]
          exact hyu
  · intro h
    simp only [Bool.or_eq_true, beq_iff_eq]
    rcases h with ⟨hlo, hhi⟩ | ⟨hlo, hhi⟩
    · have hminle : min u a ≤ a := Nat.min_le_right u a
      have hylta : y < a := by omega
      have hqpos : 1 ≤ q := by
        by_cases hq0 : q = 0
        · have ha0 : a = 0 := by simp [a, hq0]
          omega
        · exact Nat.succ_le_of_lt (Nat.pos_of_ne_zero hq0)
      have hdiv : y / w = q - 1 := by
        apply Nat.div_eq_of_lt_le
        · simpa [a, Nat.sub_mul] using hlo
        · have hqeq : q - 1 + 1 = q := by omega
          rw [hqeq]
          simpa [a] using hylta
      right
      rw [hdiv]
      omega
    · have hminle : min u (a + 2 * w) ≤ a + 2 * w := Nat.min_le_right _ _
      have hyhi : y < a + 2 * w := by omega
      have hdiv : y / w = q + 1 := by
        apply Nat.div_eq_of_lt_le
        · simpa [a, Nat.succ_mul] using hlo
        · simpa [a, Nat.add_mul, Nat.succ_mul, Nat.add_assoc] using hyhi
      left
      exact hdiv.symm

private theorem seek_eq_filter_adjacent {u t x : Nat} {ys : List Nat} (hv : valid u ys) :
    (search.spans u t x).flatMap (fun (a, b) => slice ys a b) =
      ys.filter (search.test t x) := by
  let w := t + 1
  let q := x / w
  let a := q * w
  let b := min u a
  let c := a + w
  let d := min u (a + 2 * w)
  have hs := valid_pairwise hv
  have hbc : b ≤ c := by
    dsimp [b, c]
    omega
  have hspans : search.spans u t x = opt (a - w) b ++ opt c d := by
    dsimp [w, q, a, b, c, d]
    rfl
  rw [hspans, List.flatMap_append]
  rw [opt_slice hs (a - w) b, opt_slice hs c d]
  rw [slice_eq_filter hs (a - w) b, slice_eq_filter hs c d]
  symm
  calc
    ys.filter (search.test t x)
        = ys.filter (fun y => (decide (a - w ≤ y) && decide (y < b)) ||
                              (decide (c ≤ y) && decide (y < d))) := by
            apply List.filter_congr
            intro y hy
            have hyu : y < u := valid_lt hv hy
            have hiff := test_iff (u := u) (t := t) (x := x) (y := y) hyu
            change search.test t x y =
              ((decide (x / (t + 1) * (t + 1) - (t + 1) ≤ y) &&
                  decide (y < min u (x / (t + 1) * (t + 1)))) ||
               (decide (x / (t + 1) * (t + 1) + (t + 1) ≤ y) &&
                  decide (y < min u (x / (t + 1) * (t + 1) + 2 * (t + 1)))))
            apply Bool.eq_iff_iff.mpr
            rw [hiff]
            simp [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq]
    _ = ys.filter (fun y => decide (a - w ≤ y) && decide (y < b)) ++
        ys.filter (fun y => decide (c ≤ y) && decide (y < d)) := by
          exact filter_two_intervals hs hbc

theorem sound_KthMatch : AdjacentBucket.KthMatch.Goal := by
  intro u t x ys k hv
  have hs := valid_pairwise hv
  rw [nth_eq_flatMap hs (search.spans u t x) k]
  rw [seek_eq_filter_adjacent hv]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_KthMatch
