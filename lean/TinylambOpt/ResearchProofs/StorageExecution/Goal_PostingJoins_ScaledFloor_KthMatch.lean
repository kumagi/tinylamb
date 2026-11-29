import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e5645eefe9
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ff69aef859

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ScaledFloor.KthMatch` — Top offset within the matching postings preserves tie
  multiplicity and right ordering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_KthMatch
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ff69aef859.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono nth_single slice_eq_filter slice_length)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e5645eefe9.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray optional_none optional_some searchBound_cut valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor
open TinylambOpt.ResearchGoals.Compression.Wire





















theorem sound_KthMatch : ScaledFloor.KthMatch.Goal := by
  intro u t x ys k hv
  have hs := valid_pairwise hv
  let w := x + 1
  have hw : 0 < w := by dsimp [w]; omega
  change nth ys (optional (t * w) (min u ((t + 1) * w))) k =
    (ys.filter (fun y => y / w == t))[k]?
  by_cases h : t * w < min u ((t + 1) * w)
  · rw [optional_some h]
    rw [nth_single hs (t * w) (min u ((t + 1) * w)) k]
    have hf : ys.filter (fun y => decide (t * w ≤ y) && decide (y < min u ((t + 1) * w))) =
        ys.filter (fun y => y / w == t) := by
      apply List.filter_congr
      intro y hy
      rw [Bool.eq_iff_iff]
      simp only [Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq]
      constructor
      · rintro ⟨hay, hyb⟩
        have hylt : y < (t + 1) * w := Nat.lt_of_lt_of_le hyb (Nat.min_le_right _ _)
        exact Nat.div_eq_of_lt_le hay hylt
      · intro hdiv
        have hay : t * w ≤ y := by
          rw [← hdiv]
          exact Nat.div_mul_le_self y w
        have hylt : y < (t + 1) * w := by
          have hdivlt : y / w < t + 1 := by omega
          exact (Nat.div_lt_iff_lt_mul hw).mp hdivlt
        exact ⟨hay, Nat.lt_min.mpr ⟨valid_lt hv hy, hylt⟩⟩
    rw [hf]
  · rw [optional_none h]
    simp only [nth]
    have hminle : min u ((t + 1) * w) ≤ t * w := Nat.le_of_not_gt h
    have hu_le_a : u ≤ t * w := by
      by_cases huw : u ≤ (t + 1) * w
      · rw [Nat.min_eq_left huw] at hminle
        exact hminle
      · have hwtu : (t + 1) * w ≤ u := by omega
        rw [Nat.min_eq_right hwtu] at hminle
        have htw : t * w < (t + 1) * w := Nat.mul_lt_mul_of_pos_right (Nat.lt_succ_self t) hw
        omega
    have hfilter : ys.filter (fun y => y / w == t) = [] := by
      rw [List.filter_eq_nil_iff]
      intro y hy hb
      have hyu := valid_lt hv hy
      have hylt : y < t * w := by omega
      have hdivlt : y / w < t := (Nat.div_lt_iff_lt_mul hw).mpr hylt
      have hne : y / w ≠ t := by omega
      exact hne (beq_iff_eq.mp hb)
    rw [hfilter]
    simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_KthMatch
