import TinylambOpt.ResearchProofs.SharedPairs.Pair_b7ba8c5bb6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SharedPrefix.KthMatch` — Top offset within the matching postings preserves tie
  multiplicity and right ordering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SharedPrefix_KthMatch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b7ba8c5bb6.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono nth_single searchBound_cut slice_eq_filter width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray optional_none optional_some valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix
open TinylambOpt.ResearchGoals.Compression.Wire




















theorem sound_KthMatch : SharedPrefix.KthMatch.Goal := by
  intro u t x ys k hv
  have hs := valid_pairwise hv
  let w := 2 ^ t
  have hw : 0 < w := Nat.pow_pos (by decide)
  let a := x / w * w
  let b := min u (a + w)
  change nth ys (optional a b) k = (ys.filter (fun y => x / w == y / w))[k]?
  by_cases hab : a < b
  · rw [optional_some hab]
    rw [nth_single hs a b k]
    have hfilter : ys.filter (fun y => decide (a ≤ y) && decide (y < b)) =
        ys.filter (fun y => x / w == y / w) := by
      apply List.filter_congr
      intro y hy
      rw [Bool.eq_iff_iff]
      simp only [Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq]
      constructor
      · rintro ⟨hay, hyb⟩
        have hyaw : y < a + w := by
          exact Nat.lt_of_lt_of_le hyb (Nat.min_le_right _ _)
        have hylt_mul : y < (x / w + 1) * w := by
          rw [Nat.succ_mul]
          simpa [a] using hyaw
        have hdiv : y / w = x / w := Nat.div_eq_of_lt_le (by simpa [a] using hay) hylt_mul
        exact hdiv.symm
      · intro hxy
        have hay : a ≤ y := by
          dsimp [a]
          rw [hxy]
          exact Nat.div_mul_le_self y w
        have hy_eq : y = x / w * w + y % w := by
          calc
            y = w * (y / w) + y % w := (Nat.div_add_mod y w).symm
            _ = w * (x / w) + y % w := by rw [hxy]
            _ = x / w * w + y % w := by rw [Nat.mul_comm w (x / w)]
        have hylt_aw : y < a + w := by
          dsimp [a]
          rw [hy_eq]
          have hmod : y % w < w := Nat.mod_lt y hw
          omega
        exact ⟨hay, Nat.lt_min.mpr ⟨valid_lt hv hy, hylt_aw⟩⟩
    rw [hfilter]
  · rw [optional_none hab]
    simp only [nth]
    have hminle : min u (a + w) ≤ a := Nat.le_of_not_gt hab
    have hu_le_a : u ≤ a := by
      by_cases huw : u ≤ a + w
      · rw [Nat.min_eq_left huw] at hminle
        exact hminle
      · have hawu : a + w ≤ u := by omega
        rw [Nat.min_eq_right hawu] at hminle
        omega
    have hfilter : ys.filter (fun y => x / w == y / w) = [] := by
      rw [List.filter_eq_nil_iff]
      intro y hy hb
      have hyu := valid_lt hv hy
      have hylt_a : y < a := by omega
      have hylt_mul : y < (x / w) * w := by simpa [a] using hylt_a
      have hdivlt : y / w < x / w := (Nat.div_lt_iff_lt_mul hw).2 hylt_mul
      have hne : x / w ≠ y / w := by omega
      exact hne (beq_iff_eq.mp hb)
    rw [hfilter]
    simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SharedPrefix_KthMatch
