import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e5645eefe9
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ff69aef859

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ReciprocalPrice.KthMatch` — Top offset within the matching postings preserves tie
  multiplicity and right ordering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_KthMatch
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ff69aef859.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono nth_single slice_eq_filter)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e5645eefe9.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray optional_none optional_some searchBound_cut valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice
open TinylambOpt.ResearchGoals.Compression.Wire




















private theorem prod_le_iff_lt_div_succ {x y t : Nat} (hx : 0 < x) : x * y ≤ t ↔ y < t / x + 1 := by
  rw [Nat.mul_comm x y]
  rw [← Nat.le_div_iff_mul_le hx]
  omega

theorem sound_KthMatch : ReciprocalPrice.KthMatch.Goal := by
  intro u t x ys k hv
  have hs := valid_pairwise hv
  change nth ys (optional 0 (if x == 0 then u else min u (t / x + 1))) k =
    (ys.filter (fun y => x * y ≤ t))[k]?
  by_cases hx : x = 0
  · subst x
    have hif : (if (0 == 0) = true then u else min u (t / 0 + 1)) = u := by simp
    rw [hif]
    by_cases h : 0 < u
    · rw [optional_some h]
      rw [nth_single hs 0 u k]
      have hf : ys.filter (fun y => decide (0 ≤ y) && decide (y < u)) =
          ys.filter (fun y => 0 * y ≤ t) := by
        apply List.filter_congr
        intro y hy
        have hyu := valid_lt hv hy
        simp [hyu]
      rw [hf]
    · rw [optional_none h]
      simp only [nth]
      have hnil : ys = [] := by
        apply List.eq_nil_iff_forall_not_mem.mpr
        intro y hy
        have hyu := valid_lt hv hy
        omega
      subst ys
      simp
  · have hxpos : 0 < x := by omega
    have hif : (if (x == 0) = true then u else min u (t / x + 1)) = min u (t / x + 1) := by simp [hx]
    rw [hif]
    by_cases h : 0 < min u (t / x + 1)
    · rw [optional_some h]
      rw [nth_single hs 0 (min u (t / x + 1)) k]
      have hf : ys.filter (fun y => decide (0 ≤ y) && decide (y < min u (t / x + 1))) =
          ys.filter (fun y => x * y ≤ t) := by
        apply List.filter_congr
        intro y hy
        have hyu := valid_lt hv hy
        have hiff : y < min u (t / x + 1) ↔ x * y ≤ t := by
          constructor
          · intro hylt
            have hylt' : y < t / x + 1 := Nat.lt_of_lt_of_le hylt (Nat.min_le_right u (t / x + 1))
            exact (prod_le_iff_lt_div_succ hxpos).mpr hylt'
          · intro hxy
            have hylt' : y < t / x + 1 := (prod_le_iff_lt_div_succ hxpos).mp hxy
            exact Nat.lt_min.mpr ⟨hyu, hylt'⟩
        by_cases hylt : y < min u (t / x + 1)
        · have hxy : x * y ≤ t := hiff.mp hylt
          simp [hylt, hxy]
        · have hxy : ¬ x * y ≤ t := by intro hxyt; exact hylt (hiff.mpr hxyt)
          simp [hylt, hxy]
      rw [hf]
    · rw [optional_none h]
      simp only [nth]
      have hfilter : ys.filter (fun y => x * y ≤ t) = [] := by
        rw [List.filter_eq_nil_iff]
        intro y hy hxy
        have hyu := valid_lt hv hy
        have hxyt : x * y ≤ t := of_decide_eq_true hxy
        have hylt' : y < t / x + 1 := (prod_le_iff_lt_div_succ hxpos).mp hxyt
        have hylt : y < min u (t / x + 1) := Nat.lt_min.mpr ⟨hyu, hylt'⟩
        omega
      rw [hfilter]
      simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_KthMatch
