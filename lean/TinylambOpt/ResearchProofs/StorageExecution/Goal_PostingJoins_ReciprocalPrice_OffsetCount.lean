import TinylambOpt.ResearchProofs.SharedPairs.Pair_24b023efa4
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ReciprocalPrice.OffsetCount` — Two lower-bound offsets per interval compute the
  exact join multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_OffsetCount
open TinylambOpt.ResearchProofs.SharedPairs.Pair_24b023efa4.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (getD_eq_getElem getD_toArray optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice













private theorem filter_lt_zero_nil {ys : List Nat} :
    (ys.filter (fun x => decide (x < 0))).length = 0 := by
  simp

theorem sound_OffsetCount : ReciprocalPrice.OffsetCount.Goal := by
  intro u t x ys hv
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  unfold fan
  change ((optional 0 (if x == 0 then u else min u (t / x + 1))).map
      (fun (a, b) => lower ys b - lower ys a)).sum = ys.countP (fun y => x * y ≤ t)
  by_cases hx : x == 0
  · have hx0 : x = 0 := by simpa using hx
    subst x
    simp only [Nat.zero_mul, Nat.zero_le, beq_self_eq_true, ↓reduceIte]
    by_cases hu : 0 < u
    · rw [optional_some hu]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      rw [lower_eq_filter_lt_length hs u, lower_eq_filter_lt_length hs 0,
        filter_lt_zero_nil, Nat.sub_zero]
      have hfilteru : ys.filter (fun y => decide (y < u)) = ys := by
        rw [List.filter_eq_self]
        intro y hy
        exact (decide_eq_true_eq).mpr (hv.2 y hy)
      rw [hfilteru]
      simp
    · have hu0 : u = 0 := by omega
      subst u
      rw [optional_none hu]
      simp only [List.map_nil, List.sum_nil]
      have hysnil : ys = [] := by
        apply List.eq_nil_iff_forall_not_mem.mpr
        intro y hy
        have := hv.2 y hy
        omega
      rw [hysnil]
      simp
  · have hxpos : 0 < x := by
      cases x with
      | zero => simp at hx
      | succ n => omega
    by_cases hu : 0 < u
    · let b := min u (t / x + 1)
      have hbpos : 0 < b := by
        dsimp [b]
        exact (Nat.lt_min).mpr ⟨hu, by simp [Nat.succ_eq_add_one]⟩
      have hspan : optional 0 (if x == 0 then u else min u (t / x + 1)) = [(0, b)] := by
        have hif : (if x == 0 then u else min u (t / x + 1)) = b := by simp [hx, b]
        rw [hif, optional_some hbpos]
      rw [hspan]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      rw [lower_eq_filter_lt_length hs b, lower_eq_filter_lt_length hs 0,
        filter_lt_zero_nil, Nat.sub_zero, List.countP_eq_length_filter]
      apply congrArg List.length
      apply List.filter_congr
      intro y hy
      have hyu : y < u := hv.2 y hy
      have hiff : y < b ↔ x * y ≤ t := by
        constructor
        · intro hyb
          have hyb' : y < t / x + 1 := by
            have hm := Nat.min_le_right u (t / x + 1)
            omega
          have hyd : y ≤ t / x :=
            Nat.lt_succ_iff.mp (by simpa [Nat.succ_eq_add_one] using hyb')
          have hymul : y * x ≤ t := (Nat.le_div_iff_mul_le hxpos).mp hyd
          simpa [Nat.mul_comm] using hymul
        · intro hmul
          have hyd : y ≤ t / x := (Nat.le_div_iff_mul_le hxpos).mpr (by
            simpa [Nat.mul_comm] using hmul)
          dsimp [b]
          exact (Nat.lt_min).mpr ⟨hyu, by
            simpa [Nat.succ_eq_add_one] using (Nat.lt_succ_iff.mpr hyd)⟩
      simp [hiff]
    · have hu0 : u = 0 := by omega
      subst u
      have hspan : optional 0 (if x == 0 then 0 else min 0 (t / x + 1)) = [] := by
        simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional]
      rw [hspan]
      simp only [List.map_nil, List.sum_nil]
      have hysnil : ys = [] := by
        apply List.eq_nil_iff_forall_not_mem.mpr
        intro y hy
        have := hv.2 y hy
        omega
      rw [hysnil]
      simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_OffsetCount
