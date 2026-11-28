import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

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
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray optional_none optional_some searchBound_cut valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice
open TinylambOpt.ResearchGoals.Compression.Wire








private theorem width_pow_bound (n : Nat) : n < 2 ^ (width n + 1) := by
  unfold width
  by_cases h : n == 0
  · have hn : n = 0 := by simpa using h
    subst hn
    simp
  · have hne : n ≠ 0 := by intro hz; simp [hz] at h
    simp [h]
    have hlt : n < 2 ^ (n.log2 + 1) :=
      (Nat.log2_lt hne).mp (Nat.lt_succ_self _)
    have hpow : (2 : Nat) ^ (n.log2 + 1 + 1) = 2 * 2 ^ (n.log2 + 1) := by
      rw [Nat.pow_succ]; omega
    rw [hpow]
    omega

private theorem lower_cut {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    Cut ys v (lower ys v) ∧ lower ys v ≤ ys.length := by
  unfold lower
  have hf : ys.length - 0 < 2 ^ (width ys.length + 1) := by
    have := width_pow_bound ys.length
    omega
  have h := searchBound_cut (xs := ys.toArray) v (width ys.length + 1) 0 ys.length
    (Nat.zero_le _) (by simp) hf
    (by intro j hj; omega)
    (by intro j hj hjlen
        have hjl : j < ys.length := by simpa using hjlen
        omega)
    (by simpa using hs)
  simpa using h

private theorem lower_le_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v ≤ ys.length := (lower_cut hs v).2

private theorem lower_lt_of_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hi : i < lower ys v) : ys.getD i 0 < v := (lower_cut hs v).1.1 i hi

private theorem lower_le_of_ge {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hj : lower ys v ≤ i) (hi : i < ys.length) : v ≤ ys.getD i 0 :=
  (lower_cut hs v).1.2 i hj hi

private theorem lower_mono {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) : lower ys a ≤ lower ys b := by
  apply Nat.le_of_not_gt
  intro h
  have hb := lower_lt_of_lt hs a h
  have ha := lower_le_of_ge hs b (Nat.le_refl _)
    (Nat.lt_of_lt_of_le h (lower_le_length hs a))
  omega

private theorem lower_eq_filter_lt_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v = (ys.filter (fun x => decide (x < v))).length := by
  have hle : lower ys v ≤ ys.length := lower_le_length hs v
  have htake : (ys.take (lower ys v)).filter (fun x => decide (x < v)) = ys.take (lower ys v) := by
    rw [List.filter_eq_self]
    intro x hx
    rw [List.mem_take_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq, List.getElem_take]
    have hiys : i < ys.length := by omega
    have : ys.getD i 0 < v := lower_lt_of_lt hs v (Nat.lt_of_lt_of_le hi (Nat.min_le_left _ _))
    rwa [getD_eq_getElem hiys] at this
  have hdrop : (ys.drop (lower ys v)).filter (fun x => decide (x < v)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro x hx
    rw [List.mem_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq, List.getElem_drop]
    have hiys : lower ys v + i < ys.length := by
      have hlen : i < (ys.drop (lower ys v)).length := hi
      rw [List.length_drop] at hlen
      omega
    intro hlt
    have hge := lower_le_of_ge hs v (Nat.le_add_right _ _) hiys
    rw [getD_eq_getElem hiys] at hge
    omega
  have hsplit := (List.take_append_drop (lower ys v) ys).symm
  calc
    lower ys v = (ys.take (lower ys v)).length := by
      rw [List.length_take]; simp [Nat.min_eq_left hle]
    _ = ((ys.take (lower ys v)).filter (fun x => decide (x < v))).length := by rw [htake]
    _ = ((ys.take (lower ys v)).filter (fun x => decide (x < v)) ++
          (ys.drop (lower ys v)).filter (fun x => decide (x < v))).length := by
        rw [hdrop, List.append_nil]
    _ = ((ys.take (lower ys v) ++ ys.drop (lower ys v)).filter (fun x => decide (x < v))).length := by
        rw [List.filter_append]
    _ = (ys.filter (fun x => decide (x < v))).length := by rw [← hsplit]




private theorem slice_eq_filter {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
    slice ys a b = ys.filter (fun y => decide (a ≤ y) && decide (y < b)) := by
  unfold slice
  by_cases hab : a ≤ b
  · rw [drop_take_eq_take_drop ys (lower ys a) (lower ys b) (lower_mono hs hab),
      lower_eq_filter_lt_length hs a, lower_eq_filter_lt_length hs b,
      take_filter_prefix hs b, filter_lt_prefix_filter_lt hs hab, List.drop_left]
  · have hba : b ≤ a := by omega
    have hmono := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz, List.take_zero]
    symm
    rw [List.filter_eq_nil_iff]
    intro y hy
    simp only [Bool.and_eq_true, decide_eq_true_eq]
    omega

private theorem nth_single {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b k : Nat) :
    nth ys [(a, b)] k = (ys.filter (fun y => decide (a ≤ y) && decide (y < b)))[k]? := by
  rw [← slice_eq_filter hs a b]
  simp only [nth]
  unfold slice
  simp only [List.getElem?_take, List.getElem?_drop]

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
