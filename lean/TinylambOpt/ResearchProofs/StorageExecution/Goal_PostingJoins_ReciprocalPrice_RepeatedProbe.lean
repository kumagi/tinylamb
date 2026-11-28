import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ReciprocalPrice.RepeatedProbe` — Cache one interval query per distinct left key when
  aggregating without output expansion.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_RepeatedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (optional_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut count_cons_add eraseDups_nodup getD_eq_getElem getD_toArray searchBound_cut sum_count_mul_eq sum_indicator_nodup sum_map_add_nat sum_map_eraseDups_count_mul sum_zero_map valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice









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








/-! ## Fanout of the reciprocal-price search equals the filtered multiplicity. -/

private theorem filter_lt_min_eq_filter_mul {u t x : Nat} {ys : List Nat}
    (hv : valid u ys) (hxpos : 0 < x) :
    ys.filter (fun y => decide (y < min u (t / x + 1))) = ys.filter (search.test t x) := by
  apply List.filter_congr
  intro y hy
  change decide (y < min u (t / x + 1)) = decide (x * y ≤ t)
  apply Bool.eq_iff_iff.mpr
  simp only [decide_eq_true_eq]
  constructor
  · intro hylt
    have hylt' : y < t / x + 1 := Nat.lt_of_lt_of_le hylt (Nat.min_le_right _ _)
    have hyle : y ≤ t / x := by omega
    have hmul : y * x ≤ t := (Nat.le_div_iff_mul_le hxpos).mp hyle
    simpa [Nat.mul_comm] using hmul
  · intro hmul
    have hyle : y ≤ t / x := by
      rw [Nat.le_div_iff_mul_le hxpos]
      simpa [Nat.mul_comm] using hmul
    have hylt' : y < t / x + 1 := by omega
    exact Nat.lt_min.mpr ⟨valid_lt hv hy, hylt'⟩

private theorem fan_eq_filter (u t x : Nat) {ys : List Nat} (hv : valid u ys) :
    fan search u t x ys = (ys.filter (search.test t x)).length := by
  have hs : ys.Pairwise (· ≤ ·) := valid_pairwise hv
  unfold fan
  change ((optional 0 (if x == 0 then u else min u (t / x + 1))).map
      (fun (a, b) => lower ys b - lower ys a)).sum = (ys.filter (search.test t x)).length
  by_cases hx : x == 0
  · rw [ite_eq_left hx]
    have hx0 : x = 0 := by simpa using hx
    subst x
    by_cases hu : 0 < u
    · rw [optional_some hu]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      rw [lower_eq_filter_lt_length hs u, lower_eq_filter_lt_length hs 0]
      have hz : ys.filter (fun y => decide (y < 0)) = [] := by
        rw [List.filter_eq_nil_iff]
        intro y hy
        simp
      rw [hz, List.length_nil, Nat.sub_zero]
      have h1 : ys.filter (fun y => decide (y < u)) = ys := by
        rw [List.filter_eq_self]
        intro y hy
        exact decide_eq_true_eq.mpr (valid_lt hv hy)
      have h2 : ys.filter (search.test t 0) = ys := by
        rw [List.filter_eq_self]
        intro y hy
        change decide (0 * y ≤ t) = true
        simp
      rw [h1, h2]
    · rw [optional_none hu]
      simp only [List.map_nil, List.sum_nil]
      have hys : ys = [] := by
        cases ys with
        | nil => rfl
        | cons y ys' =>
            have hyu : y < u := valid_lt hv (by simp)
            omega
      rw [hys]
      simp
  · rw [ite_eq_right hx]
    have hxpos : 0 < x := Nat.pos_of_ne_zero (by simpa using hx)
    by_cases hb : 0 < min u (t / x + 1)
    · rw [optional_some hb]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      rw [lower_eq_filter_lt_length hs (min u (t / x + 1)), lower_eq_filter_lt_length hs 0]
      have hz : ys.filter (fun y => decide (y < 0)) = [] := by
        rw [List.filter_eq_nil_iff]
        intro y hy
        simp
      rw [hz, List.length_nil, Nat.sub_zero]
      rw [filter_lt_min_eq_filter_mul hv hxpos]
    · rw [optional_none hb]
      simp only [List.map_nil, List.sum_nil]
      have hu0 : u = 0 := by
        have hmin0 : min u (t / x + 1) = 0 := Nat.eq_zero_of_not_pos hb
        rcases Nat.min_eq_zero_iff.mp hmin0 with hu0 | hdiv0
        · exact hu0
        · have hpos : 0 < t / x + 1 := Nat.succ_pos _
          omega
      have hys : ys = [] := by
        cases ys with
        | nil => rfl
        | cons y ys' =>
            have hyu : y < u := valid_lt hv (by simp)
            omega
      rw [hys]
      simp

/-! ## The goal: one interval query per distinct left key, weighted by multiplicity. -/

theorem sound_RepeatedProbe : ReciprocalPrice.RepeatedProbe.Goal := by
  intro u t xs ys hv
  have hfan : ∀ x, fan search u t x ys = (ys.filter (search.test t x)).length := by
    intro x
    exact fan_eq_filter u t x hv
  have hmap : xs.eraseDups.map (fun x => xs.count x * fan search u t x ys) =
      xs.eraseDups.map (fun x => xs.count x * (ys.filter (search.test t x)).length) := by
    apply List.map_congr_left
    intro x hx
    rw [hfan x]
  rw [hmap, List.length_flatMap]
  exact sum_map_eraseDups_count_mul xs (fun x => (ys.filter (search.test t x)).length)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_RepeatedProbe
