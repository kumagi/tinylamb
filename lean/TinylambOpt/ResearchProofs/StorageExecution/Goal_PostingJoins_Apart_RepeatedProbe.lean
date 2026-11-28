import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Apart.RepeatedProbe` — Cache one interval query per distinct left key when
  aggregating without output expansion.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_RepeatedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V5 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (optional_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut count_cons_add drop_take_eq_take_drop eraseDups_nodup getD_eq_getElem getD_toArray searchBound_cut sum_beq_indicator_nodup sum_count_mul_eq sum_indicator_nodup sum_map_add_nat sum_map_eraseDups_count_mul sum_map_perm sum_zero_map take_filter_prefix valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart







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
    slice ys a b = ys.filter (fun y => decide (a ≤ y && y < b)) := by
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
    apply List.filter_eq_nil_iff.mpr
    intro y hy
    simp only [decide_eq_true_eq, Bool.and_eq_true]
    rintro ⟨hay1, hay2⟩
    omega

private theorem slice_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
    (slice ys a b).length = lower ys b - lower ys a := by
  unfold slice
  rw [List.length_take, List.length_drop]
  have hla := lower_le_length hs a
  have hlb := lower_le_length hs b
  by_cases hab : a ≤ b
  · have hmono := lower_mono hs hab
    rw [Nat.min_eq_left (by omega : lower ys b - lower ys a ≤ ys.length - lower ys a)]
  · have hba : b ≤ a := by omega
    have hmono := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz]
    simp









/-! The two half-open intervals of `Apart.search`: `[0, min u (x-t))` picks up
    `y+t<x`, and `[x+t+1, u)` picks up `x+t<y`. -/

private theorem apart_filter_split (u t x : Nat) {ys : List Nat} (hv : valid u ys) :
    ys.filter (search.test t x) =
      ys.filter (fun y => decide (y < min u (x - t))) ++
      ys.filter (fun y => decide (x + t + 1 ≤ y)) := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
    have hv' : valid u ys := ⟨hv.1.tail, by
      intro z hz
      exact hv.2 z (by simp [hz])⟩
    have ih' := ih hv'
    have hyu : y < u := hv.2 y (by simp)
    by_cases hb : y < min u (x - t)
    · have ha : ¬ x + t + 1 ≤ y := by
        have hle : min u (x - t) ≤ x + t + 1 := by
          have hmin := Nat.min_le_right u (x - t)
          omega
        omega
      have hlow : y + t < x := by omega
      have htt : search.test t x y = true := by
        simp [search, hlow]
      simp [hb, ha, htt, ih']
    · by_cases ha : x + t + 1 ≤ y
      · have hhi : x + t < y := by omega
        have htt : search.test t x y = true := by
          simp [search, hhi]
        have hnil1 : ys.filter (fun z => decide (z < min u (x - t))) = [] := by
          rw [List.filter_eq_nil_iff]
          intro z hz hmem
          simp only [decide_eq_true_eq] at hmem
          have hyz : y ≤ z := List.rel_of_pairwise_cons hv.1 hz
          have hle : min u (x - t) ≤ y := by
            have hmin := Nat.min_le_right u (x - t)
            omega
          omega
        simp [hb, ha, htt, ih', hnil1]
      · have hlow : ¬ y + t < x := by
          have hmin : min u (x - t) ≤ y := by omega
          by_cases hu : u ≤ x - t
          · rw [Nat.min_eq_left hu] at hmin
            omega
          · rw [Nat.min_eq_right (by omega)] at hmin
            omega
        have hhi : ¬ x + t < y := by omega
        have htt : search.test t x y = false := by
          simp [search, hlow, hhi]
        simp [hb, ha, htt, ih']

/-! ## The goal: one interval query per distinct left key, weighted by multiplicity. -/

theorem sound_RepeatedProbe : Apart.RepeatedProbe.Goal := by
  intro u t xs ys hv
  have hs : ys.Pairwise (· ≤ ·) := valid_pairwise hv
  have hfan : ∀ x, fan search u t x ys = (ys.filter (search.test t x)).length := by
    intro x
    unfold fan
    rw [show search.spans u t x = optional 0 (min u (x - t)) ++ optional (x + t + 1) u from rfl]
    rw [List.map_append, List.sum_append]
    have hopt : ∀ a b : Nat,
        ((optional a b).map (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
          (ys.filter (fun y => decide (a ≤ y && y < b))).length := by
      intro a b
      by_cases hab : a < b
      · rw [optional_some hab]
        simp only [List.map_cons, List.sum_cons, List.map_nil, List.sum_nil, Nat.add_zero]
        rw [← slice_length hs a b, slice_eq_filter hs a b]
      · rw [optional_none hab]
        simp only [List.map_nil, List.sum_nil]
        have hnil : ys.filter (fun y => decide (a ≤ y && y < b)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy hmem
          simp only [decide_eq_true_eq, Bool.and_eq_true] at hmem
          omega
        rw [hnil]
        simp
    rw [hopt 0 (min u (x - t)), hopt (x + t + 1) u]
    have hf1 : ys.filter (fun y => decide (0 ≤ y && y < min u (x - t))) =
        ys.filter (fun y => decide (y < min u (x - t))) := by
      apply List.filter_congr
      intro y hy
      simp
    have hf2 : ys.filter (fun y => decide (x + t + 1 ≤ y && y < u)) =
        ys.filter (fun y => decide (x + t + 1 ≤ y)) := by
      apply List.filter_congr
      intro y hy
      have hyu : y < u := valid_lt hv hy
      apply Bool.eq_iff_iff.mpr
      simp only [decide_eq_true_eq, Bool.and_eq_true]
      constructor
      · intro h
        exact h.1
      · intro h
        exact ⟨h, hyu⟩
    rw [apart_filter_split u t x hv, hf1, hf2, List.length_append]
  have hmap : xs.eraseDups.map (fun x => xs.count x * fan search u t x ys) =
      xs.eraseDups.map (fun x => xs.count x * (ys.filter (search.test t x)).length) := by
    apply List.map_congr_left
    intro x hx
    rw [hfan x]
  rw [hmap, List.length_flatMap]
  exact sum_map_eraseDups_count_mul xs (fun x => (ys.filter (search.test t x)).length)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_RepeatedProbe
