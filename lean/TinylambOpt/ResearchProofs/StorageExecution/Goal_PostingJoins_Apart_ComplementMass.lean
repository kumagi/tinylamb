import TinylambOpt.ResearchProofs.SharedPairs.Pair_51470e1668
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6ccd28be6d

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Apart.ComplementMass` — `∀ u t x ys, valid u ys → fan search u t x ys + ys.countP
  (fun y => x≤y+t && y≤x+t) = ys.length`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_ComplementMass
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6ccd28be6d.V1 (fan_right_part lower_domain lower_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_51470e1668.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (getD_eq_getElem getD_toArray optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut filter_lt_prefix_filter_lt lt_min_iff_of_ltu)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart


















private theorem fan_left_part {ys : List Nat} (_hs : ys.Pairwise (· ≤ ·)) {u x : Nat} :
    ((optional 0 (min u x)).map (fun (a, b) => lower ys b - lower ys a)).sum =
      lower ys (min u x) - lower ys 0 := by
  by_cases h : 0 < min u x
  · rw [optional_some h]
    simp
  · have hz : min u x = 0 := by omega
    rw [optional_none h, hz]
    simp


private theorem fan_apart {u t x : Nat} {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    (hvu : ∀ y ∈ ys, y < u) :
    fan search u t x ys = lower ys (min u (x - t)) + (ys.length - lower ys (x + t + 1)) := by
  unfold fan
  simp only [search]
  rw [List.map_append, List.sum_append]
  rw [fan_left_part hs, fan_right_part hs]
  rw [lower_zero hs, lower_domain hs hvu]
  simp

private theorem countP_eq_filter_length (p : Nat → Bool) (ys : List Nat) :
    ys.countP p = (ys.filter p).length := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      by_cases h : p y = true
      · simp [h, ih]
      · have hf : p y = false := by cases hp : p y <;> simp_all
        simp [hf, ih]

private theorem filter_apart_eq_append (t x : Nat) {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) :
    ys.filter (fun y => decide (y + t < x) || decide (x + t < y)) =
      ys.filter (fun y => decide (y + t < x)) ++ ys.filter (fun y => decide (x + t < y)) := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      have hs' : ys.Pairwise (· ≤ ·) := hs.tail
      have ih' := ih hs'
      by_cases hp : y + t < x
      · have hq : ¬ x + t < y := by omega
        simp [hp, hq, ih']
      · by_cases hq : x + t < y
        · have hnilp : ys.filter (fun z => decide (z + t < x)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro z hz
            simp only [decide_eq_true_eq]
            have hyz : y ≤ z := List.rel_of_pairwise_cons hs hz
            omega
          simp [hp, hq, hnilp, ih']
        · simp [hp, hq, ih']

private theorem filter_lt_add_filter_ge (ys : List Nat) (v : Nat) :
    (ys.filter (fun y => decide (y < v))).length +
      (ys.filter (fun y => decide (v ≤ y))).length = ys.length := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      by_cases h : y < v
      · have hge : ¬ v ≤ y := by omega
        simp [h, hge] at ih ⊢
        omega
      · have hge : v ≤ y := by omega
        simp [h, hge] at ih ⊢
        omega

private theorem count_apart {u t x : Nat} {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    (hvu : ∀ y ∈ ys, y < u) :
    ys.countP (fun y => decide (x + t < y) || decide (y + t < x)) =
      lower ys (min u (x - t)) + (ys.length - lower ys (x + t + 1)) := by
  rw [countP_eq_filter_length]
  have hswap : ys.filter (fun y => decide (x + t < y) || decide (y + t < x)) =
      ys.filter (fun y => decide (y + t < x) || decide (x + t < y)) := by
    apply List.filter_congr
    intro y hy
    exact Bool.or_comm _ _
  rw [hswap, filter_apart_eq_append t x hs, List.length_append]
  have hfilter_lt : ys.filter (fun y => decide (y + t < x)) =
      ys.filter (fun y => decide (y < min u (x - t))) := by
    apply List.filter_congr
    intro y hy
    have hyu : y < u := hvu y hy
    by_cases h : y + t < x
    · have hyx : y < x - t := Nat.lt_sub_of_add_lt h
      have hym : y < min u (x - t) := (lt_min_iff_of_ltu hyu).mpr hyx
      simp [h, hym]
    · have hyx : ¬ y < x - t := by
        intro hh
        exact h (Nat.add_lt_of_lt_sub hh)
      have hym : ¬ y < min u (x - t) := by
        intro hh
        exact hyx ((lt_min_iff_of_ltu hyu).mp hh)
      simp [h, hym]
  have hfilter_gt : ys.filter (fun y => decide (x + t < y)) =
      ys.filter (fun y => decide (x + t + 1 ≤ y)) := by
    apply List.filter_congr
    intro y hy
    by_cases h : x + t < y
    · have hge : x + t + 1 ≤ y := by omega
      simp [h, hge]
    · have hge : ¬ x + t + 1 ≤ y := by omega
      simp [h, hge]
  rw [hfilter_lt, hfilter_gt]
  have hge_count : (ys.filter (fun y => decide (x + t + 1 ≤ y))).length =
      ys.length - lower ys (x + t + 1) := by
    have hp := filter_lt_add_filter_ge ys (x + t + 1)
    rw [← lower_eq_filter_lt_length hs (x + t + 1)] at hp
    omega
  rw [← lower_eq_filter_lt_length hs (min u (x - t)), hge_count]

private theorem countP_add_of_complement (p q : Nat → Bool) (ys : List Nat)
    (hcomp : ∀ y, p y = true ↔ q y = false) :
    ys.countP p + ys.countP q = ys.length := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      by_cases hp : p y = true
      · have hq : q y = false := (hcomp y).mp hp
        simp [hp, hq] at ih ⊢
        omega
      · have hpf : p y = false := by cases hpv : p y <;> simp_all
        have hq : q y = true := by
          cases hqv : q y with
          | false => exact False.elim (hp ((hcomp y).mpr hqv))
          | true => rfl
        simp [hpf, hq] at ih ⊢
        omega

theorem sound_ComplementMass : Apart.ComplementMass.Goal := by
  intro u t x ys hv
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  have hvu : ∀ y ∈ ys, y < u := hv.2
  have hfan : fan search u t x ys = ys.countP (fun y => decide (x + t < y) || decide (y + t < x)) := by
    rw [fan_apart hs hvu, count_apart hs hvu]
  rw [hfan]
  apply countP_add_of_complement
  intro y
  by_cases h1 : x + t < y
  · have hn : ¬ y ≤ x + t := by omega
    simp [h1, hn]
  · by_cases h2 : y + t < x
    · have hn : ¬ x ≤ y + t := by omega
      simp [h1, h2, hn]
    · have hx : x ≤ y + t := by omega
      have hy : y ≤ x + t := by omega
      simp [h1, h2, hx, hy]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_ComplementMass
