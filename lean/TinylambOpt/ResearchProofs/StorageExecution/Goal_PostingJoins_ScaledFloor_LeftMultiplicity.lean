import TinylambOpt.ResearchProofs.SharedPairs.Pair_cd48aa5e77
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ScaledFloor.LeftMultiplicity` — Charge one left placeholder when zero right keys
  match, including a NULL left key.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_LeftMultiplicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cd48aa5e77.V1 (lower_cut lower_eq_filter_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono lower_sub_eq_filter width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b.V1 (Cut array_mono cut_unique filter_count_cut filter_lt_prefix_filter_lt opt searchBound_cut)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor
open TinylambOpt.ResearchGoals.Compression.Wire

/-! ## Lower bound on a sorted key column -/










/-! ## The cut at the filter length -/






/-! ## ScaledFloor arithmetic -/


private theorem scaled_test_iff {u w t y : Nat} (hw : 0 < w) (hyu : y < u) :
    (t * w ≤ y ∧ y < min u ((t + 1) * w)) ↔ y / w = t := by
  constructor
  · intro h
    apply Nat.le_antisymm
    · apply Nat.le_of_lt_succ
      exact (Nat.div_lt_iff_lt_mul hw).mpr
        (Nat.lt_of_lt_of_le h.2 (Nat.min_le_right u ((t + 1) * w)))
    · exact (Nat.le_div_iff_mul_le hw).mpr h.1
  · intro h
    constructor
    · have ht : t ≤ y / w := by
        rw [h]
        omega
      exact (Nat.le_div_iff_mul_le hw).mp ht
    · apply Nat.lt_min.mpr
      constructor
      · exact hyu
      · have hlt : y / w < t + 1 := by
          rw [h]
          omega
        exact (Nat.div_lt_iff_lt_mul hw).mp hlt

private theorem scaled_test_bool {u w t y : Nat} (hw : 0 < w) (hyu : y < u) :
    decide (t * w ≤ y && y < min u ((t + 1) * w)) = decide (y / w = t) := by
  have hiff := scaled_test_iff (u := u) (w := w) (t := t) (y := y) hw hyu
  by_cases hL : t * w ≤ y ∧ y < min u ((t + 1) * w)
  · have hQ : y / w = t := hiff.mp hL
    simp [hL, hQ]
  · have hQ : y / w ≠ t := by
      intro h
      exact hL (hiff.mpr h)
    simp [hL, hQ]

/-! ## Fan of the scaled-floor bucket -/

private theorem fan_scaled {u t v : Nat} {ys : List Nat} (hv : valid u ys) :
    fan search u t v ys = (ys.filter (search.test t v)).length := by
  let w := v + 1
  let a := t * w
  have hw : 0 < w := by omega
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  change ((opt a (min u ((t + 1) * w))).map
      (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
      (ys.filter (fun y => decide (y / w = t))).length
  by_cases h : a < min u ((t + 1) * w)
  · have hopt : opt a (min u ((t + 1) * w)) = [(a, min u ((t + 1) * w))] := by
      simp [opt, TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]
    rw [hopt]
    simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
    rw [lower_sub_eq_filter hs]
    apply congrArg List.length
    apply List.filter_congr
    intro y hy
    simpa [a, beq_iff_eq] using
      scaled_test_bool (u := u) (w := w) (t := t) (y := y) hw (hv.2 y hy)
  · have hopt : opt a (min u ((t + 1) * w)) = [] := by
      simp [opt, TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]
    rw [hopt]
    simp only [List.map_nil, List.sum_nil]
    have hnil2 : ys.filter (fun y => decide (y / w = t)) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro y hy hP
      have hEq : y / w = t := by simpa using hP
      have hyu : y < u := hv.2 y hy
      have ht : t ≤ y / w := by
        rw [hEq]
        omega
      have hgeY : t * w ≤ y := (Nat.le_div_iff_mul_le hw).mp ht
      have hltY' : y / w < t + 1 := by
        rw [hEq]
        omega
      have hltY : y < (t + 1) * w := (Nat.div_lt_iff_lt_mul hw).mp hltY'
      have hyMin : y < min u ((t + 1) * w) := Nat.lt_min.mpr ⟨hyu, hltY⟩
      omega
    rw [hnil2]
    simp

/-! ## Left outer multiplicity -/

theorem sound_LeftMultiplicity : ScaledFloor.LeftMultiplicity.Goal := by
  intro u t xs ys hv
  let zs := ys.filterMap id
  have hfan : ∀ v : Nat, fan search u t v zs = (zs.filter (search.test t v)).length := by
    intro v
    exact fan_scaled hv
  unfold zipOuter
  rw [List.length_flatMap]
  congr 1
  apply List.map_congr_left
  intro x hx
  cases x with
  | none => simp [Option.any]
  | some v =>
      simp only [Option.any, Option.map, Option.getD]
      let L := zs.filter (search.test t v)
      have hfanv : fan search u t v zs = L.length := by
        simpa [L] using hfan v
      change (if L.isEmpty then [(some v, none)] else L.map (fun y => (some v, some y))).length =
        max 1 (fan search u t v zs)
      by_cases he : L.isEmpty
      · have hz : L.length = 0 := by simpa using he
        simp [he, hz, hfanv]
      · have hpos : 0 < L.length := by
          by_cases hnil : L = []
          · exact False.elim (he (by simp [hnil]))
          · exact Nat.pos_of_ne_zero (by
              intro hz
              exact hnil (by simpa using hz))
        have hle : 1 ≤ L.length := by omega
        simp [he, hfanv, Nat.max_eq_right hle]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_LeftMultiplicity
