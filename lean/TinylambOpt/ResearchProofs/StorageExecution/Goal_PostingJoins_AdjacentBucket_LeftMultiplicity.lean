import TinylambOpt.ResearchProofs.SharedPairs.Pair_cd48aa5e77
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `AdjacentBucket.LeftMultiplicity` — Charge one left placeholder when zero right keys
  match, including a NULL left key.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_LeftMultiplicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cd48aa5e77.V1 (lower_cut lower_eq_filter_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono lower_sub_eq_filter width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b.V1 (Cut array_mono cut_unique filter_count_cut filter_lt_prefix_filter_lt opt searchBound_cut)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket
open TinylambOpt.ResearchGoals.Compression.Wire

/-! ## Lower bound on a sorted key column -/










/-! ## The cut at the filter length -/






/-! ## Sum of two disjoint filters -/


private theorem opt_some {a b : Nat} (h : a < b) : opt a b = [(a, b)] := by
  unfold opt TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional
  simp [h]

private theorem opt_none {a b : Nat} (h : ¬ a < b) : opt a b = [] := by
  unfold opt TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional
  simp [h]

private theorem filter_or_length {α : Type} (p q : α → Bool) (xs : List α)
    (hdisj : ∀ a ∈ xs, p a = true → q a = false) :
    (xs.filter p).length + (xs.filter q).length =
      (xs.filter (fun a => p a || q a)).length := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      have htail : ∀ a ∈ xs, p a = true → q a = false :=
        fun a ha => hdisj a (by simp [ha])
      cases hpx : p x <;> cases hqx : q x <;> simp_all <;> omega

/-! ## AdjacentBucket arithmetic -/

private theorem adjacent_span_arith {w q a : Nat} (ha : a = w * q) :
    (∀ hq1 : 1 ≤ q, a - w = (q - 1) * w) ∧
    a + w = (q + 1) * w ∧
    a + 2 * w = (q + 2) * w := by
  constructor
  · intro hq1
    have hqeq : (q - 1) + 1 = q := Nat.sub_add_cancel hq1
    calc
      a - w = q * w - w := by rw [ha, Nat.mul_comm]
      _ = ((q - 1) + 1) * w - w := by rw [hqeq]
      _ = ((q - 1) * w + w) - w := by rw [Nat.succ_mul]
      _ = (q - 1) * w := Nat.add_sub_cancel _ _
  constructor
  · rw [Nat.succ_mul]
    rw [ha, Nat.mul_comm w q]
  · rw [Nat.add_mul]
    rw [ha, Nat.mul_comm w q]

private theorem adjacent_test_iff {u w q a v y : Nat} (hw : 0 < w) (hq : q = v / w)
    (ha : a = w * q) (hyu : y < u) :
    ((a - w ≤ y ∧ y < min u a) ∨ (a + w ≤ y ∧ y < min u (a + 2 * w))) ↔
      (q + 1 == y / w || y / w + 1 == q) = true := by
  obtain ⟨hsub, haddw, hadd2w⟩ := adjacent_span_arith ha
  constructor
  · intro h
    rcases h with ⟨hlo, hhi⟩ | ⟨hlo, hhi⟩
    · have hya : y < a := Nat.lt_of_lt_of_le hhi (Nat.min_le_right u a)
      have hq1 : 1 ≤ q := by
        by_cases hq0 : q = 0
        · rw [hq0] at ha
          have ha0 : a = 0 := by simpa using ha
          omega
        · omega
      have hdiv : y / w = q - 1 := by
        apply Nat.div_eq_of_lt_le
        · rw [← hsub hq1]
          exact hlo
        · rw [Nat.sub_add_cancel hq1, Nat.mul_comm q w, ← ha]
          exact hya
      have hEq : y / w + 1 = q := by omega
      have hNe : q + 1 ≠ y / w := by omega
      simp [hNe, hEq]
    · have hya : y < a + 2 * w := Nat.lt_of_lt_of_le hhi (Nat.min_le_right u (a + 2 * w))
      have hdiv : y / w = q + 1 := by
        apply Nat.div_eq_of_lt_le
        · rw [← haddw]
          exact hlo
        · have heq : q + 1 + 1 = q + 2 := by omega
          rw [heq, ← hadd2w]
          exact hya
      have hNe : y / w + 1 ≠ q := by omega
      simp [hNe, hdiv]
  · intro ht
    simp only [Bool.or_eq_true, decide_eq_true_eq, beq_iff_eq] at ht
    rcases ht with ht | ht
    · right
      have hge : (q + 1) * w ≤ y := by
        apply (Nat.le_div_iff_mul_le hw).mp
        rw [ht]
        exact Nat.le_refl _
      have hlt : y < (q + 2) * w := by
        apply (Nat.div_lt_iff_lt_mul hw).mp
        rw [← ht]
        omega
      constructor
      · rw [haddw]
        exact hge
      · exact Nat.lt_min.mpr ⟨hyu, by
          rw [hadd2w]
          exact hlt⟩
    · left
      have hq1 : 1 ≤ q := by
        rw [← ht]
        exact Nat.succ_le_succ (Nat.zero_le _)
      have hydiv : y / w = q - 1 := by
        rw [← ht]
        simp
      have hge : (q - 1) * w ≤ y := by
        apply (Nat.le_div_iff_mul_le hw).mp
        rw [hydiv]
        exact Nat.le_refl _
      have hlt : y < q * w := by
        apply (Nat.div_lt_iff_lt_mul hw).mp
        rw [hydiv]
        omega
      constructor
      · rw [hsub hq1]
        exact hge
      · exact Nat.lt_min.mpr ⟨hyu, by
          rw [ha, Nat.mul_comm w q]
          exact hlt⟩

private theorem adjacent_test_bool {u w q a v y : Nat} (hw : 0 < w) (hq : q = v / w)
    (ha : a = w * q) (hyu : y < u) :
    decide (a - w ≤ y && y < min u a) || decide (a + w ≤ y && y < min u (a + 2 * w)) =
      (q + 1 == y / w || y / w + 1 == q) := by
  have hiff := adjacent_test_iff hw hq ha hyu
  by_cases hL : a - w ≤ y ∧ y < min u a
  · have hR : ¬ (a + w ≤ y ∧ y < min u (a + 2 * w)) := by
      intro hR
      have hy1 : y < a := Nat.lt_of_lt_of_le hL.2 (Nat.min_le_right u a)
      have hy2 : a + w ≤ y := hR.1
      omega
    have hT : (q + 1 == y / w || y / w + 1 == q) = true := hiff.mp (Or.inl hL)
    simp [hL, hR, hT]
  · by_cases hR : a + w ≤ y ∧ y < min u (a + 2 * w)
    · have hT : (q + 1 == y / w || y / w + 1 == q) = true := hiff.mp (Or.inr hR)
      simp [hL, hR, hT]
    · have hTf : (q + 1 == y / w || y / w + 1 == q) = false := by
        cases hT : (q + 1 == y / w || y / w + 1 == q)
        · rfl
        · exfalso
          have hd := hiff.mpr hT
          rcases hd with hd | hd
          · exact hL hd
          · exact hR hd
      simp [hL, hR, hTf]

private theorem adjacent_pred_disjoint {u w a y : Nat} :
    decide (a - w ≤ y && y < min u a) = true →
    decide (a + w ≤ y && y < min u (a + 2 * w)) = false := by
  intro hP
  by_cases hQ : a + w ≤ y ∧ y < min u (a + 2 * w)
  · exfalso
    simp only [decide_eq_true_eq, Bool.and_eq_true] at hP
    have hya : y < a := Nat.lt_of_lt_of_le hP.2 (Nat.min_le_right u a)
    omega
  · simp [hQ]

/-! ## Fan of the two adjacent buckets -/

private theorem fan_adjacent {u t v : Nat} {ys : List Nat} (hv : valid u ys) :
    fan search u t v ys =
      (ys.filter (fun y => decide (v / (t + 1) + 1 == y / (t + 1) ||
                                  y / (t + 1) + 1 == v / (t + 1)))).length := by
  let w := t + 1
  let q := v / w
  let a := q * w
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  change ((opt (a - w) (min u a) ++ opt (a + w) (min u (a + 2 * w))).map
      (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
      (ys.filter (fun y => decide (q + 1 == y / w || y / w + 1 == q))).length
  rw [List.map_append, List.sum_append]
  have hterm1 :
      ((opt (a - w) (min u a)).map (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
        (ys.filter (fun y => decide (a - w ≤ y && y < min u a))).length := by
    by_cases h : a - w < min u a
    · rw [opt_some h]
      simp [lower_sub_eq_filter hs]
    · have hge : min u a ≤ a - w := by omega
      have hnil : ys.filter (fun y => decide (a ≤ y + w) && decide (y < min u a)) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro y hy hP
        simp only [decide_eq_true_eq, Bool.and_eq_true] at hP
        have hy2 : y < a - w := Nat.lt_of_lt_of_le hP.2 hge
        omega
      rw [opt_none h]
      simp [hnil]
  have hterm2 :
      ((opt (a + w) (min u (a + 2 * w))).map
        (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
        (ys.filter (fun y => decide (a + w ≤ y && y < min u (a + 2 * w)))).length := by
    by_cases h : a + w < min u (a + 2 * w)
    · rw [opt_some h]
      simp [lower_sub_eq_filter hs]
    · have hge : min u (a + 2 * w) ≤ a + w := by omega
      have hnil : ys.filter (fun y => decide (a + w ≤ y) && decide (y < min u (a + 2 * w))) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro y hy hP
        simp only [decide_eq_true_eq, Bool.and_eq_true] at hP
        omega
      rw [opt_none h]
      simp [hnil]
  rw [hterm1, hterm2]
  have hsum := filter_or_length
      (fun y => decide (a - w ≤ y && y < min u a))
      (fun y => decide (a + w ≤ y && y < min u (a + 2 * w))) ys
      (by
        intro y hy hP
        exact adjacent_pred_disjoint (u := u) (w := w) (a := a) (y := y) hP)
  rw [hsum]
  apply congrArg List.length
  apply List.filter_congr
  intro y hy
  have hiff := adjacent_test_iff (u := u) (w := w) (q := q) (a := a) (v := v) (y := y)
    (by omega) rfl (by simp [a, Nat.mul_comm]) (hv.2 y hy)
  apply Bool.eq_iff_iff.mpr
  simpa only [Bool.or_eq_true, decide_eq_true_eq, Bool.and_eq_true] using hiff

/-! ## Left outer multiplicity -/

theorem sound_LeftMultiplicity : AdjacentBucket.LeftMultiplicity.Goal := by
  intro u t xs ys hv
  let zs := ys.filterMap id
  have hfan : ∀ v : Nat, fan search u t v zs = (zs.filter (search.test t v)).length := by
    intro v
    rw [fan_adjacent hv]
    apply congrArg List.length
    apply List.filter_congr
    intro y hy
    simp only [search]
    by_cases h1 : v / (t + 1) + 1 = y / (t + 1) <;>
      by_cases h2 : y / (t + 1) + 1 = v / (t + 1) <;> simp [h1, h2]
  unfold zipOuter
  rw [List.length_flatMap]
  congr 1
  apply List.map_congr_left
  intro x hx
  cases x with
  | none => simp [Option.any]
  | some v =>
      dsimp
      rw [hfan v]
      by_cases he : (List.filter (fun y => search.test t v y) (List.filterMap id ys)).isEmpty
      · have hz : (List.filter (fun y => search.test t v y) (List.filterMap id ys)).length = 0 := by
          simpa using he
        simp [he, hz, zs]
      · have hle : 1 ≤ (List.filter (fun y => search.test t v y) (List.filterMap id ys)).length := by
          have hnz : ¬ (List.filter (fun y => search.test t v y) (List.filterMap id ys)).length = 0 := by
            intro hz
            exact he (by simpa using hz)
          omega
        simp [he, zs, Nat.max_eq_right hle]

-- truth check on small inputs (left keys including keys ≥ u, plus NULLs)
#eval
  let u := 6
  let leftOpts : List (Option Nat) := none :: (List.range 10).map some
  let xsList : List (List (Option Nat)) := [[]] ++ leftOpts.map (fun a => [a]) ++
    leftOpts.flatMap (fun a => leftOpts.map (fun b => [a, b]))
  let sorted : List (List Nat) := [[]] ++ (List.range u).map (fun a => [a]) ++
    (List.range u).flatMap (fun a => ((List.range u).filter (fun b => a ≤ b)).map (fun b => [a, b]))
  let ysList : List (List (Option Nat)) :=
    sorted.flatMap (fun l => [l.map some, none :: l.map some])
  (List.range 6).all (fun t =>
    xsList.all (fun xs => ysList.all (fun ys =>
      let zys := ys.filterMap id
      decide ((zipOuter search t xs ys).length =
          (xs.map (fun x => max 1 ((x.map (fun v => fan search u t v zys)).getD 0))).sum))))

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_LeftMultiplicity
