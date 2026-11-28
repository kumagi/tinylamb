import TinylambOpt.ResearchProofs.SharedPairs.Pair_697367a765
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_df6d0a7a92

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `AdjacentBucket.SymmetricJoin` — `∀ u t a b, valid u a → valid u b → (a.map (fun x =>
  fan search u t x b)).sum = (b.map (fun x => fan search u t x a)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_SymmetricJoin
open TinylambOpt.ResearchProofs.SharedPairs.Sig_df6d0a7a92.V1 (sum_map_add_nat)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_697367a765.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (member_optional_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut countP_lt_split countP_or_of_disjoint getD_eq_getElem getD_toArray member_append optional_sum searchBound_cut valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket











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

/-! The lower bound is exactly the number of elements strictly below the key. -/
private theorem lower_eq_filter_lt_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v = (ys.filter (fun x => decide (x < v))).length := by
  let k := lower ys v
  have hle : k ≤ ys.length := by simpa [k] using lower_le_length hs v
  have htake : (ys.take k).filter (fun x => decide (x < v)) = ys.take k := by
    apply List.filter_eq_self.mpr
    intro x hx
    rw [List.mem_take_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq]
    have hiys : i < ys.length := by omega
    have hik : i < lower ys v := by
      dsimp [k] at hi ⊢
      omega
    have hlt := lower_lt_of_lt hs v hik
    rw [getD_eq_getElem hiys] at hlt
    simpa [k] using hlt
  have hdrop : (ys.drop k).filter (fun x => decide (x < v)) = [] := by
    apply List.filter_eq_nil_iff.mpr
    intro x hx
    rw [List.mem_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq]
    intro hlt
    have hiys : k + i < ys.length := by
      have hlen : i < (ys.drop k).length := hi
      rw [List.length_drop] at hlen
      omega
    have hge := lower_le_of_ge hs v (Nat.le_add_right _ _) (by simpa [k] using hiys)
    rw [getD_eq_getElem hiys] at hge
    rw [List.getElem_drop] at hlt
    omega
  have hfull_list : ys.filter (fun x => decide (x < v)) =
      (ys.take k).filter (fun x => decide (x < v)) := by
    calc
      ys.filter (fun x => decide (x < v)) =
          (ys.take k ++ ys.drop k).filter (fun x => decide (x < v)) := by rw [List.take_append_drop]
      _ = (ys.take k).filter (fun x => decide (x < v)) ++
          (ys.drop k).filter (fun x => decide (x < v)) := by rw [List.filter_append]
      _ = (ys.take k).filter (fun x => decide (x < v)) := by rw [hdrop, List.append_nil]
  calc
    lower ys v = (ys.take k).length := by simp [k, List.length_take, Nat.min_eq_left hle]
    _ = ((ys.take k).filter (fun x => decide (x < v))).length := by rw [htake]
    _ = (ys.filter (fun x => decide (x < v))).length := by rw [hfull_list]


private theorem lower_interval_count {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    lower ys b - lower ys a = ys.countP (fun y => decide (a ≤ y && y < b)) := by
  rw [lower_eq_filter_lt_length hs b, lower_eq_filter_lt_length hs a,
    ← List.countP_eq_length_filter, ← List.countP_eq_length_filter]
  rw [countP_lt_split hs hab]
  omega



private theorem mem_prev {w bx y : Nat} (hw : 0 < w) (hb : 0 < bx) :
    bx * w - w ≤ y ∧ y < bx * w ↔ y / w + 1 = bx := by
  have hsub : bx * w - w = (bx - 1) * w := by
    simpa using (Nat.sub_mul bx 1 w).symm
  constructor
  · rintro ⟨hlo, hhi⟩
    have hlo' : (bx - 1) * w ≤ y := by simpa [hsub] using hlo
    have hhi' : y < ((bx - 1) + 1) * w := by
      have : (bx - 1) + 1 = bx := by omega
      simpa [this] using hhi
    have hd : y / w = bx - 1 := Nat.div_eq_of_lt_le hlo' hhi'
    omega
  · intro h
    have hd : y / w = bx - 1 := by omega
    have hle : (bx - 1) ≤ y / w := by omega
    have hlo : (bx - 1) * w ≤ y := (Nat.le_div_iff_mul_le hw).mp hle
    have hlt : y / w < bx := by omega
    have hhi : y < bx * w := (Nat.div_lt_iff_lt_mul hw).mp hlt
    exact ⟨by simpa [hsub] using hlo, hhi⟩

private theorem mem_next {w bx y : Nat} (hw : 0 < w) :
    bx * w + w ≤ y ∧ y < bx * w + 2 * w ↔ y / w = bx + 1 := by
  have hlo_eq : bx * w + w = (bx + 1) * w := by
    rw [Nat.add_mul]
    simp
  have hhi_eq : bx * w + 2 * w = (bx + 2) * w := by
    rw [Nat.add_mul]
  rw [hlo_eq, hhi_eq]
  constructor
  · rintro ⟨hlo, hhi⟩
    exact Nat.div_eq_of_lt_le hlo hhi
  · intro h
    constructor
    · exact (Nat.le_div_iff_mul_le hw).mp (by omega)
    · exact (Nat.div_lt_iff_lt_mul hw).mp (by omega)

private theorem spans_spec : ∀ u t x y, y < u → (member (search.spans u t x) y ↔ search.test t x y = true) := by
  intro u t x y hyu
  simp only [search, member_append]
  simp only [member_optional_iff, Bool.or_eq_true, decide_eq_true_eq, Bool.and_eq_true, beq_iff_eq]
  have hmin1 : y < min u (x / (t + 1) * (t + 1)) ↔ y < x / (t + 1) * (t + 1) := by omega
  have hmin2 : y < min u (x / (t + 1) * (t + 1) + 2 * (t + 1)) ↔
      y < x / (t + 1) * (t + 1) + 2 * (t + 1) := by omega
  rw [hmin1, hmin2]
  by_cases hbx : x / (t + 1) = 0
  · have hprev_false : ¬ (x / (t + 1) * (t + 1) - (t + 1) ≤ y ∧
        y < x / (t + 1) * (t + 1)) := by simp [hbx]
    have hnext : t + 1 ≤ y ∧ y < 2 * (t + 1) ↔ 1 = y / (t + 1) := by
      simpa [eq_comm] using (mem_next (w := t + 1) (bx := 0) (y := y) (by omega))
    simp [hbx, hprev_false, hnext]
  · have hbxpos : 0 < x / (t + 1) := Nat.pos_of_ne_zero hbx
    have hprev := mem_prev (w := t + 1) (bx := x / (t + 1)) (y := y) (by omega) hbxpos
    have hnext := mem_next (w := t + 1) (bx := x / (t + 1)) (y := y) (by omega)
    rw [hprev, hnext]
    omega


private theorem symm_test (t x y : Nat) : search.test t x y = search.test t y x := by
  simp only [search]
  exact Bool.or_comm _ _


private theorem sum_bool_indicator {α : Type} (xs : List α) (p : α → Bool) :
    (xs.map (fun x => if p x then 1 else 0)).sum = (xs.filter p).length := by
  induction xs with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih, Nat.add_comm]

private theorem swap_count {α β : Type} (xs : List α) (ys : List β) (R : α → β → Bool) :
    (xs.map (fun x => (ys.filter (R x)).length)).sum =
      (ys.map (fun y => (xs.filter (fun x => R x y)).length)).sum := by
  induction xs with
  | nil =>
    induction ys with
    | nil => simp
    | cons y ys ih2 => simpa using ih2
  | cons x xs ih =>
    simp only [List.map_cons, List.sum_cons] at ih ⊢
    rw [ih]
    have hsplit : ∀ y, ((x :: xs).filter (fun z => R z y)).length =
        (if R x y then 1 else 0) + (xs.filter (fun z => R z y)).length := by
      intro y
      by_cases h : R x y <;> simp [h, Nat.add_comm]
    have hrewrite :
        (ys.map (fun y => ((x :: xs).filter (fun z => R z y)).length)) =
          (ys.map (fun y => (if R x y then 1 else 0) +
            (xs.filter (fun z => R z y)).length)) := by
      apply List.map_congr_left
      intro y hy
      exact hsplit y
    rw [hrewrite, sum_map_add_nat]
    rw [sum_bool_indicator]


private theorem fan_eq_count (u t x : Nat) (ys : List Nat) (hv : valid u ys) :
    fan search u t x ys = ys.countP (search.test t x) := by
  have hs := valid_pairwise hv
  let w := t + 1
  let a := x / w * w
  let A := a - w
  let B := min u a
  let C := a + w
  let D := min u (a + 2 * w)
  have hspans : search.spans u t x = optional A B ++ optional C D := by rfl
  have hAB : ((optional A B).map (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
      ys.countP (fun y => decide (A ≤ y && y < B)) := by
    rw [optional_sum]
    by_cases hlt : A < B
    · rw [ite_eq_left hlt]
      simpa using (lower_interval_count (a := A) (b := B) hs (Nat.le_of_lt hlt))
    · rw [ite_eq_right hlt]
      symm
      apply List.countP_eq_zero.mpr
      intro y hy
      simpa using (show ¬ (A ≤ y ∧ y < B) by omega)
  have hCD : ((optional C D).map (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
      ys.countP (fun y => decide (C ≤ y && y < D)) := by
    rw [optional_sum]
    by_cases hlt : C < D
    · rw [ite_eq_left hlt]
      simpa using (lower_interval_count (a := C) (b := D) hs (Nat.le_of_lt hlt))
    · rw [ite_eq_right hlt]
      symm
      apply List.countP_eq_zero.mpr
      intro y hy
      simpa using (show ¬ (C ≤ y ∧ y < D) by omega)
  unfold fan
  rw [hspans, List.map_append, List.sum_append, hAB, hCD]
  have hpred : ys.countP (search.test t x) =
      ys.countP (fun y => member (search.spans u t x) y) := by
    apply List.countP_congr
    intro y hy
    have h := spans_spec u t x y (valid_lt hv hy)
    cases hm : member (search.spans u t x) y <;> cases ht : search.test t x y <;> simp_all
  rw [hpred, hspans]
  have h1 : ys.countP (fun y => member (optional A B) y) =
      ys.countP (fun y => decide (A ≤ y && y < B)) := by
    apply List.countP_congr
    intro y hy
    constructor
    · intro hp
      have hprop : A ≤ y ∧ y < B := member_optional_iff.mp (by simpa using hp)
      simp [hprop]
    · intro hb
      have hp : member (optional A B) y = true := member_optional_iff.mpr (by simpa using hb)
      simp [hp]
  have h2 : ys.countP (fun y => member (optional C D) y) =
      ys.countP (fun y => decide (C ≤ y && y < D)) := by
    apply List.countP_congr
    intro y hy
    constructor
    · intro hp
      have hprop : C ≤ y ∧ y < D := member_optional_iff.mp (by simpa using hp)
      simp [hprop]
    · intro hb
      have hp : member (optional C D) y = true := member_optional_iff.mpr (by simpa using hb)
      simp [hp]
  rw [← h1, ← h2]
  have hdisj : ∀ y ∈ ys, member (optional A B) y = true →
      member (optional C D) y = false := by
    intro y hy hp
    have hABmem : A ≤ y ∧ y < B := by
      have h := member_optional_iff (a := A) (b := B) (y := y)
      exact h.mp (by simpa using hp)
    have hBC : B ≤ C := by
      dsimp [B, C, a, w]
      omega
    have hnot : ¬ (C ≤ y ∧ y < D) := by omega
    cases hm : member (optional C D) y
    · rfl
    · have hc : C ≤ y ∧ y < D := member_optional_iff.mp (by simpa using hm)
      omega
  have hsplit := countP_or_of_disjoint (fun y => member (optional A B) y)
    (fun y => member (optional C D) y) ys hdisj
  rw [hsplit]
  apply List.countP_congr
  intro y hy
  rw [member_append]

theorem sound_SymmetricJoin : SymmetricJoin.Goal := by
  intro u t a b ha hb
  have hfa : ∀ x, fan search u t x b = b.countP (search.test t x) := by
    intro x
    exact fan_eq_count u t x b hb
  have hfb : ∀ x, fan search u t x a = a.countP (search.test t x) := by
    intro x
    exact fan_eq_count u t x a ha
  simp only [hfa, hfb, List.countP_eq_length_filter]
  rw [swap_count a b (search.test t)]
  have hmap :
      (b.map (fun y => (a.filter (fun x => search.test t x y)).length)) =
        (b.map (fun y => (a.filter (search.test t y)).length)) := by
    apply List.map_congr_left
    intro y hy
    congr 1
    apply List.filter_congr
    intro x hx
    exact symm_test t x y
  rw [hmap]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_SymmetricJoin
