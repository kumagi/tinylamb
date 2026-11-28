import TinylambOpt.ResearchProofs.SharedPairs.Pair_55ccbdcb91
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `AdjacentBucket.OrderedProbe` — Concatenate right slices without a duplicate-removal
  or sorting pass.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_OrderedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_55ccbdcb91.V1 (fuel_bound lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut getD_eq_getElem length_filter_lt_ge length_filter_lt_le opt)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket
open TinylambOpt.ResearchGoals.Compression.Wire

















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
    omega


private theorem lt_min_of_lt {a b c : Nat} (hca : c < a) (hcb : c < b) : c < min a b := by
  by_cases hab : a ≤ b
  · rw [Nat.min_eq_left hab]
    exact hca
  · rw [Nat.min_eq_right (by omega : b ≤ a)]
    exact hcb

-- Adjacent buckets: test t x y holds iff bucket(y) = bucket(x) ± 1.
-- The two half-open spans are exactly those two buckets, clipped to [0,u).

private theorem test_iff_intervals {u t x y : Nat} (hyu : y < u) :
    search.test t x y = true ↔
      (x / (t + 1) * (t + 1) - (t + 1) ≤ y ∧
          y < min u (x / (t + 1) * (t + 1))) ∨
      (x / (t + 1) * (t + 1) + (t + 1) ≤ y ∧
          y < min u (x / (t + 1) * (t + 1) + 2 * (t + 1))) := by
  let w := t + 1
  let q := x / w
  let a := q * w
  have hw : 0 < w := by dsimp [w]; omega
  change (q + 1 == y / w || y / w + 1 == q) = true ↔
    (a - w ≤ y ∧ y < min u a) ∨ (a + w ≤ y ∧ y < min u (a + 2 * w))
  simp only [Bool.or_eq_true, beq_iff_eq]
  constructor
  · rintro (hnext | hprev)
    · have hlo : (q + 1) * w ≤ y := by
        have h0 := Nat.div_mul_le_self y w
        rw [← hnext] at h0
        exact h0
      have hlt : y < (q + 2) * w := by
        apply (Nat.div_lt_iff_lt_mul hw).mp
        rw [← hnext]
        omega
      right
      constructor
      · simpa [Nat.succ_mul, a] using hlo
      · have hyup : y < a + 2 * w := by
          have heq : (q + 2) * w = a + 2 * w := by
            dsimp [a]
            simp [Nat.succ_mul, Nat.add_assoc]
          rwa [heq] at hlt
        exact lt_min_of_lt hyu hyup
    · have hqpos : 0 < q := by
        have hqeq : q = y / w + 1 := hprev.symm
        rw [hqeq]
        exact Nat.succ_pos _
      have hydiv : y / w = q - 1 := by
        rw [← hprev]
        omega
      have hsub : a - w = (q - 1) * w := by
        dsimp [a]
        rw [Nat.sub_mul]
        simp
      have hlo : (q - 1) * w ≤ y := by
        rw [← hydiv]
        exact Nat.div_mul_le_self y w
      have hlt : y < q * w := by
        apply (Nat.div_lt_iff_lt_mul hw).mp
        omega
      left
      constructor
      · simpa [hsub] using hlo
      · have hya : y < a := by simpa [a] using hlt
        exact lt_min_of_lt hyu hya
  · intro h
    rcases h with hprev | hnext
    · right
      have hqpos : 0 < q := by
        by_cases hq0 : q = 0
        · have ha0 : a = 0 := by dsimp [a]; simp [hq0]
          have hya : y < a := by
            have hmin := Nat.min_le_right u a
            exact Nat.lt_of_lt_of_le hprev.2 hmin
          omega
        · exact Nat.pos_of_ne_zero hq0
      have hsub : a - w = (q - 1) * w := by
        dsimp [a]
        rw [Nat.sub_mul]
        simp
      have hsucc : (q - 1) + 1 = q := Nat.sub_add_cancel hqpos
      have hya : y < a := by
        have hmin := Nat.min_le_right u a
        exact Nat.lt_of_lt_of_le hprev.2 hmin
      have hdiv : y / w = q - 1 := by
        apply Nat.div_eq_of_lt_le
        · simpa [hsub] using hprev.1
        · simpa [hsucc, a] using hya
      rw [hdiv]
      exact hsucc
    · left
      have hlo : (q + 1) * w ≤ y := by
        simpa [Nat.succ_mul, a] using hnext.1
      have hyup : y < a + 2 * w := by
        have hmin := Nat.min_le_right u (a + 2 * w)
        exact Nat.lt_of_lt_of_le hnext.2 hmin
      have heq : (q + 2) * w = a + 2 * w := by
        dsimp [a]
        simp [Nat.succ_mul, Nat.add_assoc]
      have hhi : y < (q + 2) * w := by
        rwa [← heq] at hyup
      have hdiv : y / w = q + 1 := Nat.div_eq_of_lt_le hlo hhi
      exact hdiv.symm

-- For a sorted list, two disjoint ordered intervals can be filtered in one pass.
private theorem filter_two_ordered {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b c d : Nat} (hbc : b ≤ c) :
    ys.filter (fun y => decide (a ≤ y && y < b)) ++
        ys.filter (fun y => decide (c ≤ y && y < d)) =
      ys.filter (fun y => decide ((a ≤ y && y < b) || (c ≤ y && y < d))) := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      have hs' := hs.tail
      have hy_le : ∀ z ∈ ys, y ≤ z := fun z hz => List.rel_of_pairwise_cons hs hz
      by_cases hp : (a ≤ y && y < b) = true
      · have hp0 : a ≤ y ∧ y < b := by simpa only [Bool.and_eq_true, decide_eq_true_eq] using hp
        have hq0 : ¬ (c ≤ y ∧ y < d) := by intro h; omega
        have hq : (c ≤ y && y < d) = false := by
          apply eq_false_of_ne_true
          intro hcd
          have hcd0 : c ≤ y ∧ y < d := by
            simpa only [Bool.and_eq_true, decide_eq_true_eq] using hcd
          exact hq0 hcd0
        have hpq : ((a ≤ y && y < b) || (c ≤ y && y < d)) = true := by simp [hp]
        simp [hp, hq, hpq]
        exact ih hs'
      · by_cases hq : (c ≤ y && y < d) = true
        · have hq0 : c ≤ y ∧ y < d := by simpa only [Bool.and_eq_true, decide_eq_true_eq] using hq
          have hnil : ys.filter (fun z => decide (a ≤ z) && decide (z < b)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro z hz hzp
            have hzp0 : a ≤ z ∧ z < b := by simpa only [Bool.and_eq_true, decide_eq_true_eq] using hzp
            have hyz := hy_le z hz
            omega
          have hpq : ((a ≤ y && y < b) || (c ≤ y && y < d)) = true := by simp [hq]
          simp [hp, hq, hpq]
          have hi : ys.filter (fun y => decide (a ≤ y) && decide (y < b)) ++
                ys.filter (fun y => decide (c ≤ y) && decide (y < d)) =
              ys.filter (fun y => decide (a ≤ y) && decide (y < b) ||
                decide (c ≤ y) && decide (y < d)) := by
            simpa [decide_eq_true_eq, Bool.and_eq_true] using ih hs'
          rw [hnil] at hi ⊢
          exact congrArg (fun l : List Nat => y :: l) hi
        · have hpq : ((a ≤ y && y < b) || (c ≤ y && y < d)) = false := by simp [hp, hq]
          simp [hp, hq, hpq]
          exact ih hs'

private theorem flatMap_optional (a b : Nat) (f : Nat × Nat → List Nat) :
    (opt a b).flatMap f = if a < b then f (a, b) else [] := by
  by_cases h : a < b
  · simp [opt, TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]
  · simp [opt, TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem sound_OrderedProbe : AdjacentBucket.OrderedProbe.Goal := by
  intro u t x ys hv
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  have hyslt : ∀ y ∈ ys, y < u := hv.2
  unfold seek
  dsimp [search]
  let w := t + 1
  let q := x / w
  let a := q * w
  have hw : 0 < w := by dsimp [w]; omega
  change (opt (a - w) (min u a) ++ opt (a + w) (min u (a + 2 * w))).flatMap
      (fun (lo, hi) => slice ys lo hi) = ys.filter (search.test t x)
  have hiff_of_mem : ∀ y ∈ ys,
      search.test t x y = true ↔
        (a - w ≤ y ∧ y < min u a) ∨ (a + w ≤ y ∧ y < min u (a + 2 * w)) := by
    intro y hy
    simpa [w, q, a] using
      (test_iff_intervals (u := u) (t := t) (x := x) (y := y) (hyslt y hy))
  rw [List.flatMap_append, flatMap_optional, flatMap_optional]
  by_cases h1 : a - w < min u a
  · by_cases h2 : a + w < min u (a + 2 * w)
    · rw [if_pos h1, if_pos h2]
      simp only
      rw [slice_eq_filter hs, slice_eq_filter hs]
      have hfilter :
          ys.filter (search.test t x) =
            ys.filter (fun y => decide (a - w ≤ y && y < min u a)) ++
              ys.filter (fun y => decide (a + w ≤ y && y < min u (a + 2 * w))) := by
        calc
          ys.filter (search.test t x) =
              ys.filter (fun y => decide ((a - w ≤ y && y < min u a) ||
                (a + w ≤ y && y < min u (a + 2 * w)))) := by
                  apply List.filter_congr
                  intro y hy
                  have hi := hiff_of_mem y hy
                  apply Bool.eq_iff_iff.mpr
                  rw [decide_eq_true_eq]
                  simpa only [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] using hi
          _ = ys.filter (fun y => decide (a - w ≤ y && y < min u a)) ++
                ys.filter (fun y => decide (a + w ≤ y && y < min u (a + 2 * w))) := by
                  symm
                  apply filter_two_ordered hs
                  omega
      exact hfilter.symm
    · rw [if_pos h1, if_neg h2]
      simp only [List.append_nil]
      rw [slice_eq_filter hs]
      apply List.filter_congr
      intro y hy
      have hi := hiff_of_mem y hy
      have hp2 : ¬ (a + w ≤ y ∧ y < min u (a + 2 * w)) := by
        intro h
        have hle : min u (a + 2 * w) ≤ a + w := Nat.le_of_not_lt h2
        omega
      have hi1 : search.test t x y = true ↔ (a - w ≤ y ∧ y < min u a) := by
        constructor
        · intro ht
          exact (hi.mp ht).resolve_right hp2
        · intro hp
          exact hi.mpr (Or.inl hp)
      apply Bool.eq_iff_iff.mpr
      rw [decide_eq_true_eq]
      simpa only [Bool.and_eq_true, decide_eq_true_eq] using hi1.symm
  · by_cases h2 : a + w < min u (a + 2 * w)
    · rw [if_neg h1, if_pos h2]
      simp only [List.nil_append]
      rw [slice_eq_filter hs]
      apply List.filter_congr
      intro y hy
      have hi := hiff_of_mem y hy
      have hp1 : ¬ (a - w ≤ y ∧ y < min u a) := by
        intro h
        have hle : min u a ≤ a - w := Nat.le_of_not_lt h1
        omega
      have hi2 : search.test t x y = true ↔ (a + w ≤ y ∧ y < min u (a + 2 * w)) := by
        constructor
        · intro ht
          exact (hi.mp ht).resolve_left hp1
        · intro hp
          exact hi.mpr (Or.inr hp)
      apply Bool.eq_iff_iff.mpr
      rw [decide_eq_true_eq]
      simpa only [Bool.and_eq_true, decide_eq_true_eq] using hi2.symm
    · rw [if_neg h1, if_neg h2]
      simp only [List.nil_append, List.append_nil]
      symm
      apply List.filter_eq_nil_iff.mpr
      intro y hy
      have hi := hiff_of_mem y hy
      have hp1 : ¬ (a - w ≤ y ∧ y < min u a) := by
        intro h
        have hle : min u a ≤ a - w := Nat.le_of_not_lt h1
        omega
      have hp2 : ¬ (a + w ≤ y ∧ y < min u (a + 2 * w)) := by
        intro h
        have hle : min u (a + 2 * w) ≤ a + w := Nat.le_of_not_lt h2
        omega
      intro ht
      rcases hi.mp ht with hp | hp
      · exact hp1 hp
      · exact hp2 hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_OrderedProbe
