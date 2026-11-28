import TinylambOpt.ResearchProofs.SharedPairs.Pair_6a968a394b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `AdjacentBucket.OffsetCount` — Two lower-bound offsets per interval compute the exact
  join multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_OffsetCount
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6a968a394b.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono lower_sub_eq_filter lower_sub_eq_zero_of_ge lower_sub_filter_all opt_eq opt_none opt_some searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633.V2 (opt valid_lt valid_pairwise)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633.V1 (Cut countP_or_disjoint filter_interval_nil_of_ge filter_lt_split getD_eq_getElem getD_toArray)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket







/-! ## The binary lower bound on a sorted column -/











/-! ## Equality between binary lower bounds and filtered lengths -/







/-! ## Counting a disjoint union of predicates -/


/-! ## Elementary bucket arithmetic -/

private theorem mul_eq_prev_add {k w : Nat} (hk : 1 ≤ k) : k * w = (k - 1) * w + w := by
  have hk' : k = (k - 1) + 1 := by omega
  calc
    k * w = ((k - 1) + 1) * w := congrArg (fun t : Nat => t * w) hk'
    _ = (k - 1) * w + 1 * w := by rw [Nat.add_mul]
    _ = (k - 1) * w + w := by rw [Nat.one_mul]

private theorem mul_sub_w {k w : Nat} (hk : 1 ≤ k) : k * w - w = (k - 1) * w := by
  rw [mul_eq_prev_add hk]
  omega

private theorem mul_add_one {k w : Nat} : k * w + w = (k + 1) * w := by
  rw [Nat.add_mul, Nat.one_mul]

private theorem mul_add_two {k w : Nat} : k * w + 2 * w = ((k + 1) + 1) * w := by
  rw [Nat.add_mul, Nat.one_mul, Nat.add_mul, Nat.one_mul]
  omega

/-! ## The fan-out of `AdjacentBucket.search` as two sorted slices -/

private theorem fan_adjacent_eq_filters (u t x : Nat) {ys : List Nat}
    (hs : ys.Pairwise (· ≤ ·)) :
    fan search u t x ys =
      (ys.filter (fun y => decide (x / (t + 1) * (t + 1) - (t + 1) ≤ y &&
                                  y < min u (x / (t + 1) * (t + 1))))).length +
      (ys.filter (fun y => decide (x / (t + 1) * (t + 1) + (t + 1) ≤ y &&
                                  y < min u (x / (t + 1) * (t + 1) + 2 * (t + 1))))).length := by
  unfold fan search
  dsimp only
  let w := t + 1
  let a := x / w * w
  change ((opt (a - w) (min u a) ++ opt (a + w) (min u (a + 2 * w))).map
      (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
    (ys.filter (fun y => decide (a - w ≤ y && y < min u a))).length +
    (ys.filter (fun y => decide (a + w ≤ y && y < min u (a + 2 * w)))).length
  have hz1 : lower ys (min u a) - lower ys (a - w) =
      (ys.filter (fun y => decide (a - w ≤ y && y < min u a))).length :=
    lower_sub_filter_all hs (a - w) (min u a)
  have hz2 : lower ys (min u (a + 2 * w)) - lower ys (a + w) =
      (ys.filter (fun y => decide (a + w ≤ y && y < min u (a + 2 * w)))).length :=
    lower_sub_filter_all hs (a + w) (min u (a + 2 * w))
  by_cases h1 : a - w < min u a
  · by_cases h2 : a + w < min u (a + 2 * w)
    · rw [opt_some h1, opt_some h2]
      simp only [List.map_append, List.sum_append, List.map_cons, List.map_nil,
        List.sum_cons, List.sum_nil, Nat.add_zero, Nat.zero_add]
      rw [hz1, hz2]
    · rw [opt_some h1, opt_none h2]
      simp only [List.map_append, List.sum_append, List.map_cons, List.map_nil,
        List.sum_cons, List.sum_nil, Nat.add_zero, Nat.zero_add, List.append_nil]
      rw [hz1]
      have hz2zero : lower ys (min u (a + 2 * w)) - lower ys (a + w) = 0 :=
        Nat.sub_eq_zero_of_le (lower_mono hs (by omega))
      have hf2zero : (ys.filter (fun y => decide (a + w ≤ y && y < min u (a + 2 * w)))).length = 0 := by
        rw [← hz2]
        exact hz2zero
      rw [hf2zero]
      omega
  · by_cases h2 : a + w < min u (a + 2 * w)
    · rw [opt_none h1, opt_some h2]
      simp only [List.map_append, List.sum_append, List.map_cons, List.map_nil,
        List.sum_cons, List.sum_nil, Nat.add_zero, Nat.zero_add]
      rw [hz2]
      have hz1zero : lower ys (min u a) - lower ys (a - w) = 0 :=
        Nat.sub_eq_zero_of_le (lower_mono hs (by omega))
      have hf1zero : (ys.filter (fun y => decide (a - w ≤ y && y < min u a))).length = 0 := by
        rw [← hz1]
        exact hz1zero
      rw [hf1zero]
      omega
    · rw [opt_none h1, opt_none h2]
      simp only [List.map_append, List.sum_append, List.map_cons, List.map_nil,
        List.sum_cons, List.sum_nil, Nat.add_zero, Nat.zero_add, List.append_nil]
      have hz1zero : lower ys (min u a) - lower ys (a - w) = 0 :=
        Nat.sub_eq_zero_of_le (lower_mono hs (by omega))
      have hz2zero : lower ys (min u (a + 2 * w)) - lower ys (a + w) = 0 :=
        Nat.sub_eq_zero_of_le (lower_mono hs (by omega))
      have hf1zero : (ys.filter (fun y => decide (a - w ≤ y && y < min u a))).length = 0 := by
        rw [← hz1]
        exact hz1zero
      have hf2zero : (ys.filter (fun y => decide (a + w ≤ y && y < min u (a + 2 * w)))).length = 0 := by
        rw [← hz2]
        exact hz2zero
      rw [hf1zero, hf2zero]
      simp

/-! ## The two slices are exactly the neighboring buckets -/

theorem sound_OffsetCount : AdjacentBucket.OffsetCount.Goal := by
  intro u t x ys hv
  have hs := valid_pairwise hv
  rw [fan_adjacent_eq_filters u t x hs]
  let w := t + 1
  let a := x / w * w
  change (ys.filter (fun y => decide (a - w ≤ y && y < min u a))).length +
      (ys.filter (fun y => decide (a + w ≤ y && y < min u (a + 2 * w)))).length =
    ys.countP (search.test t x)
  let p1 : Nat → Bool := fun y => decide (a - w ≤ y && y < min u a)
  let p2 : Nat → Bool := fun y => decide (a + w ≤ y && y < min u (a + 2 * w))
  change (ys.filter p1).length + (ys.filter p2).length =
    ys.countP (search.test t x)
  rw [← List.countP_eq_length_filter (l := ys) (p := p1),
      ← List.countP_eq_length_filter (l := ys) (p := p2)]
  have hdisj : ∀ y ∈ ys, p1 y = true → p2 y = false := by
    intro y _ hp
    have hp' : a - w ≤ y ∧ y < min u a := by simpa [p1] using hp
    cases hp2v : p2 y
    · rfl
    · have hp2' : a + w ≤ y ∧ y < min u (a + 2 * w) := by simpa [p2] using hp2v
      omega
  have hcount := countP_or_disjoint ys p1 p2 hdisj
  have hcoal : ∀ y ∈ ys, (p1 y || p2 y) = search.test t x y := by
    intro y hy
    have hyu : y < u := valid_lt hv hy
    have hw : 0 < w := by omega
    have hp1_iff : p1 y = true ↔ y / w + 1 = x / w := by
      constructor
      · intro hp1
        have hp : a - w ≤ y ∧ y < min u a := by simpa [p1] using hp1
        have hkpos : 1 ≤ x / w := by
          by_cases hk0 : x / w = 0
          · have ha0 : a = 0 := by simp [a, hk0]
            have hy0 : y < 0 := by simpa [ha0] using hp.2
            omega
          · rcases Nat.eq_zero_or_pos (x / w) with hz | hpos
            · exact False.elim (hk0 hz)
            · exact hpos
        have hmul : a = (x / w - 1) * w + w := by
          dsimp [a]
          exact mul_eq_prev_add hkpos
        have hamw : a - w = (x / w - 1) * w := by
          rw [hmul]
          omega
        have hlo : (x / w - 1) * w ≤ y := by simpa [hamw] using hp.1
        have hhi : y < ((x / w - 1) + 1) * w := by
          have hya : y < a := by
            have hmin := Nat.min_le_right u a
            omega
          rw [hmul] at hya
          simpa [Nat.add_mul, Nat.one_mul] using hya
        have hdiv : y / w = x / w - 1 := Nat.div_eq_of_lt_le hlo hhi
        rw [hdiv]
        exact Nat.sub_add_cancel hkpos
      · intro hdiv_eq
        have hkpos : 1 ≤ x / w := by
          calc
            1 ≤ y / w + 1 := Nat.succ_le_succ (Nat.zero_le _)
            _ = x / w := hdiv_eq
        have hdiv : y / w = x / w - 1 := by
          rw [← hdiv_eq]
          simp
        have hlo : (x / w - 1) * w ≤ y := by
          have h := Nat.div_mul_le_self y w
          rw [hdiv] at h
          exact h
        have hhi : y < (x / w - 1) * w + w := by
          have h := Nat.lt_div_mul_add (a := y) hw
          rw [hdiv] at h
          exact h
        have hmul : a = (x / w - 1) * w + w := by
          dsimp [a]
          exact mul_eq_prev_add hkpos
        have hamw : a - w = (x / w - 1) * w := by
          rw [hmul]
          omega
        simp only [p1, decide_eq_true_eq, Bool.and_eq_true]
        constructor
        · simpa [hamw] using hlo
        · exact Nat.lt_min.mpr ⟨hyu, by simpa [hmul] using hhi⟩
    have hp2_iff : p2 y = true ↔ x / w + 1 = y / w := by
      constructor
      · intro hp2
        have hp : a + w ≤ y ∧ y < min u (a + 2 * w) := by simpa [p2] using hp2
        have hlow : (x / w + 1) * w ≤ y := by
          have heq : a + w = (x / w + 1) * w := by
            dsimp [a]
            exact mul_add_one
          simpa [heq] using hp.1
        have hhi : y < ((x / w + 1) + 1) * w := by
          have hya : y < a + 2 * w := by
            have hmin := Nat.min_le_right u (a + 2 * w)
            omega
          have heq : a + 2 * w = ((x / w + 1) + 1) * w := by
            dsimp [a]
            exact mul_add_two
          simpa [heq] using hya
        have hdiv : y / w = x / w + 1 := Nat.div_eq_of_lt_le hlow hhi
        rw [hdiv]
      · intro hdiv_eq
        have hdiv : y / w = x / w + 1 := hdiv_eq.symm
        have hlow : (x / w + 1) * w ≤ y := by
          have h := Nat.div_mul_le_self y w
          rw [hdiv] at h
          exact h
        have hhi : y < ((x / w + 1) + 1) * w := by
          change y < Nat.succ (x / w + 1) * w
          rw [Nat.succ_mul]
          have h := Nat.lt_div_mul_add (a := y) hw
          rw [hdiv] at h
          exact h
        have heq1 : a + w = (x / w + 1) * w := by
          dsimp [a]
          exact mul_add_one
        have heq2 : a + 2 * w = ((x / w + 1) + 1) * w := by
          dsimp [a]
          exact mul_add_two
        simp only [p2, decide_eq_true_eq, Bool.and_eq_true]
        constructor
        · simpa [heq1] using hlow
        · exact Nat.lt_min.mpr ⟨hyu, by simpa [heq2] using hhi⟩
    have hor : (p1 y || p2 y) = true ↔ search.test t x y = true := by
      rw [Bool.or_eq_true, hp1_iff, hp2_iff]
      simp only [search, beq_iff_eq, Bool.or_eq_true, w]
      constructor
      · intro h
        rcases h with h | h
        · exact Or.inr h
        · exact Or.inl h
      · intro h
        rcases h with h | h
        · exact Or.inr h
        · exact Or.inl h
    cases h1 : p1 y || p2 y <;> cases h2 : search.test t x y <;> simp_all
  have hmain : ys.countP (search.test t x) = ys.countP (fun y => p1 y || p2 y) := by
    apply List.countP_congr
    intro y hy
    rw [hcoal y hy]
  have hmain2 : ys.countP (search.test t x) = ys.countP p1 + ys.countP p2 := by
    rw [hmain, hcount]
  exact hmain2.symm

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_OffsetCount
