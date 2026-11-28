import TinylambOpt.ResearchProofs.SharedPairs.Pair_d04cb23f09
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ReciprocalPrice.IntegralSum` — Subtraction on a stored prefix-sum column yields the
  right payload sum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_IntegralSum
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d04cb23f09.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut slice_sum width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633.V2 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray opt opt_eq sum_flatMap_nat take_filter_prefix take_sum_split valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice
open TinylambOpt.ResearchGoals.Compression.Wire

/-! A self-contained certificate for `ReciprocalPrice.IntegralSum`.
The quotient bound `t / x + 1` (clipped to `[0,u)`, plus the whole domain when
`x = 0`) cuts the sorted key column exactly at the last posting whose product
with the left price fits the budget, so the stored prefix-sum difference
recovers the payload sum of all matching postings. -/
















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
    intro hay
    omega




private theorem total_eq_seek_sum {s : Search} {u t x : Nat} {ys : List Nat}
    (hs : ys.Pairwise (· ≤ ·)) :
    total s u t x ys = (seek s u t x ys).sum := by
  unfold total seek
  rw [sum_flatMap_nat]
  congr 1
  apply List.map_congr_left
  intro p hp
  obtain ⟨a, b⟩ := p
  simp [slice_sum hs]



private theorem member_optional_iff {a b y : Nat} :
    (member (opt a b) y = true) ↔ a ≤ y ∧ y < b := by
  by_cases h : a < b
  · have hopt : opt a b = [(a, b)] := by rw [opt_eq, ite_eq_left h]
    rw [hopt]
    simp [member]
  · have hopt : opt a b = [] := by rw [opt_eq, ite_eq_right h]
    rw [hopt]
    simp [member]
    intro hy
    omega

/-- For keys inside the domain, interval membership matches the product test. -/
private theorem spans_spec : ∀ u t x y, y < u →
    (member (search.spans u t x) y = true ↔ search.test t x y = true) := by
  intro u t x y hyu
  by_cases hx0 : x = 0
  · subst x
    have hsp : search.spans u t 0 = opt 0 u := by simp [search]
    rw [hsp, member_optional_iff]
    simp [search, hyu]
  · have hxpos : 0 < x := Nat.pos_of_ne_zero hx0
    have hspans : search.spans u t x = opt 0 (min u (t / x + 1)) := by
      simp [search, hx0]
    rw [hspans, member_optional_iff]
    simp only [Nat.zero_le, true_and]
    have htest : (search.test t x y = true) ↔ y ≤ t / x := by
      simp [search, Nat.le_div_iff_mul_le hxpos, Nat.mul_comm]
    rw [htest]
    constructor
    · intro hyb
      have hylt : y < t / x + 1 := by
        have hmin : min u (t / x + 1) ≤ t / x + 1 := Nat.min_le_right _ _
        omega
      omega
    · intro hyle
      have hylt : y < t / x + 1 := by omega
      by_cases hmin : u ≤ t / x + 1
      · rw [Nat.min_eq_left hmin]
        exact hyu
      · rw [Nat.min_eq_right (by omega)]
        exact hylt

theorem sound_IntegralSum :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.IntegralSum.Goal := by
  intro u t x ys hv
  have hs := valid_pairwise hv
  let b := if x == 0 then u else min u (t / x + 1)
  have hspans : search.spans u t x = opt 0 b := by
    simp [search, b]
  by_cases hb : 0 < b
  · have hinterval : opt 0 b = [(0, b)] := by
      rw [opt_eq, ite_eq_left hb]
    rw [total_eq_seek_sum hs]
    unfold seek
    rw [hspans, hinterval]
    simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil]
    rw [slice_eq_filter hs 0 b]
    simp [Nat.zero_le]
    apply congrArg List.sum
    apply List.filter_congr
    intro y hy
    have hyu : y < u := valid_lt hv hy
    have hmem : (member (opt 0 b) y = true ↔ search.test t x y = true) := by
      simpa [hspans] using spans_spec u t x y hyu
    have hintervalmem : (member (opt 0 b) y = true ↔ y < b) := by
      rw [member_optional_iff]
      simp
    have hiff : (y < b ↔ search.test t x y = true) := hintervalmem.symm.trans hmem
    cases ht : search.test t x y
    · have hnot : ¬ y < b := by
        intro hylt
        have : search.test t x y = true := hiff.mp hylt
        simp [ht] at this
      simp [hnot]
    · have hylt : y < b := hiff.mpr (by simp [ht])
      simp [hylt]
  · have hinterval : opt 0 b = [] := by
      rw [opt_eq, ite_eq_right hb]
    have hfilter : ys.filter (search.test t x) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro y hy
      have hyu : y < u := valid_lt hv hy
      have hmem := spans_spec u t x y hyu
      rw [hspans, hinterval] at hmem
      simp only [member, List.any_nil, Bool.false_eq_true] at hmem
      cases ht : search.test t x y <;> simp_all
    rw [total_eq_seek_sum hs]
    unfold seek
    rw [hspans, hinterval]
    simp [hfilter]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_IntegralSum
