import TinylambOpt.ResearchProofs.SharedPairs.Pair_d04cb23f09
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SameBucket.IntegralSum` — Subtraction on a stored prefix-sum column yields the right
  payload sum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_IntegralSum
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d04cb23f09.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut slice_sum width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633.V2 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray member_optional_iff opt opt_eq sum_flatMap_nat take_filter_prefix take_sum_split valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket
open TinylambOpt.ResearchGoals.Compression.Wire

/-! A self-contained certificate for `SameBucket.IntegralSum`.
The binary lower bound cuts the sorted key column exactly at the bucket
boundary, so the stored prefix-sum difference recovers the payload sum of
all postings in that bucket (clipped to the finite domain `[0,u)`). -/
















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




private theorem spans_spec : ∀ u t x y, y < u →
    (member (search.spans u t x) y = true ↔ search.test t x y = true) := by
  intro u t x y hyu
  simp only [search, member_optional_iff]
  let w := t + 1
  have hw : 0 < w := by omega
  constructor
  · rintro ⟨h1, h2⟩
    have h1' : x / w * w ≤ y := by simpa [w] using h1
    have h2' : y < min u (x / w * w + w) := by simpa [w, Nat.add_assoc] using h2
    have h2w : y < x / w * w + w := by
      have hm : min u (x / w * w + w) ≤ x / w * w + w := Nat.min_le_right _ _
      omega
    have hdiv : y / w = x / w := by
      apply Nat.div_eq_of_lt_le h1'
      simpa [Nat.add_mul] using h2w
    simp [w, hdiv]
  · intro ht
    have ht' : x / w = y / w := by
      apply beq_iff_eq.mp
      simpa [w] using ht
    have hya : x / w * w ≤ y := by rw [ht']; exact Nat.div_mul_le_self y w
    have hyb : y < x / w * w + w := by
      have htmp : y < y / w * w + w := Nat.lt_div_mul_add hw
      simpa [ht'] using htmp
    refine ⟨?_, ?_⟩
    · simpa [w] using hya
    · by_cases hmin : u ≤ x / (t + 1) * (t + 1) + (t + 1)
      · have hres : y < min u (x / (t + 1) * (t + 1) + (t + 1)) := by
          rw [Nat.min_eq_left hmin]
          exact hyu
        simpa [Nat.add_assoc] using hres
      · have hle : x / (t + 1) * (t + 1) + (t + 1) ≤ u := by omega
        have hres : y < min u (x / (t + 1) * (t + 1) + (t + 1)) := by
          rw [Nat.min_eq_right hle]
          simpa [w] using hyb
        simpa [Nat.add_assoc] using hres

theorem sound_IntegralSum :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket.IntegralSum.Goal := by
  intro u t x ys hv
  have hs := valid_pairwise hv
  let w := t + 1
  let a := x / w * w
  let b := min u (a + w)
  by_cases hab : a < b
  · have hspans : search.spans u t x = [(a, b)] := by
      have hab' : x / (t + 1) * (t + 1) < min u (x / (t + 1) * (t + 1) + t + 1) := by
        simpa [a, b, w, Nat.add_assoc] using hab
      change opt (x / (t + 1) * (t + 1)) (min u (x / (t + 1) * (t + 1) + t + 1)) = [(a, b)]
      rw [opt_eq, ite_eq_left hab']
      have hfirst : x / (t + 1) * (t + 1) = a := by simp [a, w]
      have hsecond : min u (x / (t + 1) * (t + 1) + t + 1) = b := by
        simp [b, a, w, Nat.add_assoc]
      rw [hfirst, hsecond]
    rw [total_eq_seek_sum hs]
    unfold seek
    rw [hspans]
    simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil]
    rw [slice_eq_filter hs a b]
    apply congrArg List.sum
    apply List.filter_congr
    intro y hy
    have hyu : y < u := valid_lt hv hy
    have hmem : (a ≤ y ∧ y < b) ↔ search.test t x y = true := by
      have h := spans_spec u t x y hyu
      rw [hspans] at h
      simpa only [member, List.any_cons, List.any_nil, Bool.or_false,
        decide_eq_true_eq, Bool.and_eq_true] using h
    cases ht : search.test t x y
    · have hp : ¬ (a ≤ y ∧ y < b) := by
        intro hp
        have : search.test t x y = true := hmem.mp hp
        simp [ht] at this
      simp [hp]
    · have hp : a ≤ y ∧ y < b := hmem.mpr (by simp [ht])
      simp [hp]
  · have hspans : search.spans u t x = [] := by
      have hab' : ¬ x / (t + 1) * (t + 1) < min u (x / (t + 1) * (t + 1) + t + 1) := by
        simpa [a, b, w, Nat.add_assoc] using hab
      change opt (x / (t + 1) * (t + 1)) (min u (x / (t + 1) * (t + 1) + t + 1)) = []
      rw [opt_eq, ite_eq_right hab']
    have hfilter : ys.filter (search.test t x) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro y hy
      have hyu : y < u := valid_lt hv hy
      have hmem := spans_spec u t x y hyu
      rw [hspans] at hmem
      simp only [member, List.any_nil, Bool.false_eq_true] at hmem
      cases ht : search.test t x y <;> simp_all
    rw [total_eq_seek_sum hs]
    unfold seek
    rw [hspans]
    simp [hfilter]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_IntegralSum
