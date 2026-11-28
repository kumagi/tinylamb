import TinylambOpt.ResearchProofs.SharedPairs.Pair_af02804a4a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SameBucket.LeftMultiplicity` — Charge one left placeholder when zero right keys
  match, including a NULL left key.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_LeftMultiplicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_af02804a4a.V1 (lower_cut lower_eq_filter_lt_length lower_interval lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut filter_interval_length getD_eq_getElem getD_toArray opt)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket















private theorem fan_sameBucket {u t x : Nat} {ys : List Nat} (hv : valid u ys) :
    fan search u t x ys = ys.countP (search.test t x) := by
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  let A := x / (t + 1) * (t + 1)
  let B := min u (A + (t + 1))
  have hmem : ∀ y ∈ ys, (decide (A ≤ y && y < B)) = true ↔ search.test t x y = true := by
    intro y hy
    have hyu : y < u := hv.2 y hy
    constructor
    · intro h
      have hab_y : A ≤ y ∧ y < B := by
        simpa only [decide_eq_true_eq, Bool.and_eq_true] using h
      have hyB' : y < min u (x / (t + 1) * (t + 1) + (t + 1)) := by
        simpa [A, B, Nat.add_assoc] using hab_y.2
      have hlo : x / (t + 1) * (t + 1) ≤ y := by simpa [A] using hab_y.1
      have hhi : y < (x / (t + 1) + 1) * (t + 1) := by
        have hmin : min u (x / (t + 1) * (t + 1) + (t + 1)) ≤
            x / (t + 1) * (t + 1) + (t + 1) := Nat.min_le_right _ _
        have hyA : y < x / (t + 1) * (t + 1) + (t + 1) := by omega
        have hmul : (x / (t + 1) + 1) * (t + 1) =
            x / (t + 1) * (t + 1) + (t + 1) := by
          rw [Nat.add_mul, Nat.one_mul]
        rwa [hmul]
      have hdiv : y / (t + 1) = x / (t + 1) := Nat.div_eq_of_lt_le hlo hhi
      simp [search, hdiv]
    · intro h
      simp only [search, beq_iff_eq] at h
      have hmul : x / (t + 1) * (t + 1) = y / (t + 1) * (t + 1) := by rw [h]
      have hlo : A ≤ y := by
        change x / (t + 1) * (t + 1) ≤ y
        rw [hmul]
        exact Nat.div_mul_le_self y (t + 1)
      have hyA : y < A + (t + 1) := by
        have htmp : y < y / (t + 1) * (t + 1) + (t + 1) :=
          Nat.lt_div_mul_add (by omega : 0 < t + 1)
        rw [← hmul] at htmp
        simpa [A] using htmp
      have hyB : y < B := by
        change y < min u (A + (t + 1))
        rw [Nat.lt_min]
        exact ⟨hyu, hyA⟩
      simp [hlo, hyB]
  have hfan : fan search u t x ys = lower ys B - lower ys A := by
    by_cases hab : A < B
    · have hab' : x / (t + 1) * (t + 1) <
          min u (x / (t + 1) * (t + 1) + (t + 1)) := by
        simpa [A, B, Nat.add_assoc] using hab
      simp [fan, search, TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hab', Nat.add_assoc, A, B]
    · have hab' : ¬ x / (t + 1) * (t + 1) <
          min u (x / (t + 1) * (t + 1) + (t + 1)) := by
        simpa [A, B, Nat.add_assoc] using hab
      have hBA : B ≤ A := by omega
      have hmono := lower_mono hs hBA
      have hzero : lower ys B - lower ys A = 0 := by omega
      simp [fan, search, TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hab', Nat.add_assoc, A, B, hzero]
  rw [hfan]
  by_cases hab : A ≤ B
  · rw [lower_interval hs hab, List.countP_eq_length_filter]
    apply congrArg List.length
    apply List.filter_congr
    intro y hy
    by_cases hdec : (decide (A ≤ y && y < B)) = true
    · exact hdec.trans ((hmem y hy).mp hdec).symm
    · have hdec_false : (decide (A ≤ y && y < B)) = false := by
        cases hb : decide (A ≤ y && y < B) with
        | false => rfl
        | true => exact False.elim (hdec hb)
      have ht : search.test t x y = false := by
        cases hb : search.test t x y with
        | false => rfl
        | true =>
          have htr := (hmem y hy).mpr hb
          have hbad : (false : Bool) = true := by simpa only [hdec_false] using htr
          cases hbad
      exact hdec_false.trans ht.symm
  · have hBA : B ≤ A := by omega
    have hmono := lower_mono hs hBA
    have hzero : lower ys B - lower ys A = 0 := by omega
    rw [hzero, List.countP_eq_length_filter]
    have hnil : ys.filter (search.test t x) = [] := by
      rw [List.filter_eq_nil_iff]
      intro y hy
      have hdec_false : (decide (A ≤ y && y < B)) = false := by
        by_cases hAy : A ≤ y <;> by_cases hyB : y < B <;> simp [hAy, hyB] <;> omega
      cases hb : search.test t x y with
      | false => simp
      | true =>
        have htr := (hmem y hy).mpr hb
        have hbad : (false : Bool) = true := by simpa only [hdec_false] using htr
        cases hbad
    simp [hnil]

theorem sound_LeftMultiplicity : SameBucket.LeftMultiplicity.Goal := by
  intro u t xs ys hv
  unfold zipOuter
  rw [List.length_flatMap]
  congr 1
  apply List.map_congr_left
  intro x hx
  cases x with
  | none =>
    simp [Option.any]
  | some v =>
    simp only [Option.any, Option.map_some, Option.getD_some]
    have hfan : fan search u t v (ys.filterMap id) =
        (ys.filterMap id).countP (search.test t v) :=
      fan_sameBucket (u := u) (t := t) (x := v) (ys := ys.filterMap id) hv
    rw [List.countP_eq_length_filter] at hfan
    by_cases h : ((ys.filterMap id).filter (search.test t v)).isEmpty
    · have hlen : ((ys.filterMap id).filter (search.test t v)).length = 0 := by simpa using h
      simp [h, hfan, hlen]
    · have hne : ((ys.filterMap id).filter (search.test t v)).length ≠ 0 := by
        intro hz
        exact h (by simpa using hz)
      have hlen : 0 < ((ys.filterMap id).filter (search.test t v)).length := by omega
      have hmax : max 1 ((ys.filterMap id).filter (search.test t v)).length =
          ((ys.filterMap id).filter (search.test t v)).length := Nat.max_eq_right (by omega)
      simp [h, hfan, hmax]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_LeftMultiplicity
