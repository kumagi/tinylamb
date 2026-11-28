import TinylambOpt.ResearchProofs.QueryRewrites.DictionaryFiltersAndRanking.TimestampTieBoundaryForSecondarySort
import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_221b3c9bf9
open TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates
open TinylambOpt.ResearchProofs.QueryRewrites.DictionaryFiltersAndRanking.TimestampTieBoundaryForSecondarySort

namespace V1
theorem count_filter_of_pred_true {α : Type} [BEq α] [LawfulBEq α]
    (xs : List α) (p : α → Bool) (x : α) (h : p x = true) :
    (xs.filter p).count x = xs.count x := by
  induction xs with
  | nil => simp
  | cons y ys ih =>
      by_cases hyx : y == x
      · have heq : y = x := beq_iff_eq.mp hyx
        have hpy : p y = true := by simp [heq, h]
        simp [List.count_cons, hpy, hyx, ih]
      · by_cases hpy : p y
        · simp [List.count_cons, hpy, hyx, ih]
        · simp [List.count_cons, hpy, hyx, ih]

theorem count_filter_of_pred_false {α : Type} [BEq α] [LawfulBEq α]
    (xs : List α) (p : α → Bool) (x : α) (h : p x = false) :
    (xs.filter p).count x = 0 := by
  rw [List.count_eq_zero.mpr]
  intro hx
  have hx' := (List.mem_filter.mp hx).2
  simpa [h] using hx'

theorem partition_perm (rs : List (Nat × Nat)) time :
    rs.Perm ((rs.filter (fun r => r.1 < time)) ++
      (rs.filter (fun r => r.1 == time)) ++
      (rs.filter (fun r => time < r.1))) := by
  apply List.perm_iff_count.mpr
  intro x
  by_cases hlt : x.1 < time
  · have hltt : (decide (x.1 < time)) = true := by simpa using hlt
    have heq : (x.1 == time) = false := by
      by_cases h : x.1 == time
      · have h' : x.1 = time := beq_iff_eq.mp h
        omega
      · simpa using h
    have hgt : (decide (time < x.1)) = false := by simpa using (show ¬ time < x.1 by omega)
    simp [count_filter_of_pred_true, count_filter_of_pred_false, hltt, heq, hgt]
  · by_cases heqb : x.1 == time
    · have heq : x.1 = time := beq_iff_eq.mp heqb
      have hltt : (decide (x.1 < time)) = false := by simpa using hlt
      have hgt : (decide (time < x.1)) = false := by simpa using (show ¬ time < x.1 by omega)
      simp [count_filter_of_pred_true, count_filter_of_pred_false, hltt, heqb, hgt]
    · have hne : x.1 ≠ time := by
        intro h
        exact heqb (by simp [h])
      have hgtp : time < x.1 := by omega
      have hltt : (decide (x.1 < time)) = false := by simpa using hlt
      have hgt : (decide (time < x.1)) = true := by simpa using hgtp
      simp [count_filter_of_pred_true, count_filter_of_pred_false, hltt, heqb, hgt]

theorem map_eq_self_of_fst_eq : ∀ (l : List (Nat × Nat)) time,
    (∀ r ∈ l, r.1 == time) → l.map (fun r => (time, r.2)) = l
  | [], time, h => rfl
  | a :: l, time, h => by
      have ha : a.1 == time := h a (by simp)
      have hrest : ∀ r ∈ l, r.1 == time := fun r hr => h r (by simp [hr])
      have heq : a = (time, a.2) := by
        have h' : a.1 = time := beq_iff_eq.mp ha
        cases a
        simp_all
      have hrec := map_eq_self_of_fst_eq l time hrest
      rw [List.map_cons, hrec, heq]

theorem cmpTrans : ∀ a b c : Nat × Nat,
    decide (a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 ≤ b.2)) = true →
    decide (b.1 < c.1 ∨ (b.1 = c.1 ∧ b.2 ≤ c.2)) = true →
    decide (a.1 < c.1 ∨ (a.1 = c.1 ∧ a.2 ≤ c.2)) = true := by
  intro a b c hab hbc
  simp only [decide_eq_true_eq] at hab hbc ⊢
  rcases hab with hab | ⟨hab, hab'⟩
  · rcases hbc with hbc | ⟨hbc, hbc'⟩
    · left; omega
    · left; omega
  · rcases hbc with hbc | ⟨hbc, hbc'⟩
    · left; omega
    · right; constructor <;> omega

theorem cmpTotal : ∀ a b : Nat × Nat,
    (decide (a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 ≤ b.2)) ||
      decide (b.1 < a.1 ∨ (b.1 = a.1 ∧ b.2 ≤ a.2))) = true := by
  intro a b
  by_cases h : a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 ≤ b.2)
  · simp [h]
  · have h' : b.1 < a.1 ∨ (b.1 = a.1 ∧ b.2 ≤ a.2) := by
      by_cases hba : b.1 < a.1
      · exact Or.inl hba
      · right
        constructor
        · omega
        · by_cases hle : b.1 ≤ a.1
          · have : a.1 = b.1 := by omega
            omega
          · omega
    simp [h, h']

theorem cmpAntisym : ∀ a b : Nat × Nat,
    decide (a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 ≤ b.2)) = true →
    decide (b.1 < a.1 ∨ (b.1 = a.1 ∧ b.2 ≤ a.2)) = true → a = b := by
  intro a b hab hba
  simp only [decide_eq_true_eq] at hab hba
  rcases hab with hab | ⟨hab, hab'⟩
  · rcases hba with hba | ⟨hbaba, hleba⟩ <;> omega
  · rcases hba with hba | ⟨hbaba, hleba⟩
    · omega
    · cases a
      cases b
      simp_all
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_221b3c9bf9
