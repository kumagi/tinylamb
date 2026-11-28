import TinylambOpt.ResearchGoals.Frontiers.RankedJoins

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_487cfe2916
open TinylambOpt.ResearchGoals.Frontiers.RankedJoins

namespace V1
theorem sortedInt (xs : List Int) : xs.mergeSort.Pairwise (fun a b : Int => a ≤ b) := by
  have h := List.pairwise_mergeSort (le := fun a b : Int => decide (a ≤ b))
    (by intro a b c hab hbc; by_cases h1 : a ≤ b <;> by_cases h2 : b ≤ c <;> simp_all; omega)
    (by intro a b; by_cases h : a ≤ b <;> simp [h] <;> omega) xs
  exact h.imp (by intro a b hab; simpa using hab)

theorem countLE_take : ∀ (s : List Int), s.Pairwise (fun a b => a ≤ b) →
    ∀ (v : Int) (k : Nat),
    (s.take k).countP (fun y => y ≤ v) = min k (s.countP (fun y => y ≤ v)) := by
  intro s
  induction s with
  | nil => intro hs v k; simp
  | cons a s ih =>
      intro hs v k
      have hs' := List.Pairwise.of_cons hs
      cases k with
      | zero => simp
      | succ k =>
          by_cases ha : a ≤ v
          · have hrel := ih hs' v k
            simp [ha, hrel]
          · have hnone : ∀ y ∈ s, ¬ (decide (y ≤ v)) = true := by
              intro y hy hbt
              have hay := (List.pairwise_cons.mp hs).1 y hy
              have hyv : y ≤ v := by simpa using hbt
              omega
            have hcnt0 : s.countP (fun y => y ≤ v) = 0 := List.countP_eq_zero.mpr hnone
            have hcntTake0 : (s.take k).countP (fun y => y ≤ v) = 0 :=
              List.countP_eq_zero.mpr (by
                intro y hy hbt
                exact hnone y ((List.take_sublist k s).subset hy) hbt)
            rw [List.take_succ_cons]
            simp [ha, hcnt0, hcntTake0]

theorem countP_lt_eq_pred (s : List Int) (c : Int) :
    s.countP (fun y => y < c) = s.countP (fun y => y ≤ c - 1) := by
  apply List.countP_congr
  intro y hy
  simp
  omega

theorem countP_le_eq_sum_do (s : List Int) (c : Int) :
    s.countP (fun y => y ≤ c) = s.countP (fun y => y < c) + s.countP (fun y => y == c) := by
  induction s with
  | nil => simp
  | cons a s ih =>
      by_cases hac : a ≤ c
      · by_cases hal : a < c
        · have haeq : (a == c) = false := by simp; omega
          simp [hac, hal, haeq, ih]
          omega
        · have haeq : (a == c) = true := by simp; omega
          simp [hac, hal, haeq, ih]
          omega
      · have hal : ¬ a < c := by omega
        have haeq : (a == c) = false := by simp; omega
        simp [hac, hal, haeq, ih]

theorem count_eq_of_countLE {A B : List Int}
    (hcnt : ∀ v, A.countP (fun y => y ≤ v) = B.countP (fun y => y ≤ v)) :
    A.Perm B := by
  apply List.perm_iff_count.mpr
  intro c
  have hleA := countP_le_eq_sum_do A c
  have hleB := countP_le_eq_sum_do B c
  rw [countP_lt_eq_pred] at hleA
  rw [countP_lt_eq_pred] at hleB
  have hleA' := hleA
  rw [hcnt c, hcnt (c-1)] at hleA'
  have heqA : A.countP (fun y => y == c) = B.countP (fun y => y == c) := by omega
  simpa [List.count_eq_countP] using heqA

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_487cfe2916
