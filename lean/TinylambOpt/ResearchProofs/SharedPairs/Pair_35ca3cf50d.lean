import TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac9f7b0b6
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_35ca3cf50d
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac9f7b0b6.V1 (or_eq_add_of_and_eq_zero sum_testBit_of_disjoint term_testBit testBit_add_of_and_eq_zero testBit_sum_two_pow)
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem lt_two_pow_width (n : Nat) : n < 2 ^ width n := by
  unfold width
  by_cases h : n == 0
  · simp at h; subst h; decide
  · simpa [h] using (Nat.lt_log2_self : n < 2 ^ (n.log2 + 1))

theorem morton_testBit (x y j : Nat) :
    (morton x y).testBit j = (if j % 2 == 0 then x.testBit (j / 2) else y.testBit (j / 2)) := by
  unfold morton
  let m := max (width x) (width y)
  let f := fun i => (if x.testBit i then 2^(2*i) else 0) + (if y.testBit i then 2^(2*i+1) else 0)
  have hd : ∀ a ∈ List.range m, ∀ b ∈ List.range m, a ≠ b → f a &&& f b = 0 := by
    intro a ha b hb hab
    apply Nat.eq_of_testBit_eq
    intro k
    rw [Nat.testBit_and]
    have hta := term_testBit x y a k
    have htb := term_testBit x y b k
    dsimp [f] at hta htb ⊢
    rw [hta, htb]
    by_cases h2a : 2*a = k
    · have h2a1 : ¬ 2*a+1 = k := by omega
      have h2b : ¬ 2*b = k := by omega
      have h2b1 : ¬ 2*b+1 = k := by omega
      simp [h2a, h2a1, h2b, h2b1]
    · by_cases h2a1 : 2*a+1 = k
      · have h2b : ¬ 2*b = k := by omega
        have h2b1 : ¬ 2*b+1 = k := by omega
        simp [h2a, h2a1, h2b, h2b1]
      · simp [h2a, h2a1]
  have hsum : ((List.range m).map f).sum.testBit j = (List.range m).any (fun i => (f i).testBit j) :=
    sum_testBit_of_disjoint f (List.range m) List.nodup_range hd j
  rw [hsum]
  have htermeach : ∀ i, (f i).testBit j =
      (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) := by
    intro i
    dsimp [f]
    exact term_testBit x y i j
  simp only [htermeach]
  by_cases hj : j % 2 == 0
  · have hjmod : j % 2 = 0 := by simpa using hj
    have hje : j = 2*(j/2) := by omega
    by_cases hlt : j/2 < m
    · apply Bool.eq_iff_iff.mpr
      rw [List.any_eq_true]
      constructor
      · intro hex
        rcases hex with ⟨i, hi, hval⟩
        have hi_lt : i < m := by simpa using hi
        by_cases h2i : 2*i = j
        · have hi_eq : i = j/2 := by omega
          subst hi_eq
          simpa [hjmod, h2i] using hval
        · have h2i1 : ¬ 2*i+1 = j := by omega
          have hfalse : (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) = false := by
            simp [h2i, h2i1]
          rw [hfalse] at hval
          contradiction
      · intro hxtrue
        have hxtrue' : x.testBit (j/2) = true := by simpa [hjmod] using hxtrue
        refine ⟨j/2, ?_, ?_⟩
        · simpa using hlt
        · have h2odd : ¬ 2*(j/2)+1 = j := by omega
          have h2even : 2*(j/2) = j := by omega
          simp [h2even, h2odd, hxtrue']
    · have hx0 : x.testBit (j/2) = false := Nat.testBit_lt_two_pow (by
        calc x < 2 ^ width x := lt_two_pow_width x
          _ ≤ 2 ^ m := Nat.pow_le_pow_right (by omega) (Nat.le_max_left _ _)
          _ ≤ 2 ^ (j/2) := Nat.pow_le_pow_right (by omega) (by omega))
      have hanyfalse : (List.range m).any (fun i =>
          (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false)) = false := by
        rw [List.any_eq_false]
        intro i hi hval
        have hi' : i < m := by simpa using hi
        have h2i : ¬ 2*i = j := by omega
        have h2i1 : ¬ 2*i+1 = j := by omega
        have hfalse : (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) = false := by
          simp [h2i, h2i1]
        rw [hfalse] at hval
        contradiction
      rw [hanyfalse, hx0]
      simp [hj]
  · have hjmod : j % 2 ≠ 0 := by
      intro h; apply hj; simp [h]
    have hjo : j = 2*(j/2)+1 := by omega
    by_cases hlt : j/2 < m
    · apply Bool.eq_iff_iff.mpr
      rw [List.any_eq_true]
      constructor
      · intro hex
        rcases hex with ⟨i, hi, hval⟩
        have hi_lt : i < m := by simpa using hi
        by_cases h2i1 : 2*i+1 = j
        · have hi_eq : i = j/2 := by omega
          subst hi_eq
          have h2even : ¬ 2*(j/2) = j := by omega
          simpa [hjmod, h2i1, h2even] using hval
        · have h2i : ¬ 2*i = j := by omega
          have hfalse : (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) = false := by
            simp [h2i, h2i1]
          rw [hfalse] at hval
          contradiction
      · intro hytrue
        have hytrue' : y.testBit (j/2) = true := by simpa [hjmod] using hytrue
        refine ⟨j/2, ?_, ?_⟩
        · simpa using hlt
        · have h2even : ¬ 2*(j/2) = j := by omega
          have h2oddEq : 2*(j/2)+1 = j := by omega
          simp [h2even, h2oddEq, hytrue']
    · have hy0 : y.testBit (j/2) = false := Nat.testBit_lt_two_pow (by
        calc y < 2 ^ width y := lt_two_pow_width y
          _ ≤ 2 ^ m := Nat.pow_le_pow_right (by omega) (Nat.le_max_right _ _)
          _ ≤ 2 ^ (j/2) := Nat.pow_le_pow_right (by omega) (by omega))
      have hanyfalse : (List.range m).any (fun i =>
          (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false)) = false := by
        rw [List.any_eq_false]
        intro i hi hval
        have hi' : i < m := by simpa using hi
        have h2i : ¬ 2*i = j := by omega
        have h2i1 : ¬ 2*i+1 = j := by omega
        have hfalse : (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) = false := by
          simp [h2i, h2i1]
        rw [hfalse] at hval
        contradiction
      rw [hanyfalse, hy0]
      simp [hj]

theorem morton_inj : Function.Injective (fun (p : Nat × Nat) => morton p.1 p.2) := by
  intro p q heq
  ext
  · apply Nat.eq_of_testBit_eq
    intro i
    have hb := congrArg (fun n : Nat => n.testBit (2*i)) heq
    rw [morton_testBit, morton_testBit] at hb
    have hpar0 : (2*i) % 2 = 0 := by omega
    have hpar : (2*i) % 2 == 0 := by simpa using hpar0
    have hdiv : (2*i)/2 = i := by omega
    simpa [hpar, hdiv] using hb
  · apply Nat.eq_of_testBit_eq
    intro i
    have hb := congrArg (fun n : Nat => n.testBit (2*i+1)) heq
    rw [morton_testBit, morton_testBit] at hb
    have hpar0 : (2*i+1) % 2 = 1 := by omega
    have hpar : ¬ (2*i+1) % 2 == 0 := by
      intro hz
      have hz0 : (2*i+1) % 2 = 0 := by simpa using hz
      omega
    have hdiv : (2*i+1)/2 = i := by omega
    simpa [hpar, hdiv] using hb

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_35ca3cf50d
