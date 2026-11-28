import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac9f7b0b6
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved

namespace V1
theorem testBit_sum_two_pow {a b j : Nat} (hab : a < b) :
    (2^a + 2^b).testBit j = (decide (a=j) || decide (b=j)) := by
  have hpow : 2^a < 2^b := Nat.pow_lt_pow_right (by omega) hab
  rw [show 2^a + 2^b = 2^b * 1 + 2^a by omega]
  rw [Nat.testBit_two_pow_mul_add 1 hpow j]
  by_cases hj : j < b
  · simp [hj, Nat.testBit_two_pow]
    have hbj : ¬ b = j := by omega
    simp [hbj]
  · have hge : b ≤ j := by omega
    simp [hj]
    rw [show (1:Nat).testBit (j-b) = decide (0 = j-b) by simpa using (Nat.testBit_two_pow (n:=0) (m:=j-b))]
    by_cases hjb : j = b
    · subst hjb; simp
    · have hgt : b + 1 ≤ j := by omega
      have haj : a ≠ j := by omega
      have h0 : 0 ≠ j-b := by omega
      have hbj : ¬ b = j := by omega
      simp [haj, h0, hbj]

theorem testBit_add_of_and_eq_zero : ∀ (x y i : Nat), x &&& y = 0 →
    (x + y).testBit i = (x.testBit i || y.testBit i) := by
  intro x y i hxy
  induction i generalizing x y with
  | zero =>
      have hb := congrArg (fun n : Nat => n.testBit 0) hxy
      simp [Nat.testBit_zero] at hb
      have hx01 : x % 2 = 0 ∨ x % 2 = 1 := by have := Nat.mod_lt x (by omega : 0 < 2); omega
      have hy01 : y % 2 = 0 ∨ y % 2 = 1 := by have := Nat.mod_lt y (by omega : 0 < 2); omega
      rcases hx01 with hx0 | hx1 <;> rcases hy01 with hy0 | hy1 <;>
        simp_all [Nat.testBit_zero, Nat.add_mod] <;> omega
  | succ i ih =>
      have hhalf : x/2 &&& y/2 = 0 := by
        apply Nat.eq_of_testBit_eq
        intro k
        rw [Nat.testBit_and]
        have hb := congrArg (fun n : Nat => n.testBit (k+1)) hxy
        rw [Nat.testBit_and] at hb
        simpa [Nat.testBit_add_one] using hb
      have hbit0 : ¬ (2 ≤ x % 2 + y % 2) := by
        have hb := congrArg (fun n : Nat => n.testBit 0) hxy
        simp [Nat.testBit_zero] at hb
        have hx01 : x % 2 = 0 ∨ x % 2 = 1 := by have := Nat.mod_lt x (by omega : 0 < 2); omega
        have hy01 : y % 2 = 0 ∨ y % 2 = 1 := by have := Nat.mod_lt y (by omega : 0 < 2); omega
        rcases hx01 with hx0 | hx1 <;> rcases hy01 with hy0 | hy1 <;> simp_all
      have hdiv2 : (x + y) / 2 = x / 2 + y / 2 := by
        rw [Nat.add_div (by omega : 0 < 2)]
        simp [hbit0]
      rw [Nat.testBit_add_one, hdiv2, Nat.testBit_add_one, Nat.testBit_add_one]
      exact ih (x/2) (y/2) hhalf

theorem or_eq_add_of_and_eq_zero {x y : Nat} (h : x &&& y = 0) : x ||| y = x + y := by
  apply Nat.eq_of_testBit_eq
  intro i
  rw [Nat.testBit_or]
  exact (testBit_add_of_and_eq_zero x y i h).symm

theorem sum_testBit_of_disjoint (f : Nat → Nat) : ∀ (l : List Nat), l.Nodup →
    (∀ a ∈ l, ∀ b ∈ l, a ≠ b → f a &&& f b = 0) → ∀ j,
    ((l.map f).sum).testBit j = (l.any (fun i => (f i).testBit j)) := by
  intro l
  induction l with
  | nil => simp
  | cons a as ih =>
      intro hnd hd j
      have hnot : a ∉ as := (List.nodup_cons.mp hnd).1
      have hndas : as.Nodup := (List.nodup_cons.mp hnd).2
      rw [List.map_cons, List.sum_cons, List.any_cons]
      have hdisj : f a &&& ((as.map f).sum) = 0 := by
        apply Nat.eq_of_testBit_eq
        intro k
        rw [Nat.testBit_and]
        have hsum_as : ((as.map f).sum).testBit k = (as.any (fun i => (f i).testBit k)) :=
          ih hndas (fun x hx y hy hne => hd x (by simp [hx]) y (by simp [hy]) hne) k
        rw [hsum_as]
        by_cases hfa : (f a).testBit k
        · have hanyfalse : (as.any (fun i => (f i).testBit k)) = false := by
            rw [List.any_eq_false]
            intro b hb hfb
            have hdab := hd a (by simp) b (by simp [hb]) (by intro heq; subst b; exact hnot hb)
            have hb0 := congrArg (fun n : Nat => n.testBit k) hdab
            rw [Nat.testBit_and] at hb0
            simp [hfa] at hb0
            simpa [hb0] using hfb
          simp [hfa, hanyfalse]
        · simp [hfa]
      rw [← or_eq_add_of_and_eq_zero hdisj, Nat.testBit_or]
      congr 1
      exact ih hndas (fun x hx y hy hne => hd x (by simp [hx]) y (by simp [hy]) hne) j

theorem term_testBit (x y i j : Nat) :
    ((if x.testBit i then 2^(2*i) else 0) + (if y.testBit i then 2^(2*i+1) else 0)).testBit j =
      (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) := by
  have hxf : x.testBit i = false ∨ x.testBit i = true := by cases h : x.testBit i <;> simp [h]
  have hyf : y.testBit i = false ∨ y.testBit i = true := by cases h : y.testBit i <;> simp [h]
  rcases hxf with hx | hx <;> rcases hyf with hy | hy
  · simp [hx, hy]
  · simp [hx, hy, Nat.testBit_two_pow] <;> omega
  · simp [hx, hy, Nat.testBit_two_pow]
  · have ht := testBit_sum_two_pow (a:=2*i) (b:=2*i+1) (j:=j) (by omega)
    simp [hx, hy, ht]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac9f7b0b6
