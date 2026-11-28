import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8ce7458ccc
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.PostDiamond

namespace V1
def rsum (n : Nat) (f : Nat → Int) : Int := ((List.range n).map f).sum

theorem rsum_succ (n : Nat) (f : Nat → Int) : rsum (n+1) f = rsum n f + f n := by
  simp [rsum, List.range_succ, List.sum_append]

theorem rsum_zero (n : Nat) : rsum n (fun _ => (0 : Int)) = 0 := by
  induction n with
  | zero => rfl
  | succ n ih => rw [rsum_succ, ih]; simp

theorem rsum_congr (n : Nat) {f g : Nat → Int} (h : ∀ i, i < n → f i = g i) :
    rsum n f = rsum n g := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ, rsum_succ, ih (fun i hi => h i (Nat.lt_succ_of_lt hi)), h n (Nat.lt_succ_self n)]

theorem rsum_nonneg (n : Nat) (f : Nat → Int) (h : ∀ i, i < n → 0 ≤ f i) :
    0 ≤ rsum n f := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ]
      have hn := h n (Nat.lt_succ_self n)
      have hi := ih (fun i hi => h i (Nat.lt_succ_of_lt hi))
      omega

theorem rsum_le (n : Nat) (f g : Nat → Int) (h : ∀ i, i < n → f i ≤ g i) :
    rsum n f ≤ rsum n g := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ, rsum_succ]
      have hn := h n (Nat.lt_succ_self n)
      have hi := ih (fun i hi => h i (Nat.lt_succ_of_lt hi))
      omega

theorem rsum_add (n : Nat) (f g : Nat → Int) :
    rsum n (fun i => f i + g i) = rsum n f + rsum n g := by
  induction n with
  | zero => simp [rsum]
  | succ n ih => rw [rsum_succ, rsum_succ, rsum_succ, ih]; omega

theorem rsum_le_total (n d : Nat) (f : Nat → Int) (hd : d < n)
    (hf : ∀ i, i < n → 0 ≤ f i) : f d ≤ rsum n f := by
  induction n with
  | zero => omega
  | succ n ih =>
      rw [rsum_succ]
      by_cases hdn : d < n
      · have hi := ih hdn (fun i hi => hf i (Nat.lt_succ_of_lt hi))
        have hn := hf n (Nat.lt_succ_self n)
        omega
      · have hdeq : d = n := by omega
        subst d
        have hi := rsum_nonneg n f (fun i hi => hf i (Nat.lt_succ_of_lt hi))
        omega

theorem rsum_comm (n m : Nat) (f : Nat → Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i j)) = rsum m (fun j => rsum n (fun i => f i j)) := by
  induction n with
  | zero =>
      rw [show rsum 0 (fun i => rsum m (fun j => f i j)) = 0 by simp [rsum]]
      rw [show rsum m (fun j => rsum 0 (fun i => f i j)) = rsum m (fun _ => (0 : Int)) by
        apply rsum_congr
        intro j hj
        simp [rsum]]
      exact (rsum_zero m).symm
  | succ n ih =>
      rw [rsum_succ, ih]
      rw [show rsum m (fun j => rsum (n+1) (fun i => f i j)) =
          rsum m (fun j => rsum n (fun i => f i j) + f n j) by
        apply rsum_congr
        intro j hj
        rw [rsum_succ]]
      rw [rsum_add]

theorem ind_nonneg (z : Int) : 0 ≤ (if z = 0 then 0 else 1 : Int) := by
  split <;> omega

theorem ind_le_one (z : Int) : (if z = 0 then 0 else 1 : Int) ≤ 1 := by
  split <;> omega

theorem countP_row_eq_rsum (n : Nat) (db : DB) (x : Nat) (e : Nat → Nat → Int)
    (he : ∀ y, e x y = (if db 0 x y = 0 then 0 else 1)) :
    (List.countP (fun y => db 0 x y != 0) (List.range n) : Int) = rsum n (fun y => e x y) := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [show n + 1 = Nat.succ n by omega, rsum_succ]
      change ↑(List.countP (fun y => db 0 x y != 0) (List.range (Nat.succ n))) = rsum n (fun y => e x y) + e x n
      rw [List.range_succ, List.countP_append, List.countP_singleton]
      rw [Int.natCast_add, ih]
      have hxy : e x n = (if db 0 x n = 0 then 0 else 1) := he n
      rw [hxy]
      by_cases h : db 0 x n = 0
      · simp [h]
      · have hb : (db 0 x n != 0) = true := by
          by_cases h' : db 0 x n != 0 <;> simp_all
        simp [h, hb]

theorem sum_countP_eq_rsum (n m : Nat) (db : DB) (e : Nat → Nat → Int)
    (he : ∀ x y, e x y = (if db 0 x y = 0 then 0 else 1)) :
    ((List.map (fun x => List.countP (fun y => db 0 x y != 0) (List.range m)) (List.range n)).sum : Int) =
      rsum n (fun x => rsum m (fun y => e x y)) := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, List.map_singleton, List.sum_singleton]
      rw [Int.natCast_add, rsum_succ, ih]
      rw [countP_row_eq_rsum m db n e (fun y => he n y)]

theorem rsum_const_mul (n : Nat) (c : Int) (f : Nat → Int) :
    rsum n (fun i => c * f i) = c * rsum n f := by
  induction n with
  | zero => simp [rsum]
  | succ n ih => rw [rsum_succ, rsum_succ, ih, Int.mul_add]

theorem rsum_mul_const (n : Nat) (f : Nat → Int) (c : Int) :
    rsum n (fun i => f i * c) = rsum n f * c := by
  induction n with
  | zero => simp [rsum]
  | succ n ih => rw [rsum_succ, rsum_succ, ih, Int.add_mul]

theorem rsum_product (n m : Nat) (f g : Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i * g j)) = rsum n f * rsum m g := by
  calc
    rsum n (fun i => rsum m (fun j => f i * g j))
        = rsum n (fun i => f i * rsum m g) := by
            apply rsum_congr
            intro i hi
            exact rsum_const_mul m (f i) g
    _ = rsum n f * rsum m g := by rw [rsum_mul_const]

theorem rsum_ite_eq (n a : Nat) (f : Nat → Int) (ha : a < n) :
    rsum n (fun x => if x = a then f x else 0) = f a := by
  induction n with
  | zero => omega
  | succ n ih =>
      rw [rsum_succ]
      by_cases han : a < n
      · rw [ih han]
        have hne : n ≠ a := by omega
        simp [hne]
      · have haeq : a = n := by omega
        subst a
        rw [show rsum n (fun x => if x = n then f x else 0) =
            rsum n (fun _ => (0 : Int)) by
          apply rsum_congr
          intro i hi
          have hne : i ≠ n := by omega
          simp [hne]]
        rw [rsum_zero]
        simp

theorem integrate_cons (n v : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int) :
    integrate n (v :: vs) b f = rsum n (fun x => integrate n vs (put b v x) f) := by
  rfl

theorem integrate_nil (n : Nat) (b : Bind) (f : Bind → Int) :
    integrate n [] b f = f b := by
  rfl

theorem integrate_congr (n : Nat) (vs : List Nat) (b : Bind) (f g : Bind → Int)
    (h : ∀ x, f x = g x) : integrate n vs b f = integrate n vs b g := by
  induction vs generalizing b with
  | nil => exact h b
  | cons v vs ih =>
      rw [integrate_cons, integrate_cons]
      apply rsum_congr
      intro x hx
      exact ih (put b v x)

theorem integrate_add (n : Nat) (vs : List Nat) (b : Bind) (f g : Bind → Int) :
    integrate n vs b (fun x => f x + g x) = integrate n vs b f + integrate n vs b g := by
  induction vs generalizing b with
  | nil => simp [integrate]
  | cons v vs ih =>
      rw [integrate_cons, integrate_cons, integrate_cons]
      rw [← rsum_add]
      apply rsum_congr
      intro x hx
      exact ih (put b v x)

theorem integrate_mul_const (n : Nat) (vs : List Nat) (b : Bind) (c : Int) (f : Bind → Int) :
    integrate n vs b (fun x => c * f x) = c * integrate n vs b f := by
  induction vs generalizing b with
  | nil => simp [integrate]
  | cons v vs ih =>
      rw [integrate_cons, integrate_cons]
      rw [← rsum_const_mul]
      apply rsum_congr
      intro x hx
      exact ih (put b v x)

theorem put_self (b : Bind) (v x : Nat) : put b v x v = x := by simp [put]

theorem put_other (b : Bind) (v w x : Nat) (h : w ≠ v) : put b v x w = b w := by
  simp [put, h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8ce7458ccc
