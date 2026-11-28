import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5826ea2b
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
def rsum (n : Nat) (f : Nat → Int) : Int := ((List.range n).map f).sum

def ind (db : DB) (r x y : Nat) : Int := if db r x y == 0 then 0 else 1

def bind4 (b : Bind) (a c d e : Nat) : Bind := put (put (put (put b 1 a) 2 c) 3 d) 0 e

def F4 (db : DB) (b : Bind) (a c d e : Nat) : Int :=
  let x := bind4 b a c d e
  db 0 (x 0) (x 1) * (db 0 (x 1) (x 2) * (db 0 (x 2) (x 3) * db 0 (x 3) (x 0)))

theorem rsum_zero (f : Nat → Int) : rsum 0 f = 0 := by simp [rsum]

theorem rsum_succ (n : Nat) (f : Nat → Int) : rsum (n+1) f = rsum n f + f n := by
  simp [rsum, List.range_succ, List.sum_append]

theorem rsum_const_zero (m : Nat) : rsum m (fun _ => (0 : Int)) = 0 := by
  induction m with
  | zero => simp [rsum]
  | succ m ih => rw [rsum_succ, ih]; simp

theorem rsum_congr (n : Nat) {f g : Nat → Int} (h : ∀ i, i < n → f i = g i) :
    rsum n f = rsum n g := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ, rsum_succ]
      rw [ih (fun i hi => h i (Nat.lt_succ_of_lt hi))]
      rw [h n (Nat.lt_succ_self n)]

theorem rsum_add (n : Nat) (f g : Nat → Int) :
    rsum n (fun i => f i + g i) = rsum n f + rsum n g := by
  induction n with
  | zero => simp [rsum]
  | succ n ih => rw [rsum_succ, rsum_succ, rsum_succ, ih]; omega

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

theorem rsum_comm (n m : Nat) (f : Nat → Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i j)) = rsum m (fun j => rsum n (fun i => f i j)) := by
  induction n with
  | zero =>
      simp [rsum]
      exact (rsum_const_zero m).symm
  | succ n ih =>
      rw [rsum_succ]
      rw [ih]
      rw [show rsum m (fun j => rsum (n+1) (fun i => f i j)) =
          rsum m (fun j => rsum n (fun i => f i j) + f n j) by
        apply rsum_congr
        intro j hj
        rw [rsum_succ]]
      rw [rsum_add]

theorem rsum_product (n m : Nat) (f g : Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i * g j)) = rsum n f * rsum m g := by
  calc
    rsum n (fun i => rsum m (fun j => f i * g j))
        = rsum n (fun i => f i * rsum m g) := by
            apply rsum_congr
            intro i hi
            rw [rsum_const_mul]
    _ = rsum n f * rsum m g := by rw [rsum_mul_const]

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

theorem list_sum_congr {α} (l : List α) (f g : α → Int) (h : ∀ x ∈ l, f x = g x) :
    (l.map f).sum = (l.map g).sum := by
  induction l with
  | nil => simp
  | cons a l ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [h a (by simp), ih (fun x hx => h x (by simp [hx]))]

theorem ind_nonneg (db : DB) (r x y : Nat) : 0 ≤ ind db r x y := by
  by_cases h : db r x y == 0 <;> simp [ind, h]

theorem ind_le_one (db : DB) (r x y : Nat) : ind db r x y ≤ 1 := by
  by_cases h : db r x y == 0 <;> simp [ind, h]

theorem countP_eq_rsum (n : Nat) (p : Nat → Bool) :
    ((List.range n).countP p : Int) = rsum n (fun x => if p x then 1 else 0) := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      simp [List.range_succ, List.countP_cons, rsum_succ, ih]
      by_cases h : p n <;> simp [h]

theorem list_cast_sum (l : List Nat) (f : Nat → Nat) :
    ((l.map f).sum : Int) = (l.map (fun x => (f x : Int))).sum := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih]

theorem rsum4_swap34 (n : Nat) (f : Nat → Nat → Nat → Nat → Int) :
    rsum n (fun a => rsum n (fun b => rsum n (fun c => rsum n (fun d => f a b c d)))) =
      rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun c => f a b c d)))) := by
  apply rsum_congr
  intro a ha
  apply rsum_congr
  intro b hb
  exact rsum_comm n n (fun c d => f a b c d)

theorem rsum4_swap23 (n : Nat) (f : Nat → Nat → Nat → Nat → Int) :
    rsum n (fun a => rsum n (fun b => rsum n (fun c => rsum n (fun d => f a b c d)))) =
      rsum n (fun a => rsum n (fun c => rsum n (fun b => rsum n (fun d => f a b c d)))) := by
  apply rsum_congr
  intro a ha
  exact rsum_comm n n (fun b c => rsum n (fun d => f a b c d))

theorem rsum4_swap12 (n : Nat) (f : Nat → Nat → Nat → Nat → Int) :
    rsum n (fun a => rsum n (fun b => rsum n (fun c => rsum n (fun d => f a b c d)))) =
      rsum n (fun b => rsum n (fun a => rsum n (fun c => rsum n (fun d => f a b c d)))) := by
  exact rsum_comm n n (fun a b => rsum n (fun c => rsum n (fun d => f a b c d)))

theorem rsum_zero_of_all_zero (n : Nat) (f : Nat → Int)
    (h : ∀ i, i < n → f i = 0) : rsum n f = 0 := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ, ih (fun i hi => h i (Nat.lt_trans hi (Nat.lt_succ_self n))),
        h n (Nat.lt_succ_self n)]
      simp

theorem rsum_eq_zero_of_nonneg (n : Nat) (f : Nat → Int)
    (h : ∀ i, i < n → 0 ≤ f i) (hz : rsum n f = 0) : ∀ i, i < n → f i = 0 := by
  induction n with
  | zero => intro i hi; omega
  | succ n ih =>
      rw [rsum_succ] at hz
      have hn := h n (Nat.lt_succ_self n)
      have hi : 0 ≤ rsum n f := rsum_nonneg n f (fun i hi => h i (Nat.lt_trans hi (Nat.lt_succ_self n)))
      have hzn : f n = 0 := by omega
      have hzr : rsum n f = 0 := by omega
      intro i hlt
      by_cases hin : i = n
      · subst i; exact hzn
      · have hil : i < n := by omega
        exact ih (fun j hj => h j (Nat.lt_trans hj (Nat.lt_succ_self n))) hzr i hil

theorem rsum_single (n u : Nat) (hu : u < n) (g : Nat → Int) :
    rsum n (fun t => if t == u then g t else 0) = g u := by
  induction n with
  | zero =>
      simp [rsum] at hu
  | succ n ih =>
      rw [show rsum (n+1) (fun t => if t == u then g t else 0) =
          rsum n (fun t => if t == u then g t else 0) + (if n == u then g n else 0) by
            simp [rsum, List.range_succ, List.sum_append]]
      by_cases hnu : n == u
      · have hnu' : n = u := Nat.eq_of_beq_eq_true hnu
        subst u
        have hz : rsum n (fun t => if t = n then g t else 0) = 0 := by
          apply rsum_zero_of_all_zero
          intro t ht
          have htn : t ≠ n := by omega
          simp [htn]
        simpa [hz]
      · have hne : n ≠ u := by
          intro h
          subst u
          simp at hnu
        have hu' : u < n := by omega
        rw [ih hu']
        simp [hnu]

theorem ite_and_comm (P Q : Prop) [Decidable P] [Decidable Q] (t : Int) :
    (if P ∧ Q then t else 0) = if Q then (if P then t else 0) else 0 := by
  by_cases hP : P <;> by_cases hQ : Q <;> simp [hP, hQ]

theorem rsum_chain1 (n u : Nat) (hu : u < n) (g : Nat → Int) :
    rsum n (fun x => if x = u then g x else 0) = g u := by
  simpa using rsum_single n u hu g

theorem rsum_chain2 (n ux uy : Nat) (hux : ux < n) (huy : uy < n)
    (g : Nat → Nat → Int) :
    rsum n (fun x => rsum n (fun y =>
      if y = uy then (if x = ux then g x y else 0) else 0)) = g ux uy := by
  rw [show (fun x => rsum n (fun y =>
        if y = uy then (if x = ux then g x y else 0) else 0)) =
      (fun x => if x = ux then g x uy else 0) by
        funext x
        simpa using (rsum_single n uy huy (fun t => if x = ux then g x t else 0))]
  exact rsum_chain1 n ux hux (fun x => g x uy)

theorem rsum_chain3 (n ux uy uz : Nat) (hux : ux < n) (huy : uy < n) (huz : uz < n)
    (g : Nat → Nat → Nat → Int) :
    rsum n (fun x => rsum n (fun y => rsum n (fun z =>
      if z = uz then (if y = uy then (if x = ux then g x y z else 0) else 0) else 0))) =
      g ux uy uz := by
  rw [show (fun x => rsum n (fun y => rsum n (fun z =>
        if z = uz then (if y = uy then (if x = ux then g x y z else 0) else 0) else 0))) =
      (fun x => rsum n (fun y =>
        if y = uy then (if x = ux then g x y uz else 0) else 0)) by
        funext x
        rw [show (fun y => rsum n (fun z =>
              if z = uz then (if y = uy then (if x = ux then g x y z else 0) else 0) else 0)) =
            (fun y => if y = uy then (if x = ux then g x y uz else 0) else 0) by
              funext y
              simpa using (rsum_single n uz huz (fun t =>
                if y = uy then (if x = ux then g x y t else 0) else 0))]]
  exact rsum_chain2 n ux uy hux huy (fun x y => g x y uz)

theorem list_sum_mul_right {α} (l : List α) (f : α → Int) (c : Int) :
    (l.map (fun x => f x * c)).sum = (l.map f).sum * c := by
  induction l with
  | nil => simp
  | cons x l ih => simp [ih, Int.add_mul]

theorem rsum4_zero (n : Nat) :
    rsum n (fun a => rsum n (fun b => rsum n (fun c => rsum n (fun d => (0 : Int))))) = 0 := by
  rw [show (fun c => rsum n (fun d => (0 : Int))) = (fun _ => 0) by
        funext c; exact rsum_const_zero n]
  rw [show (fun b => rsum n (fun c => (0 : Int))) = (fun _ => 0) by
        funext b; exact rsum_const_zero n]
  rw [show (fun a => rsum n (fun b => (0 : Int))) = (fun _ => 0) by
        funext a; exact rsum_const_zero n]
  exact rsum_const_zero n

theorem sum_rsum4 {α} (n : Nat) (l : List α) (f : α → Nat → Nat → Nat → Nat → Int) :
    (l.map (fun x => rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e =>
      f x a c d e)))))).sum =
    rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e =>
      (l.map (fun x => f x a c d e)).sum)))) := by
  induction l with
  | nil => simpa using (rsum4_zero n).symm
  | cons x l ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      rw [← rsum_add]
      apply rsum_congr
      intro a ha
      rw [← rsum_add]
      apply rsum_congr
      intro c hc
      rw [← rsum_add]
      apply rsum_congr
      intro d hd
      rw [← rsum_add]

theorem rsum4_ext (n : Nat) (f g : Nat → Nat → Nat → Nat → Int)
    (h : ∀ a c d e, a < n → c < n → d < n → e < n → f a c d e = g a c d e) :
    rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => f a c d e)))) =
    rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => g a c d e)))) := by
  apply rsum_congr
  intro a ha
  apply rsum_congr
  intro c hc
  apply rsum_congr
  intro d hd
  apply rsum_congr
  intro e he
  exact h a c d e ha hc hd he

theorem const_mul_rsum4 (n : Nat) (c : Int) (g : Nat → Nat → Nat → Nat → Int) :
    c * rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => g a b d e)))) =
      rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e =>
        c * g a b d e)))) := by
  rw [← rsum_const_mul]
  apply rsum_congr
  intro a ha
  rw [← rsum_const_mul]
  apply rsum_congr
  intro b hb
  rw [← rsum_const_mul]
  apply rsum_congr
  intro d hd
  rw [← rsum_const_mul]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5826ea2b
