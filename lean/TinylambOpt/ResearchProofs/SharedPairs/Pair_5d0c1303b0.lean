import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5d0c1303b0
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
def rsum (n : Nat) (f : Nat → Int) : Int := ((List.range n).map f).sum

def indA (db : DB) (b : Bind) (x : Nat) : Int := if db 0 (b 0) x == 0 then 0 else 1

def indB (db : DB) (x y : Nat) : Int := if db 1 x y == 0 then 0 else 1

def indC (db : DB) (x y : Nat) : Int := if db 2 x y == 0 then 0 else 1

theorem rsum_zero (f : Nat → Int) : rsum 0 f = 0 := by simp [rsum]

theorem rsum_succ (n : Nat) (f : Nat → Int) : rsum (n + 1) f = rsum n f + f n := by
  simp [rsum, List.range_succ, List.sum_append]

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

theorem rsum_zero_const (m : Nat) : rsum m (fun _ => (0 : Int)) = 0 := by
  induction m with
  | zero => simp [rsum]
  | succ m ih => rw [rsum_succ, ih]; simp

theorem sum_bool {α} (l : List α) (p : α → Bool) :
    (l.map (fun x => if p x then (1 : Int) else 0)).sum = (l.countP p : Int) := by
  induction l with
  | nil => simp
  | cons a l ih =>
      by_cases h : p a = true
      · simp [h, ih]; omega
      · have h' : p a = false := by cases hpa : p a <;> simp_all
        simp [h', ih]

theorem int_sum_nat (l : List Nat) : (l.map (fun x : Nat => (x : Int))).sum = (l.sum : Int) := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih]

theorem ne_zero_false_of_beq_zero {z : Int} (h : z == 0) : (z != 0) = false := by
  have hz : z = 0 := beq_iff_eq.mp h
  simp [hz]

theorem ne_zero_true_of_not_beq_zero {z : Int} (h : ¬ z == 0) : (z != 0) = true := by
  cases h' : z != 0
  · have hz : z = 0 := by
      have : (z == 0) = true := by simpa using h'
      exact beq_iff_eq.mp this
    have hbeq : (z == 0) = true := by simp [hz]
    exact False.elim (h hbeq)
  · rfl

theorem indA_spec (db : DB) (b : Bind) (x : Nat) :
    indA db b x = if db 0 (b 0) x != 0 then 1 else 0 := by
  by_cases h : db 0 (b 0) x == 0
  · simp [indA, h, ne_zero_false_of_beq_zero h]
  · simp [indA, h, ne_zero_true_of_not_beq_zero h]

theorem indB_spec (db : DB) (x y : Nat) :
    indB db x y = if db 1 x y != 0 then 1 else 0 := by
  by_cases h : db 1 x y == 0
  · simp [indB, h, ne_zero_false_of_beq_zero h]
  · simp [indB, h, ne_zero_true_of_not_beq_zero h]

theorem indC_spec (db : DB) (x y : Nat) :
    indC db x y = if db 2 x y != 0 then 1 else 0 := by
  by_cases h : db 2 x y == 0
  · simp [indC, h, ne_zero_false_of_beq_zero h]
  · simp [indC, h, ne_zero_true_of_not_beq_zero h]

theorem indA_nonneg (db : DB) (b : Bind) (x : Nat) : 0 ≤ indA db b x := by
  rw [indA_spec]; split <;> omega

theorem indB_nonneg (db : DB) (x y : Nat) : 0 ≤ indB db x y := by
  rw [indB_spec]; split <;> omega

theorem indC_nonneg (db : DB) (x y : Nat) : 0 ≤ indC db x y := by
  rw [indC_spec]; split <;> omega

theorem indA_le_one (db : DB) (b : Bind) (x : Nat) : indA db b x ≤ 1 := by
  rw [indA_spec]; split <;> omega

theorem indB_le_one (db : DB) (x y : Nat) : indB db x y ≤ 1 := by
  rw [indB_spec]; split <;> omega

theorem indC_le_one (db : DB) (x y : Nat) : indC db x y ≤ 1 := by
  rw [indC_spec]; split <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5d0c1303b0
