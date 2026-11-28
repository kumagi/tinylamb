import TinylambOpt.ResearchProofs.SharedPairs.Pair_5d0c1303b0
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_689a95a1eb
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5d0c1303b0.V1 (indA indA_le_one indA_nonneg indA_spec indB indB_le_one indB_nonneg indB_spec indC indC_le_one indC_nonneg indC_spec int_sum_nat ne_zero_false_of_beq_zero ne_zero_true_of_not_beq_zero rsum rsum_add rsum_const_mul rsum_mul_const rsum_succ rsum_zero rsum_zero_const sum_bool)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem rsum_congr (n : Nat) {f g : Nat → Int} (h : ∀ i, i < n → f i = g i) :
    rsum n f = rsum n g := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ, rsum_succ, ih (fun i hi => h i (Nat.lt_succ_of_lt hi)),
        h n (Nat.lt_succ_self n)]

theorem rsum_comm (n m : Nat) (f : Nat → Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i j)) = rsum m (fun j => rsum n (fun i => f i j)) := by
  induction n with
  | zero =>
      rw [rsum_zero]
      rw [show rsum m (fun j => rsum 0 (fun i => f i j)) = rsum m (fun _ => (0 : Int)) by
        apply rsum_congr; intro j hj; rw [rsum_zero]]
      exact (rsum_zero_const m).symm
  | succ n ih =>
      rw [rsum_succ]
      rw [ih]
      rw [show rsum m (fun j => rsum (n + 1) (fun i => f i j)) =
          rsum m (fun j => rsum n (fun i => f i j) + f n j) by
        apply rsum_congr; intro j hj; rw [rsum_succ]]
      rw [rsum_add]

theorem rsum_indB (n : Nat) (db : DB) (x : Nat) :
    rsum n (fun y => indB db x y) =
      ((List.range n).countP (fun y => db 1 x y != 0) : Int) := by
  rw [show rsum n (fun y => indB db x y) =
      rsum n (fun y => if db 1 x y != 0 then 1 else 0) by
    apply rsum_congr; intro i hi; exact indB_spec db x i]
  unfold rsum
  exact sum_bool (List.range n) (fun y => db 1 x y != 0)

theorem rsum_indC (n : Nat) (db : DB) (x : Nat) :
    rsum n (fun y => indC db x y) =
      ((List.range n).countP (fun y => db 2 x y != 0) : Int) := by
  rw [show rsum n (fun y => indC db x y) =
      rsum n (fun y => if db 2 x y != 0 then 1 else 0) by
    apply rsum_congr; intro i hi; exact indC_spec db x i]
  unfold rsum
  exact sum_bool (List.range n) (fun y => db 2 x y != 0)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_689a95a1eb
