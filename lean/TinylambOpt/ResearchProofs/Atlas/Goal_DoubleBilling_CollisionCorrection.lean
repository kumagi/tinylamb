import TinylambOpt.ResearchProofs.SharedPairs.Pair_dee3cb1d42
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `DoubleBilling.CollisionCorrection` — `∀ n db b, injective pattern n db b =
  ((partitions pattern.freeVars).map (fun bs => mobius bs * collapsed pattern n db b
  bs)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_DoubleBilling_CollisionCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dee3cb1d42.V1 (rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_ite_eq rsum_neg rsum_pick rsum_sub rsum_succ rsum_zero rsum_zero_const)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.DoubleBilling

/-! ## Finite sum helpers (Std only). -/


private def triple (n : Nat) (f : Nat → Nat → Nat → Int) : Int :=
  rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 => f x1 x3 x2)))












private theorem triple_add (n : Nat) (f g : Nat → Nat → Nat → Int) :
    triple n (fun x1 x3 x2 => f x1 x3 x2 + g x1 x3 x2) =
      triple n f + triple n g := by
  unfold triple
  rw [← rsum_add]
  apply rsum_congr; intro x1 hx1
  rw [← rsum_add]
  apply rsum_congr; intro x3 hx3
  rw [rsum_add]

private theorem triple_sub (n : Nat) (f g : Nat → Nat → Nat → Int) :
    triple n (fun x1 x3 x2 => f x1 x3 x2 - g x1 x3 x2) =
      triple n f - triple n g := by
  unfold triple
  rw [← rsum_sub]
  apply rsum_congr; intro x1 hx1
  rw [← rsum_sub]
  apply rsum_congr; intro x3 hx3
  rw [rsum_sub]

private theorem triple_const_mul (n : Nat) (c : Int) (f : Nat → Nat → Nat → Int) :
    triple n (fun x1 x3 x2 => c * f x1 x3 x2) = c * triple n f := by
  unfold triple
  rw [← rsum_const_mul]
  apply rsum_congr; intro x1 hx1
  rw [← rsum_const_mul]
  apply rsum_congr; intro x3 hx3
  rw [rsum_const_mul]

/-! ## Goal CollisionCorrection: injective assignments as a signed partition sum.

The five set partitions of `freeVars = [1,3,2]` contribute weights
`+1, -1, -1, -1, +2`; point-wise this is exactly inclusion-exclusion over
the three possible collisions of the variables `1, 3, 2`. -/

theorem sound_DoubleBilling_CollisionCorrection : DoubleBilling.CollisionCorrection.Goal := by
  intro n db b
  simp [injective, collapsed, partitions, mobius, factorial, integrate, value, put, pattern]
  let P : Nat → Nat → Nat → Int := fun x1 x3 x2 =>
    db 0 (b 0) x1 * (db 0 (b 0) x1 * (db 1 x1 x2 * db 2 (b 0) x3))
  change rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 =>
      if ((x1 ≠ x3 ∧ x1 ≠ x2) ∧ x3 ≠ x2) then P x1 x3 x2 else 0))) =
    rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 => P x1 x3 x2))) +
      (-(rsum n (fun x1 => rsum n (fun x2 => P x1 x1 x2))) +
        (-(rsum n (fun x3 => rsum n (fun x1 => P x1 x3 x1))) +
          (-(rsum n (fun x1 => rsum n (fun x3 => P x1 x3 x3))) +
            2 * rsum n (fun x1 => P x1 x1 x1))))
  have hpoint : ∀ x1 x3 x2 : Nat,
      (if ((x1 ≠ x3 ∧ x1 ≠ x2) ∧ x3 ≠ x2) then P x1 x3 x2 else 0) =
        P x1 x3 x2 - (if x2 = x3 then P x1 x3 x2 else 0)
          - (if x2 = x1 then P x1 x3 x2 else 0)
          - (if x3 = x1 then P x1 x3 x2 else 0)
          + 2 * (if (x2 = x1 ∧ x3 = x1) then P x1 x3 x2 else 0) := by
    intro x1 x3 x2
    by_cases h13 : x1 = x3 <;> by_cases h12 : x1 = x2 <;>
      by_cases h32 : x3 = x2 <;> simp [h13, h12, h32, eq_comm] <;> omega
  rw [show rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 =>
      if ((x1 ≠ x3 ∧ x1 ≠ x2) ∧ x3 ≠ x2) then P x1 x3 x2 else 0))) =
      triple n (fun x1 x3 x2 =>
        P x1 x3 x2 - (if x2 = x3 then P x1 x3 x2 else 0)
          - (if x2 = x1 then P x1 x3 x2 else 0)
          - (if x3 = x1 then P x1 x3 x2 else 0)
          + 2 * (if (x2 = x1 ∧ x3 = x1) then P x1 x3 x2 else 0)) by
    change triple n (fun x1 x3 x2 =>
      if ((x1 ≠ x3 ∧ x1 ≠ x2) ∧ x3 ≠ x2) then P x1 x3 x2 else 0) = _
    unfold triple
    apply rsum_congr; intro x1 hx1
    apply rsum_congr; intro x3 hx3
    apply rsum_congr; intro x2 hx2
    exact hpoint x1 x3 x2]
  rw [triple_add, triple_sub, triple_sub, triple_sub, triple_const_mul]
  have h23 : triple n (fun x1 x3 x2 => if x2 = x3 then P x1 x3 x2 else 0) =
      rsum n (fun x1 => rsum n (fun x3 => P x1 x3 x3)) := by
    unfold triple
    apply rsum_congr; intro x1 hx1
    apply rsum_congr; intro x3 hx3
    exact rsum_pick n x3 (fun x2 => P x1 x3 x2) hx3
  have h21 : triple n (fun x1 x3 x2 => if x2 = x1 then P x1 x3 x2 else 0) =
      rsum n (fun x3 => rsum n (fun x1 => P x1 x3 x1)) := by
    unfold triple
    calc
      rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 => if x2 = x1 then P x1 x3 x2 else 0)))
          = rsum n (fun x3 => rsum n (fun x1 => rsum n (fun x2 => if x2 = x1 then P x1 x3 x2 else 0))) := by
            rw [rsum_comm]
      _ = rsum n (fun x3 => rsum n (fun x1 => P x1 x3 x1)) := by
            apply rsum_congr; intro x3 hx3
            apply rsum_congr; intro x1 hx1
            exact rsum_pick n x1 (fun x2 => P x1 x3 x2) hx1
  have h31 : triple n (fun x1 x3 x2 => if x3 = x1 then P x1 x3 x2 else 0) =
      rsum n (fun x1 => rsum n (fun x2 => P x1 x1 x2)) := by
    unfold triple
    apply rsum_congr; intro x1 hx1
    calc
      rsum n (fun x3 => rsum n (fun x2 => if x3 = x1 then P x1 x3 x2 else 0))
          = rsum n (fun x2 => rsum n (fun x3 => if x3 = x1 then P x1 x3 x2 else 0)) := by
            rw [rsum_comm]
      _ = rsum n (fun x2 => P x1 x1 x2) := by
            apply rsum_congr; intro x2 hx2
            exact rsum_pick n x1 (fun x3 => P x1 x3 x2) hx1
  have hAll : triple n (fun x1 x3 x2 => if (x2 = x1 ∧ x3 = x1) then P x1 x3 x2 else 0) =
      rsum n (fun x1 => P x1 x1 x1) := by
    unfold triple
    apply rsum_congr; intro x1 hx1
    calc
      rsum n (fun x3 => rsum n (fun x2 => if (x2 = x1 ∧ x3 = x1) then P x1 x3 x2 else 0))
          = rsum n (fun x3 => if x3 = x1 then P x1 x3 x3 else 0) := by
            apply rsum_congr; intro x3 hx3
            by_cases h : x3 = x1
            · subst x3
              simpa [true_and] using (rsum_pick n x1 (fun x2 => P x1 x1 x2) hx1)
            · simpa [h] using (rsum_zero_const n)
      _ = P x1 x1 x1 := by
            rw [rsum_pick n x1 (fun x3 => P x1 x3 x3) hx1]
  have hS0 : rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 => P x1 x3 x2))) =
      triple n P := rfl
  rw [hS0, h23, h21, h31, hAll]
  omega

end TinylambOpt.ResearchProofs.Atlas.Goal_DoubleBilling_CollisionCorrection
