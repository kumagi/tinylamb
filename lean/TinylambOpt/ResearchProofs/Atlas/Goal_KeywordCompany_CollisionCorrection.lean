import TinylambOpt.ResearchProofs.SharedPairs.Pair_dee3cb1d42
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `KeywordCompany.CollisionCorrection` — `∀ n db b, injective pattern n db b =
  ((partitions pattern.freeVars).map (fun bs => mobius bs * collapsed pattern n db b
  bs)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_KeywordCompany_CollisionCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dee3cb1d42.V1 (rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_ite_eq rsum_neg rsum_pick rsum_sub rsum_succ rsum_zero rsum_zero_const triple triple_add triple_const_mul triple_sub)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.KeywordCompany

/-! ## Finite sum helpers (Std only). -/

















/-! ## Goal CollisionCorrection: injective assignments as a signed partition sum. -/

theorem sound_KeywordCompany_CollisionCorrection : KeywordCompany.CollisionCorrection.Goal := by
  intro n db b
  simp [injective, collapsed, partitions, mobius, factorial, integrate, value, put, pattern]
  let P : Nat → Nat → Nat → Int := fun x1 x2 x3 =>
    db 0 (b 0) x1 * (db 1 (b 0) x2 * (db 2 x1 x3 * db 3 x2 x3))
  change rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
      if ((x1 ≠ x2 ∧ x1 ≠ x3) ∧ x2 ≠ x3) then P x1 x2 x3 else 0))) =
    rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => P x1 x2 x3))) +
      (-(rsum n (fun x1 => rsum n (fun x3 => P x1 x1 x3))) +
        (-(rsum n (fun x2 => rsum n (fun x1 => P x1 x2 x1))) +
          (-(rsum n (fun x1 => rsum n (fun x2 => P x1 x2 x2))) +
            2 * rsum n (fun x1 => P x1 x1 x1))))
  have hpoint : ∀ x1 x2 x3 : Nat,
      (if ((x1 ≠ x2 ∧ x1 ≠ x3) ∧ x2 ≠ x3) then P x1 x2 x3 else 0) =
        P x1 x2 x3 - (if x2 = x1 then P x1 x2 x3 else 0)
          - (if x3 = x1 then P x1 x2 x3 else 0)
          - (if x3 = x2 then P x1 x2 x3 else 0)
          + 2 * (if (x2 = x1 ∧ x3 = x1) then P x1 x2 x3 else 0) := by
    intro x1 x2 x3
    by_cases h12 : x1 = x2 <;> by_cases h13 : x1 = x3 <;>
      by_cases h23 : x2 = x3 <;> simp [h12, h13, h23, eq_comm] <;> omega
  rw [show rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
      if ((x1 ≠ x2 ∧ x1 ≠ x3) ∧ x2 ≠ x3) then P x1 x2 x3 else 0))) =
      triple n (fun x1 x2 x3 =>
        P x1 x2 x3 - (if x2 = x1 then P x1 x2 x3 else 0)
          - (if x3 = x1 then P x1 x2 x3 else 0)
          - (if x3 = x2 then P x1 x2 x3 else 0)
          + 2 * (if (x2 = x1 ∧ x3 = x1) then P x1 x2 x3 else 0)) by
    change triple n (fun x1 x2 x3 =>
      if ((x1 ≠ x2 ∧ x1 ≠ x3) ∧ x2 ≠ x3) then P x1 x2 x3 else 0) = _
    unfold triple
    apply rsum_congr; intro x1 hx1
    apply rsum_congr; intro x2 hx2
    apply rsum_congr; intro x3 hx3
    exact hpoint x1 x2 x3]
  rw [triple_add, triple_sub, triple_sub, triple_sub, triple_const_mul]
  have h12 : triple n (fun x1 x2 x3 => if x2 = x1 then P x1 x2 x3 else 0) =
      rsum n (fun x1 => rsum n (fun x3 => P x1 x1 x3)) := by
    unfold triple
    apply rsum_congr; intro x1 hx1
    calc
      rsum n (fun x2 => rsum n (fun x3 => if x2 = x1 then P x1 x2 x3 else 0))
          = rsum n (fun x2 => if x2 = x1 then rsum n (fun x3 => P x1 x1 x3) else 0) := by
            apply rsum_congr; intro x2 hx2
            by_cases h : x2 = x1
            · subst x2; simp
            · simpa [h] using (rsum_zero_const n)
      _ = rsum n (fun x3 => P x1 x1 x3) := by
            rw [rsum_pick n x1 (fun _ => rsum n (fun x3 => P x1 x1 x3)) hx1]
  have h13 : triple n (fun x1 x2 x3 => if x3 = x1 then P x1 x2 x3 else 0) =
      rsum n (fun x2 => rsum n (fun x1 => P x1 x2 x1)) := by
    unfold triple
    calc
      rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => if x3 = x1 then P x1 x2 x3 else 0)))
          = rsum n (fun x2 => rsum n (fun x1 => rsum n (fun x3 => if x3 = x1 then P x1 x2 x3 else 0))) := by
            rw [rsum_comm]
      _ = rsum n (fun x2 => rsum n (fun x1 => P x1 x2 x1)) := by
            apply rsum_congr; intro x2 hx2
            apply rsum_congr; intro x1 hx1
            exact rsum_pick n x1 (fun x3 => P x1 x2 x3) hx1
  have h23 : triple n (fun x1 x2 x3 => if x3 = x2 then P x1 x2 x3 else 0) =
      rsum n (fun x1 => rsum n (fun x2 => P x1 x2 x2)) := by
    unfold triple
    apply rsum_congr; intro x1 hx1
    apply rsum_congr; intro x2 hx2
    exact rsum_pick n x2 (fun x3 => P x1 x2 x3) hx2
  have h123 : triple n (fun x1 x2 x3 => if (x2 = x1 ∧ x3 = x1) then P x1 x2 x3 else 0) =
      rsum n (fun x1 => P x1 x1 x1) := by
    unfold triple
    apply rsum_congr; intro x1 hx1
    calc
      rsum n (fun x2 => rsum n (fun x3 => if (x2 = x1 ∧ x3 = x1) then P x1 x2 x3 else 0))
          = rsum n (fun x2 => if x2 = x1 then P x1 x1 x1 else 0) := by
            apply rsum_congr; intro x2 hx2
            by_cases h : x2 = x1
            · subst x2
              simpa [true_and] using (rsum_pick n x1 (fun x3 => P x1 x1 x3) hx1)
            · simpa [h] using (rsum_zero_const n)
      _ = P x1 x1 x1 := by
            rw [rsum_pick n x1 (fun _ => P x1 x1 x1) hx1]
  have hS0 : rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => P x1 x2 x3))) =
      triple n P := rfl
  rw [hS0, h12, h13, h23, h123]
  omega

end TinylambOpt.ResearchProofs.Atlas.Goal_KeywordCompany_CollisionCorrection
