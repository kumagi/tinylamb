import TinylambOpt.ResearchProofs.SharedPairs.Pair_dee3cb1d42
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `MovieCredits.CollisionCorrection` — `∀ n db b, injective pattern n db b =
  ((partitions pattern.freeVars).map (fun bs => mobius bs * collapsed pattern n db b
  bs)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! CollisionCorrection for `MovieCredits`: the injective (all-distinct) join
equals the signed sum over equality-block collapses. The five set partitions
of `freeVars = [2,3,1]` contribute weights `+1,-1,-1,-1,+2`, i.e. pointwise
inclusion-exclusion on the three equality relations of the variables. -/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_MovieCredits_CollisionCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dee3cb1d42.V1 (rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_ite_eq rsum_neg rsum_pick rsum_sub rsum_succ rsum_zero rsum_zero_const)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.MovieCredits

/-! ## Finite sum helpers (Std only). -/


private def triple (n : Nat) (f : Nat → Nat → Nat → Int) : Int :=
  rsum n (fun a => rsum n (fun bb => rsum n (fun c => f a bb c)))












private theorem triple_add (n : Nat) (f g : Nat → Nat → Nat → Int) :
    triple n (fun a bb c => f a bb c + g a bb c) =
      triple n f + triple n g := by
  unfold triple
  rw [← rsum_add]
  apply rsum_congr; intro a ha
  rw [← rsum_add]
  apply rsum_congr; intro bb hbb
  rw [rsum_add]

private theorem triple_sub (n : Nat) (f g : Nat → Nat → Nat → Int) :
    triple n (fun a bb c => f a bb c - g a bb c) =
      triple n f - triple n g := by
  unfold triple
  rw [← rsum_sub]
  apply rsum_congr; intro a ha
  rw [← rsum_sub]
  apply rsum_congr; intro bb hbb
  rw [rsum_sub]

private theorem triple_const_mul (n : Nat) (k : Int) (f : Nat → Nat → Nat → Int) :
    triple n (fun a bb c => k * f a bb c) = k * triple n f := by
  unfold triple
  rw [← rsum_const_mul]
  apply rsum_congr; intro a ha
  rw [← rsum_const_mul]
  apply rsum_congr; intro bb hbb
  rw [rsum_const_mul]

/-! ## Goal CollisionCorrection: injective assignments as a signed partition sum. -/

theorem sound_MovieCredits_CollisionCorrection : MovieCredits.CollisionCorrection.Goal := by
  intro n db b
  simp [injective, collapsed, partitions, mobius, factorial, integrate, value, put, pattern]
  let P : Nat → Nat → Nat → Int := fun a bb c => db 0 c a * (db 1 a bb * db 2 bb c)
  change rsum n (fun a => rsum n (fun bb => rsum n (fun c =>
      if ((a ≠ bb ∧ a ≠ c) ∧ bb ≠ c) then P a bb c else 0))) =
    rsum n (fun a => rsum n (fun bb => rsum n (fun c => P a bb c))) +
      (-(rsum n (fun a => rsum n (fun c => P a a c))) +
        (-(rsum n (fun bb => rsum n (fun a => P a bb a))) +
          (-(rsum n (fun a => rsum n (fun bb => P a bb bb))) +
            2 * rsum n (fun a => P a a a))))
  have hpoint : ∀ a bb c : Nat,
      (if ((a ≠ bb ∧ a ≠ c) ∧ bb ≠ c) then P a bb c else 0) =
        P a bb c - (if bb = a then P a bb c else 0)
          - (if c = a then P a bb c else 0)
          - (if c = bb then P a bb c else 0)
          + 2 * (if (bb = a ∧ c = a) then P a bb c else 0) := by
    intro a bb c
    by_cases hab : a = bb <;> by_cases hac : a = c <;>
      by_cases hbc : bb = c <;> simp [hab, hac, hbc, eq_comm] <;> omega
  rw [show rsum n (fun a => rsum n (fun bb => rsum n (fun c =>
      if ((a ≠ bb ∧ a ≠ c) ∧ bb ≠ c) then P a bb c else 0))) =
      triple n (fun a bb c =>
        P a bb c - (if bb = a then P a bb c else 0)
          - (if c = a then P a bb c else 0)
          - (if c = bb then P a bb c else 0)
          + 2 * (if (bb = a ∧ c = a) then P a bb c else 0)) by
    change triple n (fun a bb c =>
      if ((a ≠ bb ∧ a ≠ c) ∧ bb ≠ c) then P a bb c else 0) = _
    unfold triple
    apply rsum_congr; intro a ha
    apply rsum_congr; intro bb hbb
    apply rsum_congr; intro c hc
    exact hpoint a bb c]
  rw [triple_add, triple_sub, triple_sub, triple_sub, triple_const_mul]
  have hba : triple n (fun a bb c => if bb = a then P a bb c else 0) =
      rsum n (fun a => rsum n (fun c => P a a c)) := by
    unfold triple
    apply rsum_congr; intro a ha
    calc
      rsum n (fun bb => rsum n (fun c => if bb = a then P a bb c else 0))
          = rsum n (fun bb => if bb = a then rsum n (fun c => P a a c) else 0) := by
            apply rsum_congr; intro bb hbb
            by_cases h : bb = a
            · subst bb; simp
            · simpa [h] using (rsum_zero_const n)
      _ = rsum n (fun c => P a a c) := by
            rw [rsum_pick n a (fun _ => rsum n (fun c => P a a c)) ha]
  have hca : triple n (fun a bb c => if c = a then P a bb c else 0) =
      rsum n (fun bb => rsum n (fun a => P a bb a)) := by
    unfold triple
    calc
      rsum n (fun a => rsum n (fun bb => rsum n (fun c => if c = a then P a bb c else 0)))
          = rsum n (fun bb => rsum n (fun a => rsum n (fun c => if c = a then P a bb c else 0))) := by
            rw [rsum_comm]
      _ = rsum n (fun bb => rsum n (fun a => P a bb a)) := by
            apply rsum_congr; intro bb hbb
            apply rsum_congr; intro a ha
            exact rsum_pick n a (fun c => P a bb c) ha
  have hcb : triple n (fun a bb c => if c = bb then P a bb c else 0) =
      rsum n (fun a => rsum n (fun bb => P a bb bb)) := by
    unfold triple
    apply rsum_congr; intro a ha
    apply rsum_congr; intro bb hbb
    exact rsum_pick n bb (fun c => P a bb c) hbb
  have hall : triple n (fun a bb c => if (bb = a ∧ c = a) then P a bb c else 0) =
      rsum n (fun a => P a a a) := by
    unfold triple
    apply rsum_congr; intro a ha
    calc
      rsum n (fun bb => rsum n (fun c => if (bb = a ∧ c = a) then P a bb c else 0))
          = rsum n (fun bb => if bb = a then P a a a else 0) := by
            apply rsum_congr; intro bb hbb
            by_cases h : bb = a
            · subst bb
              simpa [true_and] using (rsum_pick n a (fun c => P a a c) ha)
            · simpa [h] using (rsum_zero_const n)
      _ = P a a a := by
            rw [rsum_pick n a (fun _ => P a a a) ha]
  have hS0 : rsum n (fun a => rsum n (fun bb => rsum n (fun c => P a bb c))) =
      triple n P := rfl
  rw [hS0, hba, hca, hcb, hall]
  omega

end TinylambOpt.ResearchProofs.Atlas.Goal_MovieCredits_CollisionCorrection
