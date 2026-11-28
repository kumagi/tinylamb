import TinylambOpt.ResearchProofs.SharedPairs.Pair_dee3cb1d42
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `HubWithChords.ChordComponents` — `∀ n db b, let arm := fun (x a d e : Nat) => total
  n (fun i => db a x i * dot n (db e i) (db d x)) reference pattern n db b = total n
  (fun x => arm x 0 1 5 * arm x 2 3 6 * total n (db 4 x))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_HubWithChords_ChordComponents
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dee3cb1d42.V1 (rsum_congr rsum_mul_const)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943.V1 (integrate_congr integrate_perm integrate_swap put_comm_ne put_same put_self rsum rsum_comm rsum_succ sum_add sum_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.HubWithChords
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)

/-! Self-contained finite-sum toolkit (integer vectors indexed by `Nat`). -/










private theorem rsum_const_mul (n : Nat) (c : Int) (f : Nat → Int) :
    rsum n (fun i => c * f i) = c * rsum n f := sum_mul_left (List.range n) c f



private theorem rsum_product (n m : Nat) (f g : Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i * g j)) = rsum n f * rsum m g := by
  calc
    rsum n (fun i => rsum m (fun j => f i * g j))
        = rsum n (fun i => f i * rsum m g) := by
            apply rsum_congr
            intro i _
            exact rsum_const_mul m (f i) g
    _ = rsum n f * rsum m g := rsum_mul_const n f (rsum m g)







private theorem rsum_pull_four (n : Nat) (F : Nat → Nat → Nat → Nat → Int) (c : Int) :
    rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e * c)))) =
      rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e)))) * c := by
  rw [show rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e * c)))) =
      rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e) * c))) by
        apply rsum_congr; intro a _
        apply rsum_congr; intro b _
        apply rsum_congr; intro d _
        exact rsum_mul_const n (fun e => F a b d e) c]
  rw [show rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e) * c))) =
      rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e)) * c)) by
        apply rsum_congr; intro a _
        apply rsum_congr; intro b _
        exact rsum_mul_const n (fun d => rsum n (fun e => F a b d e)) c]
  rw [show rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e)) * c)) =
      rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e))) * c) by
        apply rsum_congr; intro a _
        exact rsum_mul_const n (fun b => rsum n (fun d => rsum n (fun e => F a b d e))) c]
  exact rsum_mul_const n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun e => F a b d e)))) c

/-! Five independent summations grouped as two internal pairs and a singleton. -/
private theorem rsum_prod_blocks (n : Nat) (A B : Nat → Nat → Int) (C : Nat → Int) :
    rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 => rsum n (fun x5 =>
        A x1 x2 * (B x3 x4 * C x5)))))) =
    (rsum n (fun x1 => rsum n (fun x2 => A x1 x2))) *
      (rsum n (fun x3 => rsum n (fun x4 => B x3 x4))) * rsum n C := by
  calc
    rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 => rsum n (fun x5 =>
        A x1 x2 * (B x3 x4 * C x5))))))
        = rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
            (A x1 x2 * B x3 x4) * rsum n C)))) := by
              apply rsum_congr; intro x1 _
              apply rsum_congr; intro x2 _
              apply rsum_congr; intro x3 _
              apply rsum_congr; intro x4 _
              rw [show rsum n (fun x5 => A x1 x2 * (B x3 x4 * C x5)) =
                  rsum n (fun x5 => (A x1 x2 * B x3 x4) * C x5) by
                    apply rsum_congr; intro x5 _; ac_rfl]
              exact rsum_const_mul n (A x1 x2 * B x3 x4) C
    _ = rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
            A x1 x2 * B x3 x4)))) * rsum n C := by
          exact rsum_pull_four n (fun x1 x2 x3 x4 => A x1 x2 * B x3 x4) (rsum n C)
    _ = rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 => rsum n (fun x4 =>
            A x1 x2 * B x3 x4)))) * rsum n C := by
          congr 1
          apply rsum_congr; intro x1 _
          rw [rsum_comm n n (fun x2 x3 => rsum n (fun x4 => A x1 x2 * B x3 x4))]
    _ = rsum n (fun x1 => rsum n (fun x3 =>
          rsum n (fun x2 => A x1 x2) * rsum n (fun x4 => B x3 x4))) * rsum n C := by
          congr 1
          apply rsum_congr; intro x1 _
          apply rsum_congr; intro x3 _
          rw [rsum_product n n (fun x2 => A x1 x2) (fun x4 => B x3 x4)]
    _ = (rsum n (fun x1 => rsum n (fun x2 => A x1 x2))) *
        (rsum n (fun x3 => rsum n (fun x4 => B x3 x4))) * rsum n C := by
          congr 1
          rw [rsum_product n n (fun x1 => rsum n (fun x2 => A x1 x2))
            (fun x3 => rsum n (fun x4 => B x3 x4))]

theorem sound_HubWithChords_ChordComponents : HubWithChords.ChordComponents.Goal := by
  intro n db b
  unfold reference
  have hperm : HubWithChords.pattern.freeVars.Perm [0, 1, 2, 3, 4, 5] := by native_decide
  rw [integrate_perm n hperm b]
  simp [integrate, HubWithChords.pattern, value, put, dot, total]
  change rsum n (fun x0 => rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
      rsum n (fun x4 => rsum n (fun x5 =>
        db 0 x0 x1 * (db 1 x0 x2 * (db 2 x0 x3 * (db 3 x0 x4 *
          (db 4 x0 x5 * (db 5 x1 x2 * db 6 x3 x4))))))))))) =
    rsum n (fun x0 =>
      (rsum n (fun i => db 0 x0 i * rsum n (fun j => db 5 i j * db 1 x0 j))) *
      (rsum n (fun i => db 2 x0 i * rsum n (fun j => db 6 i j * db 3 x0 j))) *
      rsum n (fun y => db 4 x0 y))
  apply rsum_congr
  intro x0 _
  rw [show rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
        rsum n (fun x5 => db 0 x0 x1 * (db 1 x0 x2 * (db 2 x0 x3 * (db 3 x0 x4 *
          (db 4 x0 x5 * (db 5 x1 x2 * db 6 x3 x4)))))))))) =
      rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
        rsum n (fun x5 =>
          (db 0 x0 x1 * (db 5 x1 x2 * db 1 x0 x2)) *
            ((db 2 x0 x3 * (db 6 x3 x4 * db 3 x0 x4)) * db 4 x0 x5)))))) by
        apply rsum_congr; intro x1 _
        apply rsum_congr; intro x2 _
        apply rsum_congr; intro x3 _
        apply rsum_congr; intro x4 _
        apply rsum_congr; intro x5 _
        ac_rfl]
  rw [rsum_prod_blocks n
    (fun x1 x2 => db 0 x0 x1 * (db 5 x1 x2 * db 1 x0 x2))
    (fun x3 x4 => db 2 x0 x3 * (db 6 x3 x4 * db 3 x0 x4))
    (fun x5 => db 4 x0 x5)]
  have hA : rsum n (fun x1 => rsum n (fun x2 => db 0 x0 x1 * (db 5 x1 x2 * db 1 x0 x2))) =
      rsum n (fun i => db 0 x0 i * rsum n (fun j => db 5 i j * db 1 x0 j)) := by
    apply rsum_congr; intro i _
    exact rsum_const_mul n (db 0 x0 i) (fun j => db 5 i j * db 1 x0 j)
  have hB : rsum n (fun x3 => rsum n (fun x4 => db 2 x0 x3 * (db 6 x3 x4 * db 3 x0 x4))) =
      rsum n (fun i => db 2 x0 i * rsum n (fun j => db 6 i j * db 3 x0 j)) := by
    apply rsum_congr; intro i _
    exact rsum_const_mul n (db 2 x0 i) (fun j => db 6 i j * db 3 x0 j)
  rw [hA, hB]

end TinylambOpt.ResearchProofs.Atlas.Goal_HubWithChords_ChordComponents
