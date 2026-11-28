import TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `CastOverlap.GramSquare` — `∀ n db b, reference pattern n db b = total n (fun x =>
  total n (fun y => (overlap n db 0 x y)^2))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CastOverlap_GramSquare
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943.V1 (rsum_comm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V1 (rsum rsum_congr rsum_const_mul rsum_mul_const rsum_product rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.CastOverlap

/-! Finite sums over `List.range`, the engine behind `integrate`/`total`/`dot`. -/














theorem sound_CastOverlap_GramSquare : CastOverlap.GramSquare.Goal := by
  intro n db b
  unfold reference
  simp [integrate, CastOverlap.pattern, value, put, overlap, dot, total]
  change rsum n (fun v2 => rsum n (fun v3 => rsum n (fun v0 => rsum n (fun v1 =>
      db 0 v0 v2 * (db 0 v1 v2 * (db 0 v1 v3 * db 0 v0 v3)))))) =
    rsum n (fun x => rsum n (fun y => (rsum n (fun k => db 0 x k * db 0 y k))^2))
  have hsq : ∀ X : Int, X ^ 2 = X * X := by intro X; grind
  simp only [hsq]
  have hexpand : ∀ x y : Nat,
      (rsum n (fun k => db 0 x k * db 0 y k)) * (rsum n (fun l => db 0 x l * db 0 y l)) =
        rsum n (fun k => rsum n (fun l =>
          (db 0 x k * db 0 y k) * (db 0 x l * db 0 y l))) := by
    intro x y
    rw [rsum_product]
  simp only [hexpand]
  let F : Nat → Nat → Nat → Nat → Int := fun x y k l =>
    (db 0 x k * db 0 y k) * (db 0 x l * db 0 y l)
  have hnorm : rsum n (fun v2 => rsum n (fun v3 => rsum n (fun v0 => rsum n (fun v1 =>
        db 0 v0 v2 * (db 0 v1 v2 * (db 0 v1 v3 * db 0 v0 v3)))))) =
      rsum n (fun v2 => rsum n (fun v3 => rsum n (fun v0 => rsum n (fun v1 =>
        F v0 v1 v2 v3)))) := by
    apply rsum_congr
    intro v2 hv2
    apply rsum_congr
    intro v3 hv3
    apply rsum_congr
    intro v0 hv0
    apply rsum_congr
    intro v1 hv1
    dsimp [F]
    ac_rfl
  rw [hnorm]
  change rsum n (fun k => rsum n (fun l => rsum n (fun x => rsum n (fun y =>
      F x y k l)))) =
    rsum n (fun x => rsum n (fun y => rsum n (fun k => rsum n (fun l =>
      F x y k l))))
  calc
    rsum n (fun k => rsum n (fun l => rsum n (fun x => rsum n (fun y => F x y k l))))
        = rsum n (fun k => rsum n (fun x => rsum n (fun l => rsum n (fun y => F x y k l)))) := by
            apply rsum_congr
            intro k hk
            exact rsum_comm n n (fun l x => rsum n (fun y => F x y k l))
    _ = rsum n (fun k => rsum n (fun x => rsum n (fun y => rsum n (fun l => F x y k l)))) := by
            apply rsum_congr
            intro k hk
            apply rsum_congr
            intro x hx
            exact rsum_comm n n (fun l y => F x y k l)
    _ = rsum n (fun x => rsum n (fun k => rsum n (fun y => rsum n (fun l => F x y k l)))) := by
            exact rsum_comm n n (fun k x => rsum n (fun y => rsum n (fun l => F x y k l)))
    _ = rsum n (fun x => rsum n (fun y => rsum n (fun k => rsum n (fun l => F x y k l)))) := by
            apply rsum_congr
            intro x hx
            exact rsum_comm n n (fun k y => rsum n (fun l => F x y k l))

end TinylambOpt.ResearchProofs.Atlas.Goal_CastOverlap_GramSquare
