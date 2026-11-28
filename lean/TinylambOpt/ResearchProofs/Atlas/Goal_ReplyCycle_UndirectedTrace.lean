import TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `ReplyCycle.UndirectedTrace` — `∀ n db b, (∀ i < n, ∀ j < n, db 0 i j = db 0 j i) →
  reference pattern n db b = total n (fun i => total n (fun j => (bridge n db 0 0 i
  j)^2))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ReplyCycle_UndirectedTrace
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943.V1 (rsum_comm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V1 (rsum rsum_congr rsum_const_mul rsum_mul_const rsum_product rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total)

/-! Finite sums over `List.range`, the engine behind `integrate`/`total`/`bridge`. -/














/-! Reorder four summed variables from `(a,b,c,d)` to `(d,b,a,c)`. -/

private theorem rsum_rotate4 (n : Nat) (f : Nat → Nat → Nat → Nat → Int) :
    rsum n (fun a => rsum n (fun b => rsum n (fun c => rsum n (fun d => f a b c d)))) =
      rsum n (fun d => rsum n (fun a => rsum n (fun b => rsum n (fun c => f a b c d)))) := by
  calc
    rsum n (fun a => rsum n (fun b => rsum n (fun c => rsum n (fun d => f a b c d))))
        = rsum n (fun a => rsum n (fun b => rsum n (fun d => rsum n (fun c => f a b c d)))) := by
            apply rsum_congr; intro a ha
            apply rsum_congr; intro b hb
            exact rsum_comm n n (fun c d => f a b c d)
    _ = rsum n (fun a => rsum n (fun d => rsum n (fun b => rsum n (fun c => f a b c d)))) := by
            apply rsum_congr; intro a ha
            exact rsum_comm n n (fun b d => rsum n (fun c => f a b c d))
    _ = rsum n (fun d => rsum n (fun a => rsum n (fun b => rsum n (fun c => f a b c d)))) :=
            rsum_comm n n (fun a d => rsum n (fun b => rsum n (fun c => f a b c d)))

private theorem rsum_rotateSwap4 (n : Nat) (f : Nat → Nat → Nat → Nat → Int) :
    rsum n (fun a => rsum n (fun b => rsum n (fun c => rsum n (fun d => f a b c d)))) =
      rsum n (fun d => rsum n (fun b => rsum n (fun a => rsum n (fun c => f a b c d)))) := by
  rw [rsum_rotate4]
  apply rsum_congr
  intro d hd
  exact rsum_comm n n (fun a b => rsum n (fun c => f a b c d))

theorem sound_ReplyCycle_UndirectedTrace : ReplyCycle.UndirectedTrace.Goal := by
  intro n db b hsym
  simp [reference, integrate, ReplyCycle.pattern, value, put, bridge, total]
  change rsum n (fun v1 => rsum n (fun v2 => rsum n (fun v3 => rsum n (fun v0 =>
      db 0 v0 v1 * (db 0 v1 v2 * (db 0 v2 v3 * db 0 v3 v0)))))) =
    rsum n (fun i => rsum n (fun j => (rsum n (fun k => db 0 i k * db 0 k j)) ^ 2))
  have hsq : ∀ X : Int, X ^ 2 = X * X := by intro X; grind
  simp only [hsq]
  have hexpand : ∀ i j : Nat,
      (rsum n (fun k => db 0 i k * db 0 k j)) * (rsum n (fun l => db 0 i l * db 0 l j)) =
        rsum n (fun k => rsum n (fun l =>
          (db 0 i k * db 0 k j) * (db 0 i l * db 0 l j))) := by
    intro i j
    rw [rsum_product]
  simp only [hexpand]
  have hrot := rsum_rotateSwap4 n (fun v1 v2 v3 v0 =>
    db 0 v0 v1 * (db 0 v1 v2 * (db 0 v2 v3 * db 0 v3 v0)))
  rw [hrot]
  apply rsum_congr
  intro i hi
  apply rsum_congr
  intro j hj
  apply rsum_congr
  intro k hk
  apply rsum_congr
  intro l hl
  rw [hsym j hj l hl, hsym l hl i hi]
  ac_rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_ReplyCycle_UndirectedTrace
