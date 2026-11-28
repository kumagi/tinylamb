import TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `OrderSupplier.SharedDestination` — `∀ n db b, reference pattern n db b = total n
  (fun z => total n (fun y => bridge n db 0 1 (b 0) y * db 2 y z) * bridge n db 1 2
  (b 0) z)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_OrderSupplier_SharedDestination
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V1 (rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_product rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.OrderSupplier















theorem sound_OrderSupplier_SharedDestination : OrderSupplier.SharedDestination.Goal := by
  intro n db b
  simp [reference, integrate, pattern, value, put, bridge, total]
  change rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x4 => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * (db 1 (b 0) x4 * db 2 x4 x3))))))) =
    rsum n (fun z => (rsum n (fun y => (rsum n (fun k => db 0 (b 0) k * db 1 k y)) * db 2 y z)) *
                      (rsum n (fun j => db 1 (b 0) j * db 2 j z)))
  calc
    rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x4 => rsum n (fun x3 =>
        db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * (db 1 (b 0) x4 * db 2 x4 x3)))))))
        = rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * (db 1 (b 0) x4 * db 2 x4 x3))))))) := by
            apply rsum_congr; intro x1 hx1
            apply rsum_congr; intro x2 hx2
            rw [rsum_comm]
    _ = rsum n (fun x2 => rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x4 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * (db 1 (b 0) x4 * db 2 x4 x3))))))) := by
            rw [rsum_comm]
    _ = rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x1 => rsum n (fun x4 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * (db 1 (b 0) x4 * db 2 x4 x3))))))) := by
            apply rsum_congr; intro x2 hx2
            rw [rsum_comm]
    _ = rsum n (fun x3 => rsum n (fun x2 => rsum n (fun x1 => rsum n (fun x4 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * (db 1 (b 0) x4 * db 2 x4 x3))))))) := by
            rw [rsum_comm]
    _ = rsum n (fun x3 => rsum n (fun x2 => rsum n (fun x1 => rsum n (fun x4 =>
          (db 2 x2 x3 * (db 0 (b 0) x1 * db 1 x1 x2)) * (db 1 (b 0) x4 * db 2 x4 x3))))) := by
            apply rsum_congr; intro x3 hx3
            apply rsum_congr; intro x2 hx2
            apply rsum_congr; intro x1 hx1
            apply rsum_congr; intro x4 hx4
            ac_rfl
    _ = rsum n (fun x3 => rsum n (fun x2 => rsum n (fun x1 =>
          (db 2 x2 x3 * (db 0 (b 0) x1 * db 1 x1 x2))) *
          (rsum n (fun x4 => db 1 (b 0) x4 * db 2 x4 x3)))) := by
            apply rsum_congr; intro x3 hx3
            apply rsum_congr; intro x2 hx2
            rw [rsum_product]
    _ = rsum n (fun x3 => rsum n (fun x2 =>
          (db 2 x2 x3 * rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 x2)) *
          (rsum n (fun x4 => db 1 (b 0) x4 * db 2 x4 x3)))) := by
            apply rsum_congr; intro x3 hx3
            apply rsum_congr; intro x2 hx2
            rw [rsum_const_mul]
    _ = rsum n (fun x3 => (rsum n (fun x2 =>
          db 2 x2 x3 * rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 x2))) *
          (rsum n (fun x4 => db 1 (b 0) x4 * db 2 x4 x3))) := by
            apply rsum_congr; intro x3 hx3
            rw [rsum_mul_const]
    _ = rsum n (fun z => (rsum n (fun y => (rsum n (fun k => db 0 (b 0) k * db 1 k y)) * db 2 y z)) *
          (rsum n (fun j => db 1 (b 0) j * db 2 j z))) := by
            apply rsum_congr; intro z hz
            have h : (rsum n (fun x2 => db 2 x2 z * rsum n (fun x1 =>
                db 0 (b 0) x1 * db 1 x1 x2))) =
                (rsum n (fun y => (rsum n (fun k => db 0 (b 0) k * db 1 k y)) * db 2 y z)) := by
              apply rsum_congr; intro y hy
              exact Int.mul_comm _ _
            rw [h]

end TinylambOpt.ResearchProofs.Atlas.Goal_OrderSupplier_SharedDestination
