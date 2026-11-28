import TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `FriendBridge.BidirectionalMeet` — `∀ n db b, reference pattern n db b = dot n
  (bridge n db 0 1 (b 0)) (fun u => bridge n db 2 3 u (b 4))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_FriendBridge_BidirectionalMeet
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V1 (rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_product rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.FriendBridge















theorem sound_FriendBridge_BidirectionalMeet : FriendBridge.BidirectionalMeet.Goal := by
  intro n db b
  simp [reference, integrate, pattern, value, put, bridge, dot, total]
  change rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * db 3 x3 (b 4)))))) =
    rsum n (fun i => (rsum n (fun k => db 0 (b 0) k * db 1 k i)) *
                      (rsum n (fun k => db 2 i k * db 3 k (b 4))))
  calc
    rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
        db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * db 3 x3 (b 4))))))
        = rsum n (fun x2 => rsum n (fun x1 => rsum n (fun x3 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * db 3 x3 (b 4)))))) := by
            exact rsum_comm n n (fun x1 x2 => rsum n (fun x3 =>
              db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * db 3 x3 (b 4)))))
    _ = rsum n (fun x2 => rsum n (fun x1 => rsum n (fun x3 =>
          (db 0 (b 0) x1 * db 1 x1 x2) * (db 2 x2 x3 * db 3 x3 (b 4))))) := by
            apply rsum_congr
            intro x2 hx2
            apply rsum_congr
            intro x1 hx1
            apply rsum_congr
            intro x3 hx3
            ac_rfl
    _ = rsum n (fun x2 => (rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 x2)) *
                           (rsum n (fun x3 => db 2 x2 x3 * db 3 x3 (b 4)))) := by
            apply rsum_congr
            intro x2 hx2
            exact rsum_product n n (fun x1 => db 0 (b 0) x1 * db 1 x1 x2)
                                   (fun x3 => db 2 x2 x3 * db 3 x3 (b 4))

end TinylambOpt.ResearchProofs.Atlas.Goal_FriendBridge_BidirectionalMeet
