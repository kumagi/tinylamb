import TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `ReturnedItem.AnchoredChord` — `∀ n db b, reference pattern n db b = total n (fun y
  => db 2 (b 0) y * bridge n db 0 1 (b 0) y * bridge n db 2 3 y (b 0))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ReturnedItem_AnchoredChord
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V1 (rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_product rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReturnedItem
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)

/-! Self-contained finite-sum toolkit (integer vectors indexed by `Nat`). -/














theorem sound_ReturnedItem_AnchoredChord :
    ReturnedItem.AnchoredChord.Goal := by
  intro n db b
  unfold reference
  simp [integrate, ReturnedItem.pattern, value, put, bridge, total]
  change rsum n (fun x1 => rsum n (fun y => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 x1 y * (db 2 y x3 * (db 3 x3 (b 0) * db 2 (b 0) y)))))) =
    rsum n (fun y => db 2 (b 0) y *
      rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 y) *
      rsum n (fun x3 => db 2 y x3 * db 3 x3 (b 0)))
  -- Pin the shared item key (variable 2) as the outer summation.
  rw [rsum_comm n n (fun x1 y => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 x1 y * (db 2 y x3 * (db 3 x3 (b 0) * db 2 (b 0) y)))))]
  apply rsum_congr
  intro y _
  rw [show rsum n (fun x1 => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 x1 y * (db 2 y x3 * (db 3 x3 (b 0) * db 2 (b 0) y))))) =
      rsum n (fun x1 => rsum n (fun x3 =>
        (db 0 (b 0) x1 * db 1 x1 y) *
          ((db 2 y x3 * db 3 x3 (b 0)) * db 2 (b 0) y))) by
      apply rsum_congr
      intro x1 _
      apply rsum_congr
      intro x3 _
      ac_rfl]
  rw [rsum_product]
  rw [show rsum n (fun x3 => (db 2 y x3 * db 3 x3 (b 0)) * db 2 (b 0) y) =
      rsum n (fun x3 => db 2 y x3 * db 3 x3 (b 0)) * db 2 (b 0) y by
        exact rsum_mul_const n _ _]
  ac_rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_ReturnedItem_AnchoredChord
