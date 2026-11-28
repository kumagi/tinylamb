import TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `ChannelBridge.TripleOverlap` — `∀ n db b, reference pattern n db b = total n (fun y
  => overlap n db 0 (b 0) y * overlap n db 1 (b 0) y * overlap n db 2 (b 0) y)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ChannelBridge_TripleOverlap
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943.V1 (integrate_congr integrate_cons_singleton integrate_perm integrate_rotate integrate_snoc integrate_swap put_comm_ne put_same put_self rsum rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_product rsum_succ sum_add sum_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)

/-! Finite sums over `List.range`, the engine behind `integrate`/`total`/`dot`. -/














/-! Reordering the independent integrations. -/










private theorem rsum_three_factor (n : Nat) (f g h : Nat → Int) :
    rsum n (fun i => rsum n (fun j => rsum n (fun k => f i * (g j * h k)))) =
      rsum n f * rsum n g * rsum n h := by
  calc
    rsum n (fun i => rsum n (fun j => rsum n (fun k => f i * (g j * h k))))
        = rsum n (fun i => f i * rsum n (fun j => rsum n (fun k => g j * h k))) := by
          apply rsum_congr
          intro i _
          rw [show rsum n (fun j => rsum n (fun k => f i * (g j * h k))) =
              rsum n (fun j => f i * rsum n (fun k => g j * h k)) by
                apply rsum_congr
                intro j _
                exact rsum_const_mul n (f i) (fun k => g j * h k)]
          exact rsum_const_mul n (f i) (fun j => rsum n (fun k => g j * h k))
    _ = rsum n (fun i => f i * (rsum n g * rsum n h)) := by
          apply rsum_congr
          intro i _
          rw [rsum_product]
    _ = rsum n f * (rsum n g * rsum n h) := rsum_mul_const n _ _
    _ = rsum n f * rsum n g * rsum n h := by ac_rfl

theorem sound_ChannelBridge_TripleOverlap : ChannelBridge.TripleOverlap.Goal := by
  intro n db b
  unfold reference
  have hperm : ChannelBridge.pattern.freeVars.Perm [1, 2, 3, 4] := by
    change [2, 3, 4, 1].Perm [1, 2, 3, 4]
    exact (List.Perm.cons 2 (List.Perm.cons 3 (List.Perm.swap 1 4 []))).trans
      ((List.Perm.cons 2 (List.Perm.swap 1 3 [4])).trans
        (List.Perm.swap 1 2 [3, 4]))
  rw [integrate_perm n hperm b]
  simp [integrate, ChannelBridge.pattern, value, put, overlap, dot, total]
  change rsum n (fun y => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
      db 0 (b 0) x2 * (db 0 y x2 * (db 1 (b 0) x3 *
        (db 1 y x3 * (db 2 (b 0) x4 * db 2 y x4)))))))) =
    rsum n (fun y => rsum n (fun x2 => db 0 (b 0) x2 * db 0 y x2) *
      rsum n (fun x3 => db 1 (b 0) x3 * db 1 y x3) *
      rsum n (fun x4 => db 2 (b 0) x4 * db 2 y x4))
  apply rsum_congr
  intro y _
  rw [show rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
      db 0 (b 0) x2 * (db 0 y x2 * (db 1 (b 0) x3 *
        (db 1 y x3 * (db 2 (b 0) x4 * db 2 y x4))))))) =
      rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
        (db 0 (b 0) x2 * db 0 y x2) *
          ((db 1 (b 0) x3 * db 1 y x3) * (db 2 (b 0) x4 * db 2 y x4))))) by
        apply rsum_congr; intro x2 _
        apply rsum_congr; intro x3 _
        apply rsum_congr; intro x4 _
        ac_rfl]
  rw [rsum_three_factor]

end TinylambOpt.ResearchProofs.Atlas.Goal_ChannelBridge_TripleOverlap
