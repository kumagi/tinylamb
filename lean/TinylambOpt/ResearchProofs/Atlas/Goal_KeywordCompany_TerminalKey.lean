import TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `KeywordCompany.TerminalKey` — `∀ n db b, reference pattern n db b = dot n (bridge n
  db 0 2 (b 0)) (bridge n db 1 3 (b 0))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_KeywordCompany_TerminalKey
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V1 (rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_product rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.KeywordCompany















theorem sound_KeywordCompany_TerminalKey : KeywordCompany.TerminalKey.Goal := by
  intro n db b
  simp [reference, integrate, pattern, value, put, bridge, dot, total]
  change rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 (b 0) x2 * (db 2 x1 x3 * db 3 x2 x3))))) =
    rsum n (fun t => (rsum n (fun k => db 0 (b 0) k * db 2 k t)) *
                      (rsum n (fun k => db 1 (b 0) k * db 3 k t)))
  calc
    rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
        db 0 (b 0) x1 * (db 1 (b 0) x2 * (db 2 x1 x3 * db 3 x2 x3)))))
        = rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 =>
          db 0 (b 0) x1 * (db 1 (b 0) x2 * (db 2 x1 x3 * db 3 x2 x3))))) := by
            apply rsum_congr; intro x1 hx1; rw [rsum_comm]
    _ = rsum n (fun x3 => rsum n (fun x1 => rsum n (fun x2 =>
          db 0 (b 0) x1 * (db 1 (b 0) x2 * (db 2 x1 x3 * db 3 x2 x3))))) := by
          rw [rsum_comm]
    _ = rsum n (fun x3 => rsum n (fun x1 => rsum n (fun x2 =>
          (db 0 (b 0) x1 * db 2 x1 x3) * (db 1 (b 0) x2 * db 3 x2 x3)))) := by
          apply rsum_congr; intro x3 h3
          apply rsum_congr; intro x1 h1
          apply rsum_congr; intro x2 h2
          ac_rfl
    _ = rsum n (fun x3 => (rsum n (fun x1 => db 0 (b 0) x1 * db 2 x1 x3)) *
                           (rsum n (fun x2 => db 1 (b 0) x2 * db 3 x2 x3))) := by
          apply rsum_congr; intro x3 h3; rw [rsum_product]

end TinylambOpt.ResearchProofs.Atlas.Goal_KeywordCompany_TerminalKey
