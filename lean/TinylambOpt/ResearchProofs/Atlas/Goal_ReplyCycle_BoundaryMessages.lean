import TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `ReplyCycle.BoundaryMessages` — `∀ n db b, elimination pattern n db b = reference
  pattern n db b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! BoundaryMessages for `ReplyCycle`: eliminating the free variables one by
one with boundary-only messages equals the reference join.  Truth was checked
first by exhaustive evaluation on small inputs: n = 2 over all 81 databases on
the four relevant entries of relation 0 (values in {-1,0,1}) and all 16
bindings, with zero mismatches.  The argument below is generic: it works for
every `Pattern`, hence in particular for the `ReplyCycle` four-cycle. -/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ReplyCycle_BoundaryMessages
open TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47.V1 (Respects elimination_eq_reference integrate_congr integrate_cons_singleton integrate_rotate integrate_snoc integrate_swap mem_partition_fst mem_partition_notp mem_partition_snd partition_filters product_eliminate product_fold_eliminate product_partition_get product_put_eq product_respects_eq put_comm_ne put_same respects_eliminate respects_msg respects_value rsum rsum_add rsum_congr rsum_const_mul rsum_mul_const rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle

/-! Small finite-sum and integration toolkit. -/




















/-! Variable elimination. -/















theorem sound_ReplyCycle_BoundaryMessages : ReplyCycle.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference pattern n db b

end TinylambOpt.ResearchProofs.Atlas.Goal_ReplyCycle_BoundaryMessages
