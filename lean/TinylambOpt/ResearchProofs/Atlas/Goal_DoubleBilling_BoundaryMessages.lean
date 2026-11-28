import TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `DoubleBilling.BoundaryMessages` — `∀ n db b, elimination pattern n db b = reference
  pattern n db b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! BoundaryMessages for `DoubleBilling`: eliminating the free variables one by
one with boundary-only messages equals the reference join.  Truth was checked
first on small inputs (200 synthetic databases x bindings, n = 1..4).  The
argument below is generic: it works for every `Pattern`, hence in particular
for the `DoubleBilling` pattern with its duplicated edge. -/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_DoubleBilling_BoundaryMessages
open TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47.V1 (Respects elimination_eq_reference integrate_congr integrate_cons_singleton integrate_rotate integrate_snoc integrate_swap mem_partition_fst mem_partition_notp mem_partition_snd partition_filters probeDB product_eliminate product_fold_eliminate product_partition_get product_put_eq product_respects_eq put_comm_ne put_same respects_eliminate respects_msg respects_value rsum rsum_add rsum_congr rsum_const_mul rsum_mul_const rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.DoubleBilling

/-! Truth check on small inputs before proving: sweep several synthetic databases
and bindings for n = 1..4 and compare the two evaluations exactly. -/


#guard (List.range 200).all (fun seed =>
  (List.range 4).all (fun k =>
    let n := k + 1
    let b : Bind := fun v => (seed * (v + 1) + v) % n
    elimination pattern n (probeDB seed) b == reference pattern n (probeDB seed) b))

/-! Small finite-sum and integration toolkit. -/




















/-! Variable elimination. -/















theorem sound_DoubleBilling_BoundaryMessages : BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference pattern n db b

end TinylambOpt.ResearchProofs.Atlas.Goal_DoubleBilling_BoundaryMessages
