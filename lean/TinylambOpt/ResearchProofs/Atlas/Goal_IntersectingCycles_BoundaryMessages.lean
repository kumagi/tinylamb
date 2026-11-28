import TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `IntersectingCycles.BoundaryMessages` — `∀ n db b, elimination pattern n db b =
  reference pattern n db b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! BoundaryMessages for `IntersectingCycles`: eliminating the free variables one
by one with boundary-only messages equals the reference join.  Truth was checked
first by exhaustive evaluation on small inputs (synthetic databases x bindings,
n = 1..3).  The argument below is generic: it works for every `Pattern`, hence
in particular for the intersecting-cycles pattern. -/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_IntersectingCycles_BoundaryMessages
open TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47.V1 (Respects elimination_eq_reference integrate_congr integrate_cons_singleton integrate_rotate integrate_snoc integrate_swap mem_partition_fst mem_partition_notp mem_partition_snd partition_filters probeDB product_eliminate product_fold_eliminate product_partition_get product_put_eq product_respects_eq put_comm_ne put_same respects_eliminate respects_msg respects_value rsum rsum_add rsum_congr rsum_const_mul rsum_mul_const rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.IntersectingCycles

/-! Truth check on small inputs before proving: sweep synthetic databases and
bindings for n = 1..3 and compare the two evaluations exactly. -/


#guard (List.range 60).all (fun seed =>
  (List.range 3).all (fun k =>
    let n := k + 1
    let b : Bind := fun v => (seed * (v + 1) + v) % n
    elimination pattern n (probeDB seed) b == reference pattern n (probeDB seed) b))

/-! Small finite-sum and integration toolkit. -/




















/-! Variable elimination. -/















theorem sound_IntersectingCycles_BoundaryMessages : BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference pattern n db b

end TinylambOpt.ResearchProofs.Atlas.Goal_IntersectingCycles_BoundaryMessages
