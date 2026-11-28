import TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `CountryReturn.BoundaryMessages` — `∀ n db b, elimination pattern n db b = reference
  pattern n db b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! BoundaryMessages for `CountryReturn`: eliminating the free variables one by
one with boundary-only messages equals the reference join.  Truth was checked
first by exhaustive evaluation on small inputs (n = 2, all databases on the 12
relevant entries over {0,1} and over {-1,1}, and all bindings of the five
variables to values < 2).  The argument below is generic: it works for every
`Pattern`, hence in particular for the `CountryReturn` pattern. -/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CountryReturn_BoundaryMessages
open TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47.V1 (Respects elimination_eq_reference integrate_congr integrate_cons_singleton integrate_rotate integrate_snoc integrate_swap mem_partition_fst mem_partition_notp mem_partition_snd partition_filters product_eliminate product_fold_eliminate product_partition_get product_put_eq product_respects_eq put_comm_ne put_same respects_eliminate respects_msg respects_value rsum rsum_add rsum_congr rsum_const_mul rsum_mul_const rsum_succ sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.CountryReturn

/-! Finite truth check. -/

private def listsLen {α : Type} [Zero α] : Nat → List α → List (List α)
  | 0, _ => [[]]
  | k + 1, vs => (listsLen k vs).flatMap (fun l => vs.map (fun v => l ++ [v]))

private def mkDB (n : Nat) (l : List Int) : DB :=
  fun r x y => l.getD (r * (n * n) + x * n + y) 0

private def mkBind (l : List Nat) : Bind := fun v => l.getD v 0

private def exhaustive (n : Nat) (vals : List Int) : Bool :=
  let dbs := (listsLen (3 * n * n) vals).map (mkDB n)
  let binds := (listsLen 5 (List.range n)).map mkBind
  dbs.all (fun db => binds.all (fun b =>
    elimination pattern n db b == reference pattern n db b))

private theorem check_binary : exhaustive 2 [0, 1] = true := by native_decide
private theorem check_signed : exhaustive 2 [-1, 1] = true := by native_decide

/-! Small finite-sum and integration toolkit. -/




















/-! Variable elimination. -/















theorem sound_CountryReturn_BoundaryMessages : CountryReturn.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference pattern n db b

end TinylambOpt.ResearchProofs.Atlas.Goal_CountryReturn_BoundaryMessages
