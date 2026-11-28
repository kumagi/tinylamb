import TinylambOpt.ResearchProofs.SharedPairs.Pair_29ff177e6c
import TinylambOpt.ResearchGoals.Atlas.PlanSearch

/-!
The SQL optimizer can prune or reorganize its plan search only under the relevant
ordering and cost assumptions.

Proved

- `PredicateOrder.DeferredPass` — `∀ c tests rows, actual (tests ++ [(c,fun _ =>
  true)]) rows ≤ actual ((c,fun _ => true)::tests) rows`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PredicateOrder_DeferredPass
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29ff177e6c.V1 (actual_append filter_true_rows survivors survivors_cons)

open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.PredicateOrder





theorem sound_PredicateOrder_DeferredPass : PredicateOrder.DeferredPass.Goal := by
  intro c tests rows
  have hleft : actual (tests ++ [(c, fun _ => true)]) rows =
      actual tests rows + c * (survivors tests rows).length := by
    rw [actual_append]
    simp [actual, survivors]
  have hright : actual ((c, fun _ => true) :: tests) rows =
      c * rows.length + actual tests rows := by
    simp [actual, filter_true_rows]
  rw [hleft, hright]
  have hlen : (survivors tests rows).length ≤ rows.length := by
    unfold survivors
    exact List.length_filter_le _ _
  have hmul : c * (survivors tests rows).length ≤ c * rows.length :=
    Nat.mul_le_mul_left c hlen
  omega

end TinylambOpt.ResearchProofs.Atlas.Goal_PredicateOrder_DeferredPass
