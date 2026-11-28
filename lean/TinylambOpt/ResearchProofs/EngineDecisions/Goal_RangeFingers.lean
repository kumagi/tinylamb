import TinylambOpt.ResearchProofs.SharedPairs.Pair_c2e00e3522
import TinylambOpt.ResearchGoals.EngineDecisions.Executor

/-!
These models compare concrete implementation choices in planning, execution,
concurrency, or recovery against their stated observable contracts.

Proved

- `RangeFingers` — An ordered probe morsel can replace repeated lower/upper bounds by
  two fingers, producing exact equal ranges within a linear comparison budget.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.EngineDecisions.Exec_RangeFingers
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c2e00e3522.V1 (Downward downward_le downward_lt filter_take head_pairwise seek_spec suffix_pairwise sweep_cons_eq sweep_correct)

open TinylambOpt.ResearchGoals.EngineDecisions.Executor.RangeFingers










theorem sound : Goal := by
  intro left right hl hr
  have H := sweep_correct right hr left hl 0 0 right right
    ⟨[], by simp, rfl, by intro x hx y hy; cases hy⟩
    ⟨[], by simp, rfl, by intro x hx y hy; cases hy⟩
  refine ⟨H.1, ?_⟩
  show (sweep 0 0 left right right).2 ≤ 2 * (left.length + right.length)
  omega

end TinylambOpt.ResearchProofs.EngineDecisions.Exec_RangeFingers
