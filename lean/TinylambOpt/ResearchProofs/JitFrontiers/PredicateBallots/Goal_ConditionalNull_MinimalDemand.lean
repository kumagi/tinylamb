import TinylambOpt.ResearchProofs.JitFrontiers.PredicateBallots.Common_PredicateBallots
import TinylambOpt.ResearchProofs.JitFrontiers.PredicateBallots.Lanes_PredicateBallots

/-!
Vector predicates use lane masks to carry the SQL truth or selection state into later
operators.

Proved

- `ConditionalNull.MinimalDemand` — Every requested RHS lane has two possible RHS tags that
  change its observable result.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitFrontiers.PredicateBallots.Goal_ConditionalNull_MinimalDemand

open TinylambOpt.ResearchGoals.JitFrontiers.PredicateBallots
open TinylambOpt.ResearchProofs.JitFrontiers.PredicateBallots.Common
open TinylambOpt.ResearchProofs.JitFrontiers.PredicateBallots.Lanes

theorem sound : ConditionalNull.MinimalDemand.Goal := by
  apply minimalDemand_of
  intro a ha i hi
  have h1 := congrArg (fun w : W => w.getLsbD i) ha.1
  have h2 := congrArg (fun w : W => w.getLsbD i) ha.2.1
  have h3 := congrArg (fun w : W => w.getLsbD i) ha.2.2
  simp [BitVec.getLsbD_and] at h1 h2 h3
  simp [ConditionalNull.test, lane, zeros_getLsbD, BitVec.getLsbD_or, BitVec.getLsbD_not, hi]
  by_cases hy : a.yes.getLsbD i <;> by_cases hn : a.nul.getLsbD i <;> by_cases he : a.err.getLsbD i <;>
    simp_all <;> decide

end TinylambOpt.ResearchProofs.JitFrontiers.PredicateBallots.Goal_ConditionalNull_MinimalDemand
