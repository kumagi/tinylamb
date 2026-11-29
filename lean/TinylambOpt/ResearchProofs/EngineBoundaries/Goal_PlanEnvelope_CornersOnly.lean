import TinylambOpt.ResearchGoals.EngineBoundaries.PlanEnvelope
import TinylambOpt.ResearchProofs.SharedPairs.Sig_f097bc15a9

/-!
A cached or specialized plan needs the modeled validity conditions before it can serve a
SQL invocation.

Refuted by counterexample

- `CornersOnly` — Four corners alone certify a rectangle even across spill transitions.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_PlanEnvelope_CornersOnly
open TinylambOpt.ResearchProofs.SharedPairs.Sig_f097bc15a9.V1 (cost_add)

open TinylambOpt.ResearchGoals.EngineBoundaries.PlanEnvelope


theorem refute : ¬ CornersOnly.Goal := by
  intro h
  let p : Plan := ⟨0,0,8,1⟩
  let q : Plan := ⟨2,0,4,2⟩
  have hcorners : [0,1].all (fun r => [0,8].all (cheaper p q r)) := by native_decide
  have hh := h p q 0 1 0 8 1 4 (by decide) (by decide) (by decide) (by decide) hcorners
  have hbad : ¬ cheaper p q 1 4 := by native_decide
  exact hbad hh

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_PlanEnvelope_CornersOnly
