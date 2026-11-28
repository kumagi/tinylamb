import TinylambOpt.ResearchGoals.EngineBoundaries.PlanEnvelope
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1561e1719a

/-!
A cached or specialized plan needs the modeled validity conditions before it can serve a
SQL invocation.

Proved

- `ParetoPrune` — Remove a dominated candidate from a memo group without affecting the
  optimum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_PlanEnvelope_ParetoPrune
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1561e1719a.V1 (min_cons_of_le)

open TinylambOpt.ResearchGoals.EngineBoundaries.PlanEnvelope


theorem sound : ParetoPrune.Goal := by
  intro p q rest n g hcheap
  unfold best
  have hle : cost p n g ≤ cost q n g := by simpa [cheaper] using hcheap
  simpa using min_cons_of_le (cost p n g) (cost q n g) (List.map (fun r => cost r n g) rest) hle

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_PlanEnvelope_ParetoPrune
