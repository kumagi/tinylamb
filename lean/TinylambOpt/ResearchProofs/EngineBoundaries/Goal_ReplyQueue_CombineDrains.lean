import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Proved

- `CombineDrains` — A burst of short writes is observationally one write with the
  combined quota.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_CombineDrains
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem sound : CombineDrains.Goal := by
  intro q a b
  rcases q with ⟨s,p⟩
  simpa [drain] using take_drop_append a b p

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_CombineDrains
