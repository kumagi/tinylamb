import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Proved

- `Backpressure` — A writable callback can honor a queue high-water mark using just
  remaining unsent bytes.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_Backpressure
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem sound : Backpressure.Goal := by
  intro q n bs limit
  rcases q with ⟨s,p⟩
  simp [append, drain]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_Backpressure
