import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Proved

- `DelayEnqueue` — Moving enqueue past an already capped write is safe if that write
  cannot reach new bytes.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_DelayEnqueue
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem sound : DelayEnqueue.Goal := by
  intro q bs n hn
  rcases q with ⟨s,p⟩
  simp only [append, drain]
  rw [List.take_append_of_le_length hn, List.drop_append_of_le_length hn]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_DelayEnqueue
