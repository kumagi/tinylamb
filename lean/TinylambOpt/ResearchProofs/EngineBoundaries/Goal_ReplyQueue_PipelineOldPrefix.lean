import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Proved

- `PipelineOldPrefix` — Before the first new byte is exposed, sending the old prefix
  may overlap response assembly.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_PipelineOldPrefix
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem sound : PipelineOldPrefix.Goal := by
  intro past older chunks n hn
  rw [foldl_append_eq, foldl_append_eq]
  simp [drain, List.take_append_of_le_length hn, List.drop_append_of_le_length hn]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_PipelineOldPrefix
