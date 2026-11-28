import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Proved

- `PreserveBytes` — Compaction after a partial write preserves the final byte stream.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_PreserveBytes
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem sound : PreserveBytes.Goal := by
  intro q n
  rcases q with ⟨s,p⟩
  simp [drain, stream, List.take_append_drop, List.append_assoc]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_PreserveBytes
