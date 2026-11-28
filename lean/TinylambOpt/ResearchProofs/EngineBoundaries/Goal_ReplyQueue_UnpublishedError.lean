import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Proved

- `UnpublishedError` — If no current-reply byte escaped, a failed response can be
  replaced exactly.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_UnpublishedError
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem sound : UnpublishedError.Goal := by
  intro past older reply err n hn
  have hdrop : (older ++ reply).drop n = older.drop n ++ reply := List.drop_append_of_le_length hn
  have htake : (older ++ reply).take n = older.take n := List.take_append_of_le_length hn
  simp [start, drain, append, retract, stream, hdrop, htake]
  rw [← List.append_assoc, List.take_append_drop]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_UnpublishedError
