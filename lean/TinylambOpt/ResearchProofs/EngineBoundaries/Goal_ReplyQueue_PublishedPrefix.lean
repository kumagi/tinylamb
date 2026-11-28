import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Proved

- `PublishedPrefix` — The observable residue of a failed reply is exactly the prefix
  already sent.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_PublishedPrefix
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem sound : PublishedPrefix.Goal := by
  intro past older reply err n
  by_cases hn : n ≤ older.length
  · have hdrop : (older ++ reply).drop n = older.drop n ++ reply := List.drop_append_of_le_length hn
    have htake : (older ++ reply).take n = older.take n := List.take_append_of_le_length hn
    have hzero : n - older.length = 0 := by omega
    simp [start, drain, append, retract, stream, hdrop, htake, hzero]
    rw [← List.append_assoc, List.take_append_drop]
  · have hge : older.length ≤ n := by omega
    have htakeolder : older.take n = older := take_all older n hge
    have htake : (older ++ reply).take n = older ++ reply.take (n - older.length) := by
      rw [List.take_append, htakeolder]
    have hdropolder : older.drop n = [] := drop_all older n hge
    have hdrop : (older ++ reply).drop n = reply.drop (n - older.length) := by
      rw [List.drop_append, hdropolder]
      simp
    have hzero : older.length - n = 0 := by omega
    simp [start, drain, append, retract, stream, htake, hdrop, hzero, List.append_assoc]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_PublishedPrefix
