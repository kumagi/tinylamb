import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Proved

- `DrainCredits` — A credit-limited writer can drain the pending response in a finite
  list of writes.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_DrainCredits
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem sound : DrainCredits.Goal := by
  intro q credits
  change (credits.foldl drain q).pending.isEmpty = decide (q.pending.length ≤ credits.sum)
  rw [isEmpty_eq, drain_pending_length]
  rcases q with ⟨s,p⟩
  simp only [Queue.pending]
  by_cases hp : p.length ≤ credits.sum
  · simp [hp, Nat.sub_eq_zero_iff_le.mpr hp]
  · have hlen : p.length - credits.sum ≠ 0 := by omega
    simp [hp, hlen]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_DrainCredits
