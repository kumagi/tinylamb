import TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

/-!
Sending query replies in batches must preserve the modeled order and delivery state.

Refuted by counterexample

- `StaleCheckpoint` — Aggressive: reuse the original saved older-byte count after a
  short write.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_StaleCheckpoint
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041.V1 (drain_pending_length drop_all foldl_append_eq isEmpty_eq take_all take_drop_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue







theorem refute : ¬ StaleCheckpoint.Goal := by
  intro h
  have hh := h [1] [10] [20] 1 (by decide)
  have hbad : ¬ stream (retract (drain (start [1] [10] [20]) 1) 2) = [1] ++ [10] := by native_decide
  exact hbad hh

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_ReplyQueue_StaleCheckpoint
