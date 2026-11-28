import TinylambOpt.ResearchProofs.SharedPairs.Pair_75ffd03d83
import TinylambOpt.ResearchGoals.ResourcePolicies.ConnectionFlow

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ConnectionFlow_PipelinedReplyFifo
open TinylambOpt.ResearchProofs.SharedPairs.Pair_75ffd03d83.V1 (rem_flatten)
open TinylambOpt.ResearchGoals.ResourcePolicies.ConnectionFlow


/-- Appending a pipelined SQL reply `b` behind a partially written reply `a`
preserves FIFO order: as long as only `n ≤ |a|` bytes have been sent, the
unwritten stream is the rest of `a` followed by all of `b` (including its
ReadyForQuery suffix). -/
theorem sound : PipelinedReplyFifo.Goal := by
  intro a b n hn
  rw [rem_flatten (a ++ b) n, rem_flatten a n, List.flatten_append, List.drop_append]
  rw [Nat.sub_eq_zero_of_le hn, List.drop_zero]

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ConnectionFlow_PipelinedReplyFifo
