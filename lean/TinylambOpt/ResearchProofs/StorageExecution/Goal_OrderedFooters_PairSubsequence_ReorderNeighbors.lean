import TinylambOpt.ResearchProofs.SharedPairs.Pair_b6f9b742c0
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `PairSubsequence.ReorderNeighbors` — Two neighboring states may be scheduled in
  reverse if they commute on their reachable values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_ReorderNeighbors
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b6f9b742c0.V1 (cross cross_append cross_cons zipIdx_shift)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence

-- The third component of `agg.reference xs` counts ordered pairs (i < j) with
-- xs[i] = 1 and xs[j] = 2.  Splitting a list in two adds exactly one cross
-- term, `count 1` of the left part times `count 2` of the right part.




theorem sound_ReorderNeighbors : PairSubsequence.ReorderNeighbors.Goal := by
  intro pre a b suf h
  have h3 : cross a + cross b + a.count 1 * b.count 2 =
      cross b + cross a + b.count 1 * a.count 2 := by
    simpa [agg, cross] using congrArg (fun t : Nat × Nat × Nat => t.2.2) h
  have hswap : a.count 1 * b.count 2 = b.count 1 * a.count 2 := by
    omega
  apply Prod.ext
  · simp [agg, List.count_append, Nat.add_assoc, Nat.add_left_comm]
  apply Prod.ext
  · simp [agg, List.count_append, Nat.add_assoc, Nat.add_left_comm]
  · change cross (pre ++ a ++ b ++ suf) = cross (pre ++ b ++ a ++ suf)
    simp [cross_append, List.count_append, Nat.mul_add,
      Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
    omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_ReorderNeighbors
