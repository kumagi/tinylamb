import TinylambOpt.ResearchProofs.SharedPairs.Pair_9011cf8a19
import TinylambOpt.ResearchProofs.SharedPairs.Pair_64b971049f
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `PairSubsequence.TreeReduce` — Merge an arbitrary spill tree without visiting the raw
  rows again.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_TreeReduce
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9011cf8a19.V1 (treeReduce_of_stitch)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_64b971049f.V1 (cross cross_append cross_cons cross_nil stitch_agg zipIdx_shift)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence

-- The third component of `agg.reference xs` counts pairs (i < j) with
-- xs[i] = 1 and xs[j] = 2.  We use this recursive formulation to prove
-- that the join splits a concatenation into within-part counts plus the
-- cross term `count 1 a * count 2 b` (i.e. `stitch agg` holds).







-- Sanity checks on small inputs before relying on the proof.
#eval (agg.join (agg.reference [1, 2, 1]) (agg.reference [2, 1, 2]) ==
  agg.reference ([1, 2, 1] ++ [2, 1, 2]))
#eval (rootState agg (Tree.node (Tree.leaf [1, 2]) (Tree.node (Tree.leaf [2]) (Tree.leaf [1, 2]))) ==
  agg.reference (plain (Tree.node (Tree.leaf [1, 2]) (Tree.node (Tree.leaf [2]) (Tree.leaf [1, 2])))))
#guard agg.join (agg.reference [1, 2, 1]) (agg.reference [2, 1, 2]) ==
  agg.reference ([1, 2, 1] ++ [2, 1, 2])
#guard rootState agg (Tree.node (Tree.leaf [1, 2]) (Tree.node (Tree.leaf [2]) (Tree.leaf [1, 2]))) ==
  agg.reference (plain (Tree.node (Tree.leaf [1, 2]) (Tree.node (Tree.leaf [2]) (Tree.leaf [1, 2]))))

theorem sound_TreeReduce : PairSubsequence.TreeReduce.Goal := by
  exact treeReduce_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_TreeReduce
