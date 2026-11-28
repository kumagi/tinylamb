import TinylambOpt.ResearchProofs.SharedPairs.Pair_4609812e01
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `BitOccupancy.TreeReduce` — Merge an arbitrary spill tree without visiting the raw
  rows again.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_TreeReduce
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4609812e01.V1 (foldl_or stitch_agg)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BitOccupancy

-- Folding `a ||| 2^(x%64)` accumulates an OR of all the observed bits, so an
-- arbitrary starting mask is simply OR-ed with the mask obtained from 0.


private theorem treeReduce_of_stitch {σ : Type} (f : Fold σ) (h : stitch f) : treeReduce f := by
  intro t
  induction t with
  | leaf xs => rfl
  | node a b iha ihb =>
      change f.join (rootState f a) (rootState f b) = f.reference (plain a ++ plain b)
      rw [iha, ihb, h]

-- Sanity checks on small inputs before relying on the proof.
#eval (agg.join (agg.reference [1, 2, 65]) (agg.reference [2, 130, 3]) ==
  agg.reference ([1, 2, 65] ++ [2, 130, 3]))
#eval (rootState agg (Tree.node (Tree.leaf [1, 2]) (Tree.node (Tree.leaf [65]) (Tree.leaf [1, 3]))) ==
  agg.reference (plain (Tree.node (Tree.leaf [1, 2]) (Tree.node (Tree.leaf [65]) (Tree.leaf [1, 3])))))
#guard agg.join (agg.reference [1, 2, 65]) (agg.reference [2, 130, 3]) ==
  agg.reference ([1, 2, 65] ++ [2, 130, 3])

theorem sound_TreeReduce : BitOccupancy.TreeReduce.Goal := by
  exact treeReduce_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_TreeReduce
