import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `SingleIsland.Ordinal` — Combinatorial rank equals position among accepted bitmaps.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_SingleIsland_Ordinal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (count_eq_filter_length count_succ filter_cons_words filter_false hiCount idxOf_cons_map legal_cons lowCount_eq_filter_length mem_words_of_length ordinal_generic rank_cons run_cons)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.SingleIsland

/-! The rank/ordinal correspondence is a property of any deterministic machine:
    ranks count legal words preceding the given word in lexicographic order.
    `SingleIsland.model` is one instance. -/













theorem sound_Ordinal : SingleIsland.Ordinal.Goal := by
  exact ordinal_generic SingleIsland.model

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_SingleIsland_Ordinal
