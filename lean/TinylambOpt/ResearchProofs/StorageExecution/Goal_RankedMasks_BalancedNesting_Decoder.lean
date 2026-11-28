import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `BalancedNesting.Decoder` — Recreate every accepted bitmap from its compact code.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_BalancedNesting_Decoder
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (count_succ decoder_all hiCount rank_bound)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.BalancedNesting



/-! A rank is always strictly below the number of accepted words of that
length: the tail rank fits its own interval, and that interval is one of the
two disjoint intervals summed by `count`. -/

/-! Ranking then unranking recovers the bitmap: peeling one bit, the tail code
lies in the low interval when the bit is `false` and in the shifted high
interval when it is `true`. -/

theorem sound_Decoder : BalancedNesting.Decoder.Goal := by
  exact decoder_all model

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_BalancedNesting_Decoder
