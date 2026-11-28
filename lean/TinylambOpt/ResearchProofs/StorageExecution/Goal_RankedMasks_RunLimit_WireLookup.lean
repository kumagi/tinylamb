import TinylambOpt.ResearchProofs.SharedPairs.Pair_2b8349b28b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `RunLimit.WireLookup` — A rank packed into whole bytes decodes despite byte padding.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_RunLimit_WireLookup
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2b8349b28b.V1 (codeBits_bound fromLittle_append fromLittle_little get_pack_singleton width_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (count_succ decoder_all hiCount rank_bound)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.RunLimit

/-! `wireLookup` for `RunLimit.model`: the rank produced by `rank` lies below
the number of accepted words, hence fits the code bit width. Reading lane 0
of the byte-padded packed word recovers the rank, and the generic rank/unrank
inverse then rebuilds the bitmap. All supporting facts hold for every machine;
only the final theorem is instantiated at `RunLimit.model`. -/



/-! A rank is strictly below the number of accepted words of that length. -/

/-! Ranking then unranking recovers the bitmap, for any machine. -/

/-! Wire facts: packing a single rank then reading lane 0 returns the rank. -/





theorem sound_WireLookup : RunLimit.WireLookup.Goal := by
  intro q xs r hr
  have hbound := rank_bound model xs q r hr
  rw [get_pack_singleton _ _ (codeBits_bound model xs.length q r hbound)]
  exact decoder_all model q xs r hr

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_RunLimit_WireLookup
