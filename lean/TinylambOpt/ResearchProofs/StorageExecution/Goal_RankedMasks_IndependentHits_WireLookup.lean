import TinylambOpt.ResearchProofs.SharedPairs.Pair_2b8349b28b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `IndependentHits.WireLookup` — A rank packed into whole bytes decodes despite byte
  padding.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_IndependentHits_WireLookup
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2b8349b28b.V1 (codeBits_bound fromLittle_append fromLittle_little get_pack_singleton width_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (count_succ decoder_all hiCount rank_bound)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.IndependentHits

/-! `wireLookup` for `IndependentHits.model`: a rank packed into the minimal
word width is recovered byte-for-byte by `get`, and the decoder then inverts
it. The ranking/decoding facts are generic in the machine; only the final
theorem is instantiated at `IndependentHits.model`. -/



/-! A rank is strictly below the number of accepted words of that length. -/

/-! Ranking then unranking recovers the bitmap. -/

/-! Wire facts: packing a single rank then reading lane 0 returns the rank. -/





theorem sound_WireLookup : IndependentHits.WireLookup.Goal := by
  intro q xs r hr
  have hbound := rank_bound model xs q r hr
  rw [get_pack_singleton _ _ (codeBits_bound model xs.length q r hbound)]
  exact decoder_all model q xs r hr

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_IndependentHits_WireLookup
