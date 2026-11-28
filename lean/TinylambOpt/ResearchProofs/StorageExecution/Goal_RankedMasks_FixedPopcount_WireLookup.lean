import TinylambOpt.ResearchProofs.SharedPairs.Pair_9d9f8e0b06
import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
import TinylambOpt.ResearchProofs.Compression.Wire

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `FixedPopcount.WireLookup` — A rank packed into whole bytes decodes despite byte
  padding.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_FixedPopcount_WireLookup
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9d9f8e0b06.V1 (decoder_generic get_pack_single lt_two_pow_width rank_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (count_succ hiCount rank_cons)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.FixedPopcount

/-! A rank produced by `rank` always fits the code width derived from `count`,
so the byte-padded wire round trip is the identity on that rank.  Combined
with injectivity of `unrank` (a generic property of the rank/unrank pair),
this proves the goal. -/








theorem sound_WireLookup : WireLookup.Goal := by
  intro q xs r hr
  have hbound := rank_bound model q xs r hr
  have hdec := decoder_generic model q xs r hr
  have hget : TinylambOpt.ResearchGoals.Compression.Wire.get
      (pack (codeBits model xs.length q) [r]) (codeBits model xs.length q) 0 = r := by
    apply get_pack_single
    dsimp [codeBits]
    have hlt := lt_two_pow_width (count model xs.length q - 1)
    omega
  rw [hget]
  exact hdec

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_FixedPopcount_WireLookup
