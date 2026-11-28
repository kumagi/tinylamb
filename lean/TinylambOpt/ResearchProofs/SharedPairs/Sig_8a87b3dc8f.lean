import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8a87b3dc8f
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
theorem gc_decimalmod_closed : GcClosed DecimalMod.reader := by
  intro q b hq
  have hq8 : q < 8 := by simpa [DecimalMod.reader] using hq
  change (if q == 7 || b < 48 || 57 < b then 7 else (10 * q + b - 48) % 7) < 8
  split
  · omega
  · have hm := Nat.mod_lt (10 * q + b - 48) (by decide : 0 < 7)
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8a87b3dc8f
