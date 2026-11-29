import TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2
import TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_9284712b9c
open TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.LineBoundary

namespace V1
theorem gc_line_closed : GcClosed reader := by
  intro q b hq
  change (if b == 13 then 1 else if q == 1 && b == 10 then 2 else 0) < 3
  split
  · omega
  · split
    · omega
    · omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_9284712b9c
