import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
import TinylambOpt.ResearchProofs.SharedPairs.Sig_9a11e654ff

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `BalancedNesting.PrefixRange` — Accepted completions of a fixed bitmap prefix occupy
  a contiguous interval of ranks.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_BalancedNesting_PrefixRange
open TinylambOpt.ResearchProofs.SharedPairs.Sig_9a11e654ff.V1 (prefixRange_generic)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (count_succ descend_bound filter_false hiCount unrank_any_cons unrank_total)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.BalancedNesting

/-! Truth check on small inputs (n, q < 8, all prefixes and in-range ranks),
    confirmed by `#eval` / `native_decide`: true. -/








theorem sound_PrefixRange : BalancedNesting.PrefixRange.Goal := by
  exact prefixRange_generic model

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_BalancedNesting_PrefixRange
