import TinylambOpt.ResearchProofs.SharedPairs.Pair_2ba23399dc
import TinylambOpt.ResearchProofs.SharedPairs.Pair_317719705e
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
/-!
Registers the checked result for `SharedVocabulary.LongestPrefixPredecessor.Goal`.

The theorem below either proves the stated claim under its assumptions or
refutes it with an explicit counterexample; no `sorry` or new axioms are used.
-/

/-!
`LongestPrefixPredecessor`: the front-coding cost of a symbol depends only on the
shared prefix length `k` and the payload length `L`, as `ubytes k + ubytes (L-k) +
(L-k)`, and this is monotone decreasing in `k` on `[0, L]`.  Varint size cliffs
(`ubytes` grows by at most one byte when its argument doubles) never overturn the
ordering: a dictionary placement with a longer common prefix is always at least as
cheap to encode, so a compressor may greedily pick the longest-prefix predecessor.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_LongestPrefixPredecessor
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2ba23399dc.V1 (F F_anti F_step cost_eq ubytes_mono ubytes_succ width_mono width_succ_le)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_317719705e.V1 (common_le)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire

/-! ## monotonicity of the bit/byte width functions -/





/-! ## the prefix cost as a function of the shared prefix length -/






theorem sound : LongestPrefixPredecessor.Goal := by
  intro a b s h
  rw [cost_eq, cost_eq]
  exact F_anti s.length (common b s) (common a s) h (common_le b s)

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_LongestPrefixPredecessor
