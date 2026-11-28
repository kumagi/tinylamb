import TinylambOpt.ResearchProofs.SharedPairs.Pair_6c3cc2facb
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
/-!
Registers the checked result for `SharedVocabulary.FrontCodePredecessorSufficiency.Goal`.

The theorem below either proves the stated claim under its assumptions or
refutes it with an explicit counterexample; no `sorry` or new axioms are used.
-/

/-!
`FrontCodePredecessorSufficiency`: decoding a front-coded dictionary entry only
needs the immediately preceding byte string: `expand prev (front prev s)` clips the
shared prefix off `prev` and appends the tail, which is exactly `s`, including the
empty-symbol and full-prefix cases.  A decoder may therefore store only `(prefix
length, suffix)` pairs against the previous entry instead of absolute offsets.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_FrontCodePredecessorSufficiency
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6c3cc2facb.V1 (common_cons take_common_eq)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire



theorem sound : FrontCodePredecessorSufficiency.Goal := by
  intro prev s
  show prev.take (common prev s) ++ s.drop (common prev s) = s
  rw [take_common_eq]
  exact List.take_append_drop (common prev s) s

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_FrontCodePredecessorSufficiency
