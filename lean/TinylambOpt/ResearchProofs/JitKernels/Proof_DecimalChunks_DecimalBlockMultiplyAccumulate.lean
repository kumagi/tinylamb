import TinylambOpt.ResearchProofs.SharedPairs.Pair_f8ac93e6cd
import TinylambOpt.ResearchGoals.JitKernels.DecimalChunks

/-!
Decimal parsing of a concatenated chunk equals independent parsing of each
chunk followed by one multiply-add merge: `magnitude (a ++ b)` equals
`magnitude a * 10^b.length + magnitude b`. The JIT may therefore parse fixed
ASCII blocks in parallel (one accumulator per block) and combine them with a
single constant scale, preserving the decoded decimal value.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.DecimalChunks_DecimalBlockMultiplyAccumulate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f8ac93e6cd.V1 (mag_fold)
open TinylambOpt.ResearchGoals.JitKernels.DecimalChunks


theorem sound : DecimalBlockMultiplyAccumulate.Goal := by
  intro a b
  unfold magnitude
  rw [List.foldl_append, mag_fold]
  rfl

end TinylambOpt.ResearchProofs.JitKernels.DecimalChunks_DecimalBlockMultiplyAccumulate
