import TinylambOpt.ResearchProofs.SharedPairs.Pair_ca11f368ab
import TinylambOpt.ResearchGoals.JitKernels.TierInvestment

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Soundness of "select the most profitable nonempty suffix to minimize total work": among
schedules that compile exactly once (cut strictly inside the trace), `bill t xs k` is the
common quantity `all-scalar work + compile` minus the realized net savings of the
compiled suffix, so comparing two candidate cuts is exactly comparing their suffix savings
in the opposite direction. A tier chooser may therefore pick the cut maximizing suffix
gain; SQL plan cost is minimized without simulating any schedule.
-/
namespace TinylambOpt.ResearchProofs.JitKernels.TierInvestment_SpecializeAtMaximumSuffixGain
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ca11f368ab.V1 (bill_eq sum_net sum_scalar_take_drop)
open TinylambOpt.ResearchGoals.JitKernels.TierInvestment




theorem sound : SpecializeAtMaximumSuffixGain.Goal := by
  intro t xs i j hi hj
  rw [← Int.ofNat_le, bill_eq t xs i hi, bill_eq t xs j hj]
  omega

end TinylambOpt.ResearchProofs.JitKernels.TierInvestment_SpecializeAtMaximumSuffixGain
