import TinylambOpt.ResearchProofs.SharedPairs.Pair_ca11f368ab
import TinylambOpt.ResearchGoals.JitKernels.TierInvestment

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Soundness of "pay for a compiled suffix exactly when its realized savings cover one
compilation": for any cut strictly inside the trace, `bill t xs cut` equals the all-scalar
work plus one compile charge minus the realized net savings of the compiled suffix, while
`bill t xs xs.length` is exactly the all-scalar work. Cancelling the common all-scalar
work leaves `compile ≤ Σ net` — the tier-up decision is an exact bookkeeping identity.
This lets a JIT tier chooser admit compilation by comparing one compile charge against
measured per-batch savings, with no margin term.
-/
namespace TinylambOpt.ResearchProofs.JitKernels.TierInvestment_SuffixReturnTierUp
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ca11f368ab.V1 (bill_eq sum_net sum_scalar_take_drop)
open TinylambOpt.ResearchGoals.JitKernels.TierInvestment




theorem sound : SuffixReturnTierUp.Goal := by
  intro t xs cut hcut
  have h1 := bill_eq t xs cut hcut
  have h2 : (bill t xs xs.length : Int) = ((xs.map (scalar t)).sum : Int) := by
    unfold bill
    rw [if_neg (Nat.lt_irrefl _)]
    simp
  rw [← Int.ofNat_le, h1, h2]
  omega

end TinylambOpt.ResearchProofs.JitKernels.TierInvestment_SuffixReturnTierUp
