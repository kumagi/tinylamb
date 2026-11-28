import TinylambOpt.ResearchProofs.SharedPairs.Pair_7167765382
import TinylambOpt.ResearchGoals.SqlFetchWithTies

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ef00d592fb
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7167765382.V1 (boolEqFalse boolNe intCmp_eq intCmp_gt intCmp_lt intCmp_swap)
open TinylambOpt.ResearchGoals.SqlFetchWithTies
open List

namespace V1
theorem beqLtTrue {o : Ordering} (h : (o == Ordering.lt) = true) : o = Ordering.lt := by
  cases o <;> simp_all (config := {decide := true})

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ef00d592fb
