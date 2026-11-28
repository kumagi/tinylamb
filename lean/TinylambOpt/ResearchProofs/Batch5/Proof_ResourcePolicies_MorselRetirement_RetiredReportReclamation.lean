import TinylambOpt.ResearchProofs.SharedPairs.Pair_adb9d556a1
import Std
import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.MorselRetirement.Goal_RetiredReportReclamation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_adb9d556a1.V1 (flatMap_lookup_eq_on lookup_filter_eq lookup_isSome_of_readyIds_mem readyIds_cons readyIds_filter_eq_of_le readyIds_mem_ge readyIds_nil_of_none)

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement


/-!
Discarding reports below the retired frontier does not change future output: lookups for ids at or above the frontier are unaffected by filtering lower ids.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement








theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement.RetiredReportReclamation.Goal := by
  intro rs start count
  unfold emit
  rw [readyIds_filter_eq_of_le rs start start count (by omega)]
  apply flatMap_lookup_eq_on
  intro i hi
  apply lookup_filter_eq
  apply readyIds_mem_ge
  exact hi
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.MorselRetirement.Goal_RetiredReportReclamation
