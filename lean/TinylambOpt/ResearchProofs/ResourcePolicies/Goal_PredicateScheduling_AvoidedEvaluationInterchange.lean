import TinylambOpt.ResearchProofs.SharedPairs.Pair_f48fa8c296
import TinylambOpt.ResearchGoals.ResourcePolicies.PredicateScheduling
set_option linter.unnecessarySimpa false
set_option linter.deprecated false
set_option linter.unusedVariables false
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.PredicateScheduling.AvoidedEvaluationInterchange.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_PredicateScheduling_AvoidedEvaluationInterchange
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f48fa8c296.V1 (sum_map_filter_add_not)
open TinylambOpt.ResearchGoals.ResourcePolicies.PredicateScheduling
open TinylambOpt.ResearchGoals.ResourcePolicies.PredicateScheduling.AvoidedEvaluationInterchange


theorem sound : Goal := by
  intro a b rest rs
  have hff : (rs.filter a.keep).filter b.keep = (rs.filter b.keep).filter a.keep := by
    rw [List.filter_filter, List.filter_filter]
    congr 1; funext r; simp [Bool.and_comm]
  simp only [work, saved]
  rw [hff]
  have ha := sum_map_filter_add_not a.cost b.keep rs
  have hb := sum_map_filter_add_not b.cost a.keep rs
  constructor <;> intro h <;> omega
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_PredicateScheduling_AvoidedEvaluationInterchange
