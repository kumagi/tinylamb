import TinylambOpt.ResearchProofs.SharedPairs.Pair_f48fa8c296
import TinylambOpt.ResearchGoals.ResourcePolicies.PredicateScheduling
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace Nov26.Proof_PredicateScheduling_AvoidedEvaluationInterchange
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
end Nov26.Proof_PredicateScheduling_AvoidedEvaluationInterchange
