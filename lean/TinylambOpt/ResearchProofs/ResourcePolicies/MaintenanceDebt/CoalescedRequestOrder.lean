import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4f528ae9c
import TinylambOpt.ResearchGoals.ResourcePolicies.MaintenanceDebt
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace Nov26.Proof_MaintenanceDebt_CoalescedRequestOrder
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4f528ae9c.V1 (eraseDups_append_eraseDups eraseDups_idem nodup_eraseDups nodup_eraseDups_id removeAll_eraseDups)
open TinylambOpt.ResearchGoals.ResourcePolicies.MaintenanceDebt CoalescedRequestOrder






theorem sound : Goal := by
  intro old a b
  simp only [queue]
  rw [← List.append_assoc]
  exact eraseDups_append_eraseDups (old ++ a) b
end Nov26.Proof_MaintenanceDebt_CoalescedRequestOrder
