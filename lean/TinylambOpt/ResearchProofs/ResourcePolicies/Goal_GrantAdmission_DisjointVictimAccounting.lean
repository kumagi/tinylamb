import TinylambOpt.ResearchProofs.SharedPairs.Pair_6a0240acfe
import TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission
set_option linter.unnecessarySimpa false
set_option linter.deprecated false
set_option linter.unusedVariables false
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission.DisjointVictimAccounting.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_GrantAdmission_DisjointVictimAccounting
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6a0240acfe.V1 (nodup_eraseDups_id)
open TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission DisjointVictimAccounting


theorem sound : Goal := by
  intro a b bytes ha hb hdisj
  have hnd : (a ++ b).Nodup := by
    rw [List.nodup_append]
    refine ⟨ha, hb, ?_⟩
    intro x hx y hy heq
    subst heq
    exact hdisj x hx hy
  rw [nodup_eraseDups_id _ hnd]
  simp [List.map_append, List.sum_append]
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_GrantAdmission_DisjointVictimAccounting
