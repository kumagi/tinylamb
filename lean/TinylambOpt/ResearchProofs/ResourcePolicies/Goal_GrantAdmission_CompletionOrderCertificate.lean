import TinylambOpt.ResearchProofs.SharedPairs.Pair_1df6c92658
import TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission
set_option linter.unnecessarySimpa false
set_option linter.deprecated false
set_option linter.unusedVariables false
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission.CompletionOrderCertificate.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_GrantAdmission_CompletionOrderCertificate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1df6c92658.V1 (headroom_le_iff)
open TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission CompletionOrderCertificate


theorem sound : Goal := by
  intro jobs free
  exact (headroom_le_iff jobs free).symm
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_GrantAdmission_CompletionOrderCertificate
