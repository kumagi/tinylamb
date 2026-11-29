import TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling
import TinylambOpt.ResearchProofs.ResourcePolicies.MergeScheduling.GeometricRepartitionTraffic
import TinylambOpt.ResearchProofs.SharedPairs.Sig_4b67bd20d2
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option linter.deprecated false
set_option linter.unusedVariables false
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling.RejectedSplitWriteAllowance.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_MergeScheduling_RejectedSplitWriteAllowance
open TinylambOpt.ResearchProofs.SharedPairs.Sig_4b67bd20d2.V1 (getLast?_mem shrinking_all_le)

open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling



theorem goal : RejectedSplitWriteAllowance.Goal := by
  intro a rest last hshr hlast
  have hsum : (a :: rest).sum ≤ 5 * a :=
    TinylambOpt.ResearchProofs.ResourcePolicies.MergeScheduling.GeometricRepartitionTraffic.shrinking_sum_le_five_mul_head (a :: rest) hshr a rfl
  have hmem : last ∈ (a :: rest) := getLast?_mem hlast
  have hle : last ≤ a := shrinking_all_le a rest hshr last hmem
  show (a :: rest).sum + last ≤ 6 * a
  omega

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_MergeScheduling_RejectedSplitWriteAllowance
