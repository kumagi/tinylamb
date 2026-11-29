import TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling
import TinylambOpt.ResearchProofs.SharedPairs.Sig_55ee348035

namespace TinylambOpt.ResearchProofs.ResourcePolicies.MergeScheduling.Goal_RejectedSplitWriteAllowance
open TinylambOpt.ResearchProofs.SharedPairs.Sig_55ee348035.V1 (getLast?_mem shrinking_all_le shrinking_sum_le_five_mul_head)

open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling


/-! Soundness of `RejectedSplitWriteAllowance`: one extra rejected-split pass
    fits inside the six-head-byte allowance for a shrinking repartition. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling




theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling.RejectedSplitWriteAllowance.Goal := by
  intro a rest last hshr hlast
  have hsum : (a :: rest).sum ≤ 5 * a := shrinking_sum_le_five_mul_head (a :: rest) hshr a rfl
  have hmem : last ∈ (a :: rest) := getLast?_mem hlast
  have hle : last ≤ a := shrinking_all_le a rest hshr last hmem
  show (a :: rest).sum + last ≤ 6 * a
  omega
end TinylambOpt.ResearchProofs.ResourcePolicies.MergeScheduling.Goal_RejectedSplitWriteAllowance
