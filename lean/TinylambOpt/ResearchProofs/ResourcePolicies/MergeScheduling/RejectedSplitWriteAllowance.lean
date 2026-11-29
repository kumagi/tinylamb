import TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling
import TinylambOpt.ResearchProofs.ResourcePolicies.MergeScheduling.GeometricRepartitionTraffic
import TinylambOpt.ResearchProofs.SharedPairs.Sig_4b67bd20d2

namespace TinylambOpt.ResearchProofs.ResourcePolicies.MergeScheduling.RejectedSplitWriteAllowance
open TinylambOpt.ResearchProofs.SharedPairs.Sig_4b67bd20d2.V1 (getLast?_mem shrinking_all_le)

open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling



theorem goal : RejectedSplitWriteAllowance.Goal := by
  intro a rest last hshr hlast
  have hsum : (a :: rest).sum ≤ 5 * a :=
    GeometricRepartitionTraffic.shrinking_sum_le_five_mul_head (a :: rest) hshr a rfl
  have hmem : last ∈ (a :: rest) := getLast?_mem hlast
  have hle : last ≤ a := shrinking_all_le a rest hshr last hmem
  show (a :: rest).sum + last ≤ 6 * a
  omega

end TinylambOpt.ResearchProofs.ResourcePolicies.MergeScheduling.RejectedSplitWriteAllowance
