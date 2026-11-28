import TinylambOpt.ResearchProofs.SharedPairs.Pair_1df6c92658
import TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace Nov26.Proof_GrantAdmission_CompletionOrderCertificate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1df6c92658.V1 (headroom_le_iff)
open TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission CompletionOrderCertificate


theorem sound : Goal := by
  intro jobs free
  exact (headroom_le_iff jobs free).symm
end Nov26.Proof_GrantAdmission_CompletionOrderCertificate
