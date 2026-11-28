import TinylambOpt.ResearchProofs.SharedPairs.Pair_e81cf22e21
import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_CheckpointRetention_DurablePublicationEpochMonotonicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e81cf22e21.V1 (find?_some_epoch_ge ready_mono)
open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention



theorem sound : DurablePublicationEpochMonotonicity.Goal := by
  intro gs w1 w2 a b x y hpw hw hf hx hy
  have hxmem : x ∈ gs := List.mem_of_find?_eq_some hx
  have hxready : ready w1 a x = true := by
    have := List.find?_some hx
    simpa using this
  have hxready2 : ready w2 b x = true := ready_mono hw hf hxready
  exact find?_some_epoch_ge hy hxmem hxready2 hpw
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_CheckpointRetention_DurablePublicationEpochMonotonicity
