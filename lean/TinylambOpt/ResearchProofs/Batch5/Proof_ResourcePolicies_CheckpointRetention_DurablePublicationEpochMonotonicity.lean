import TinylambOpt.ResearchProofs.SharedPairs.Pair_6cd3fe4464
import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_DurablePublicationEpochMonotonicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6cd3fe4464.V1 (find?_epoch_ge ready_mono)

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention


/-! Once extra WAL is durable and extra snapshot files are present, every
previously ready generation stays ready. `find?` then selects at or before the
old choice in the epoch-descending list, so the published epoch cannot regress. -/

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention



theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention.DurablePublicationEpochMonotonicity.Goal := by
  intro gs w₁ w₂ a b x y hpw hw hab hx hy
  change List.find? (ready w₁ a) gs = some x at hx
  change List.find? (ready w₂ b) gs = some y at hy
  have hxmem : x ∈ gs := List.mem_of_find?_eq_some hx
  have hxready₁ : ready w₁ a x = true := List.find?_some hx
  have hxready₂ : ready w₂ b x = true := ready_mono w₁ w₂ a b x hw hab hxready₁
  exact find?_epoch_ge gs hpw (ready w₂ b) x y hxmem hxready₂ hy
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_DurablePublicationEpochMonotonicity
