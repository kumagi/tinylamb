import TinylambOpt.ResearchProofs.SharedPairs.Pair_8f4c7ad038
import TinylambOpt.ResearchGoals.ResourcePolicies.RestartDirectory

namespace TinylambOpt.ResearchProofs.ResourcePolicies.RestartDirectory.RelativeRestartVarintBudget
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8f4c7ad038.V1 (ubytes_mono width_mono)

open TinylambOpt.ResearchGoals.ResourcePolicies.RestartDirectory
open TinylambOpt.ResearchGoals.Compression.Wire



theorem goal : RelativeRestartVarintBudget.Goal := by
  intro ds base
  simp only [RelativeRestartVarintBudget.Goal, streamBytes, List.map_map]
  induction ds with
  | nil => simp
  | cons d ds ih =>
      simp [List.map_cons, List.sum_cons]
      exact Nat.add_le_add (ubytes_mono (Nat.sub_le d base)) ih

end TinylambOpt.ResearchProofs.ResourcePolicies.RestartDirectory.RelativeRestartVarintBudget
