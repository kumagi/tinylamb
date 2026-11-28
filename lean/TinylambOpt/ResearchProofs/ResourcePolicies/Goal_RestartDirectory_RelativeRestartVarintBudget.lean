import TinylambOpt.ResearchProofs.SharedPairs.Pair_8f4c7ad038
import TinylambOpt.ResearchGoals.ResourcePolicies.RestartDirectory
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option linter.deprecated false
set_option linter.unusedVariables false
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.RestartDirectory.RelativeRestartVarintBudget.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_RestartDirectory_RelativeRestartVarintBudget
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

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_RestartDirectory_RelativeRestartVarintBudget
