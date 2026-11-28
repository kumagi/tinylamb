import TinylambOpt.ResearchProofs.SharedPairs.Pair_4a21dd2b0f
import TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option linter.deprecated false
set_option linter.unusedVariables false
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission.EmergencyFloorAcrossClients.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_GrantAdmission_EmergencyFloorAcrossClients
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4a21dd2b0f.V1 (sum_map_le_sum_map_const)

open TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission


theorem emergencyFloorAcrossClients : EmergencyFloorAcrossClients.Goal := by
  intro buffers floor maxClients hlen hall
  calc buffers.sum
      ≤ buffers.length * floor := sum_map_le_sum_map_const hall
    _ ≤ maxClients * floor := Nat.mul_le_mul_right floor hlen
