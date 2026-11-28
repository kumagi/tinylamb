import TinylambOpt.ResearchProofs.SharedPairs.Pair_4a21dd2b0f
import TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission

namespace TinylambOpt.ResearchProofs.ResourcePolicies.GrantAdmission
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4a21dd2b0f.V1 (sum_map_le_sum_map_const)

open TinylambOpt.ResearchGoals.ResourcePolicies.GrantAdmission


theorem emergencyFloorAcrossClients : EmergencyFloorAcrossClients.Goal := by
  intro buffers floor maxClients hlen hall
  calc buffers.sum
      ≤ buffers.length * floor := sum_map_le_sum_map_const hall
    _ ≤ maxClients * floor := Nat.mul_le_mul_right floor hlen
