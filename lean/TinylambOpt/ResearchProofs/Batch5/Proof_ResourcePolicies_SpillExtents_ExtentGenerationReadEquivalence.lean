import TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6cf6feaf62

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SpillExtents.Goal_ExtentGenerationReadEquivalence
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6cf6feaf62.V1 (flatMap_relocate_eq)

open TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents


/-! Scratch proof: a reader pinned to the old extent mapping sees the same
    bytes after private compaction. Relocation collisions are harmless because
    the hypothesis forces the copied payload to agree for every directory
    entry, and flatMap preserves directory order. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

open TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents


theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents.ExtentGenerationReadEquivalence.Goal := by
  intro directory old new relocate start len h
  rw [flatMap_relocate_eq directory old new relocate h]
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SpillExtents.Goal_ExtentGenerationReadEquivalence
