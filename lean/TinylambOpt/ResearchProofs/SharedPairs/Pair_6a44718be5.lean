import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6a44718be5
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.LaneCompaction

namespace V1
def recoverFrom {α : Type} (m : Flags) (dense : List α) (shift : Nat) : List (Option α) :=
  m.zipIdx.map (fun (ok, i) => if ok then dense[(m.take i).count true + shift]? else none)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6a44718be5
