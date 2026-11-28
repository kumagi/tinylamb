import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e1b098b82d
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
theorem flatMap_eq_map_flatten {α β : Type} (f : α → List β) (rs : List α) :
    rs.flatMap f = (rs.map f).flatten := by
  induction rs with
  | nil => simp
  | cons a rs ih => simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e1b098b82d
