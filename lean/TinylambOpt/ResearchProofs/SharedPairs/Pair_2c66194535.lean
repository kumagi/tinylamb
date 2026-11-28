import TinylambOpt.ResearchGoals.ResourcePolicies.AggregateReplay

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2c66194535
open TinylambOpt.ResearchGoals.ResourcePolicies.AggregateReplay

namespace V1
theorem beq_false {α : Type} [BEq α] [LawfulBEq α] {a b : α}
    (h : ¬ ((a == b) = true)) : (a == b) = false := by
  cases hab : a == b with
  | true => exact absurd hab (by simpa using h)
  | false => exact rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2c66194535
