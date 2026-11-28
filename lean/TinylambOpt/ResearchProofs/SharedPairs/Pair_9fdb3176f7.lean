import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9fdb3176f7
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem peak_cons (x : Nat) (xs : List Nat) : peak (x :: xs) = max x (peak xs) := by
  unfold peak
  cases xs with
  | nil => simp
  | cons y ys => simp [List.max?_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9fdb3176f7
