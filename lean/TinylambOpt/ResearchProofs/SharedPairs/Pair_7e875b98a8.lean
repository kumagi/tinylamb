import TinylambOpt.ResearchGoals.Compression.Predictors

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7e875b98a8
open TinylambOpt.ResearchGoals.Compression.Predictors

namespace V1
theorem encode_length (p : Predict) (side : Nat → Int) (i : Nat) (h : List Int)
    (xs : List Int) : (encode p side i h xs).length = xs.length := by
  induction xs generalizing i h with
  | nil => rfl
  | cons x xs ih => simp [encode, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7e875b98a8
