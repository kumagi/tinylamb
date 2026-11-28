import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d8185d4edc
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem peak_cons (x : Nat) (xs : List Nat) : peak (x :: xs) = max x (peak xs) := by
  unfold peak
  rw [List.max?_cons]
  cases h : xs.max? with
  | none => simp
  | some m => simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d8185d4edc
