import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1da8da173d
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem peak_cons (x : Nat) (xs : List Nat) : peak (x::xs) = max x (peak xs) := by
  cases xs <;> simp [peak, List.max?_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1da8da173d
