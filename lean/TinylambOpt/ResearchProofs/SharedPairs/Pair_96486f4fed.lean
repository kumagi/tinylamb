import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_96486f4fed
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem pack_length (w : Nat) (xs : List Nat) :
    (pack w xs).length = byteCount (xs.length * w) := by
  simp [pack, little]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_96486f4fed
