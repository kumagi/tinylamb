import TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6cf06ad0ae
open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

namespace V1
theorem rows_portion (c : Layout) (i n : Nat) :
    rows (portion c i n) = ((rows c).drop i).take n := by
  cases c with
  | flat xs => rfl
  | constant size x =>
      change List.replicate (min n (size - i)) x = ((List.replicate size x).drop i).take n
      rw [List.drop_replicate, List.take_replicate]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6cf06ad0ae
