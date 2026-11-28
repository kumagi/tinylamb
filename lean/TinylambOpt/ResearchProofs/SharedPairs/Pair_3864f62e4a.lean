import TinylambOpt.ResearchProofs.SharedPairs.Pair_e1752afaa2
import TinylambOpt.ResearchGoals.JitKernels.DeltaLaneScan

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3864f62e4a
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e1752afaa2.V1 (scanl_head)
open TinylambOpt.ResearchGoals.JitKernels.DeltaLaneScan

namespace V1
theorem values_cons (b d : Int) (t : List Int) :
    values b (d::t) = (b+d) :: values (b+d) t := by
  unfold values
  rw [List.scanl_cons]
  rw [show List.drop 1 (b :: List.scanl (·+·) (b+d) t) = List.scanl (·+·) (b+d) t from rfl,
    ← scanl_head]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3864f62e4a
