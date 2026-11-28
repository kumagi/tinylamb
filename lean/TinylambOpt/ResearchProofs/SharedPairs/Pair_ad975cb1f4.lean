import TinylambOpt.ResearchGoals.JitKernels.DispatchTables

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ad975cb1f4
open TinylambOpt.ResearchGoals.JitKernels.DispatchTables

namespace V1
theorem pick_cons {a : Arm} {as : List Arm} {x : Int} :
    pick (a :: as) x = if holds a x then some a.result else pick as x := by
  cases h : holds a x
  · simp [pick, h]
  · simp [pick, h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ad975cb1f4
