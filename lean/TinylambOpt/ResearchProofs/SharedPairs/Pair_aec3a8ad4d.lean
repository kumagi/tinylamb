import TinylambOpt.ResearchGoals.JitKernels.FloatingReduction

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_aec3a8ad4d
open Float.Model
open Float.Model.UnpackedFloat
open TinylambOpt.ResearchGoals.JitKernels.FloatingReduction

namespace V1
theorem unpackFinite_of_mem {x : Float} (hx : finite x = true) :
    x.toModel.unpack.isFinite = true := by
  simpa [_root_.TinylambOpt.ResearchGoals.JitKernels.FloatingReduction.finite, Float.isFinite, Float.Model.isFinite] using hx

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_aec3a8ad4d
