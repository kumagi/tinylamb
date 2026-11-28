import TinylambOpt.ResearchGoals.JitKernels.BytecodeStackMaps

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_bcffad57a7
open TinylambOpt.ResearchGoals.JitKernels.BytecodeStackMaps

namespace V1
def A : Regs := fun _ => 0

def B : Regs := fun _ => 1

def S : List Recipe := [.plus (.reg 0) (.reg 0)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_bcffad57a7
