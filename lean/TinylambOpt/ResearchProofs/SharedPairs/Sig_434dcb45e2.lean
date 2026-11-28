import TinylambOpt.ResearchGoals.JitKernels.BytecodeStackMaps

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_434dcb45e2
open TinylambOpt.ResearchGoals.JitKernels.BytecodeStackMaps

namespace V1
def r : Recipe := .plus (.reg 0) (.plus (.reg 1) (.reg 2))

def s : Regs := fun i => if i == 0 then 4 else if i == 1 then -4 else 0

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_434dcb45e2
