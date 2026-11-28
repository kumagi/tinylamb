import TinylambOpt.ResearchGoals.JitKernels.BytecodeStackMaps

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b4a5b4b828
open TinylambOpt.ResearchGoals.JitKernels.BytecodeStackMaps

namespace V1
def regs : Regs := fun _ => -2

theorem ok1 : checked 1 regs (.reg 0) = some (eval regs (.reg 0)) := by decide

theorem ok2 : widthOK 1 (eval regs (.reg 0)) := by decide

theorem dbl : checked 1 regs (.neg (.neg (.reg 0))) = none := by decide

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b4a5b4b828
