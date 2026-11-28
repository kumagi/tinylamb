import TinylambOpt.ResearchGoals.JitKernels.BytecodeStackMaps

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c2a4fbb6c2
open TinylambOpt.ResearchGoals.JitKernels.BytecodeStackMaps

namespace V1
theorem eval_subst (regs : Regs) (f : Nat → Recipe) :
    ∀ r : Recipe, eval regs (subst f r) = eval (fun i => eval regs (f i)) r := by
  intro r
  induction r with
  | reg i => rfl
  | lit v => rfl
  | plus a b iha ihb => simp [eval, subst, iha, ihb]
  | neg a ih => simp [eval, subst, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c2a4fbb6c2
