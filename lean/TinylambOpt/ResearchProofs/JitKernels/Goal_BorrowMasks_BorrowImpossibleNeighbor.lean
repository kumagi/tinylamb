import TinylambOpt.ResearchGoals.JitKernels.BorrowMasks
import TinylambOpt.ResearchProofs.JitKernels.Proof_BorrowMasks_BorrowImpossibleNeighbor

/-! When the input alphabet excludes byte one, a borrow cannot continue past a
    zero byte, so the subtract mask agrees with the exact zero-byte mask. SQL
    may omit per-byte candidate verification in that case.

    The machine-checked proof is published once in
    `Nov26.Proof_BorrowMasks_BorrowImpossibleNeighbor`; this module only exposes
    it under the audit's `Goal_*` name. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.JitKernels.Goal_BorrowMasks_BorrowImpossibleNeighbor

open TinylambOpt.ResearchGoals.JitKernels.BorrowMasks.BorrowImpossibleNeighbor

theorem sound : Goal := by
  exact Nov26.Proof_BorrowMasks_BorrowImpossibleNeighbor.sound

end TinylambOpt.ResearchProofs.JitKernels.Goal_BorrowMasks_BorrowImpossibleNeighbor
