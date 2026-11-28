import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

/-!
A fixed-width SQL expression fast path depends on the integer range and representation
facts used to justify its machine operations.

Proved

- `ExactRightShift.GuardExact` — A concrete machine-bit test recognizes precisely the
  defined domain.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_ExactRightShift_GuardExact
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (floorMask_toNat signed_not_overflow)

open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.ExactRightShift




theorem sound : ExactRightShift.GuardExact.Goal := by
  unfold ExactRightShift.GuardExact.Goal guardExact
  dsimp [ExactRightShift.op]
  intro x y
  by_cases hy : y.toNat < 64
  · have hmask := floorMask_toNat y hy
    simp [hy]
    apply Bool.eq_iff_iff.mpr
    rw [beq_iff_eq, beq_iff_eq]
    constructor
    · intro h
      have ht : (x &&& floorMask y).toNat = 0 := by simpa using congrArg BitVec.toNat h
      rw [BitVec.toNat_and, hmask, Nat.and_two_pow_sub_one_eq_mod] at ht
      exact ht
    · intro h
      apply BitVec.eq_of_toNat_eq
      rw [BitVec.toNat_and, hmask, Nat.and_two_pow_sub_one_eq_mod]
      simpa using h
  · simp [hy]

end TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_ExactRightShift_GuardExact
