import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

/-!
A fixed-width SQL expression fast path depends on the integer range and representation
facts used to justify its machine operations.

Proved

- `SignedProduct.GuardExact` — A concrete machine-bit test recognizes precisely the
  defined domain.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_SignedProduct_GuardExact
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (floorMask_toNat signed_not_overflow)

open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.SignedProduct




theorem sound : SignedProduct.GuardExact.Goal := by
  unfold SignedProduct.GuardExact.Goal guardExact
  dsimp [SignedProduct.op]
  intro x y
  rw [signed_not_overflow]
  change ((x * y).toInt == x.toInt * y.toInt) = (!(BitVec.smulOverflow x y))
  by_cases h : BitVec.smulOverflow x y = true
  · have hne : (x * y).toInt ≠ x.toInt * y.toInt := by
      intro heq
      have hz1 := BitVec.le_two_mul_toInt (x := x * y)
      have hz2 := BitVec.two_mul_toInt_lt (x := x * y)
      simp [BitVec.smulOverflow] at h
      omega
    have hne' : (x.toInt * y.toInt).bmod (2^64) ≠ x.toInt * y.toInt := by
      rw [← BitVec.toInt_mul]
      exact hne
    simp [h, hne']
  · have heq := BitVec.toInt_mul_of_not_smulOverflow h
    simp [h, heq]

end TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_SignedProduct_GuardExact
