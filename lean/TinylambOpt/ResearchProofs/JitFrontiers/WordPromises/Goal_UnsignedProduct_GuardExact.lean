import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

/-!
A fixed-width SQL expression fast path depends on the integer range and representation
facts used to justify its machine operations.

Proved

- `UnsignedProduct.GuardExact` — A concrete machine-bit test recognizes precisely the
  defined domain.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_UnsignedProduct_GuardExact
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (floorMask_toNat signed_not_overflow)

open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.UnsignedProduct




theorem sound : UnsignedProduct.GuardExact.Goal := by
  unfold UnsignedProduct.GuardExact.Goal guardExact
  dsimp [UnsignedProduct.op]
  intro x y
  by_cases hyz : y == (0 : W)
  · have hy0 : y = 0 := by simpa using hyz
    subst y
    simp
  · have hyne : y ≠ 0 := by
      intro h
      subst h
      simp at hyz
    have hypos : 0 < y.toNat := by
      have hne : y.toNat ≠ 0 := by
        intro h
        apply hyne
        exact BitVec.eq_of_toNat_eq h
      omega
    have hiff : (x.toNat ≤ (2^64 - 1) / y.toNat) ↔ x.toNat * y.toNat < 2^64 := by
      rw [Nat.le_div_iff_mul_le hypos]
      omega
    simp [hiff]
    intro hy0
    subst y
    simp

end TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_UnsignedProduct_GuardExact
