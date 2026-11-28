import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

/-!
A fixed-width SQL expression fast path depends on the integer range and representation
facts used to justify its machine operations.

Proved

- `UnsignedSub.GuardExact` — A concrete machine-bit test recognizes precisely the
  defined domain.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_UnsignedSub_GuardExact
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (floorMask_toNat signed_not_overflow)

open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.UnsignedSub




theorem sound : UnsignedSub.GuardExact.Goal := by
  unfold UnsignedSub.GuardExact.Goal guardExact
  dsimp [UnsignedSub.op]
  intro x y
  by_cases h : y.toNat ≤ x.toNat
  · have hmod : (2^64 - y.toNat + x.toNat) % 2^64 = x.toNat - y.toNat := by
      rw [show 2^64 - y.toNat + x.toNat = 2^64 + (x.toNat - y.toNat) by omega]
      rw [Nat.add_mod_left, Nat.mod_eq_of_lt]
      omega
    simp [h, BitVec.le_def, BitVec.toNat_sub, hmod, show x.toNat - y.toNat ≤ x.toNat by omega]
  · have hlt : x.toNat < y.toNat := by omega
    have hmod : (2^64 - y.toNat + x.toNat) % 2^64 = 2^64 - y.toNat + x.toNat := by
      exact Nat.mod_eq_of_lt (by omega)
    have hle : ¬ 2^64 - y.toNat + x.toNat ≤ x.toNat := by omega
    simp [h, BitVec.le_def, BitVec.toNat_sub, hmod, hle]

end TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_UnsignedSub_GuardExact
