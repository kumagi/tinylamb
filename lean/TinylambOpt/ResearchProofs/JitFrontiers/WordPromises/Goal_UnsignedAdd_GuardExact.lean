import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

/-!
A fixed-width SQL expression fast path depends on the integer range and representation
facts used to justify its machine operations.

Proved

- `UnsignedAdd.GuardExact` — A concrete machine-bit test recognizes precisely the
  defined domain.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_UnsignedAdd_GuardExact
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (floorMask_toNat signed_not_overflow)

open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.UnsignedAdd




theorem sound : UnsignedAdd.GuardExact.Goal := by
  unfold UnsignedAdd.GuardExact.Goal guardExact
  dsimp [UnsignedAdd.op]
  intro x y
  by_cases h : x.toNat + y.toNat < 2^64
  · have hmod : (x.toNat + y.toNat) % 2^64 = x.toNat + y.toNat := Nat.mod_eq_of_lt h
    simp [h, BitVec.le_def, BitVec.toNat_add, hmod, show x.toNat ≤ x.toNat + y.toNat by omega]
  · have hge : 2^64 ≤ x.toNat + y.toNat := by omega
    have hmod : (x.toNat + y.toNat) % 2^64 = x.toNat + y.toNat - 2^64 := by
      rw [Nat.mod_eq_sub_mod hge]
      exact Nat.mod_eq_of_lt (by omega)
    have hle : ¬ x.toNat ≤ (x.toNat + y.toNat - 2^64) := by omega
    simp [h, BitVec.le_def, BitVec.toNat_add, hmod, hle]

end TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_UnsignedAdd_GuardExact
