import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

/-!
A fixed-width SQL expression fast path depends on the integer range and representation
facts used to justify its machine operations.

Proved

- `SignedSub.GuardExact` — A concrete machine-bit test recognizes precisely the defined
  domain.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_SignedSub_GuardExact
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (floorMask_toNat signed_not_overflow)

open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.SignedSub




theorem sound : SignedSub.GuardExact.Goal := by
  unfold SignedSub.GuardExact.Goal guardExact
  dsimp [SignedSub.op]
  intro x y
  rw [signed_not_overflow]
  have htest : (negative ((x ^^^ y) &&& (x ^^^ (x - y)))) = BitVec.ssubOverflow x y := by
    rw [BitVec.ssubOverflow_eq]
    unfold negative
    have hx : x.msb = x.getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    have hy : y.msb = y.getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    have hs : (x - y).msb = (x - y).getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    rw [hx, hy, hs]
    simp only [BitVec.getLsbD_and, BitVec.getLsbD_xor]
    generalize hxa : x.getLsbD 63 = a, hya : y.getLsbD 63 = b,
      hsa : (x - y).getLsbD 63 = c
    cases a <;> cases b <;> cases c <;> rfl
  rw [htest]
  rfl

end TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_SignedSub_GuardExact
