import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5a2b2eee23
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (findIdx_congr floorMask_toNat signed_not_overflow)
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.SignedSub

namespace V1
theorem hguard : SignedSub.GuardExact.Goal := by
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

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5a2b2eee23
