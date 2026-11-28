import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72
import TinylambOpt.ResearchGoals.JitFrontiers.WordPromises

/-!
A fixed-width SQL expression fast path depends on the integer range and representation
facts used to justify its machine operations.

Proved

- `SignedAdd.GuardExact` — A concrete machine-bit test recognizes precisely the defined
  domain.
- `SignedAdd.SpeculateSelect` — Do not propagate poison from an unselected arm when
  evaluating lanes speculatively.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_SignedAdd_SpeculateSelect
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dadb45e72.V1 (findIdx_congr floorMask_toNat signed_not_overflow)

open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises
open TinylambOpt.ResearchGoals.JitFrontiers.WordPromises.SignedAdd



theorem dropFlag_of_guardExact (o : Op) (h : guardExact o) : dropFlag o := by
  intro p hp
  have hd : o.defined p.1 p.2 = true := by
    simpa [passes, ← h p.1 p.2] using hp
  simp [ir, hd]

theorem speculateSelect_of_guardExact (o : Op) (h : guardExact o) : speculateSelect o := by
  intro active p defval hac
  by_cases ha : active = true
  · subst active
    have hp : passes o p := hac rfl
    have hd := dropFlag_of_guardExact o h p hp
    simp [takeBranch, hd]
  · have hf : active = false := by cases active <;> simp_all
    subst active
    simp [takeBranch]

theorem ir_isNone_of_guardExact (o : Op) (h : guardExact o) (p : Args) :
    (ir o p).isNone = !(passes o p) := by
  unfold ir passes
  rw [← h p.1 p.2]
  cases o.test p.1 p.2 <;> rfl

theorem ir_none_iff_not_passes (o : Op) (h : guardExact o) (p : Args) :
    ir o p = none ↔ passes o p = false := by
  unfold ir passes
  rw [← h p.1 p.2]
  cases o.test p.1 p.2 <;> simp


theorem firstPoison_of_guardExact (o : Op) (h : guardExact o) : firstPoison o := by
  intro ps live
  apply findIdx_congr
  intro e he
  rcases e with ⟨p, i⟩
  simp only [ir_isNone_of_guardExact o h p]

theorem hoistAcrossPhi_of_guardExact (o : Op) (h : guardExact o) : hoistAcrossPhi o := by
  intro pick a b hp
  by_cases hk : pick = true
  · subst pick
    simp [takeBranch] at hp ⊢
    exact dropFlag_of_guardExact o h a hp
  · have hkf : pick = false := by cases pick <;> simp_all
    subst pick
    simp [takeBranch] at hp ⊢
    exact dropFlag_of_guardExact o h b hp

theorem freezeInvariant_of_guardExact (o : Op) (h : guardExact o) : freezeInvariant o := by
  intro p
  by_cases hpass : passes o p = true
  · have hsome : ∃ w, ir o p = some w := by
      cases hir : ir o p with
      | none =>
        have hn := (ir_none_iff_not_passes o h p).mp hir
        simp [hpass] at hn
      | some w => exact ⟨w, rfl⟩
    rcases hsome with ⟨w, hw⟩
    constructor
    · intro _
      exact hpass
    · intro _ a b
      simp [freeze, hw]
  · have hnone : ir o p = none := by
      cases hir : ir o p with
      | none => exact rfl
      | some w =>
        exfalso
        unfold ir at hir
        cases hd : o.defined p.1 p.2 <;> simp [hd] at hir
        have ht : o.test p.1 p.2 = true := by simpa [← h p.1 p.2] using hd
        exact hpass (by simpa [passes] using ht)
    constructor
    · intro hall
      have h01 := hall (0 : W) (1 : W)
      simp [freeze, hnone] at h01
    · intro hp
      exact (hpass hp).elim

theorem deadInputs_of_guardExact (o : Op) (h : guardExact o) : deadInputs o := by
  intro a b ids
  induction ids with
  | nil => intro _ _; rfl
  | cons i t ih =>
    intro hab hpass
    simp only [List.map_cons]
    have hi : a i = b i := hab i (by simp)
    have hp : passes o (a i) := hpass i (by simp)
    have hd := dropFlag_of_guardExact o h (a i) hp
    rw [hi] at hd
    rw [ih (fun j hj => hab j (by simp [hj])) (fun j hj => hpass j (by simp [hj]))]
    rw [hi]
    rw [hd]


private theorem hguard : SignedAdd.GuardExact.Goal := by
  unfold SignedAdd.GuardExact.Goal guardExact
  dsimp [SignedAdd.op]
  intro x y
  rw [signed_not_overflow]
  have htest : (negative ((~~~(x ^^^ y)) &&& (x ^^^ (x + y)))) = BitVec.saddOverflow x y := by
    rw [BitVec.saddOverflow_eq]
    unfold negative
    have hx : x.msb = x.getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    have hy : y.msb = y.getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    have hs : (x + y).msb = (x + y).getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    rw [hx, hy, hs]
    simp only [BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_xor]
    generalize hxa : x.getLsbD 63 = a, hya : y.getLsbD 63 = b,
      hsa : (x + y).getLsbD 63 = c
    cases a <;> cases b <;> cases c <;> rfl
  rw [htest]
  rfl

theorem sound : SignedAdd.SpeculateSelect.Goal := speculateSelect_of_guardExact SignedAdd.op hguard

end TinylambOpt.ResearchProofs.JitFrontiers.WordPromises.Goal_SignedAdd_SpeculateSelect
