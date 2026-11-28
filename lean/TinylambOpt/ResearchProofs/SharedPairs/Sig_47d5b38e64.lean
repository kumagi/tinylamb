import TinylambOpt.ResearchProofs.SharedPairs.Pair_3bbcfa9d76
import TinylambOpt.ResearchProofs.SharedPairs.Pair_304329e2c7
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_47d5b38e64
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3bbcfa9d76.V1 (image_fold)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_304329e2c7.V1 (foldl_or_eq_if foldl_or_pairs testBit_generic_fold)
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem testBit_foldl_zero_if (f : Nat → Nat) (cond : Nat → Bool)
    (bs : List Nat) (p : Nat) :
    ((bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) 0).testBit p) =
      bs.any (fun b => cond b && decide (f b = p)) := by
  induction bs with
  | nil => simp
  | cons b bs ih =>
      by_cases hc : cond b = true
      · rw [List.foldl_cons, if_pos hc, Nat.zero_or]
        calc
          (bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) (2 ^ f b)).testBit p
              = (2 ^ f b ||| bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) 0).testBit p := by
                  rw [foldl_or_eq_if f cond bs (2 ^ f b)]
          _ = ((2 ^ f b).testBit p || (bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) 0).testBit p) :=
                  Nat.testBit_or _ _ _
          _ = (decide (f b = p) || bs.any (fun c => cond c && decide (f c = p))) := by
                rw [Nat.testBit_two_pow, ih]
          _ = (b :: bs).any (fun c => cond c && decide (f c = p)) := by simp [hc, Bool.or_assoc]
      · have hc' : cond b = false := Bool.eq_false_iff.mpr hc
        rw [List.foldl_cons, if_neg (by simp [hc']), ih]
        simp [hc']

theorem testBit_foldl_or_if (f : Nat → Nat) (cond : Nat → Bool)
    (bs : List Nat) (acc p : Nat) :
    ((bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) acc).testBit p) =
      (acc.testBit p || bs.any (fun b => cond b && decide (f b = p))) := by
  calc
    (bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) acc).testBit p
        = (acc ||| bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) 0).testBit p := by
            rw [foldl_or_eq_if f cond bs acc]
    _ = (acc.testBit p || (bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) 0).testBit p) :=
          Nat.testBit_or _ _ _
    _ = (acc.testBit p || bs.any (fun b => cond b && decide (f b = p))) := by rw [testBit_foldl_zero_if f cond bs p]

theorem testBit_rowMask (l : Layout) (n w i p : Nat) :
    (rowMask l n w i).testBit p = (lanes w).any (fun b => decide (l.bit n w i b = p)) := by
  unfold rowMask
  have h := testBit_foldl_or_if (fun b => l.bit n w i b) (fun _ => true) (lanes w) 0 p
  have hz : Nat.testBit 0 p = false := by simp
  rw [hz] at h
  simp only [Bool.false_or, Bool.true_and] at h
  exact h

theorem testBit_rowBits (l : Layout) (n w i x p : Nat) :
    (rowBits l n w i x).testBit p =
      (lanes w).any (fun b => x.testBit b && decide (l.bit n w i b = p)) := by
  unfold rowBits
  have h := testBit_foldl_or_if (fun b => l.bit n w i b) (fun b => x.testBit b) (lanes w) 0 p
  have hz : Nat.testBit 0 p = false := by simp
  rw [hz] at h
  simp only [Bool.false_or] at h
  exact h

theorem testBit_image (l : Layout) (w : Nat) (xs : List Nat) (p : Nat) :
    (image l w xs).testBit p =
      xs.zipIdx.any (fun (x, i) =>
        (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p))) := by
  rw [image_fold]
  rw [testBit_generic_fold]
  apply List.any_congr rfl
  intro y
  exact testBit_rowBits l xs.length w y.2 y.1 p

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_47d5b38e64
