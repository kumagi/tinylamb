import TinylambOpt.ResearchProofs.SharedPairs.Pair_2fd4724937
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_94edd9481e
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2fd4724937.V1 (atByte_little file_bit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V2 (pos pos_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (bit_sum_mod byte_testBit)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentinePlane

namespace V1
def rowStep (n w j : Nat) (x acc : Nat) : Nat :=
  (List.range w).foldl (fun a b => if x.testBit b then a ||| 2 ^ (pos n j b) else a) acc

def imgAcc (n w s acc : Nat) : List Nat → Nat
  | [] => acc
  | x :: xs => imgAcc n w (s+1) (rowStep n w s x acc) xs

theorem pos_ge (n i b : Nat) : b*n ≤ pos n i b := by
  unfold pos
  split <;> omega

theorem pos_ne_of_ne (n i b j c : Nat) (hi : i < n) (hj : j < n)
    (hne : i ≠ j ∨ b ≠ c) : pos n i b ≠ pos n j c := by
  intro h
  by_cases hbc : b = c
  · subst c
    have hij : i ≠ j := by simpa using hne
    unfold pos at h
    by_cases hb : b % 2 = 0 <;> simp [hb] at h
    · exact hij h
    · apply hij
      omega
  · rcases Nat.lt_or_gt_of_ne hbc with hlt | hgt
    · have hmul : (b+1)*n ≤ c*n := Nat.mul_le_mul_right n (by omega)
      have hbi : pos n i b < (b+1)*n := pos_lt n i b hi
      have hge : c*n ≤ pos n j c := pos_ge n j c
      omega
    · have hmul : (c+1)*n ≤ b*n := Nat.mul_le_mul_right n (by omega)
      have hcj : pos n j c < (c+1)*n := pos_lt n j c hj
      have hge : b*n ≤ pos n i b := pos_ge n i b
      omega

theorem rowStep_testBit (n w j x p acc : Nat) :
    (rowStep n w j x acc).testBit p =
      (acc.testBit p || (List.range w).any (fun c => x.testBit c && decide (pos n j c = p))) := by
  unfold rowStep
  generalize hs : List.range w = cs
  clear hs
  induction cs generalizing acc with
  | nil => simp
  | cons c cs ih =>
      change (List.foldl (fun a c => if x.testBit c then a ||| 2 ^ (pos n j c) else a)
        (if x.testBit c then acc ||| 2 ^ (pos n j c) else acc) cs).testBit p =
        (acc.testBit p || ((c::cs).any (fun c => x.testBit c && decide (pos n j c = p))))
      rw [ih]
      by_cases hxc : x.testBit c
      · simp [hxc, Nat.testBit_or, Nat.testBit_two_pow, Bool.or_assoc, Bool.or_left_comm, Bool.or_comm]
      · simp [hxc]

theorem rowStep_bit (n w j x i b acc : Nat) (hi : i < n) (hj : j < n)
    (hb : b < w) :
    (rowStep n w j x acc).testBit (pos n i b) =
      (acc.testBit (pos n i b) || (if i = j then x.testBit b else false)) := by
  rw [rowStep_testBit]
  congr 1
  by_cases hij : i = j
  · subst j
    simp only [ite_true]
    apply Bool.eq_iff_iff.mpr
    rw [List.any_eq_true]
    constructor
    · rintro ⟨c, hc, hpred⟩
      simp only [Bool.and_eq_true] at hpred
      have hcw : c < w := by simpa using hc
      by_cases hc_eq_b : c = b
      · simpa [hc_eq_b] using hpred.1
      · exfalso
        exact pos_ne_of_ne n i c i b hi hi (Or.inr hc_eq_b) (of_decide_eq_true hpred.2)
    · intro hxb
      refine ⟨b, by simp [hb], ?_⟩
      simp [hxb]
  · simp only [hij, ite_false]
    rw [List.any_eq_false]
    intro c hc hpred
    simp only [Bool.and_eq_true] at hpred
    have hcw : c < w := by simpa using hc
    exact pos_ne_of_ne n i b j c hi hj (Or.inl hij) (of_decide_eq_true hpred.2).symm

theorem zipIdx_foldl_eq (n w s acc : Nat) (xs : List Nat) :
    (xs.zipIdx s).foldl (fun a (x,j) => rowStep n w j x a) acc = imgAcc n w s acc xs := by
  induction xs generalizing s acc with
  | nil => rfl
  | cons x xs ih =>
      change (xs.zipIdx (s+1)).foldl (fun a (x,j) => rowStep n w j x a) (rowStep n w s x acc) =
        imgAcc n w (s+1) (rowStep n w s x acc) xs
      exact ih (s+1) (rowStep n w s x acc)

theorem image_eq_imgAcc (w : Nat) (xs : List Nat) :
    image layout w xs = imgAcc xs.length w 0 0 xs := by
  simpa [image, layout, lanes, rowStep, pos] using (zipIdx_foldl_eq xs.length w 0 0 xs)

theorem imgAcc_bit (n w s acc : Nat) (xs : List Nat) (i b : Nat)
    (hlen : s + xs.length = n) (hi : i < n) (hb : b < w) :
    (imgAcc n w s acc xs).testBit (pos n i b) =
      (if s ≤ i then (acc.testBit (pos n i b) || (xs[i-s]?.getD 0).testBit b)
       else acc.testBit (pos n i b)) := by
  induction xs generalizing s acc with
  | nil =>
      simp [imgAcc]
  | cons x xs ih =>
      simp only [imgAcc]
      have hlen0 : s + (xs.length + 1) = n := by simpa using hlen
      have hlen' : s + 1 + xs.length = n := by omega
      have hs : s < n := by omega
      rw [ih (s+1) (rowStep n w s x acc) hlen']
      rw [rowStep_bit n w s x i b acc hi hs hb]
      by_cases his : s ≤ i
      · by_cases hsieq : i = s
        · subst i
          have hnle : ¬ s+1 ≤ s := by omega
          simp [hnle, Bool.or_comm]
        · have hs1i : s+1 ≤ i := by omega
          have hsub : i - s = (i - (s+1)) + 1 := by omega
          simp [his, hsieq, hs1i, hsub, Bool.or_left_comm, Bool.or_comm]
      · have hn : ¬ s+1 ≤ i := by omega
        have hsieq : i ≠ s := by omega
        simp [his, hn, hsieq]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_94edd9481e
