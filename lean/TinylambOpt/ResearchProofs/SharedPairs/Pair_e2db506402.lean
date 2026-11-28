import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e2db506402
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (bit_sum_mod byte_testBit planeStep planeStep_bit planeStep_testBit plane_pos_ne)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.Vertical

namespace V1
def imgAcc (n w s acc : Nat) : List Nat → Nat
  | [] => acc
  | x :: xs => imgAcc n w (s+1) (planeStep n w s x acc) xs

theorem atByte_little (n k j : Nat) :
    atByte (little n k) j = if j < k then (n / 256 ^ j) % 256 else 0 := by
  simp [atByte, little]
  split
  · simp [*]
  · simp [*]

theorem file_bit (n k p : Nat) (hp : p < 8*k) :
    (atByte (little n k) (p/8)).testBit (p%8) = n.testBit p := by
  have hj : p/8 < k := by omega
  simp [atByte_little, hj, byte_testBit]

theorem zipIdx_foldl_eq (n w s acc : Nat) (xs : List Nat) :
    (xs.zipIdx s).foldl (fun a (x,j) => planeStep n w j x a) acc = imgAcc n w s acc xs := by
  induction xs generalizing s acc with
  | nil => rfl
  | cons x xs ih =>
      change (xs.zipIdx (s+1)).foldl (fun a (x,j) => planeStep n w j x a) (planeStep n w s x acc) =
        imgAcc n w (s+1) (planeStep n w s x acc) xs
      exact ih (s+1) (planeStep n w s x acc)

theorem image_eq_imgAcc (w : Nat) (xs : List Nat) :
    image layout w xs = imgAcc xs.length w 0 0 xs := by
  simpa [image, layout, lanes, planeStep] using (zipIdx_foldl_eq xs.length w 0 0 xs)

theorem imgAcc_bit (n w s acc : Nat) (xs : List Nat) (i b : Nat)
    (hlen : s + xs.length = n) (hi : i < n) (hb : b < w) :
    (imgAcc n w s acc xs).testBit (b*n+i) =
      (if s ≤ i then (acc.testBit (b*n+i) || (xs[i-s]?.getD 0).testBit b)
       else acc.testBit (b*n+i)) := by
  induction xs generalizing s acc with
  | nil =>
      simp [imgAcc]
  | cons x xs ih =>
      simp only [imgAcc]
      have hlen0 : s + (xs.length + 1) = n := by simpa using hlen
      have hlen' : s + 1 + xs.length = n := by omega
      have hs : s < n := by omega
      rw [ih (s+1) (planeStep n w s x acc) hlen']
      rw [planeStep_bit n w s x i b acc hi hs hb]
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

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e2db506402
