import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
def brev (p : Nat) := p/8*8 + (7 - p%8)


def planeStep (n w j : Nat) (x acc : Nat) : Nat :=
  (List.range w).foldl (fun a b => if x.testBit b then a ||| 2 ^ (b*n+j) else a) acc

def rowStep (w j : Nat) (x : Nat) (acc : Nat) : Nat :=
  (List.range w).foldl (fun a c => if x.testBit c then a ||| 2 ^ (brev (j*w+c)) else a) acc

def imgAcc (w s acc : Nat) : List Nat → Nat
  | [] => acc
  | x :: xs => imgAcc w (s+1) (rowStep w s x acc) xs

theorem brev_mod (p : Nat) : brev p % 8 = 7 - p%8 := by
  unfold brev
  have hp8 : p % 8 < 8 := Nat.mod_lt _ (by decide)
  omega

theorem brev_div (p : Nat) : brev p / 8 = p/8 := by
  unfold brev
  have hp8 : p % 8 < 8 := Nat.mod_lt _ (by decide)
  omega

theorem brev_inj {p q : Nat} (h : brev p = brev q) : p = q := by
  have hm : p % 8 = q % 8 := by
    have h' := congrArg (fun x => x % 8) h
    rw [brev_mod, brev_mod] at h'
    omega
  have hd : p / 8 = q / 8 := by
    have h' := congrArg (fun x => x / 8) h
    rw [brev_div, brev_div] at h'
    exact h'
  omega

theorem byte_testBit (n p : Nat) :
    (((n / 256 ^ (p / 8)) % 256).testBit (p % 8)) = n.testBit p := by
  have h256 : 256 ^ (p / 8) = 2 ^ (8 * (p / 8)) := by
    change (2^8) ^ (p/8) = 2 ^ (8 * (p/8))
    rw [Nat.pow_mul]
  rw [h256]
  change (n / 2 ^ (8 * (p/8)) % 2^8).testBit (p%8) = n.testBit p
  rw [Nat.testBit_mod_two_pow]
  have hlt : p % 8 < 8 := Nat.mod_lt _ (by decide)
  simp [hlt, Nat.testBit_div_two_pow]
  rw [Nat.mod_add_div p 8]

theorem planeStep_testBit (n w j x p acc : Nat) :
    (planeStep n w j x acc).testBit p =
      (acc.testBit p || (List.range w).any (fun c => x.testBit c && decide (c*n+j = p))) := by
  unfold planeStep
  generalize hs : List.range w = cs
  clear hs
  induction cs generalizing acc with
  | nil => simp
  | cons c cs ih =>
      change (List.foldl (fun a c => if x.testBit c then a ||| 2 ^ (c*n+j) else a)
        (if x.testBit c then acc ||| 2 ^ (c*n+j) else acc) cs).testBit p =
        (acc.testBit p || ((c::cs).any (fun c => x.testBit c && decide (c*n+j = p))))
      rw [ih]
      by_cases hxc : x.testBit c
      · simp [hxc, Nat.testBit_or, Nat.testBit_two_pow, Bool.or_assoc, Bool.or_left_comm, Bool.or_comm]
      · simp [hxc]

theorem plane_pos_ne (n w j i b c : Nat) (hi : i < n) (hj : j < n)
    (_hb : b < w) (hc : c < w) (hij : i ≠ j) : c*n + j ≠ b*n + i := by
  intro h
  rcases Nat.lt_trichotomy b c with hlt | heq | hgt
  · have hmul : (b+1)*n ≤ c*n := Nat.mul_le_mul_right n (by omega)
    have hbi : b*n+i < (b+1)*n := by rw [Nat.succ_mul]; omega
    omega
  · subst c
    exact hij (Nat.add_left_cancel h).symm
  · have hmul : (c+1)*n ≤ b*n := Nat.mul_le_mul_right n (by omega)
    have hcj : c*n+j < (c+1)*n := by rw [Nat.succ_mul]; omega
    omega


theorem planeStep_bit (n w j x i b acc : Nat) (hi : i < n) (hj : j < n)
    (hb : b < w) :
    (planeStep n w j x acc).testBit (b*n+i) =
      (acc.testBit (b*n+i) || (if i = j then x.testBit b else false)) := by
  rw [planeStep_testBit]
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
      have hmul : c*n = b*n := Nat.add_right_cancel (of_decide_eq_true hpred.2)
      have hn : 0 < n := by omega
      have hcb : c = b := Nat.eq_of_mul_eq_mul_right hn hmul
      simpa [hcb] using hpred.1
    · intro hxb
      refine ⟨b, by simp [hb], ?_⟩
      simp [hxb]
  · simp only [hij, ite_false]
    rw [List.any_eq_false]
    intro c hc hpred
    simp only [Bool.and_eq_true] at hpred
    have hcw : c < w := by simpa using hc
    exact plane_pos_ne n w j i b c hi hj hb hcw hij (of_decide_eq_true hpred.2)



theorem rowStep_testBit (w j x p acc : Nat) :
    (rowStep w j x acc).testBit p =
      (acc.testBit p || (List.range w).any (fun c => x.testBit c && decide (brev (j*w+c) = p))) := by
  unfold rowStep
  generalize hs : List.range w = cs
  clear hs
  induction cs generalizing acc with
  | nil => simp
  | cons c cs ih =>
      change (List.foldl (fun a c => if x.testBit c then a ||| 2 ^ (brev (j*w+c)) else a)
        (if x.testBit c then acc ||| 2 ^ (brev (j*w+c)) else acc) cs).testBit p =
        (acc.testBit p || ((c::cs).any (fun c => x.testBit c && decide (brev (j*w+c) = p))))
      rw [ih]
      by_cases hxc : x.testBit c
      · simp [hxc, Nat.testBit_or, Nat.testBit_two_pow, Bool.or_assoc, Bool.or_left_comm, Bool.or_comm]
      · simp [hxc]

theorem row_pos_ne (w j i b c : Nat) (hb : b < w) (hc : c < w)
    (hij : i ≠ j) : j*w + c ≠ i*w + b := by
  intro h
  rcases Nat.lt_or_gt_of_ne hij with hij' | hij'
  · have h1 : i*w + b < (i+1)*w := by rw [Nat.succ_mul]; omega
    have h2 : (i+1)*w ≤ j*w := Nat.mul_le_mul_right w (by omega)
    omega
  · have h1 : j*w + c < (j+1)*w := by rw [Nat.succ_mul]; omega
    have h2 : (j+1)*w ≤ i*w := Nat.mul_le_mul_right w (by omega)
    omega

theorem rowStep_bit (w j x i b acc : Nat) (hb : b < w) :
    (rowStep w j x acc).testBit (brev (i*w+b)) =
      (acc.testBit (brev (i*w+b)) || (if i = j then x.testBit b else false)) := by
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
      have : c = b := by
        have hpos : i*w + c = i*w + b := brev_inj (of_decide_eq_true hpred.2)
        exact Nat.add_left_cancel hpos
      simpa [this] using hpred.1
    · intro hxb
      refine ⟨b, by simp [hb], ?_⟩
      simp [hxb]
  · simp only [hij, ite_false]
    rw [List.any_eq_false]
    intro c hc hpred
    simp only [Bool.and_eq_true] at hpred
    have hcw : c < w := by simpa using hc
    have hpos : j*w + c = i*w + b := brev_inj (of_decide_eq_true hpred.2)
    exact row_pos_ne w j i b c hb hcw hij hpos

theorem zipIdx_foldl_eq (w s acc : Nat) (xs : List Nat) :
    (xs.zipIdx s).foldl (fun a (x,j) => rowStep w j x a) acc = imgAcc w s acc xs := by
  induction xs generalizing s acc with
  | nil => rfl
  | cons x xs ih =>
      change (xs.zipIdx (s+1)).foldl (fun a (x,j) => rowStep w j x a) (rowStep w s x acc) =
        imgAcc w (s+1) (rowStep w s x acc) xs
      exact ih (s+1) (rowStep w s x acc)

theorem imgAcc_bit (w s acc : Nat) (xs : List Nat) (i b : Nat) (hb : b < w) :
    (imgAcc w s acc xs).testBit (brev (i*w+b)) =
      (if s ≤ i then (acc.testBit (brev (i*w+b)) || (xs[i-s]?.getD 0).testBit b)
       else acc.testBit (brev (i*w+b))) := by
  induction xs generalizing s acc with
  | nil =>
      simp [imgAcc]
  | cons x xs ih =>
      simp only [imgAcc]
      rw [ih]
      rw [rowStep_bit w s x i b acc hb]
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

theorem bit_sum_mod (x w : Nat) :
    ((List.range w).map (fun b => if x.testBit b then 2^b else 0)).sum = x % 2^w := by
  induction w with
  | zero => simp [Nat.mod_one]
  | succ w ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih]
      rw [Nat.mod_pow_succ]
      change x % 2^w + (if x.testBit w then 2^w else 0) =
        x % 2^w + 2^w * (x / 2^w % 2)
      have hbit : x.testBit w = decide (x / 2^w % 2 = 1) := by
        simpa [Nat.testBit_zero] using (Nat.testBit_add x 0 w)
      rw [hbit]
      by_cases h : x / 2^w % 2 = 1
      · simp [h]
      · have hlt : x / 2^w % 2 < 2 := Nat.mod_lt _ (by decide)
        have hz : x / 2^w % 2 = 0 := by omega
        simp [h, hz]

end V1

namespace V2
def pos (n i b : Nat) : Nat := b*n + (if b%2=0 then i else n-1-i)


theorem pos_lt (n i b : Nat) (hi : i < n) : pos n i b < (b+1)*n := by
  unfold pos
  rw [Nat.succ_mul]
  split <;> omega


end V2

end TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
