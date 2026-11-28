import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem dictionaryProbe_of_lossless (l : Layout) (hl : lossless l) : dictionaryProbe l := by
  intro w xs dict keys hkeys
  apply List.map_congr_left
  intro i hi
  rw [hl w xs i (hkeys i hi)]

theorem mem_lanes {b w : Nat} : b ∈ lanes w ↔ b < w := by
  simp [lanes, List.mem_range]

theorem getD_eq_map (xs : List Nat) (f : Nat → Nat) :
    (List.range xs.length).map (fun i => f (xs[i]?.getD 0)) = xs.map f := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      have h : (List.range (x :: xs).length).map (fun i => f ((x :: xs)[i]?.getD 0)) =
          f x :: (List.range xs.length).map (fun i => f (xs[i]?.getD 0)) := by
        rw [show (x :: xs).length = xs.length + 1 from rfl, List.range_succ_eq_map]
        simp [List.getElem?_cons_succ]
      rw [h, ih]
      rfl

theorem testBit_or_iff (x y i : Nat) : (x ||| y).testBit i = (x.testBit i || y.testBit i) := by
  simp [Nat.testBit_or]

theorem testBit_two_pow (i j : Nat) : (2 ^ i).testBit j = decide (i = j) := by
  simp [Nat.testBit_two_pow]

theorem testBit_foldl_row (f : Nat → Nat) (cond : Nat → Bool) (bs : List Nat) (acc : Nat) (p : Nat)
    (hinj : ∀ a ∈ bs, ∀ b ∈ bs, f a = f b → a = b) :
    ((bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) acc).testBit p) =
    (acc.testBit p || (bs.any (fun b => cond b && decide (f b = p)))) := by
  induction bs generalizing acc with
  | nil => simp
  | cons b bs ih =>
      simp only [List.foldl_cons, List.any_cons]
      have hinj_bs : ∀ a ∈ bs, ∀ c ∈ bs, f a = f c → a = c :=
        fun a ha c hc => hinj a (List.mem_cons_of_mem _ ha) c (List.mem_cons_of_mem _ hc)
      by_cases hc : cond b = true
      · rw [if_pos hc]
        rw [ih (acc ||| 2 ^ f b) hinj_bs]
        rw [testBit_or_iff, testBit_two_pow]
        simp only [hc, Bool.true_and]
        by_cases hfb : f b = p
        · subst hfb
          simp
        · have hd : decide (f b = p) = false := decide_eq_false hfb
          rw [hd]
          cases acc.testBit p <;> cases bs.any (fun a => cond a && decide (f a = p)) <;> simp
      · have hc' : cond b = false := Bool.eq_false_iff.mpr hc
        rw [if_neg (by simp [hc'])]
        rw [ih acc hinj_bs]
        simp [hc']

theorem testBit_image_fold (l : Layout) (w : Nat) (xs : List Nat) (p : Nat)
    (lxs : List (Nat × Nat)) (acc : Nat)
    (hmem : ∀ x i, (x, i) ∈ lxs → i < xs.length)
    (hinj : ∀ i j a b, (∃ x, (x, i) ∈ lxs) → j < xs.length → a < w → b < w →
      l.bit xs.length w i a = l.bit xs.length w j b → i = j ∧ a = b) :
    ((lxs.foldl (fun acc (x, i) => (lanes w).foldl
      (fun a b => if x.testBit b then a ||| 2 ^ (l.bit xs.length w i b) else a) acc) acc).testBit p) =
      (acc.testBit p || lxs.any (fun (x, i) =>
        (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p)))) := by
  induction lxs generalizing acc with
  | nil => simp
  | cons xi rest ih =>
      obtain ⟨x, i⟩ := xi
      simp only [List.foldl_cons, List.any_cons]
      have hi : i < xs.length := hmem x i (by simp)
      have hmem_rest : ∀ x' i', (x', i') ∈ rest → i' < xs.length :=
        fun x' i' hm => hmem x' i' (by simp [hm])
      have hinj_rest : ∀ i' j a b, (∃ x, (x, i') ∈ rest) → j < xs.length → a < w → b < w →
          l.bit xs.length w i' a = l.bit xs.length w j b → i' = j ∧ a = b :=
        fun i' j a b hex hj ha hb heq => by
          obtain ⟨x', hx'⟩ := hex
          exact hinj i' j a b ⟨x', by simp [hx']⟩ hj ha hb heq
      rw [ih _ hmem_rest hinj_rest]
      rw [testBit_foldl_row (fun b => l.bit xs.length w i b) (fun b => x.testBit b)
        (lanes w) acc p]
      · simp [Bool.or_assoc]
      · intro a ha b hb heq
        have ha' : a < w := (mem_lanes.mp ha)
        have hb' : b < w := (mem_lanes.mp hb)
        exact (hinj i i a b ⟨x, by simp⟩ hi ha' hb' heq).2

theorem mod_two_mul (x p : Nat) (hp : 0 < p) :
    x % (2 * p) = x % p + p * (x / p % 2) := by
  have hq : x / p = 2 * (x / p / 2) + x / p % 2 := (Nat.div_add_mod (x / p) 2).symm
  have hmod : x % p < p := Nat.mod_lt x hp
  have hr : x / p % 2 = 0 ∨ x / p % 2 = 1 := by omega
  rcases hr with h0 | h1
  · rw [h0]
    simp
    calc
      x % (2 * p) = (p * (x / p) + x % p) % (2 * p) := by rw [Nat.div_add_mod]
      _ = (p * (2 * (x / p / 2)) + x % p) % (2 * p) := by
        have hq0 : x / p = 2 * (x / p / 2) := by
          have ht := hq
          rw [h0, Nat.add_zero] at ht
          exact ht
        exact congrArg (fun t => (p * t + x % p) % (2 * p)) hq0
      _ = (x % p + (2 * p) * (x / p / 2)) % (2 * p) := by
        congr 1
        simp [Nat.mul_add, Nat.add_mul, Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm]
        omega
      _ = x % p := by
        rw [Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt]
        omega
  · rw [h1]
    simp
    calc
      x % (2 * p) = (p * (x / p) + x % p) % (2 * p) := by rw [Nat.div_add_mod]
      _ = (p * (2 * (x / p / 2) + 1) + x % p) % (2 * p) := by
        have hq1 : x / p = 2 * (x / p / 2) + 1 := by
          have ht := hq
          rw [h1] at ht
          exact ht
        exact congrArg (fun t => (p * t + x % p) % (2 * p)) hq1
      _ = ((p + x % p) + (2 * p) * (x / p / 2)) % (2 * p) := by
        congr 1
        simp [Nat.mul_add, Nat.add_mul, Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm]
        omega
      _ = p + x % p := by
        rw [Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt]
        omega
      _ = x % p + p := by omega

theorem sum_testBit_eq_mod (x w : Nat) :
    ((List.range w).map (fun b => if x.testBit b then 2 ^ b else 0)).sum = x % 2 ^ w := by
  induction w with
  | zero => simp [Nat.mod_one]
  | succ w ih =>
      rw [List.range_succ, List.map_append, List.map_cons, List.map_nil, List.sum_append, List.sum_cons,
        List.sum_nil, Nat.add_zero]
      have hdiv : x / 2 ^ w % 2 = if x.testBit w then 1 else 0 := by
        rw [Nat.testBit_eq_decide_div_mod_eq]
        by_cases h : x / 2 ^ w % 2 = 1
        · simp [h]
        · have h0 : x / 2 ^ w % 2 = 0 := by omega
          simp [h0]
      have hmod2 : x % 2 ^ (w + 1) = x % 2 ^ w + 2 ^ w * (x / 2 ^ w % 2) := by
        simpa [Nat.pow_succ, Nat.mul_comm] using (Nat.mod_mul (a := 2 ^ w) (b := 2) (x := x))
      rw [ih, hmod2, hdiv]
      split <;> omega

theorem testBit_rowMask (l : Layout) (n w i p : Nat)
    (hno : ∀ j a b, j < n → a < w → b < w → l.bit n w j a = l.bit n w i b → j = i ∧ a = b) :
    (rowMask l n w i).testBit p = (lanes w).any (fun b => decide (l.bit n w i b = p)) := by
  unfold rowMask lanes
  have hgen : ∀ (bs : List Nat) (acc : Nat),
      (∀ b ∈ bs, b < w) →
      ((bs.foldl (fun a b => a ||| 2 ^ l.bit n w i b) acc).testBit p =
       (acc.testBit p || bs.any (fun b => decide (l.bit n w i b = p)))) := by
    intro bs acc
    induction bs generalizing acc with
    | nil => simp
    | cons b bs ih =>
        intro hmem
        simp only [List.foldl_cons, List.any_cons]
        have hb : b < w := hmem b (List.mem_cons_self ..)
        have hbs : ∀ c ∈ bs, c < w := fun c hc => hmem c (List.mem_cons_of_mem _ hc)
        rw [ih (acc ||| 2 ^ l.bit n w i b) hbs, Nat.testBit_or, Nat.testBit_two_pow]
        by_cases hbp : l.bit n w i b = p
        · subst hbp; simp
        · simp [hbp]
  rw [hgen (List.range w) 0 (fun b hb => by simpa [List.mem_range] using hb)]
  simp

theorem testBit_image (l : Layout) (w : Nat) (xs : List Nat) (p : Nat)
    (hno : ∀ i j a b, i < xs.length → j < xs.length → a < w → b < w →
      l.bit xs.length w i a = l.bit xs.length w j b → i = j ∧ a = b) :
    (image l w xs).testBit p =
      (xs.zipIdx.any (fun (x,i) => (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p)))) := by
  unfold image
  have hgen : ∀ (lxs : List (Nat × Nat)) (acc : Nat),
      (∀ x i, (x,i) ∈ lxs → i < xs.length) →
      (∀ i j a b, (∃ x, (x,i) ∈ lxs) → j < xs.length → a < w → b < w →
        l.bit xs.length w i a = l.bit xs.length w j b → i = j ∧ a = b) →
      ((lxs.foldl (fun acc (x,i) => (lanes w).foldl
        (fun a b => if x.testBit b then a ||| 2^(l.bit xs.length w i b) else a) acc) acc).testBit p =
       (acc.testBit p || lxs.any (fun (x,i) => (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p))))) := by
    intro lxs
    induction lxs with
    | nil => intro acc _ _; simp
    | cons xi rest ih =>
        intro acc hmem hno'
        obtain ⟨x, i⟩ := xi
        simp only [List.foldl_cons, List.any_cons]
        have hi : i < xs.length := hmem x i (List.mem_cons_self ..)
        have hmem_rest : ∀ x' i', (x',i') ∈ rest → i' < xs.length :=
          fun x' i' hm => hmem x' i' (List.mem_cons_of_mem _ hm)
        have hno_rest : ∀ i' j a b, (∃ x, (x,i') ∈ rest) → j < xs.length → a < w → b < w →
            l.bit xs.length w i' a = l.bit xs.length w j b → i' = j ∧ a = b :=
          fun i' j a b hex hj ha hb heq => hno' i' j a b (by obtain ⟨x,hx⟩ := hex; exact ⟨x, List.mem_cons_of_mem _ hx⟩) hj ha hb heq
        rw [ih _ hmem_rest hno_rest]
        rw [testBit_foldl_row (fun b => l.bit xs.length w i b) (fun b => x.testBit b) (lanes w) acc p]
        · simp only [Bool.or_assoc]
        · intro a ha b hb heq
          have ha' : a < w := by simpa [mem_lanes] using ha
          have hb' : b < w := by simpa [mem_lanes] using hb
          exact (hno i i a b hi hi ha' hb' heq).2
  have hmem : ∀ x i, (x,i) ∈ xs.zipIdx → i < xs.length := by
    intro x i h
    have hlt := List.snd_lt_of_mem_zipIdx h
    simpa [List.length_zipIdx] using hlt
  have hno' : ∀ i j a b, (∃ x, (x,i) ∈ xs.zipIdx) → j < xs.length → a < w → b < w →
      l.bit xs.length w i a = l.bit xs.length w j b → i = j ∧ a = b :=
    fun i j a b hex hj ha hb heq => by
      obtain ⟨x, hx⟩ := hex
      exact hno i j a b (hmem x i hx) hj ha hb heq
  rw [hgen xs.zipIdx 0 hmem hno']
  simp


theorem testBit_rowBits (l : Layout) (n w i x p : Nat)
    (hno : ∀ j a b, j < n → a < w → b < w → l.bit n w j a = l.bit n w i b → j = i ∧ a = b) :
    (rowBits l n w i x).testBit p = (lanes w).any (fun b => x.testBit b && decide (l.bit n w i b = p)) := by
  unfold rowBits lanes
  have hgen : ∀ (bs : List Nat) (acc : Nat),
      (∀ b ∈ bs, b < w) →
      ((bs.foldl (fun a b => if x.testBit b then a ||| 2 ^ l.bit n w i b else a) acc).testBit p =
       (acc.testBit p || bs.any (fun b => x.testBit b && decide (l.bit n w i b = p)))) := by
    intro bs acc
    induction bs generalizing acc with
    | nil => simp
    | cons b bs ih =>
        intro hmem
        simp only [List.foldl_cons, List.any_cons]
        have hb : b < w := hmem b (List.mem_cons_self ..)
        have hbs : ∀ c ∈ bs, c < w := fun c hc => hmem c (List.mem_cons_of_mem _ hc)
        by_cases hx : x.testBit b = true
        · rw [if_pos hx, ih (acc ||| 2 ^ l.bit n w i b) hbs, Nat.testBit_or, Nat.testBit_two_pow]
          simp only [hx, Bool.true_and]
          by_cases hbp : l.bit n w i b = p
          · subst hbp; cases acc.testBit (l.bit n w i b) <;> cases bs.any (fun c => x.testBit c && decide (l.bit n w i c = l.bit n w i b)) <;> simp
          · simp [hbp]
        · have hx' : x.testBit b = false := Bool.eq_false_iff.mpr hx
          rw [if_neg (by simp [hx']), ih acc hbs]
          simp [hx']
  rw [hgen (List.range w) 0 (fun b hb => by simpa [List.mem_range] using hb)]
  simp

theorem mod_two_pow_succ (x w : Nat) :
    x % 2 ^ (w + 1) = x % 2 ^ w + 2 ^ w * (x / 2 ^ w % 2) := by
  have hp : 0 < 2 ^ w := Nat.pow_pos (by decide : (0 : Nat) < 2)
  simpa [Nat.pow_succ, Nat.mul_comm] using (mod_two_mul x (2 ^ w) hp)

end V1

namespace V2
theorem testBit_foldl_row (f : Nat → Nat) (cond : Nat → Bool) (bs : List Nat)
    (acc : Nat) (p : Nat) (hinj : ∀ a ∈ bs, ∀ b ∈ bs, f a = f b → a = b) :
    ((bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) acc).testBit p) =
      (acc.testBit p || (bs.any (fun b => cond b && decide (f b = p)))) := by
  induction bs generalizing acc with
  | nil => simp
  | cons b bs ih =>
      simp only [List.foldl_cons, List.any_cons]
      have hinj_bs : ∀ a ∈ bs, ∀ c ∈ bs, f a = f c → a = c :=
        fun a ha c hc => hinj a (by simp [ha]) c (by simp [hc])
      by_cases hc : cond b = true
      · rw [ite_eq_left hc]
        rw [ih (acc ||| 2 ^ f b) hinj_bs]
        simp only [Nat.testBit_or, Nat.testBit_two_pow, hc, Bool.true_and, Bool.or_assoc]
      · have hc' : cond b = false := Bool.eq_false_iff.mpr hc
        simp [hc', ih acc hinj_bs]

theorem sum_testBit_eq_mod (x w : Nat) :
    ((List.range w).map (fun b => if x.testBit b then 2 ^ b else 0)).sum = x % 2 ^ w := by
  induction w with
  | zero => simp [Nat.mod_one]
  | succ w ih =>
      rw [List.range_succ, List.map_append, List.map_cons, List.map_nil, List.sum_append, List.sum_cons,
        List.sum_nil, Nat.add_zero]
      have hpow : 2 ^ (w + 1) = 2 * 2 ^ w := by rw [Nat.pow_succ, Nat.mul_comm]
      have hdiv : x / 2 ^ w % 2 = if x.testBit w then 1 else 0 := by
        rw [Nat.testBit_eq_decide_div_mod_eq]
        by_cases h : x / 2 ^ w % 2 = 1
        · simp [h]
        · have h0 : x / 2 ^ w % 2 = 0 := by omega
          simp [h0, h]
      have hmod2 : x % 2 ^ (w + 1) = x % 2 ^ w + 2 ^ w * (x / 2 ^ w % 2) :=
        Nat.mod_pow_succ
      rw [ih, hmod2, hdiv]
      split <;> omega

end V2

end TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
