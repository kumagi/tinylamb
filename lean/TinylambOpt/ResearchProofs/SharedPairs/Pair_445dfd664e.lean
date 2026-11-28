import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
def alt (k : Nat) (x : Series) : Int :=
  ((x.zipIdx k).map (fun (v, i) => (-1 : Int) ^ i * v)).sum

theorem measure_alt (x : Series) : AlternatingBalance.measure x = alt 0 x := by
  rfl

theorem alt_cons (k : Nat) (a : Int) (xs : Series) :
    alt k (a :: xs) = (-1 : Int) ^ k * a + alt (k + 1) xs := by
  simp [alt, List.zipIdx_cons]

theorem neg_one_pow_succ (n : Nat) : (-1 : Int) ^ (n + 1) = -((-1 : Int) ^ n) := by
  rw [Int.pow_succ]
  omega

theorem alt_shift (k : Nat) (x : Series) : alt k x = (-1 : Int) ^ k * alt 0 x := by
  induction x generalizing k with
  | nil => simp [alt]
  | cons a xs ih =>
      rw [alt_cons, ih (k + 1)]
      rw [alt_cons, ih 1]
      rw [neg_one_pow_succ]
      simp only [Int.pow_zero]
      grind

theorem measure_cons (a : Int) (xs : Series) :
    AlternatingBalance.measure (a :: xs) = a - AlternatingBalance.measure xs := by
  rw [measure_alt, measure_alt, alt_cons, alt_shift 1]
  rw [neg_one_pow_succ]
  simp only [Int.pow_zero]
  grind

theorem neg_one_pow_two_mul (m : Nat) : (-1 : Int) ^ (2 * m) = 1 := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [Nat.mul_succ, Int.pow_add, ih]
      simp

theorem alt_append (k : Nat) (x y : Series) :
    alt k (x ++ y) = alt k x + alt (k + x.length) y := by
  induction x generalizing k with
  | nil => simp [alt]
  | cons a xs ih =>
      rw [List.cons_append, alt_cons, alt_cons, ih (k + 1)]
      rw [show k + 1 + xs.length = k + (xs.length + 1) by omega]
      simp only [List.length_cons]
      omega

theorem neg_one_pow_even (k : Nat) : (-1 : Int) ^ (2 * k) = 1 := by
  induction k with
  | zero => decide
  | succ k ih =>
      rw [show 2 * (k + 1) = 2 * k + 2 by omega]
      rw [Int.pow_add, ih]
      rw [show (-1 : Int) ^ 2 = 1 by decide]
      omega

theorem neg_one_pow_of_mod_zero (n : Nat) (h : n % 2 = 0) : (-1 : Int) ^ n = 1 := by
  have hn : n = 2 * (n / 2) := by omega
  rw [hn, neg_one_pow_two_mul]

theorem neg_one_pow_odd (k : Nat) : (-1 : Int) ^ (2 * k + 1) = -1 := by
  rw [Int.pow_succ, neg_one_pow_even]
  omega

theorem neg_one_pow_of_mod_one (n : Nat) (h : n % 2 = 1) : (-1 : Int) ^ n = -1 := by
  have hn : n = 2 * (n / 2) + 1 := by omega
  rw [hn, Int.pow_add, neg_one_pow_two_mul]
  simp

theorem neg_one_pow_mod (n : Nat) :
    (-1 : Int) ^ n = if n % 2 == 0 then 1 else -1 := by
  by_cases h : n % 2 == 0
  · have h0 : n % 2 = 0 := by simpa using h
    have hm := Nat.mod_add_div n 2
    have hn : n = 2 * (n / 2) := by omega
    rw [ite_eq_left h, hn]
    exact neg_one_pow_even (n / 2)
  · have hlt : n % 2 < 2 := Nat.mod_lt _ (by decide)
    have hn0 : ¬ n % 2 = 0 := by simpa using h
    have h0 : n % 2 = 1 := by omega
    have hm := Nat.mod_add_div n 2
    have hn : n = 2 * (n / 2) + 1 := by omega
    rw [ite_eq_right h, hn]
    exact neg_one_pow_odd (n / 2)

theorem measure_singleton (a : Int) : AlternatingBalance.measure [a] = a := by
  simp [AlternatingBalance.measure]

theorem measure_repeated (n : Nat) (a : Int) :
    AlternatingBalance.measure (repeated n a) = ((n % 2 : Nat) : Int) * a := by
  induction n with
  | zero => simp [repeated, AlternatingBalance.measure]
  | succ n ih =>
      rw [show repeated (n + 1) a = a :: repeated n a by
        simp [repeated, List.replicate_succ], measure_cons, ih]
      have hlt : n % 2 < 2 := Nat.mod_lt _ (by decide)
      by_cases h : n % 2 == 0
      · have h0 : n % 2 = 0 := by simpa using h
        have h1 : (n + 1) % 2 = 1 := by omega
        rw [h0, h1]
        grind
      · have hn0 : ¬ n % 2 = 0 := by simpa using h
        have h0 : n % 2 = 1 := by omega
        have h1 : (n + 1) % 2 = 0 := by omega
        rw [h0, h1]
        grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
