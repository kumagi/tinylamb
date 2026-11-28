import TinylambOpt.ResearchProofs.SharedPairs.Pair_d666eedea1
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1c8f5c251c
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d666eedea1.V1 (mod_mul_256)
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem fromLittle_append_singleton (l : List Nat) (b : Nat) :
    fromLittle (l ++ [b]) = fromLittle l + 256 ^ l.length * b := by
  induction l with
  | nil => simp [fromLittle]
  | cons x xs ih =>
      simp only [List.cons_append, fromLittle]
      rw [ih]
      simp only [List.length_cons, Nat.pow_succ]
      rw [Nat.mul_comm (256 ^ xs.length) 256, Nat.mul_assoc]
      omega

theorem fromLittle_little (v k : Nat) :
    fromLittle ((List.range k).map (fun j => (v / 256 ^ j) % 256)) = v % 256 ^ k := by
  induction k with
  | zero => simp [fromLittle, Nat.mod_one]
  | succ k ih =>
      rw [List.range_succ, List.map_append]
      simp only [List.map_cons, List.map_nil]
      rw [fromLittle_append_singleton]
      simp only [List.length_map, List.length_range]
      rw [ih, Nat.pow_succ]
      exact (mod_mul_256 v (256 ^ k) (Nat.pow_pos (by decide : 0 < 256))).symm

theorem little_succ_append (v k : Nat) :
    little v (k + 1) = little v k ++ [(v / 256 ^ k) % 256] := by
  unfold little
  rw [List.range_succ, List.map_append]
  simp

theorem little_cons (v k : Nat) :
    little v (k + 1) = (v % 256) :: little (v / 256) k := by
  unfold little
  rw [List.range_succ_eq_map, List.map_cons, List.map_map]
  simp only [Nat.pow_zero, Nat.div_one]
  congr 1
  apply List.map_congr_left
  intro i hi
  simp only [Function.comp_apply]
  have hp : 256 ^ Nat.succ i = 256 * 256 ^ i := Nat.pow_succ'
  rw [hp, ← Nat.div_div_eq_div_mul]

theorem little_drop (v s k : Nat) :
    (little v k).drop s = little (v / 256 ^ s) (k - s) := by
  induction s generalizing v k with
  | zero => simp [little]
  | succ s ih =>
      cases k with
      | zero => simp [little]
      | succ k =>
          rw [little_cons, List.drop_succ_cons, ih]
          have hp : (v / 256) / 256 ^ s = v / 256 ^ (s + 1) := by
            rw [Nat.div_div_eq_div_mul, Nat.pow_succ']
          rw [hp]
          congr 1
          omega

theorem little_take_le (v k m : Nat) (hm : m ≤ k) :
    (little v k).take m = little v m := by
  induction k generalizing m with
  | zero =>
      have : m = 0 := by omega
      subst m
      simp [little]
  | succ k ih =>
      by_cases hmk : m ≤ k
      · rw [little_succ_append, List.take_append_of_le_length]
        · exact ih m hmk
        · simpa [little] using hmk
      · have hm_eq : m = k + 1 := by omega
        subst m
        simpa [little] using (List.take_length (l := little v (k + 1)))

theorem bits_le_byteCount (bits : Nat) : bits ≤ 8 * byteCount bits := by
  unfold byteCount
  have hmod : (bits + 7) % 8 < 8 := Nat.mod_lt _ (by decide)
  have hdiv := Nat.mod_add_div (bits + 7) 8
  omega

theorem byteCount_le_of_le (bits b : Nat) (h : bits ≤ 8 * b) : byteCount bits ≤ b := by
  unfold byteCount
  have hmod : (bits + 7) % 8 < 8 := Nat.mod_lt _ (by decide)
  have hdiv := Nat.mod_add_div (bits + 7) 8
  omega

theorem word_shift (w : Nat) (xs : List Nat) (h : ∀ x ∈ xs, x < 2 ^ w) :
    word w xs / 2 ^ w = word w (List.drop 1 xs) := by
  cases xs with
  | nil => simp [word]
  | cons x xs =>
      have hx : x < 2 ^ w := h x (by simp)
      have hxmod : x % 2 ^ w = x := Nat.mod_eq_of_lt hx
      have hxdiv : x / 2 ^ w = 0 := Nat.div_eq_of_lt hx
      rw [word, hxmod]
      rw [Nat.add_comm]
      rw [Nat.mul_add_div (Nat.two_pow_pos w) (word w xs) x, hxdiv, Nat.add_zero]
      simp

theorem word_digit (w i : Nat) (xs : List Nat) (h : ∀ x ∈ xs, x < 2 ^ w)
    (hi : i < xs.length) : (word w xs / 2 ^ (i * w)) % 2 ^ w = xs[i] := by
  induction i generalizing xs with
  | zero =>
      simp only [Nat.zero_mul, Nat.pow_zero, Nat.div_one]
      cases xs with
      | nil => simp at hi
      | cons x xs =>
          have hx : x < 2 ^ w := h x (by simp)
          simp [word, Nat.mod_eq_of_lt hx]
  | succ i ih =>
      cases xs with
      | nil => simp at hi
      | cons x xs =>
          have ht : ∀ y ∈ xs, y < 2 ^ w := by
            intro y hy
            exact h y (by simp [hy])
          have hp : 2 ^ ((i + 1) * w) = 2 ^ w * 2 ^ (i * w) := by
            have hmul : (i + 1) * w = w + i * w := by
              rw [Nat.succ_mul, Nat.add_comm]
            rw [hmul, Nat.pow_add]
          rw [hp, ← Nat.div_div_eq_div_mul, word_shift w (x :: xs) h]
          have hi' : i < xs.length := Nat.lt_of_succ_lt_succ (by simpa using hi)
          exact ih xs ht hi'

theorem takeAt_pack (w i : Nat) (xs : List Nat) (hbound : ∀ x ∈ xs, x < 2 ^ w)
    (hi : i < xs.length) : takeAt (pack w xs) w i = xs[i] := by
  by_cases hw : w = 0
  · subst w
    have hxi : xs[i] = 0 := by
      have hb := hbound (xs[i]) (List.getElem_mem hi)
      simpa using hb
    simp [takeAt, pack, byteCount, hxi, fromLittle]
  · let v := word w xs
    let k := byteCount (xs.length * w)
    let start := i * w / 8
    let shift := i * w % 8
    let m := byteCount (shift + w)
    have hk_bits : xs.length * w ≤ 8 * k := by
      simpa [k] using bits_le_byteCount (xs.length * w)
    have hiw_le : i * w ≤ xs.length * w := Nat.mul_le_mul_right w (Nat.le_of_lt hi)
    have hiw1_le : (i + 1) * w ≤ xs.length * w :=
      Nat.mul_le_mul_right w (Nat.succ_le_of_lt hi)
    have hstep : (i + 1) * w = i * w + w := by rw [Nat.succ_mul]
    have hstart_le_k : start ≤ k := by
      have hdiv : i * w / 8 ≤ (8 * k) / 8 := Nat.div_le_div_right (by omega)
      have hcancel : (8 * k) / 8 = k := by omega
      simpa [start, hcancel] using hdiv
    have hshiftlt : shift < 8 := by
      dsimp [shift]
      exact Nat.mod_lt _ (by decide)
    have hiweq : i * w = 8 * start + shift := by
      dsimp [start, shift]
      have hmad := Nat.div_add_mod (i * w) 8
      omega
    have hmulsub : 8 * (k - start) = 8 * k - 8 * start := by omega
    have hwindow : shift + w ≤ 8 * (k - start) := by
      rw [hmulsub]
      omega
    have hm_le : m ≤ k - start := by
      dsimp [m]
      exact byteCount_le_of_le (shift + w) (k - start) hwindow
    have hfl : fromLittle ((little v k).drop start |>.take m) =
        (v / 256 ^ start) % 256 ^ m := by
      rw [little_drop, little_take_le _ _ _ hm_le]
      simpa [little] using (fromLittle_little (v / 256 ^ start) m)
    change (fromLittle ((little v k).drop start |>.take m) / 2 ^ shift) % 2 ^ w = xs[i]
    rw [hfl]
    have h8m_ge_shift : shift ≤ 8 * m := by
      have hb := bits_le_byteCount (shift + w)
      dsimp [m] at hb ⊢
      omega
    have h8m_ge_w : w ≤ 8 * m - shift := by
      have hb := bits_le_byteCount (shift + w)
      dsimp [m] at hb ⊢
      omega
    have hpow256 : 256 ^ m = 2 ^ (8 * m) := by
      have h256 : (256 : Nat) = 2 ^ 8 := by decide
      rw [h256, Nat.pow_mul]
    let q := v / 256 ^ start
    let r := q % 256 ^ m
    let t := q / 256 ^ m
    have hq : q = r + 256 ^ m * t := by
      dsimp [r, t, q]
      exact (Nat.mod_add_div (v / 256 ^ start) (256 ^ m)).symm
    have hdivq : q / 2 ^ shift = r / 2 ^ shift + 2 ^ (8 * m - shift) * t := by
      rw [hq, hpow256]
      have hfactor : 2 ^ (8 * m) = 2 ^ shift * 2 ^ (8 * m - shift) := by
        rw [← Nat.pow_add]
        congr 1
        omega
      rw [hfactor, Nat.mul_assoc]
      exact Nat.add_mul_div_left r (2 ^ (8 * m - shift) * t) (Nat.two_pow_pos shift)
    have hmod_eq : (q / 2 ^ shift) % 2 ^ w = (r / 2 ^ shift) % 2 ^ w := by
      rw [hdivq]
      have hfactor : 2 ^ (8 * m - shift) * t =
          2 ^ w * (2 ^ (8 * m - shift - w) * t) := by
        have hexp : 8 * m - shift = w + (8 * m - shift - w) := by omega
        rw [hexp, Nat.pow_add, Nat.mul_assoc]
        simp
      rw [hfactor]
      exact Nat.add_mul_mod_self_left (r / 2 ^ shift) (2 ^ w)
        (2 ^ (8 * m - shift - w) * t)
    have h256start : 256 ^ start = 2 ^ (8 * start) := by
      have h256 : (256 : Nat) = 2 ^ 8 := by decide
      rw [h256, Nat.pow_mul]
    have hqv : q / 2 ^ shift = v / 2 ^ (i * w) := by
      dsimp [q]
      rw [h256start, Nat.div_div_eq_div_mul]
      have hp : 2 ^ (8 * start) * 2 ^ shift = 2 ^ (i * w) := by
        rw [← Nat.pow_add]
        congr 1
        omega
      rw [hp]
    rw [← hmod_eq, hqv]
    exact word_digit w i xs hbound hi

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1c8f5c251c
