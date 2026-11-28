import TinylambOpt.ResearchGoals.Compression.Wire

namespace TinylambOpt.ResearchProofs.Compression.BitPackingCommon

open TinylambOpt.ResearchGoals.Compression.Wire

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
      rw [Nat.add_comm, Nat.mul_add_div (Nat.two_pow_pos w) (word w xs) x, hxdiv, Nat.add_zero]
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
          have hxs : ∀ y ∈ xs, y < 2 ^ w := fun y hy => h y (by simp [hy])
          have hhi : i < xs.length := by simpa using hi
          have hpow : 2 ^ ((i + 1) * w) = 2 ^ w * 2 ^ (i * w) := by
            have he : (i + 1) * w = w + i * w := by rw [Nat.succ_mul, Nat.add_comm]
            rw [he, Nat.pow_add]
          rw [hpow, ← Nat.div_div_eq_div_mul]
          rw [word_shift w (x :: xs) h]
          simpa using ih xs hxs hhi

theorem word_map_mod (w : Nat) (xs : List Nat) :
    word w (xs.map (· % 2 ^ w)) = word w xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      simp [word, ih]

end TinylambOpt.ResearchProofs.Compression.BitPackingCommon
