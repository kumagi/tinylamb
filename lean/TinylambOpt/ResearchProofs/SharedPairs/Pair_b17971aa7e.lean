
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b17971aa7e

namespace V1
theorem mod_pow_add (X b s t : Nat) (hb : 0 < b) :
    X % b ^ (s + t) = X % b ^ s + b ^ s * ((X / b ^ s) % b ^ t) := by
  have hs : 0 < b ^ s := Nat.pow_pos hb
  have ht : 0 < b ^ t := Nat.pow_pos hb
  have h1 : X % b ^ s < b ^ s := Nat.mod_lt _ hs
  have h2 : (X / b ^ s) % b ^ t < b ^ t := Nat.mod_lt _ ht
  have h1' : X = b ^ s * (X / b ^ s) + X % b ^ s := (Nat.div_add_mod X (b ^ s)).symm
  have h2' : X / b ^ s = b ^ t * (X / b ^ s / b ^ t) + (X / b ^ s) % b ^ t :=
    (Nat.div_add_mod (X / b ^ s) (b ^ t)).symm
  have key : b ^ s * (b ^ t * (X / b ^ s / b ^ t) + (X / b ^ s) % b ^ t) + X % b ^ s = X := by
    rw [← h2']
    exact h1'.symm
  have hdec : X = b ^ (s + t) * (X / b ^ s / b ^ t) +
      (X % b ^ s + b ^ s * ((X / b ^ s) % b ^ t)) := by
    rw [Nat.pow_add, Nat.mul_assoc, ← Nat.add_assoc,
      Nat.add_comm (b ^ s * (b ^ t * (X / b ^ s / b ^ t))) _, Nat.add_assoc,
      ← Nat.mul_add, Nat.add_comm _ _, key]
  have hbnd : X % b ^ s + b ^ s * ((X / b ^ s) % b ^ t) < b ^ (s + t) := by
    have hB : b ^ s * ((X / b ^ s) % b ^ t) + b ^ s ≤ b ^ s * b ^ t := by
      have := Nat.mul_le_mul_left (b ^ s)
        (by omega : (X / b ^ s) % b ^ t + 1 ≤ b ^ t)
      rwa [Nat.mul_add, Nat.mul_one] at this
    rw [Nat.pow_add]
    omega
  conv => lhs; rw [hdec]
  rw [Nat.add_comm (b ^ (s + t) * (X / b ^ s / b ^ t)) _,
    Nat.add_mul_mod_self_left]
  exact Nat.mod_eq_of_lt hbnd

theorem shift_mod_pow (X b shift w : Nat) (hb : 0 < b) :
    (X % b ^ (shift + w)) / b ^ shift = (X / b ^ shift) % b ^ w := by
  have hp : 0 < b ^ shift := Nat.pow_pos hb
  rw [mod_pow_add X b shift w hb, Nat.add_mul_div_left _ _ hp,
    Nat.div_eq_of_lt (Nat.mod_lt _ hp), Nat.zero_add]

theorem pow_shift_split (i w : Nat) :
    2 ^ (i * w) = 2 ^ (8 * (i * w / 8)) * 2 ^ (i * w % 8) := by
  have hs2 : 8 * (i * w / 8) + i * w % 8 = i * w := by
    have := Nat.div_add_mod (i * w) 8
    omega
  calc 2 ^ (i * w) = 2 ^ (8 * (i * w / 8) + i * w % 8) := congrArg (2 ^ ·) hs2.symm
    _ = 2 ^ (8 * (i * w / 8)) * 2 ^ (i * w % 8) := Nat.pow_add 2 _ _

theorem extract_step (Y shift w n : Nat) (h : shift + w ≤ 8 * n) :
    (Y % 2 ^ (8 * n) / 2 ^ shift) % 2 ^ w = (Y / 2 ^ shift) % 2 ^ w := by
  have hd : 2 ^ (shift + w) ∣ 2 ^ (8 * n) := Nat.pow_dvd_pow 2 h
  have h2 : (0 : Nat) < 2 := by decide
  rw [← shift_mod_pow _ 2 _ _ h2, ← shift_mod_pow _ 2 _ _ h2,
    Nat.mod_mod_of_dvd _ hd]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b17971aa7e
