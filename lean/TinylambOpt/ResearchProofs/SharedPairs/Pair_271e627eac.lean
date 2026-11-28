import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_271e627eac
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors

namespace V1
theorem unzig_zig (x : Int) : unzig (zig x) = x := by
  cases x with
  | ofNat n => simp [zig, unzig]
  | negSucc n =>
      have h : (2 * n + 1) % 2 = 1 := by omega
      simp [zig, unzig, h]
      omega

theorem width_eq (n : Nat) (hn : n ≠ 0) : width n = n.log2 + 1 := by
  unfold width
  simp [hn]

theorem lt_two_pow_width (n : Nat) : n < 2 ^ width n := by
  by_cases hn : n = 0
  · subst hn
    simp [width]
  · rw [width_eq n hn]
    exact Nat.lt_log2_self

theorem width_le_iff_bound (n W : Nat) (hn : n ≠ 0) : width n ≤ W ↔ n < 2 ^ W := by
  rw [width_eq n hn]
  constructor
  · intro h
    exact (Nat.log2_lt hn).mp (by omega)
  · intro h
    have hh := (Nat.log2_lt hn).mpr h
    omega

theorem width_le_of_bound (n W : Nat) (h : n < 2 ^ W) : width n ≤ W := by
  by_cases hn : n = 0
  · subst hn
    simp [width]
  · exact (width_le_iff_bound n W hn).mpr h

theorem ubytes_le_iff_pow (n k : Nat) (hk : 0 < k) : ubytes n ≤ k ↔ n < 128 ^ k := by
  unfold ubytes
  constructor
  · intro h
    have hw7 : (width n + 6) / 7 ≤ k := (Nat.max_le.mp h).2
    have hw : width n ≤ 7 * k := by
      have hh := (Nat.div_le_iff_le_mul_add_pred (by decide : 0 < 7)).mp hw7
      omega
    calc n < 2 ^ width n := lt_two_pow_width n
      _ ≤ 2 ^ (7 * k) := Nat.pow_le_pow_right (by decide : 0 < 2) hw
      _ = 128 ^ k := by
        have h128 : (128 : Nat) = 2 ^ 7 := by decide
        rw [h128, ← Nat.pow_mul]
  · intro h
    apply Nat.max_le.mpr
    constructor
    · omega
    · have hw : width n ≤ 7 * k := by
        by_cases hn : n = 0
        · subst hn
          simp [width]
        · have hlt : n < 2 ^ (7 * k) := by
            have h128 : (128 : Nat) = 2 ^ 7 := by decide
            rw [h128, ← Nat.pow_mul] at h
            exact h
          exact (width_le_iff_bound n (7 * k) hn).mpr hlt
      rw [Nat.div_le_iff_le_mul_add_pred (by decide : 0 < 7)]
      omega

theorem lt_pow_ubytes (n : Nat) : n < 128 ^ ubytes n := by
  have hpos : 0 < ubytes n := by unfold ubytes; omega
  exact (ubytes_le_iff_pow n (ubytes n) hpos).mp (Nat.le_refl _)

theorem ubytes_mono {a b : Nat} (h : a ≤ b) : ubytes a ≤ ubytes b := by
  have hbpos : 0 < ubytes b := by unfold ubytes; omega
  exact (ubytes_le_iff_pow a (ubytes b) hbpos).mpr
    (Nat.lt_of_le_of_lt h ((ubytes_le_iff_pow b (ubytes b) hbpos).mp (Nat.le_refl _)))

theorem uleb_len_pos (n : Nat) : 0 < (uleb n).length := by
  unfold uleb
  split <;> simp

theorem uleb_len_succ (n : Nat) (h : ¬ n < 128) :
    (uleb n).length = 1 + (uleb (n / 128)).length := by
  rw [uleb]
  simp [h]
  omega

theorem uleb_len_le_fuel (n fuel : Nat) (hfuel : 0 < fuel) (hf : n < 128 ^ fuel) :
    (uleb n).length ≤ fuel := by
  obtain ⟨k, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.ne_of_gt hfuel)
  induction k generalizing n with
  | zero =>
      by_cases hlt : n < 128
      · rw [uleb]
        simp [hlt]
      · have : 128 ≤ n := by omega
        have hpow : 128 ^ 1 ≤ n := by simpa using this
        omega
  | succ k ih =>
      by_cases hlt : n < 128
      · rw [uleb]
        simp [hlt]
      · have hdiv : n / 128 < 128 ^ (k + 1) := by
          rw [Nat.div_lt_iff_lt_mul (by decide : 0 < 128)]
          simpa [Nat.pow_succ, Nat.mul_comm] using hf
        rw [uleb_len_succ n hlt]
        have hrec := ih (n / 128) (by omega) hdiv
        omega

theorem uleb_bound (n : Nat) : n < 128 ^ (uleb n).length := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
      by_cases hlt : n < 128
      · have hlen : (uleb n).length = 1 := by rw [uleb]; simp [hlt]
        rw [hlen]
        simpa using hlt
      · have hdivlt : n / 128 < n := Nat.div_lt_self (by omega) (by decide)
        have hrec := ih (n / 128) hdivlt
        have hlen : (uleb n).length = 1 + (uleb (n / 128)).length := uleb_len_succ n hlt
        rw [hlen]
        rw [show 1 + (uleb (n / 128)).length = (uleb (n / 128)).length + 1 by omega]
        rw [Nat.pow_succ]
        exact (Nat.div_lt_iff_lt_mul (by decide : 0 < 128)).mp hrec

theorem uleb_len_eq_ubytes (n : Nat) : (uleb n).length = ubytes n := by
  apply Nat.le_antisymm
  · exact uleb_len_le_fuel n (ubytes n) (by unfold ubytes; omega) (lt_pow_ubytes n)
  · exact (ubytes_le_iff_pow n (uleb n).length (uleb_len_pos n)).mpr (uleb_bound n)

theorem packed_charge (w : Nat) (xs : List Nat) :
    (pack w xs).length = byteCount (xs.length * w) := by
  simp [pack, little]

theorem byteCount_mono {a b : Nat} (h : a ≤ b) : byteCount a ≤ byteCount b := by
  unfold byteCount
  exact Nat.div_le_div_right (by omega)

theorem max?_some_of_ne_nil : ∀ {xs : List Nat}, xs ≠ [] → ∃ m, xs.max? = some m := by
  intro xs
  cases xs with
  | nil => simp
  | cons a as =>
      intro _
      rw [List.max?_cons]
      exact ⟨as.max?.elim a (max a), rfl⟩

theorem frame_length (es : List Nat) :
    (frame es).length = quote es.length (width (peak es)) := by
  simp [frame, quote, uleb_len_eq_ubytes, packed_charge]
  omega

theorem quote_mono_right (n w' w : Nat) (h : w' ≤ w) : quote n w' ≤ quote n w := by
  unfold quote
  have hu : ubytes w' ≤ ubytes w := ubytes_mono h
  have hb : byteCount (n * w') ≤ byteCount (n * w) := byteCount_mono (Nat.mul_le_mul_left n h)
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_271e627eac
