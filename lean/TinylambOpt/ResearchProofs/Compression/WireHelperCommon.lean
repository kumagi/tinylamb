import TinylambOpt.ResearchGoals.Compression.Wire
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Compression.WireHelperCommon
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchProofs.StdHelperCommon

namespace V1
theorem bits_le_byteCount (bits : Nat) : bits ≤ 8 * byteCount bits := by
  unfold byteCount
  have hm := Nat.mod_lt (bits + 7) (by decide : 0 < 8)
  have hd := Nat.mod_add_div (bits + 7) 8
  omega

theorem byteCount_le_of_le (bits b : Nat) (h : bits ≤ 8 * b) : byteCount bits ≤ b := by
  unfold byteCount
  have hmod : (bits + 7) % 8 < 8 := Nat.mod_lt _ (by decide)
  have hdiv := Nat.mod_add_div (bits + 7) 8
  omega

theorem byteCount_mono {a b : Nat} (h : a ≤ b) : byteCount a ≤ byteCount b := by
  unfold byteCount
  exact Nat.div_le_div_right (by omega)

theorem fromLittle_append_singleton (l : Bytes) (b : Nat) :
    fromLittle (l ++ [b]) = fromLittle l + 256 ^ l.length * b := by
  induction l with
  | nil => simp [fromLittle]
  | cons x xs ih =>
      simp only [List.cons_append, fromLittle]
      rw [ih]
      simp only [List.length_cons, Nat.pow_succ]
      rw [Nat.mul_comm (256 ^ xs.length) 256, Nat.mul_assoc]
      omega

theorem fromLittle_drop_div (bs : Bytes) (s : Nat) (hbs : ∀ b ∈ bs, b < 256) :
    fromLittle (bs.drop s) = fromLittle bs / 256 ^ s := by
  induction s generalizing bs with
  | zero => simp
  | succ s ih =>
      cases bs with
      | nil => simp [fromLittle, Nat.zero_div]
      | cons b bs =>
          have hb : b < 256 := hbs b (by simp)
          have hbs' : ∀ x ∈ bs, x < 256 := by
            intro x hx
            exact hbs x (by simp [hx])
          simp only [List.drop_succ_cons, fromLittle]
          rw [ih bs hbs']
          rw [Nat.add_comm b (256 * fromLittle bs)]
          rw [Nat.pow_succ, Nat.mul_comm (256 ^ s) 256, ← Nat.div_div_eq_div_mul]
          rw [Nat.add_comm (256 * fromLittle bs) b]
          rw [Nat.add_mul_div_left b (fromLittle bs) (by decide : 0 < 256)]
          rw [Nat.div_eq_of_lt hb, Nat.zero_add]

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

theorem fromLittle_take_mod (bs : Bytes) (m : Nat) (hbs : ∀ b ∈ bs, b < 256) :
    fromLittle (bs.take m) = fromLittle bs % 256 ^ m := by
  induction bs generalizing m with
  | nil => simp [fromLittle, Nat.zero_mod]
  | cons b bs ih =>
      cases m with
      | zero => simp [fromLittle, Nat.mod_one]
      | succ m =>
          have hb : b < 256 := hbs b (by simp)
          have hbs' : ∀ x ∈ bs, x < 256 := by
            intro x hx
            exact hbs x (by simp [hx])
          simp only [List.take_succ_cons, fromLittle]
          rw [ih m hbs']
          have hMpos : 0 < 256 ^ m := Nat.pow_pos (by decide : 0 < 256)
          have hpowsucc : 256 ^ (m + 1) = 256 ^ m * 256 := by rw [Nat.pow_succ]
          rw [hpowsucc]
          have hlt : b + 256 * (fromLittle bs % 256 ^ m) < 256 ^ m * 256 := by
            have hmodlt := Nat.mod_lt (fromLittle bs) hMpos
            omega
          have hdecomp : b + 256 * fromLittle bs =
              (b + 256 * (fromLittle bs % 256 ^ m)) + (256 ^ m * 256) * (fromLittle bs / 256 ^ m) := by
            have hmad := Nat.mod_add_div (fromLittle bs) (256 ^ m)
            calc
              b + 256 * fromLittle bs
                  = b + 256 * (fromLittle bs % 256 ^ m + 256 ^ m * (fromLittle bs / 256 ^ m)) := by rw [hmad]
              _ = b + (256 * (fromLittle bs % 256 ^ m) + 256 * (256 ^ m * (fromLittle bs / 256 ^ m))) := by rw [Nat.mul_add]
              _ = (b + 256 * (fromLittle bs % 256 ^ m)) + 256 * (256 ^ m * (fromLittle bs / 256 ^ m)) := by rw [Nat.add_assoc]
              _ = (b + 256 * (fromLittle bs % 256 ^ m)) + (256 ^ m * 256) * (fromLittle bs / 256 ^ m) := by ac_rfl
          rw [hdecomp, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt hlt]

theorem lag_take (n k : Nat) (h : List Int) (hk : k < n) :
    lag (h.take n) k = lag h k := by
  unfold lag
  rw [List.getElem?_take]
  simp [hk]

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

theorem little_succ_append (v k : Nat) :
    little v (k + 1) = little v k ++ [(v / 256 ^ k) % 256] := by
  unfold little
  rw [List.range_succ, List.map_append]
  simp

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

theorem log2_mono {a b : Nat} (h : a ≤ b) : a.log2 ≤ b.log2 := by
  by_cases ha : a = 0
  · subst a
    simp
  · have hb : b ≠ 0 := by omega
    by_cases hle : a.log2 ≤ b.log2
    · exact hle
    · exfalso
      have hlt' : b.log2 < a.log2 := by omega
      have hb_lt : b < 2 ^ a.log2 := (Nat.log2_lt hb).mp hlt'
      have ha_le : 2 ^ a.log2 ≤ a := (Nat.log2_eq_iff ha).mp rfl |>.1
      omega

theorem max?_some_of_ne_nil : ∀ {xs : List Nat}, xs ≠ [] → ∃ m, xs.max? = some m := by
  intro xs hne
  cases xs with
  | nil => contradiction
  | cons a as =>
      rw [List.max?_cons]
      exact ⟨as.max?.elim a (max a), rfl⟩

theorem le_peak {xs : List Nat} {x : Nat} (hx : x ∈ xs) : x ≤ peak xs := by
  have hxsne : xs ≠ [] := by
    intro hnil
    subst xs
    simp at hx
  obtain ⟨m, hm⟩ := max?_some_of_ne_nil (xs := xs) hxsne
  have hmprops := List.max?_eq_some_iff.mp hm
  have hxm : x ≤ m := hmprops.2 x hx
  have hp : peak xs = m := by simp [peak, hm]
  rw [hp]
  exact hxm

theorem pack_length (w : Nat) (xs : List Nat) :
    (pack w xs).length = byteCount (xs.length * w) := by
  simp [pack, little]

theorem packed_charge (w : Nat) (xs : List Nat) :
    (pack w xs).length = byteCount (xs.length * w) := by
  simp [pack, little]

theorem ubytes_pos (n : Nat) : 0 < ubytes n := by
  unfold ubytes
  omega

theorem uleb_len_bound (n : Nat) : n < 128 ^ (uleb n).length := by
  induction n using Nat.strongRecOn with
  | ind n ih =>
      by_cases hn : n < 128
      · simp [uleb, hn]
      · rw [uleb]
        simp only [hn, ite_false, List.length_cons]
        have hlt : n / 128 < n := Nat.div_lt_self (by omega) (by decide)
        have ih' := ih (n / 128) hlt
        have hstep : n / 128 + 1 ≤ 128 ^ (uleb (n / 128)).length := Nat.succ_le_of_lt ih'
        have hmul := Nat.mul_le_mul_left 128 hstep
        rw [Nat.mul_add] at hmul
        simp only [Nat.mul_one] at hmul
        have hn' : n < 128 * (n / 128 + 1) := by
          have hm := Nat.mod_add_div n 128
          omega
        rw [Nat.pow_succ]
        omega

theorem uleb_len_pos (n : Nat) : 0 < (uleb n).length := by
  unfold uleb
  split <;> simp

theorem uleb_len_succ (n : Nat) (h : ¬ n < 128) :
    (uleb n).length = 1 + (uleb (n / 128)).length := by
  rw [uleb]
  simp [h]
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

theorem uleb_len_le_one (n : Nat) : (uleb n).length ≤ 1 ↔ n < 128 := by
  by_cases hn : n < 128
  · have h1 : uleb n = [n] := by rw [uleb]; simp [hn]
    rw [h1]
    simp [hn]
  · have hlen : 2 ≤ (uleb n).length := by
      rw [uleb_len_succ n hn]
      have := uleb_len_pos (n / 128)
      omega
    constructor
    · intro h; omega
    · intro h; omega

theorem uleb_len_le_succ (n k : Nat) :
    (uleb n).length ≤ k + 1 ↔ n < 128 ^ (k + 1) := by
  induction k generalizing n with
  | zero =>
      simpa using uleb_len_le_one n
  | succ k ih =>
      by_cases hn : n < 128
      · have h1 : uleb n = [n] := by rw [uleb]; simp [hn]
        have hlen1 : (uleb n).length = 1 := by rw [h1]; simp
        constructor
        · intro _
          calc n < 128 := hn
            _ ≤ 128 ^ (k + 1 + 1) := by
              have hk1 : 1 ≤ k + 1 + 1 := by omega
              simpa using Nat.pow_le_pow_right (by decide : 0 < 128) hk1
        · intro _
          rw [hlen1]
          omega
      · rw [uleb_len_succ n hn]
        have hih := ih (n / 128)
        constructor
        · intro h
          have hd : (uleb (n / 128)).length ≤ k + 1 := by omega
          have hdiv : n / 128 < 128 ^ (k + 1) := hih.mp hd
          rw [Nat.div_lt_iff_lt_mul (by decide : 0 < 128)] at hdiv
          calc n < 128 ^ (k + 1) * 128 := hdiv
            _ = 128 ^ (k + 1 + 1) := (Nat.pow_succ 128 (k + 1)).symm
        · intro h
          have hdiv : n / 128 < 128 ^ (k + 1) := by
            rw [Nat.div_lt_iff_lt_mul (by decide : 0 < 128)]
            calc n < 128 ^ (k + 1 + 1) := h
              _ = 128 ^ (k + 1) * 128 := by rw [Nat.pow_succ]
          have hd := hih.mpr hdiv
          omega

theorem uleb_len_le_iff (n k : Nat) (hk : 0 < k) :
    (uleb n).length ≤ k ↔ n < 128 ^ k := by
  obtain ⟨j, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.ne_of_gt hk)
  exact uleb_len_le_succ n j

theorem unzig_zig (x : Int) : unzig (zig x) = x := by
  cases x with
  | ofNat n => simp [zig, unzig]
  | negSucc n =>
      have h : (2 * n + 1) % 2 = 1 := by omega
      simp [zig, unzig, h]
      omega

theorem encode_restore (p : Predict) (side : Nat → Int) :
    ∀ (i : Nat) (h xs : List Int),
      restore p side i h (encode p side i h xs) = xs := by
  intro i h xs
  induction xs generalizing i h with
  | nil => simp [encode, restore]
  | cons x xs ih =>
      simp only [encode, restore]
      rw [unzig_zig]
      have hval : p i h side + (x - p i h side) = x := by omega
      rw [hval]
      rw [ih (i + 1) (x :: h)]

theorem width_eq (n : Nat) (hn : n ≠ 0) : width n = n.log2 + 1 := by
  unfold width
  simp [hn]

theorem lt_two_pow_width (n : Nat) : n < 2 ^ width n := by
  by_cases hn : n = 0
  · subst hn
    simp [width]
  · rw [width_eq n hn]
    exact Nat.lt_log2_self

theorem width_le_iff (n W : Nat) (hn : n ≠ 0) : width n ≤ W ↔ n < 2 ^ W := by
  rw [width_eq n hn]
  constructor
  · intro h
    exact (Nat.log2_lt hn).mp (by omega)
  · intro h
    have hh := (Nat.log2_lt hn).mpr h
    omega

theorem ubytes_le_iff (n k : Nat) (hk : 0 < k) : ubytes n ≤ k ↔ n < 128 ^ k := by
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
          exact (width_le_iff n (7 * k) hn).mpr hlt
      rw [Nat.div_le_iff_le_mul_add_pred (by decide : 0 < 7)]
      omega

theorem uleb_len_eq_ubytes (n : Nat) : (uleb n).length = ubytes n := by
  have hlenpos : 0 < (uleb n).length := uleb_len_pos n
  have hubpos : 0 < ubytes n := by unfold ubytes; omega
  apply Nat.le_antisymm
  · exact (uleb_len_le_iff n (ubytes n) hubpos).mpr
      ((ubytes_le_iff n (ubytes n) hubpos).mp (Nat.le_refl _))
  · exact (ubytes_le_iff n (uleb n).length hlenpos).mpr
      ((uleb_len_le_iff n (uleb n).length hlenpos).mp (Nat.le_refl _))

theorem frame_length (es : List Nat) :
    (frame es).length = quote es.length (width (peak es)) := by
  simp [frame, quote, uleb_len_eq_ubytes, packed_charge]
  omega

theorem uleb_len_le_ubytes (n : Nat) : (uleb n).length ≤ ubytes n := by
  have hpos : 0 < ubytes n := by unfold ubytes; omega
  exact (uleb_len_le_iff n (ubytes n) hpos).mpr
    ((ubytes_le_iff n (ubytes n) hpos).mp (Nat.le_refl _))

theorem width_le_iff_bound (n W : Nat) (hn : n ≠ 0) : width n ≤ W ↔ n < 2 ^ W := by
  rw [width_eq n hn]
  constructor
  · intro h
    exact (Nat.log2_lt hn).mp (by omega)
  · intro h
    have hh := (Nat.log2_lt hn).mpr h
    omega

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

theorem width_le_of_bound (n W : Nat) (h : n < 2 ^ W) : width n ≤ W := by
  by_cases hn : n = 0
  · subst hn
    simp [width]
  · exact (width_le_iff_bound n W hn).mpr h

theorem width_mono {a b : Nat} (h : a ≤ b) : width a ≤ width b := by
  by_cases ha : a = 0
  · subst a
    simp [width]
  · simp [width, ha]
    by_cases hb : b = 0
    · subst b
      omega
    · simp [hb]
      have := log2_mono h
      omega

theorem ubytes_mono {a b : Nat} (h : a ≤ b) : ubytes a ≤ ubytes b := by
  unfold ubytes
  apply Nat.max_le.mpr
  constructor
  · omega
  · have hw := width_mono h
    apply Nat.le_trans (Nat.div_le_div_right (by omega : width a + 6 ≤ width b + 6))
    exact Nat.le_max_right _ _

theorem quote_mono_right (n w' w : Nat) (h : w' ≤ w) : quote n w' ≤ quote n w := by
  unfold quote
  have hu : ubytes w' ≤ ubytes w := ubytes_mono h
  have hb : byteCount (n * w') ≤ byteCount (n * w) := byteCount_mono (Nat.mul_le_mul_left n h)
  omega

theorem width_peak_le_of_bound {xs : List Nat} {w : Nat}
    (h : ∀ x ∈ xs, x < 2 ^ w) : width (peak xs) ≤ w := by
  by_cases hnil : xs = []
  · subst xs
    simp [peak, width]
  · obtain ⟨m, hm⟩ := max?_some_of_ne_nil (xs := xs) hnil
    have hmprops := List.max?_eq_some_iff.mp hm
    have hm_lt : m < 2 ^ w := h m hmprops.1
    have hp : peak xs = m := by simp [peak, hm]
    rw [hp]
    by_cases hm0 : m = 0
    · simp [width, hm0]
    · exact (width_le_iff m w hm0).mpr hm_lt

theorem width_spec (n : Nat) (hn : n ≠ 0) :
    2 ^ (width n - 1) ≤ n ∧ n < 2 ^ width n := by
  unfold width
  simp [hn]
  have h := (Nat.log2_eq_iff hn).mp rfl
  constructor <;> omega

theorem word_append (w : Nat) (a b : List Nat) :
    word w (a ++ b) = word w a + 2 ^ (w * a.length) * word w b := by
  induction a with
  | nil => simp [word]
  | cons x xs ih =>
      rw [List.cons_append, word, ih, word]
      have hp_exp : w * (xs.length + 1) = w + w * xs.length := by
        rw [Nat.mul_add, Nat.mul_one]
        omega
      have hp : 2 ^ (w * (xs.length + 1)) = 2 ^ w * 2 ^ (w * xs.length) := by
        rw [hp_exp, Nat.pow_add]
      rw [List.length_cons, hp]
      simp only [Nat.mul_add, Nat.add_assoc]
      ac_rfl

theorem word_lt_pow (w : Nat) (xs : List Nat) : word w xs < 2 ^ (xs.length * w) := by
  induction xs with
  | nil => simp [word]
  | cons x xs ih =>
      have hxmod : x % 2 ^ w < 2 ^ w := Nat.mod_lt x (Nat.two_pow_pos w)
      have hsum : x % 2 ^ w + 2 ^ w * word w xs < 2 ^ w * (word w xs + 1) := by
        rw [Nat.mul_succ, Nat.add_comm (2 ^ w * word w xs) (2 ^ w)]
        exact Nat.add_lt_add_right hxmod _
      have hle : 2 ^ w * (word w xs + 1) ≤ 2 ^ w * 2 ^ (xs.length * w) :=
        Nat.mul_le_mul_left (2 ^ w) (Nat.succ_le_of_lt ih)
      have hp_exp : (xs.length + 1) * w = w + xs.length * w := by
        rw [Nat.add_mul, Nat.one_mul]
        omega
      have hp : 2 ^ ((xs.length + 1) * w) = 2 ^ w * 2 ^ (xs.length * w) := by
        rw [hp_exp, Nat.pow_add]
      rw [word]
      change x % 2 ^ w + 2 ^ w * word w xs < 2 ^ ((xs.length + 1) * w)
      rw [hp]
      exact Nat.lt_of_lt_of_le hsum hle

theorem fromLittle_pack (w : Nat) (xs : List Nat) :
    fromLittle (pack w xs) = word w xs := by
  unfold pack little
  rw [fromLittle_little]
  have hlt := word_lt_pow w xs
  have hb := bits_le_byteCount (xs.length * w)
  have hpow : 256 ^ byteCount (xs.length * w) = 2 ^ (8 * byteCount (xs.length * w)) := by
    have h256 : (256 : Nat) = 2 ^ 8 := by decide
    rw [h256, Nat.pow_mul]
  apply Nat.mod_eq_of_lt
  rw [hpow]
  exact Nat.lt_of_lt_of_le hlt (Nat.pow_le_pow_right (by decide : 0 < 2) hb)

end V1

namespace V2
theorem bits_le_byteCount (bits : Nat) : bits ≤ 8 * byteCount bits := by
  unfold byteCount
  have hmod : (bits + 7) % 8 < 8 := Nat.mod_lt _ (by decide)
  have hdiv := Nat.mod_add_div (bits + 7) 8
  omega

theorem byteCount_le_of_le (bits b : Nat) (h : bits ≤ 8 * b) : byteCount bits ≤ b := by
  unfold byteCount
  have hm := Nat.mod_lt (bits + 7) (by decide : 0 < 8)
  have hd := Nat.mod_add_div (bits + 7) 8
  omega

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

theorem pack_length (w : Nat) (xs : List Nat) :
    (pack w xs).length = byteCount (xs.length*w) := by
  simp [pack, little]

theorem unzig_zig (x : Int) : unzig (zig x) = x := by
  cases x with
  | ofNat n =>
      simp [zig, unzig]
  | negSucc n =>
      have h : (2 * n + 1) % 2 = 1 := by omega
      simp [zig, unzig, h]
      omega

theorem width_mono : ∀ a b : Nat, a ≤ b → width a ≤ width b := by
  intro a b hab
  by_cases ha : a = 0
  · simp [width, ha]
  · have hb : b ≠ 0 := by omega
    simp [width, ha, hb]
    have hpow : 2 ^ a.log2 ≤ a := (Nat.le_log2 ha).mp (Nat.le_refl _)
    have hpowb : 2 ^ a.log2 ≤ b := Nat.le_trans hpow hab
    have hlog : a.log2 ≤ b.log2 := (Nat.le_log2 hb).mpr hpowb
    omega

end V2

end TinylambOpt.ResearchProofs.Compression.WireHelperCommon
