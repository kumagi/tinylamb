import TinylambOpt.Storage.Compression.Helpers

/-!
# Low-level wire primitives: ULEB128 varints, zig-zag integers, and bit-packing

This module models the byte- and bit-level wire primitives shared by compressed
columnar storage in `tinylamb` (C++ backing: `table/tlcs_compression.hpp`,
`table/tlcs_file.cpp`, `table/tlcs_file.hpp`):

- Unsigned LEB128 varint encoding (`uleb`, `readU`, `ubytes`) and zig-zag
  signed integer encoding (`zig`, `unzig`, `sbytes`);
- Little-endian fixed-width bit-packing (`word`, `little`, `fromLittle`, `pack`,
  `get`, `takeAt`) and byte-rounding / alignment accounting (`byteCount`, `align`).

Proved soundness & accounting invariants (17 theorems):
- Varints: `sound_DelimitedInteger`, `sound_VarintCharge`, `sound_WidthCliff`,
  `sound_SignedInverse`, `sound_SignedCliff`, `sound_MaxWordBytes`, `sound_PrefixFree`.
- Bit-packing: `sound_PackedInverse`, `sound_LocalRead`, `sound_PackedCharge`,
  `sound_BitSplice`, `sound_MinimumWidth`.
- Sizing & padding: `sound_PaddingDebt`, `sound_BitPackBreakEven`, `sound_OneBitSaving`,
  `sound_SplitPenalty`, `sound_AlignmentDebt`.

Refuted strawman (1 theorem):
- `refutation_MeanWidth` — average value width does not preserve outliers when bit-packing.

This module also exports canonical helper lemmas about `width`, `ubytes`, `uleb`,
`byteCount`, `peak`, `little`, `fromLittle`, `word`, `pack`, and `takeAt` for reuse by
higher-level codec modules under `TinylambOpt.Storage.Compression`.
-/

namespace TinylambOpt.Storage.Compression.Wire

open TinylambOpt.Storage.Compression.Helpers

/-! ## Wire model definitions

A `Bytes` stream is a list of natural numbers in `[0, 256)` on canonical streams.
Integers are exact; width 0 has a single representable value, zero. -/

abbrev Bytes := List Nat
def width (n : Nat) := if n == 0 then 0 else n.log2 + 1
def byteCount (bits : Nat) := (bits + 7) / 8
def align (unit n : Nat) := ((n + unit - 1) / unit) * unit
def peak (xs : List Nat) := xs.max?.getD 0
def packedSize (xs : List Nat) := byteCount (xs.length * width (peak xs))
def zig : Int → Nat | .ofNat n => 2 * n | .negSucc n => 2 * n + 1
def unzig (n : Nat) : Int := if n % 2 == 0 then (n / 2 : Nat) else -((n / 2 : Nat) : Int) - 1

def uleb (n : Nat) : Bytes :=
  if n < 128 then [n] else (128 + n % 128) :: uleb (n / 128)
termination_by n
decreasing_by exact Nat.div_lt_self (by omega) (by decide)

def readU : Bytes → Option (Nat × Bytes)
  | [] => none
  | b :: rest => if b < 128 then some (b, rest) else if b < 256 then
      (readU rest).map (fun (v, tail) => (b % 128 + 128 * v, tail)) else none

def ubytes (n : Nat) := max 1 ((width n + 6) / 7)
def sbytes (n : Int) := ubytes (zig n)
def streamBytes (xs : List Nat) := (xs.map ubytes).sum

def word (w : Nat) : List Nat → Nat
  | [] => 0
  | x :: xs => x % 2 ^ w + 2 ^ w * word w xs

def little (n k : Nat) : Bytes := (List.range k).map (fun i => (n / 256 ^ i) % 256)
def fromLittle : Bytes → Nat | [] => 0 | b :: bs => b + 256 * fromLittle bs
def pack (w : Nat) (xs : List Nat) := little (word w xs) (byteCount (xs.length * w))
def get (bs : Bytes) (w i : Nat) := (fromLittle bs / 2 ^ (i * w)) % 2 ^ w
def takeAt (bs : Bytes) (w i : Nat) :=
  let start := i * w / 8
  let shift := i * w % 8
  (fromLittle ((bs.drop start).take (byteCount (shift + w))) / 2 ^ shift) % 2 ^ w

/-! ## Goal specifications -/

/-- Decoding a ULEB128 varint recovers the integer and preserves any trailing bytes. -/
def DelimitedInteger.Goal : Prop := ∀ n tail, readU (uleb n ++ tail) = some (n, tail)

/-- Exact varint byte length computed directly from the input value. -/
def VarintCharge.Goal : Prop := ∀ n, (uleb n).length = ubytes n

/-- Exact threshold for fitting a varint in at most `k` bytes. -/
def WidthCliff.Goal : Prop := ∀ n k, 0 < k → (ubytes n ≤ k ↔ n < 128 ^ k)

/-- Zig-zag encoding is invertible across all signed integers. -/
def SignedInverse.Goal : Prop := ∀ x, unzig (zig x) = x

/-- Exact signed interval bounds for a `k`-byte zig-zag varint. -/
def SignedCliff.Goal : Prop := ∀ (x : Int) (k : Nat), 0 < k →
  (sbytes x ≤ k ↔ -((128 ^ k / 2 : Nat) : Int) ≤ x ∧ x < (128 ^ k / 2 : Nat))

/-- Any 64-bit unsigned integer encodes in at most 10 ULEB128 bytes. -/
def MaxWordBytes.Goal : Prop := ∀ n, n < 2 ^ 64 → ubytes n ≤ 10

/-- Canonical ULEB128 encodings are prefix-free. -/
def PrefixFree.Goal : Prop := ∀ a b tail, (uleb a).isPrefixOf (uleb b) →
  readU (uleb b ++ tail) = some (a, tail)

/-- Bit-packing preserves all values and their order, including zero-width constant blocks. -/
def PackedInverse.Goal : Prop := ∀ w xs, (∀ x ∈ xs, x < 2 ^ w) →
  (List.range xs.length).map (get (pack w xs) w) = xs

/-- Point access using only the minimal crossing byte window matches full-stream `get`. -/
def LocalRead.Goal : Prop := ∀ bs w i, (∀ b ∈ bs, b < 256) → takeAt bs w i = get bs w i

/-- Packed byte length is determined solely by row count and bit width. -/
def PackedCharge.Goal : Prop := ∀ w xs, (pack w xs).length = byteCount (xs.length * w)

/-- Concatenating two bit-packed streams reduces to shifting and adding their words. -/
def BitSplice.Goal : Prop := ∀ w a b, pack w (a ++ b) = little
  (fromLittle (pack w a) + 2 ^ (w * a.length) * fromLittle (pack w b))
  (byteCount ((a.length + b.length) * w))

/-- Merging trailing bits across blocks saves at most one byte per block boundary. -/
def PaddingDebt.Goal : Prop := ∀ (sizes : List Nat),
  (sizes.map byteCount).sum - byteCount sizes.sum ≤ sizes.length - 1

/-- Minimum uniform bit width for a column equals the bit width of its peak value. -/
def MinimumWidth.Goal : Prop := ∀ xs w, (∀ x ∈ xs, x < 2 ^ w) ↔ width (peak xs) ≤ w

/-- Byte-exact break-even criterion for bit-packing over raw fixed-width integers. -/
def BitPackBreakEven.Goal : Prop := ∀ rows bits oldBytes overhead, overhead < rows * oldBytes →
  (overhead + byteCount (rows * bits) < rows * oldBytes ↔
    rows * bits ≤ 8 * (rows * oldBytes - overhead - 1))

/-- Narrowing bit width by 1 bit saves at least `n / 8` bytes when `8 ≤ n`. -/
def OneBitSaving.Goal : Prop := ∀ n w, 8 ≤ n → 0 < w →
  byteCount (n * (w - 1)) + n / 8 ≤ byteCount (n * w)

/-- Splitting a bit stream into two pieces costs at most one extra padding byte. -/
def SplitPenalty.Goal : Prop := ∀ a b, byteCount (a + b) ≤ byteCount a + byteCount b ∧
  byteCount a + byteCount b ≤ byteCount (a + b) + 1

/-- Per-stream alignment overhead relative to bulk alignment is bounded by `(k - 1) * unit`. -/
def AlignmentDebt.Goal : Prop := ∀ unit (sizes : List Nat), 0 < unit →
  (sizes.map (align unit)).sum - align unit sizes.sum ≤ (sizes.length - 1) * unit

/-- Strawman hypothesis: packing at the mean value's width matches packing at the peak's width. -/
def MeanWidth.Goal : Prop := ∀ xs : List Nat, xs ≠ [] →
  pack (width (xs.sum / xs.length)) xs = pack (width (peak xs)) xs

/-! ## Canonical wire helper lemmas -/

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

theorem width_le_of_lt_pow {n w : Nat} (h : n < 2 ^ w) : width n ≤ w := by
  by_cases hn : n = 0
  · subst n
    simp [width]
  · exact (width_le_iff n w hn).mpr h

theorem width_spec (n : Nat) (hn : n ≠ 0) :
    2 ^ (width n - 1) ≤ n ∧ n < 2 ^ width n := by
  unfold width
  simp [hn]
  have h := (Nat.log2_eq_iff hn).mp rfl
  constructor <;> omega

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

theorem ubytes_pos (n : Nat) : 0 < ubytes n := Nat.le_max_left _ _

theorem ubytes_mono {a b : Nat} (h : a ≤ b) : ubytes a ≤ ubytes b := by
  unfold ubytes
  apply Nat.max_le.mpr
  constructor
  · omega
  · have hw := width_mono h
    apply Nat.le_trans (Nat.div_le_div_right (by omega : width a + 6 ≤ width b + 6))
    exact Nat.le_max_right _ _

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

theorem bits_le_byteCount (bits : Nat) : bits ≤ 8 * byteCount bits := by
  unfold byteCount
  have h := Nat.mod_lt (bits + 7) (by decide : 0 < 8)
  omega

theorem byteCount_le_of_le (bits b : Nat) (h : bits ≤ 8 * b) : byteCount bits ≤ b := by
  unfold byteCount
  have hm := Nat.mod_lt (bits + 7) (by decide : 0 < 8)
  have hd := Nat.mod_add_div (bits + 7) 8
  omega

theorem byteCount_mono {a b : Nat} (h : a ≤ b) : byteCount a ≤ byteCount b := by
  unfold byteCount
  exact Nat.div_le_div_right (by omega)

theorem byteCount_add_le (a b : Nat) : byteCount (a + b) ≤ byteCount a + byteCount b := by
  unfold byteCount
  have ha := Nat.mod_add_div (a + 7) 8
  have hb := Nat.mod_add_div (b + 7) 8
  have hab := Nat.mod_add_div (a + b + 7) 8
  have hama := Nat.mod_lt (a + 7) (by decide : 0 < 8)
  have hbmb := Nat.mod_lt (b + 7) (by decide : 0 < 8)
  have habmb := Nat.mod_lt (a + b + 7) (by decide : 0 < 8)
  omega

theorem byteCount_add_ge (a b : Nat) : byteCount a + byteCount b ≤ byteCount (a + b) + 1 := by
  unfold byteCount
  have ha := Nat.mod_add_div (a + 7) 8
  have hb := Nat.mod_add_div (b + 7) 8
  have hab := Nat.mod_add_div (a + b + 7) 8
  have hama := Nat.mod_lt (a + 7) (by decide : 0 < 8)
  have hbmb := Nat.mod_lt (b + 7) (by decide : 0 < 8)
  have habmb := Nat.mod_lt (a + b + 7) (by decide : 0 < 8)
  omega

theorem byteCount_add_mul_eight (x q : Nat) : byteCount (x + 8 * q) = byteCount x + q := by
  unfold byteCount
  have hx := Nat.mod_add_div (x + 7) 8
  omega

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

theorem peak_cons (x : Nat) (xs : List Nat) : peak (x :: xs) = max x (peak xs) := by
  cases xs <;> simp [peak, List.max?_cons]

theorem uleb_len_pos (n : Nat) : 0 < (uleb n).length := by
  unfold uleb
  split <;> simp

theorem uleb_len_succ (n : Nat) (h : ¬ n < 128) :
    (uleb n).length = 1 + (uleb (n / 128)).length := by
  rw [uleb]
  simp [h]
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
    constructor <;> intro h <;> omega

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

theorem uleb_bounds (n : Nat) : n < 128 ^ (uleb n).length :=
  (uleb_len_le_iff n (uleb n).length (uleb_len_pos n)).mp (Nat.le_refl _)

theorem uleb_length (n : Nat) : (uleb n).length = ubytes n := by
  have hlenpos : 0 < (uleb n).length := uleb_len_pos n
  have hubpos : 0 < ubytes n := ubytes_pos n
  apply Nat.le_antisymm
  · exact (uleb_len_le_iff n (ubytes n) hubpos).mpr
      ((ubytes_le_iff n (ubytes n) hubpos).mp (Nat.le_refl _))
  · exact (ubytes_le_iff n (uleb n).length hlenpos).mpr
      ((uleb_len_le_iff n (uleb n).length hlenpos).mp (Nat.le_refl _))

theorem uleb_len_mono {n m : Nat} (h : n ≤ m) : (uleb n).length ≤ (uleb m).length := by
  rw [uleb_length, uleb_length]
  exact ubytes_mono h

theorem readU_uleb_fuel (n fuel : Nat) (tail : Bytes) (hf : n < 128 ^ fuel) :
    readU (uleb n ++ tail) = some (n, tail) := by
  induction fuel generalizing n tail with
  | zero =>
      have hn : n = 0 := by omega
      subst hn
      simp [uleb, readU]
  | succ fuel ih =>
      by_cases hlt : n < 128
      · rw [uleb]
        simp [hlt, readU]
      · have hmod : 128 + n % 128 < 256 := by omega
        have hdiv : n / 128 < 128 ^ fuel := by
          rw [Nat.div_lt_iff_lt_mul (by decide : 0 < 128)]
          simpa [Nat.pow_succ, Nat.mul_comm] using hf
        have hrec := ih (n / 128) tail hdiv
        rw [uleb]
        simp only [hlt, ite_false, List.cons_append, readU]
        have hnotlt : ¬ (128 + n % 128 < 128) := by omega
        simp only [hnotlt, ite_false, hmod, ite_true]
        rw [hrec]
        simp only [Option.map_some, Option.some.injEq]
        refine Prod.ext ?_ ?_
        · simp; omega
        · rfl

theorem readU_uleb (n : Nat) (tail : Bytes) : readU (uleb n ++ tail) = some (n, tail) := by
  have hf : n < 128 ^ (n + 1) := by
    have h2 : n < 128 ^ n := by
      calc n < 2 ^ n := Nat.lt_two_pow_self
        _ ≤ 128 ^ n := Nat.pow_le_pow_left (by omega) _
    calc n < 128 ^ n := h2
      _ ≤ 128 ^ n * 128 := Nat.le_mul_of_pos_right _ (by omega)
      _ = 128 ^ (n + 1) := by rw [Nat.pow_succ]
  exact readU_uleb_fuel n (n + 1) tail hf

theorem little_bytes (n k : Nat) : ∀ b ∈ little n k, b < 256 := by
  intro b hb
  simp [little] at hb
  obtain ⟨i, hi, rfl⟩ := hb
  exact Nat.mod_lt _ (by decide : 0 < 256)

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

theorem fromLittle_append (a b : Bytes) :
    fromLittle (a ++ b) = fromLittle a + 256 ^ a.length * fromLittle b := by
  induction a with
  | nil => simp [fromLittle]
  | cons x xs ih =>
      simp only [List.cons_append, fromLittle, List.length_cons]
      rw [ih]
      rw [Nat.pow_succ]
      rw [Nat.mul_add]
      rw [show 256 * (256 ^ xs.length * fromLittle b) = 256 ^ xs.length * 256 * fromLittle b by ac_rfl]
      omega

theorem fromLittle_lt (bs : Bytes) (h : ∀ b ∈ bs, b < 256) :
    fromLittle bs < 256 ^ bs.length := by
  induction bs with
  | nil => simp [fromLittle]
  | cons x xs ih =>
      simp only [fromLittle, List.length_cons]
      rw [Nat.pow_succ]
      have hx : x < 256 := h x (by simp)
      have hi := ih (by intro b hb; exact h b (by simp [hb]))
      have hs := Nat.mul_le_mul_left 256 (Nat.succ_le_of_lt hi)
      rw [show 256 ^ xs.length * 256 = 256 * 256 ^ xs.length by ac_rfl]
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

theorem pack_length (w : Nat) (xs : List Nat) :
    (pack w xs).length = byteCount (xs.length * w) := by
  simp [pack, little]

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
          have ht : ∀ y ∈ xs, y < 2 ^ w := by
            intro y hy
            exact h y (by simp [hy])
          have hp_exp : (i + 1) * w = w + i * w := by
            rw [Nat.add_mul, Nat.one_mul]
            omega
          have hp : 2 ^ ((i + 1) * w) = 2 ^ w * 2 ^ (i * w) := by
            rw [hp_exp, Nat.pow_add]
          rw [hp, ← Nat.div_div_eq_div_mul, word_shift w (x :: xs) h]
          exact ih xs ht (Nat.lt_of_succ_lt_succ (by simpa using hi))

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

/-! ## Private alignment helpers -/

private theorem bits_le_of_byteCount_le (bits b : Nat) (h : byteCount bits ≤ b) : bits ≤ 8 * b :=
  Nat.le_trans (bits_le_byteCount bits) (Nat.mul_le_mul_left 8 h)

private theorem align_add (u x y : Nat) (hu : 0 < u) :
    align u (x + y) + u ≥ align u x + align u y := by
  let A := x + u - 1
  let B := y + u - 1
  let C := x + y + u - 1
  have hsum : A + B = C + (u - 1) := by dsimp [A, B, C]; omega
  have hAB : (A + B) / u = A / u + B / u + (if u ≤ A % u + B % u then 1 else 0) := Nat.add_div hu
  have hle1 : A / u + B / u ≤ (A + B) / u := by rw [hAB]; split <;> omega
  have hC : (C + (u - 1)) / u = C / u + (u - 1) / u + (if u ≤ C % u + (u - 1) % u then 1 else 0) :=
    Nat.add_div hu
  have hum1 : (u - 1) / u = 0 := Nat.div_eq_of_lt (by omega)
  have hle2 : (A + B) / u ≤ C / u + 1 := by
    rw [hsum, hC, hum1]
    split <;> omega
  have hdiv_le : A / u + B / u ≤ C / u + 1 := Nat.le_trans hle1 hle2
  have hmul := Nat.mul_le_mul_left u hdiv_le
  simp only [Nat.mul_add, Nat.mul_one] at hmul
  simpa [align, A, B, C, Nat.mul_comm] using hmul

private theorem mul_pred_succ (n u : Nat) (hn : 0 < n) : (n - 1) * u + u = n * u := by
  calc (n - 1) * u + u = (n - 1) * u + 1 * u := by rw [Nat.one_mul]
    _ = ((n - 1) + 1) * u := by rw [Nat.add_mul]
    _ = n * u := by congr 1; omega

private theorem zig_lt_iff (x : Int) (q : Nat) :
    zig x < 2 * q ↔ -((q : Nat) : Int) ≤ x ∧ x < (q : Nat) := by
  cases x with
  | ofNat n =>
      simp [zig]
  | negSucc n =>
      simp [zig]
      omega

private theorem zig_lt_pow_iff (x : Int) (k : Nat) (hk : 0 < k) :
    zig x < 128 ^ k ↔
      -((128 ^ k / 2 : Nat) : Int) ≤ x ∧ x < ((128 ^ k / 2 : Nat) : Int) := by
  obtain ⟨j, hj⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.ne_of_gt hk)
  subst hj
  have hpow : 128 ^ (j + 1) = 2 * (64 * 128 ^ j) := by
    rw [Nat.pow_succ]
    omega
  have hdiv : 128 ^ (j + 1) / 2 = 64 * 128 ^ j := by
    rw [hpow]
    omega
  rw [hdiv, hpow]
  exact zig_lt_iff x (64 * 128 ^ j)

/-! ## Soundness and refutation theorems -/

theorem sound_DelimitedInteger : DelimitedInteger.Goal := by
  intro n tail
  exact readU_uleb n tail

theorem sound_VarintCharge : VarintCharge.Goal := by
  intro n
  exact uleb_length n

theorem sound_WidthCliff : WidthCliff.Goal := by
  intro n k hk
  exact ubytes_le_iff n k hk

theorem sound_SignedInverse : SignedInverse.Goal := by
  intro x
  cases x with
  | ofNat n =>
      simp [zig, unzig]
  | negSucc n =>
      have h : (2 * n + 1) % 2 = 1 := by omega
      simp [zig, unzig, h]
      omega

theorem sound_SignedCliff : SignedCliff.Goal := by
  intro x k hk
  rw [sbytes, ubytes_le_iff (zig x) k hk]
  exact zig_lt_pow_iff x k hk

theorem sound_MaxWordBytes : MaxWordBytes.Goal := by
  intro n hn
  unfold ubytes
  apply Nat.max_le.mpr
  constructor
  · omega
  · by_cases h0 : n = 0
    · subst h0
      simp [width]
    · have hlog : Nat.log2 n < 64 := (Nat.log2_lt h0).mpr hn
      have hw : width n ≤ 64 := by
        unfold width
        simp [h0]
        omega
      have hdiv : (width n + 6) / 7 ≤ (64 + 6) / 7 := Nat.div_le_div_right (by omega)
      have h64 : (64 + 6) / 7 = 10 := by decide
      omega

theorem sound_PrefixFree : PrefixFree.Goal := by
  intro a b tail hpre
  have hp : (uleb a) <+: (uleb b) := (List.isPrefixOf_iff_prefix).mp hpre
  obtain ⟨rest, hrest⟩ := hp
  have hb := readU_uleb b tail
  have ha : readU (uleb b ++ tail) = some (a, rest ++ tail) := by
    rw [← hrest, List.append_assoc]
    exact readU_uleb a (rest ++ tail)
  have hpair : (b, tail) = (a, rest ++ tail) := by
    have : some (b, tail) = some (a, rest ++ tail) := by rw [← hb, ha]
    exact Option.some.inj this
  have hba : b = a := (Prod.ext_iff.mp hpair).1
  simpa [hba] using readU_uleb a tail

theorem sound_PackedInverse : PackedInverse.Goal := by
  intro w xs hbound
  have hfl : fromLittle (pack w xs) = word w xs := fromLittle_pack w xs
  apply List.ext_getElem?
  intro i
  rw [List.getElem?_map]
  by_cases hi : i < xs.length
  · rw [List.getElem?_range hi, List.getElem?_eq_getElem hi]
    simp only [Option.map_some, Option.some.injEq]
    change (fromLittle (pack w xs) / 2 ^ (i * w)) % 2 ^ w = xs[i]
    rw [hfl]
    exact word_digit w i xs hbound hi
  · have hle : xs.length ≤ i := by omega
    have hl : (List.range xs.length).length ≤ i := by simpa using hle
    rw [List.getElem?_eq_none hl, List.getElem?_eq_none hle]
    simp

theorem sound_LocalRead : LocalRead.Goal := by
  intro bs w i hbs
  by_cases hw0 : w = 0
  · subst w
    simp [takeAt, get, Nat.mod_one]
  · let start := i * w / 8
    let shift := i * w % 8
    let m := byteCount (shift + w)
    have hfl : fromLittle ((bs.drop start).take m) =
        (fromLittle bs / 256 ^ start) % 256 ^ m := by
      rw [fromLittle_take_mod _ _ (by
        intro b hb
        exact hbs b (List.mem_of_mem_drop hb))]
      rw [fromLittle_drop_div _ _ hbs]
    change (fromLittle ((bs.drop start).take m) / 2 ^ shift) % 2 ^ w =
      (fromLittle bs / 2 ^ (i * w)) % 2 ^ w
    rw [hfl]
    have hbm := bits_le_byteCount (shift + w)
    have h8m_ge_shift : shift ≤ 8 * m := by
      dsimp [m] at hbm ⊢
      omega
    have h8m_ge_w : w ≤ 8 * m - shift := by
      dsimp [m] at hbm ⊢
      omega
    have hpow256 : 256 ^ m = 2 ^ (8 * m) := by
      have h256 : (256 : Nat) = 2 ^ 8 := by decide
      rw [h256, Nat.pow_mul]
    let q := fromLittle bs / 256 ^ start
    let r := q % 256 ^ m
    let t := q / 256 ^ m
    have hq : q = r + 256 ^ m * t := by
      dsimp [r, t]
      exact (Nat.mod_add_div q (256 ^ m)).symm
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
      have hfactor : 2 ^ (8 * m - shift) * t = 2 ^ w * (2 ^ (8 * m - shift - w) * t) := by
        have hexp : w + (8 * m - shift - w) = 8 * m - shift := by omega
        calc
          2 ^ (8 * m - shift) * t = 2 ^ (w + (8 * m - shift - w)) * t := by rw [hexp]
          _ = (2 ^ w * 2 ^ (8 * m - shift - w)) * t := by rw [Nat.pow_add]
          _ = 2 ^ w * (2 ^ (8 * m - shift - w) * t) := by rw [Nat.mul_assoc]
      rw [hfactor]
      exact Nat.add_mul_mod_self_left (r / 2 ^ shift) (2 ^ w)
        (2 ^ (8 * m - shift - w) * t)
    have h256start : 256 ^ start = 2 ^ (8 * start) := by
      have h256 : (256 : Nat) = 2 ^ 8 := by decide
      rw [h256, Nat.pow_mul]
    have hqv : q / 2 ^ shift = fromLittle bs / 2 ^ (i * w) := by
      dsimp [q]
      rw [h256start, Nat.div_div_eq_div_mul]
      have hp : 2 ^ (8 * start) * 2 ^ shift = 2 ^ (i * w) := by
        rw [← Nat.pow_add]
        congr 1
        dsimp [start, shift]
        have hmad := Nat.div_add_mod (i * w) 8
        omega
      rw [hp]
    rw [← hmod_eq, hqv]

theorem sound_PackedCharge : PackedCharge.Goal := by
  intro w xs
  exact pack_length w xs

theorem sound_BitSplice : BitSplice.Goal := by
  intro w a b
  have hfa : fromLittle (pack w a) = word w a := fromLittle_pack w a
  have hfb : fromLittle (pack w b) = word w b := fromLittle_pack w b
  rw [hfa, hfb]
  unfold pack
  rw [List.length_append, word_append]

theorem sound_PaddingDebt : PaddingDebt.Goal := by
  intro sizes
  have hstrong : (sizes.map byteCount).sum ≤ byteCount sizes.sum + (sizes.length - 1) := by
    induction sizes with
    | nil => simp [byteCount]
    | cons a as ih =>
        simp only [List.map_cons, List.sum_cons, List.length_cons]
        by_cases hn : as.length = 0
        · have asnil : as = [] := List.eq_nil_of_length_eq_zero hn
          subst as
          simp [byteCount]
        · have hstep := byteCount_add_ge a as.sum
          have hbound := Nat.add_le_add_left ih (byteCount a)
          have hpred : (as.length - 1) + 1 = as.length := by omega
          have htarget : byteCount a + (byteCount as.sum + (as.length - 1)) ≤
              byteCount (a + as.sum) + as.length := by omega
          exact Nat.le_trans hbound htarget
  omega

theorem sound_MinimumWidth : MinimumWidth.Goal := by
  intro xs w
  constructor
  · intro h
    cases xs with
    | nil => simp [peak, width]
    | cons a as =>
        obtain ⟨m, hm⟩ := max?_some_of_ne_nil (by simp : (a :: as) ≠ [])
        have hmprops := List.max?_eq_some_iff.mp hm
        have hm_lt : m < 2 ^ w := h m hmprops.1
        have hp : peak (a :: as) = m := by simp [peak, hm]
        rw [hp]
        by_cases hm0 : m = 0
        · simp [hm0, width]
        · exact (width_le_iff m w hm0).mpr hm_lt
  · intro hw x hx
    have hxp : x ≤ peak xs := le_peak hx
    have hpk : peak xs < 2 ^ w := by
      by_cases hp0 : peak xs = 0
      · rw [hp0]
        exact Nat.pow_pos (by decide : 0 < 2)
      · exact (width_le_iff (peak xs) w hp0).mp hw
    exact Nat.lt_of_le_of_lt hxp hpk

theorem sound_BitPackBreakEven : BitPackBreakEven.Goal := by
  intro rows bits oldBytes overhead hlt
  let T := rows * oldBytes
  constructor
  · intro h
    have hc : byteCount (rows * bits) ≤ T - overhead - 1 := by
      dsimp [T] at hlt h ⊢
      omega
    have hres := bits_le_of_byteCount_le (rows * bits) (T - overhead - 1) hc
    simpa [T] using hres
  · intro h
    have hc : byteCount (rows * bits) ≤ T - overhead - 1 := by
      apply byteCount_le_of_le
      simpa [T] using h
    omega

theorem sound_OneBitSaving : OneBitSaving.Goal := by
  intro n w hn hw
  have hwpred : (w - 1) + 1 = w := by omega
  have hdecomp : n = n % 8 + 8 * (n / 8) := (Nat.mod_add_div n 8).symm
  calc
    byteCount (n * (w - 1)) + n / 8
        = byteCount (n * (w - 1) + 8 * (n / 8)) := by rw [byteCount_add_mul_eight]
    _ ≤ byteCount (n * (w - 1) + 8 * (n / 8) + n % 8) := by
        apply byteCount_mono
        omega
    _ = byteCount (n * w) := by
        have hw_eq : n * w = n * (w - 1) + n := by
          calc
            n * w = n * ((w - 1) + 1) := by rw [hwpred]
            _ = n * (w - 1) + n := by rw [Nat.mul_add, Nat.mul_one]
        congr 1
        calc
          n * (w - 1) + 8 * (n / 8) + n % 8 = n * (w - 1) + (8 * (n / 8) + n % 8) := by omega
          _ = n * (w - 1) + n := by rw [Nat.add_comm (8 * (n / 8)) (n % 8), ← hdecomp]
          _ = n * w := hw_eq.symm

theorem sound_SplitPenalty : SplitPenalty.Goal := by
  intro a b
  exact ⟨byteCount_add_le a b, byteCount_add_ge a b⟩

theorem sound_AlignmentDebt : AlignmentDebt.Goal := by
  intro unit sizes hu
  have hstrong : (sizes.map (align unit)).sum ≤
      align unit sizes.sum + (sizes.length - 1) * unit := by
    induction sizes with
    | nil => simp [align]
    | cons a as ih =>
        simp only [List.map_cons, List.sum_cons, List.length_cons]
        have hstep := align_add unit a as.sum hu
        by_cases hn : as.length = 0
        · have asnil : as = [] := List.eq_nil_of_length_eq_zero hn
          subst as
          simp [align]
        · have hnpos : 0 < as.length := Nat.pos_of_ne_zero hn
          have hbound : align unit a + (List.map (align unit) as).sum ≤
              align unit a + (align unit as.sum + (as.length - 1) * unit) :=
            Nat.add_le_add_left ih _
          have htarget : align unit a + (align unit as.sum + (as.length - 1) * unit) ≤
              align unit (a + as.sum) + as.length * unit := by
            rw [← mul_pred_succ as.length unit hnpos]
            omega
          have hlen : as.length + 1 - 1 = as.length := by omega
          rw [hlen]
          exact Nat.le_trans hbound htarget
  omega

/-- Concrete counterexample: for `xs = [0, 1]`, the mean is `0` (`width 0 = 0`, `pack 0 [0, 1] = []`),
    whereas the peak is `1` (`width 1 = 1`, `pack 1 [0, 1] = [2]`). -/
theorem refutation_MeanWidth : ¬ MeanWidth.Goal := by
  intro h
  have hbad :
      pack (width (([0, 1] : List Nat).sum / ([0, 1] : List Nat).length)) ([0, 1] : List Nat) =
        pack (width (peak ([0, 1] : List Nat))) ([0, 1] : List Nat) :=
    h ([0, 1]) (by decide)
  have hne :
      pack (width (([0, 1] : List Nat).sum / ([0, 1] : List Nat).length)) ([0, 1] : List Nat) ≠
        pack (width (peak ([0, 1] : List Nat))) ([0, 1] : List Nat) := by
    decide
  exact hne hbad

end TinylambOpt.Storage.Compression.Wire
