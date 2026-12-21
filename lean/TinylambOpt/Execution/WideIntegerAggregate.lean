import Std.Tactic

/-!
# LN-14. Signed aggregate state in AggregateAccumulator and the JIT

Non-NULL multiplicities must be checked against the signed count limit before
publishing a merge. All arithmetic below is mathematical, modeling a signed
widening before multiplication and an INT128 add before any INT64 conversion.
AVG exposes a rational to the final rounding routine. We verify the quotient
rounding step after normalization, not the platform ldexp implementation.
-/

namespace TinylambOpt.Execution.WideIntegerAggregate

/-- Unrounded numerator and number of non-NULL input rows. -/
structure State where
  total : Int
  count : Int
deriving DecidableEq

/-- Range envelope of a bag, including the empty or all-NULL bag. -/
def Valid (s : State) : Prop :=
  0 ≤ s.count ∧ s.count < 2^63 ∧
  -(2^63) * s.count ≤ s.total ∧ s.total ≤ (2^63 - 1) * s.count

/-- A weighted non-NULL run. NULL runs contribute the empty state. -/
def run (x n : Int) : State := ⟨x * n, n⟩

/-- Merge without applying either SQL finalizer. -/
def merge (a b : State) : State := ⟨a.total + b.total, a.count + b.count⟩

/-- Every weighted product is a valid partial state. -/
theorem run_valid (x n : Int) (hx : -(2^63) ≤ x ∧ x < 2^63)
    (hn : 0 ≤ n ∧ n < 2^63) : Valid (run x n) := by
  exact ⟨hn.1, hn.2, Int.mul_le_mul_of_nonneg_right hx.1 hn.1,
    Int.mul_le_mul_of_nonneg_right (by omega) hn.1⟩

/-- A checked count suffices for the next state, independent of partition order. -/
theorem merge_valid (a b : State) (ha : Valid a) (hb : Valid b)
    (hc : a.count + b.count < 2^63) : Valid (merge a b) := by
  simp only [Valid, merge] at *
  omega

/-- Applies to products and additions by run_valid and merge_valid. -/
theorem fits (s : State) (h : Valid s) :
    -(2^127) ≤ s.total ∧ s.total < 2^127 := by
  unfold Valid at h
  omega

/-- Actual i128 addition is exact even when neither partial fits INT64. -/
theorem merge_bits (x y : BitVec 128) (n m : Int)
    (hx : Valid ⟨x.toInt, n⟩) (hy : Valid ⟨y.toInt, m⟩) (hc : n + m < 2^63) :
    (x + y).toInt = x.toInt + y.toInt := by
  have hr := fits _ (merge_valid _ _ hx hy hc)
  simp only [merge] at hr
  rw [BitVec.toInt_add]
  apply Int.bmod_eq_of_le <;> omega

/-- A sliding frame removes a member of the previous frame. Its residual
bag must be valid and the removed summand must have been widened first.
Subtracting even INT64_MIN in i128 then restores the exact residual state. -/
theorem evict_bits (whole removed : BitVec 128) (n : Int) (rest : State)
    (valid : Valid rest)
    (member : (⟨whole.toInt, n⟩ : State) = merge rest (run removed.toInt 1)) :
    (whole - removed).toInt = rest.total ∧ n - 1 = rest.count := by
  have bounds := fits rest valid
  simp only [merge, run, Int.mul_one, State.mk.injEq] at member
  rw [BitVec.toInt_sub]
  have exactSub : whole.toInt - removed.toInt = rest.total := by omega
  rw [exactSub]
  constructor
  · apply Int.bmod_eq_of_le <;> omega
  · omega

/-- Multiplicity of a row in the clipped half-open folds of
TryComputeSlidingFrame. For CURRENT ROW use [k,k+1), for GROUP and TIES
use the peer interval containing k. TIES retains k only within the frame.
Equality of counts per position also rules out duplicate contributions. -/
theorem exclude_multiplicity (lo stop first after k row : Nat) (ties : Bool)
    (peer : first ≤ k ∧ k < after) :
    (if lo ≤ row ∧ row < min first stop then 1 else 0) +
    (if max lo after ≤ row ∧ row < stop then 1 else 0) +
    (if ties = true ∧ lo ≤ k ∧ k < stop ∧ row = k then 1 else 0) =
    (if lo ≤ row ∧ row < stop ∧
        (row < first ∨ after ≤ row ∨ (ties = true ∧ row = k)) then 1 else 0) := by
  cases ties <;> simp only [Bool.false_eq_true, false_and, or_false, true_and] <;>
    (repeat' first | contradiction | omega | split)

/-- Partition the non-NULL rows into the still-live overlap and the ordered
prefix to be removed. The length bound includes the overlap. -/
def withPrefix (rest : State) (xs : List (BitVec 64)) : State :=
  xs.foldr (fun x acc => merge acc (run x.toInt 1)) rest

/-- Every intermediate frame left by the low cursor fits the same envelope. -/
theorem prefix_valid (rest : State) (xs : List (BitVec 64))
    (valid : Valid rest) (bound : rest.count + xs.length < 2^63) :
    Valid (withPrefix rest xs) ∧ (withPrefix rest xs).count = rest.count + xs.length := by
  induction xs with
  | nil => simp [withPrefix, valid]
  | cons x xs ih =>
    simp only [List.length_cons, Int.natCast_add, Int.natCast_one] at bound ⊢
    obtain ⟨h, count⟩ := ih (by omega)
    have hx := x.le_toInt
    have hy := x.toInt_lt
    have one := run_valid x.toInt 1 (by omega) (by decide)
    change Valid (merge (withPrefix rest xs) (run x.toInt 1)) ∧
      (withPrefix rest xs).count + 1 = _
    exact ⟨merge_valid _ _ h one (by simp only [run]; omega), by omega⟩

/-- The low cursor in a spilled window can evict an entire peer group, or
the departing prefix of a suffix frame, in its physical order. The argument
list excludes NULLs. Each signed input is widened before subtraction. -/
theorem evict_prefix_bits (rest : State) (xs : List (BitVec 64))
    (whole : BitVec 128) (n : Int) (valid : Valid rest)
    (bound : rest.count + xs.length < 2^63)
    (frame : (⟨whole.toInt, n⟩ : State) = withPrefix rest xs) :
    (xs.foldl (fun acc x => acc - x.signExtend 128) whole).toInt = rest.total ∧
      n - xs.length = rest.count := by
  induction xs generalizing whole n with
  | nil => simp [withPrefix] at frame; subst rest; simp
  | cons x xs ih =>
    simp only [List.length_cons, Int.natCast_add, Int.natCast_one] at bound ⊢
    have shorter : rest.count + xs.length < 2^63 := by omega
    have prefixOK := (prefix_valid rest xs valid shorter).1
    have member : (⟨whole.toInt, n⟩ : State) =
        merge (withPrefix rest xs) (run (x.signExtend 128).toInt 1) := by
      rw [BitVec.toInt_signExtend_of_le (by decide)]
      exact frame
    obtain ⟨sum, count⟩ := evict_bits _ _ _ _ prefixOK member
    have step := ih (whole - x.signExtend 128) (n - 1) shorter
      (by rw [sum, count])
    exact ⟨step.1, by omega⟩

/-- Grouping into partial aggregates preserves the complete state. -/
theorem merge_assoc (a b c : State) :
    merge (merge a b) c = merge a (merge b c) := by
  simp [merge, Int.add_assoc]

/-- Work-stealing and spill replay may reorder these partials. -/
theorem merge_comm (a b : State) : merge a b = merge b a := by
  simp [merge, Int.add_comm]

/-- SQL NULL and overflow must be distinguishable. -/
inductive SumResult where
  | null
  | overflow
  | value (x : Int)
deriving DecidableEq

/-- Only SUM converts the final total to INT64. -/
def finishSum (s : State) : SumResult :=
  if s.count = 0 then .null
  else if -(2^63) ≤ s.total ∧ s.total < 2^63 then .value s.total
  else .overflow

/-- Empty frames return NULL. Nonempty frames retain the exact numerator. -/
def avgRatio (s : State) : Option (Int × Int) :=
  if s.count = 0 then none else some (s.total, s.count)

/-- Two independent update streams may visit worker partials in different
orders. This requires the same bag, including multiplicities, after masking
NULLs. Machine-level checked merges additionally require merge_valid. -/
theorem permute_partials {xs ys : List State} (h : xs.Perm ys) (init : State) :
    xs.foldl merge init = ys.foldl merge init := by
  induction h generalizing init with
  | nil => rfl
  | cons _ _ ih => exact ih _
  | swap a b tail =>
    simp only [List.foldl_cons, merge_assoc, merge_comm a b]
  | trans _ _ left right => exact (left init).trans (right init)

/-- Either output may own the shared slot. Finalizing SUM does not narrow
the numerator observed by AVG, even when SUM would report overflow. -/
theorem share_transition {sums avgs : List State} (same : sums.Perm avgs)
    (init : State) (sumFirst : Bool) :
    let shared := (if sumFirst then sums else avgs).foldl merge init
    (finishSum shared, avgRatio shared) =
      (finishSum (sums.foldl merge init), avgRatio (avgs.foldl merge init)) := by
  cases sumFirst <;> simp [permute_partials same init]

/-- A nonempty average has a positive divisor and lies in the input envelope. -/
theorem avg_bounds (s : State) (h : Valid s) (hne : s.count ≠ 0) :
    avgRatio s = some (s.total, s.count) ∧ 0 < s.count ∧
    -(2^63) ≤ s.total / s.count ∧ s.total / s.count < 2^63 := by
  obtain ⟨hn, _, lo, hi⟩ := h
  have hp : 0 < s.count := by omega
  refine ⟨by simp [avgRatio, hne], hp, (Int.le_ediv_iff_mul_le hp).mpr lo,
    (Int.ediv_lt_iff_lt_mul hp).mpr ?_⟩
  omega

/-- All-NULL groups leave no numerator, even after combining empty states. -/
theorem empty (s : State) (h : Valid s) (he : s.count = 0) :
    s.total = 0 ∧ finishSum s = .null ∧ avgRatio s = none := by
  simp [finishSum, avgRatio, Valid, he] at *
  omega

/-- The old prefix check fails after the second row. Only the final SUM is observed. -/
theorem cancellation :
    let pair := merge (run (2^63 - 1) 1) (run 1 1)
    Valid pair ∧ finishSum pair = .overflow ∧
      finishSum (merge pair (run (-1) 1)) = .value (2^63 - 1) := by
  unfold Valid
  decide

/-- SUM overflow must not prevent computing AVG from the same state. -/
theorem repeated_max :
    let pair := run (2^63 - 1) 2
    Valid pair ∧ finishSum pair = .overflow ∧
      avgRatio pair = some ((2^63 - 1) * 2, 2) := by
  unfold Valid
  decide

/-- Converting each argument to binary64 first would erase the difference. -/
theorem exact_half :
    avgRatio (merge (run (2^53 + 1) 1) (run (-(2^53)) 1)) = some (1, 2) := by decide

/-- FinalizeInt128Avg after scaling the absolute numerator and divisor.
The parity test corresponds to the low bit of the unsigned quotient. -/
def roundEven (n d : Nat) : Nat :=
  let q := n / d
  let twice := 2 * (n % d)
  if twice > d ∨ (twice = d ∧ q % 2 = 1) then q + 1 else q

/-- The rounded quotient is within half a unit on either side of n/d.
Equality at either boundary requires an even result. No floating-point
arithmetic or rounding of the numerator is used in this characterization. -/
theorem nearest_even (n d : Nat) (hd : 0 < d) :
    let y := roundEven n d
    2 * (d * y) ≤ 2 * n + d ∧ 2 * n ≤ 2 * (d * y) + d ∧
    ((2 * (d * y) = 2 * n + d ∨ 2 * n = 2 * (d * y) + d) → y % 2 = 0) := by
  have h := Nat.div_add_mod n d
  have r := Nat.mod_lt n hd
  simp only [roundEven]
  split
  · rw [Nat.mul_add, Nat.mul_one]
    omega
  · omega

/-- A carry into the next exponent gives exactly 2^53, which still
converts exactly to binary64. The input bounds are post-normalization. -/
theorem significand_range (n d : Nat) (hd : 0 < d)
    (lo : d * 2^52 ≤ n) (hi : n < d * 2^53) :
    2^52 ≤ roundEven n d ∧ roundEven n d ≤ 2^53 := by
  have lower : 2^52 ≤ n / d := (Nat.le_div_iff_mul_le hd).mpr (by
    rw [Nat.mul_comm]
    exact lo)
  have upper : n / d < 2^53 := (Nat.div_lt_iff_lt_mul hd).mpr (by
    rw [Nat.mul_comm]
    exact hi)
  simp only [roundEven]
  split <;> omega

/-- A width difference of 53 may leave the quotient one bit too large.
The single normalization branch in FinalizeInt128Avg restores the range
for either side of the boundary. The comparison and doubled remainder fit
in UInt128 when the scaled divisor has at most 74 bits. -/
theorem normalize (n d : Nat) (hd : 0 < d) (width : d < 2^74)
    (lo : d * 2^52 ≤ n) (hi : n < d * 2^54) :
    let divisor := if n ≥ d * 2^53 then 2 * d else d
    d * 2^53 < 2^128 ∧ 2 * (n % divisor) < 2^128 ∧
    2^52 ≤ roundEven n divisor ∧ roundEven n divisor ≤ 2^53 := by
  intro divisor
  have hb : 0 < divisor ∧ divisor ≤ 2 * d ∧
      divisor * 2^52 ≤ n ∧ n < divisor * 2^53 := by
    unfold divisor
    split <;> omega
  have := Nat.mod_lt n hb.1
  exact ⟨by omega, by omega, significand_range n divisor hb.1 hb.2.2.1 hb.2.2.2⟩

/-- Both midpoint directions and a carry across the binade boundary. -/
theorem midpoint_examples :
    roundEven (2^53 + 1) 2 = 2^52 ∧
    roundEven (2^53 + 3) 2 = 2^52 + 2 ∧
    roundEven (2^54 - 1) 2 = 2^53 := by decide

/-- Reinterpreting the signed accumulator as UInt128 and negating in unsigned
arithmetic on the negative branch gives the exact magnitude. -/
theorem magnitude (x : BitVec 128) :
    (if x.toInt < 0 then -x else x).toNat = x.toInt.natAbs := by
  rw [BitVec.toInt_eq_toNat_cond]
  have := x.isLt
  split
  · rw [ite_eq_right (by omega)]; simp
  · rw [ite_eq_left (by omega), BitVec.toNat_neg, Nat.mod_eq_of_lt (by omega)]
    omega

/-- Integer semantics of bit_width with two 64-bit limbs. Zero is handled
by the early return before the bit-width computation. -/
def limbWidth (n : Nat) : Nat :=
  let hi := n / 2^64
  if hi = 0 then (n % 2^64).log2 + 1 else 64 + (hi.log2 + 1)

/-- Keeping just the high nonzero word preserves the exact width. -/
theorem width_correct (n : Nat) (hn : 0 < n) (hw : n < 2^128) :
    n / 2^64 < 2^64 ∧ limbWidth n = n.log2 + 1 := by
  refine ⟨by omega, ?_⟩
  unfold limbWidth
  dsimp only
  split
  · rw [Nat.mod_eq_of_lt (by omega)]
  · rename_i h
    have hl := (Nat.le_div_iff_mul_le (by decide : 0 < 2^64)).mp (Nat.log2_self_le h)
    have hu := (Nat.div_lt_iff_lt_mul (by decide : 0 < 2^64)).mp
      (Nat.lt_log2_self (n := n / 2^64))
    rw [← Nat.pow_add] at hl hu
    have := (Nat.le_log2 (by omega : n ≠ 0)).mpr hl
    have := (Nat.log2_lt (by omega : n ≠ 0)).mpr hu
    omega

/-- A left shift of a positive mathematical integer adds exactly its shift
amount to the logarithm. Fixed-width safety is established below. -/
private theorem log_shift (n k : Nat) (hn : 0 < n) :
    0 < n * 2^k ∧ (n * 2^k).log2 = n.log2 + k := by
  have hp : 0 < 2^k := Nat.pow_pos (by decide)
  have hm := Nat.mul_pos hn hp
  refine ⟨hm, (Nat.log2_eq_iff (by omega)).mpr ?_⟩
  rw [show n.log2 + k + 1 = n.log2 + 1 + k by omega, Nat.pow_add, Nat.pow_add 2 (n.log2 + 1)]
  exact ⟨Nat.mul_le_mul_right _ (Nat.log2_self_le (by omega)),
    Nat.mul_lt_mul_of_pos_right Nat.lt_log2_self hp⟩

/-- Exact pre-normalization quotient interval given the two bit widths. -/
private theorem scaled_bounds (a b : Nat) (ha : 0 < a) (hb : 0 < b)
    (h : a.log2 = b.log2 + 53) : b * 2^52 ≤ a ∧ a < b * 2^54 := by
  have l := Nat.log2_self_le (by omega : a ≠ 0)
  have u := Nat.lt_log2_self (n := a)
  rw [h, Nat.pow_add] at l
  rw [h, show b.log2 + 53 + 1 = b.log2 + 54 by omega, Nat.pow_add] at u
  have bl := Nat.log2_self_le (by omega : b ≠ 0)
  have bu := Nat.lt_log2_self (n := b)
  rw [Nat.pow_add] at bu
  omega

/-- The signed C++ shift count before the optional normalization step.
Positive shifts apply to the numerator, negative shifts to the denominator. -/
def scale (n d : Nat) : Int :=
  53 + (d.log2 + 1 : Nat) - (limbWidth n : Int)

/-- Valid nonzero aggregate inputs fit the scale computation. The zero
numerator requires neither division nor a normalized significand. -/
theorem inputs (s : State) (h : Valid s) (hn : s.total ≠ 0) :
    0 < s.total.natAbs ∧ s.total.natAbs < 2^127 ∧
    0 < s.count.toNat ∧ s.count.toNat < 2^63 ∧
    (BitVec.ofInt 128 s.total).toInt = s.total := by
  have := fits s h
  unfold Valid at h
  refine ⟨by omega, by omega, by omega, by omega, ?_⟩
  apply BitVec.toInt_ofInt_eq_self (by decide) <;> omega

/-- Both variable shifts are strictly below the word size. Neither result
wraps, and the shifted quotient needs at most one further normalization. -/
theorem initial_scale (n d : Nat) (hn : 0 < n) (hw : n < 2^127)
    (hd : 0 < d) (hc : d < 2^63) :
    let s := scale n d
    let a := n * 2 ^ s.toNat
    let b := d * 2 ^ ((-s).toNat);
    -73 ≤ s ∧ s ≤ 115 ∧ 0 < a ∧ a < 2 ^ 127 ∧ 0 < b ∧ b < 2 ^ 74 ∧
      b * 2 ^ 52 ≤ a ∧ a < b * 2 ^ 54 := by
  intro s a b
  have hw' := (Nat.log2_lt (by omega : n ≠ 0)).mpr hw
  have hc' := (Nat.log2_lt (by omega : d ≠ 0)).mpr hc
  have hs : s = 53 + (d.log2 : Int) - n.log2 := by
    unfold s scale
    rw [(width_correct n hn (by omega)).2]
    omega
  obtain ⟨ha, hla⟩ := log_shift n s.toNat hn
  obtain ⟨hb, hlb⟩ := log_shift d (-s).toNat hd
  change 0 < a at ha
  change 0 < b at hb
  change a.log2 = _ at hla
  change b.log2 = _ at hlb
  refine ⟨by omega, by omega, ha, (Nat.log2_lt (by omega : a ≠ 0)).mp (by omega),
    hb, (Nat.log2_lt (by omega : b ≠ 0)).mp (by omega), scaled_bounds a b ha hb (by omega)⟩

/-- Exact scale accounting. The comparison branch doubles the divisor and
decrements scale together, so a / divisor = (n / d) * 2^adjusted even when
the adjustment crosses zero. Expressed by cross multiplication. -/
theorem ratio (n d : Nat) (s : Int) (extra : Bool) :
    let a := n * 2 ^ s.toNat
    let b := d * 2 ^ (-s).toNat
    let divisor := if extra then 2 * b else b
    let adjusted := if extra then s - 1 else s
    a * d * 2 ^ (-adjusted).toNat = n * divisor * 2 ^ adjusted.toNat := by
  intro a b divisor adjusted
  have shift : s.toNat + (-adjusted).toNat =
      (-s).toNat + adjusted.toNat + (if extra then 1 else 0) := by
    unfold adjusted
    split <;> omega
  calc
    _ = n * d * 2 ^ (s.toNat + (-adjusted).toNat) := by
      unfold a
      rw [Nat.pow_add]
      ac_rfl
    _ = _ := by
      rw [shift, Nat.pow_add, Nat.pow_add]
      unfold divisor b
      cases extra <;> simp <;> ac_rfl

/-- Magnitudes representable as normal binary64, using an explicit
53-bit significand and unbiased exponent. The equation denotes exact
equality with y * 2^k in units of 2^-1074. Sign is an independent bit. -/
def Normal (y : Nat) (k : Int) : Prop :=
  ∃ (m : Nat) (e : Int), 2^52 ≤ m ∧ m < 2^53 ∧ -1022 ≤ e ∧ e ≤ 1023 ∧
    y * 2 ^ (k + 1074).toNat = m * 2 ^ (e + 1022).toNat

/-- The significand conversion and subsequent ldexp are both exact within
these bounds. A carry to 2^53 advances the exponent and resets the fraction. -/
theorem normal_scale (y : Nat) (k : Int) (hy : 2^52 ≤ y ∧ y ≤ 2^53)
    (hk : -115 ≤ k ∧ k ≤ 74) : Normal y k := by
  by_cases h : y = 2^53
  · refine ⟨2^52, k + 53, by decide, by decide, by omega, by omega, ?_⟩
    rw [h, ← Nat.pow_add, ← Nat.pow_add]
    congr 1
    omega
  · refine ⟨y, k + 52, hy.1, by omega, by omega, by omega, ?_⟩
    rw [show k + 52 + 1022 = k + 1074 by omega]

/-- Bridge the product bounds to the unsigned machine shifts. -/
theorem shift_exact (x : BitVec 128) (k : Nat) (h : x.toNat * 2^k < 2^128) :
    (x <<< k).toNat = x.toNat * 2^k := by
  rw [BitVec.toNat_shiftLeft, Nat.shiftLeft_eq, Nat.mod_eq_of_lt h]

/-- End-to-end nonzero magnitude contract for FinalizeInt128Avg. In the
selected binade, the unrounded ratio is in [2^52, 2^53), so a unit here
equals one step between adjacent binary64 significands. The error does not
exceed half that step, and exact ties select the even endpoint. Both casts
and scaling can be performed exactly under normal binary64 semantics. -/
theorem finalize (state : State) (h : Valid state) (hne : state.total ≠ 0) :
    let n := state.total.natAbs
    let d := state.count.toNat
    let s := scale n d
    let a := n * 2 ^ s.toNat
    let b := d * 2 ^ (-s).toNat
    let divisor := if a ≥ b * 2^53 then 2 * b else b
    let adjusted := if a ≥ b * 2^53 then s - 1 else s
    let y := roundEven a divisor
    a * d * 2 ^ (-adjusted).toNat = n * divisor * 2 ^ adjusted.toNat ∧
    divisor * 2^52 ≤ a ∧ a < divisor * 2^53 ∧
    2 * (divisor * y) ≤ 2 * a + divisor ∧ 2 * a ≤ 2 * (divisor * y) + divisor ∧
    ((2 * (divisor * y) = 2 * a + divisor ∨ 2 * a = 2 * (divisor * y) + divisor) →
      y % 2 = 0) ∧ Normal y 0 ∧ Normal y (-adjusted) := by
  intro n d s a b divisor adjusted y
  obtain ⟨hn, hw, hd, hc, _⟩ := inputs state h hne
  have hi := initial_scale n d hn hw hd hc
  change -73 ≤ s ∧ s ≤ 115 ∧ 0 < a ∧ a < 2^127 ∧ 0 < b ∧ b < 2^74 ∧
    b * 2^52 ≤ a ∧ a < b * 2^54 at hi
  obtain ⟨sl, su, _, _, hb, width, lo, up⟩ := hi
  have bound : 0 < divisor ∧ divisor * 2^52 ≤ a ∧ a < divisor * 2^53 := by
    unfold divisor
    split <;> omega
  obtain ⟨l, u, ties⟩ := nearest_even a divisor bound.1
  have hy : 2^52 ≤ y ∧ y ≤ 2^53 := (normalize a b hb width lo up).2.2
  refine ⟨?_, bound.2.1, bound.2.2, l, u, ties, normal_scale y 0 hy (by decide),
    normal_scale y _ hy ?_⟩
  · simpa only [decide_eq_true_eq] using ratio n d s (decide (a ≥ b * 2^53))
  · unfold adjusted
    split <;> omega

end TinylambOpt.Execution.WideIntegerAggregate
